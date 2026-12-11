CREATE SCHEMA IF NOT EXISTS cryophase1;
CREATE TABLE IF NOT EXISTS cryophase1.objects (
    id uuid PRIMARY KEY,
    bytes bigint CHECK (bytes >= 0),
    digest text CHECK (digest ~ '^[0-9a-f]{64}$'),
    publication uuid UNIQUE
);
CREATE TABLE IF NOT EXISTS cryophase1.replicas (
    object_id uuid REFERENCES cryophase1.objects(id),
    copy smallint CHECK (copy IN (1, 2)),
    tape text NOT NULL,
    volume_id text NOT NULL,
    path text NOT NULL,
    cataloged boolean NOT NULL DEFAULT false,
    PRIMARY KEY (object_id, copy),
    UNIQUE (object_id, tape),
    UNIQUE (object_id, volume_id)
);

CREATE TABLE IF NOT EXISTS cryophase1.media (
    volume_id text PRIMARY KEY,
    barcode text NOT NULL UNIQUE,
    total_bytes bigint NOT NULL CHECK (total_bytes > 0),
    maintenance_bytes bigint NOT NULL CHECK (maintenance_bytes >= 0),
    reserved_bytes bigint NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
    charged_bytes bigint NOT NULL DEFAULT 0 CHECK (charged_bytes >= 0),
    CHECK (charged_bytes <= total_bytes - maintenance_bytes - reserved_bytes)
);
CREATE TABLE IF NOT EXISTS cryophase1.jobs (
    id uuid PRIMARY KEY,
    source_ref text NOT NULL,
    bytes bigint NOT NULL CHECK (bytes >= 0),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$')
);
CREATE TABLE IF NOT EXISTS cryophase1.jobs_copies (
    job_id uuid NOT NULL REFERENCES cryophase1.jobs(id),
    copy smallint NOT NULL CHECK (copy IN (1, 2)),
    volume_id text NOT NULL REFERENCES cryophase1.media(volume_id),
    budget bigint NOT NULL CHECK (budget > 0),
    stage text NOT NULL DEFAULT 'RESERVED' CHECK (stage IN ('RESERVED', 'WRITING', 'COMMITTED', 'CATALOGED', 'BLOCKED')),
    attempt_id uuid,
    reason text,
    retry_after timestamptz,
    PRIMARY KEY (job_id, copy),
    UNIQUE (job_id, volume_id)
);
ALTER TABLE cryophase1.jobs_copies ADD COLUMN IF NOT EXISTS retry_after timestamptz;

CREATE TABLE IF NOT EXISTS cryophase1.recall_jobs (
    id uuid PRIMARY KEY,
    object_id uuid NOT NULL REFERENCES cryophase1.objects(id),
    output_path text NOT NULL UNIQUE,
    stage text NOT NULL DEFAULT 'QUEUED' CHECK (stage IN ('QUEUED','RUNNING','COMPLETE','FAILED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempt_id uuid,
    copy smallint,
    reason text
);
CREATE TABLE IF NOT EXISTS cryophase1.recall_failures (
    recall_id uuid NOT NULL REFERENCES cryophase1.recall_jobs(id),
    volume_id text NOT NULL,
    reason text NOT NULL,
    PRIMARY KEY (recall_id, volume_id)
);
CREATE INDEX IF NOT EXISTS cryophase1_recall_queue ON cryophase1.recall_jobs (created_at, id)
    WHERE stage IN ('QUEUED','RUNNING');

CREATE SEQUENCE IF NOT EXISTS cryophase1.publication_order;
ALTER TABLE cryophase1.objects ADD COLUMN IF NOT EXISTS publication_order bigint;

CREATE TABLE IF NOT EXISTS cryophase1.s3_uploads (
    id uuid PRIMARY KEY,
    bucket text NOT NULL,
    object_key text NOT NULL,
    request_key text NOT NULL,
    digest text NOT NULL,
    bytes bigint NOT NULL CHECK (bytes >= 0),
    content_type text NOT NULL,
    stage text NOT NULL CHECK (stage IN ('STAGING','ADMITTED','RELEASED')),
    UNIQUE(bucket,object_key,request_key)
);
CREATE INDEX IF NOT EXISTS s3_uploads_key ON cryophase1.s3_uploads(bucket,object_key);
CREATE TABLE IF NOT EXISTS cryophase1.s3_restores (
    object_id uuid PRIMARY KEY REFERENCES cryophase1.objects(id),
    recall_id uuid NOT NULL UNIQUE,
    bucket text NOT NULL,
    bytes bigint NOT NULL CHECK (bytes >= 0),
    days int NOT NULL CHECK (days > 0),
    expires timestamptz,
    revision uuid,
    released boolean NOT NULL DEFAULT false
);

ALTER TABLE cryophase1.s3_uploads ADD COLUMN IF NOT EXISTS multipart boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS cryophase1.multipart_uploads (
    id uuid PRIMARY KEY,
    bucket text NOT NULL,
    object_key text NOT NULL,
    content_type text NOT NULL,
    state text NOT NULL CHECK (state IN ('OPEN','FROZEN','ADMITTED','ABORTED')),
    last_activity timestamptz NOT NULL DEFAULT clock_timestamp(),
    manifest_digest text,
    etag text
);
CREATE TABLE IF NOT EXISTS cryophase1.multipart_parts (
    id uuid PRIMARY KEY,
    upload_id uuid NOT NULL REFERENCES cryophase1.multipart_uploads(id),
    number int NOT NULL CHECK (number BETWEEN 1 AND 10000),
    bytes bigint NOT NULL CHECK (bytes >= 0),
    digest text NOT NULL,
    etag text NOT NULL,
    state text NOT NULL CHECK (state IN ('WRITING','CURRENT','SUPERSEDED','FROZEN'))
);
CREATE UNIQUE INDEX IF NOT EXISTS multipart_current_part
    ON cryophase1.multipart_parts(upload_id,number) WHERE state='CURRENT';

-- These rows cache evidence obtained from completed synchronous commits. A
-- confirmed marker can be reconstructed if only its local cache write is lost.
CREATE TABLE IF NOT EXISTS cryophase1.sync_confirmations (
    kind text NOT NULL,
    subject text NOT NULL,
    version text NOT NULL,
    confirmed_at timestamptz,
    deadline timestamptz,
    PRIMARY KEY(kind,subject,version)
);
ALTER TABLE cryophase1.s3_restores ADD COLUMN IF NOT EXISTS completion_revision uuid;

CREATE TABLE IF NOT EXISTS cryophase1.archive_bindings (
    operation_id uuid PRIMARY KEY REFERENCES cryophase1.jobs(id),
    principal text NOT NULL,
    source_instance text NOT NULL,
    source_key text NOT NULL,
    source_version text NOT NULL,
    bucket text NOT NULL,
    object_key text NOT NULL
);
CREATE INDEX IF NOT EXISTS archive_bindings_key ON cryophase1.archive_bindings(bucket,object_key);
CREATE TABLE IF NOT EXISTS cryophase1.archive_receipts (
    operation_id uuid PRIMARY KEY REFERENCES cryophase1.archive_bindings(operation_id),
    archive_version uuid NOT NULL REFERENCES cryophase1.objects(id),
    publication uuid NOT NULL UNIQUE REFERENCES cryophase1.objects(publication),
    bytes bigint NOT NULL,
    digest text NOT NULL,
    target_copies smallint NOT NULL,
    actual_copies smallint NOT NULL,
    CHECK (actual_copies >= target_copies AND target_copies > 0)
);

CREATE TABLE IF NOT EXISTS cryophase1.directory_batches (
    id uuid PRIMARY KEY,
    principal text NOT NULL,
    idempotency_key text,
    fingerprint text NOT NULL,
    source_instance text NOT NULL,
    snapshot_version text NOT NULL,
    policy_version text NOT NULL,
    overhead_bytes bigint NOT NULL CHECK (overhead_bytes > 0),
    closed boolean NOT NULL DEFAULT false,
    snapshot_released boolean NOT NULL DEFAULT false,
    revision uuid NOT NULL,
    UNIQUE (principal, idempotency_key)
);

CREATE TABLE IF NOT EXISTS cryophase1.directory_batch_entries (
    batch_id uuid NOT NULL REFERENCES cryophase1.directory_batches(id),
    position integer NOT NULL,
    operation_id uuid NOT NULL UNIQUE,
    source_key text NOT NULL,
    archive_key text NOT NULL,
    archive_bucket text NOT NULL,
    source_ref text NOT NULL,
    bytes bigint NOT NULL CHECK (bytes >= 0),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    admitted boolean NOT NULL DEFAULT false,
    reason text,
    PRIMARY KEY (batch_id, position),
    UNIQUE (batch_id, source_key),
    UNIQUE (batch_id, archive_key)
);

CREATE TABLE IF NOT EXISTS cryophase1.storage_pools (
    id text PRIMARY KEY,
    media_type text NOT NULL,
    max_copy_bytes bigint NOT NULL CHECK (max_copy_bytes > 0),
    maintenance_bytes bigint NOT NULL DEFAULT 0 CHECK (maintenance_bytes >= 0),
    accepts_new_policies boolean NOT NULL DEFAULT true
);
INSERT INTO cryophase1.storage_pools(id,media_type,max_copy_bytes)
VALUES('phase1-default','ltfs',9223372036854775807) ON CONFLICT(id) DO NOTHING;

CREATE TABLE IF NOT EXISTS cryophase1.policy_versions (
    id text PRIMARY KEY,
    first_pool text NOT NULL REFERENCES cryophase1.storage_pools(id),
    second_pool text REFERENCES cryophase1.storage_pools(id),
    retired boolean NOT NULL DEFAULT false
);
INSERT INTO cryophase1.policy_versions(id,first_pool,second_pool)
VALUES('phase1-dual-v1','phase1-default','phase1-default') ON CONFLICT(id) DO NOTHING;

ALTER TABLE cryophase1.media ADD COLUMN IF NOT EXISTS pool_id text NOT NULL DEFAULT 'phase1-default'
    REFERENCES cryophase1.storage_pools(id);
ALTER TABLE cryophase1.jobs ADD COLUMN IF NOT EXISTS policy_version text NOT NULL DEFAULT 'phase1-dual-v1'
    REFERENCES cryophase1.policy_versions(id);
ALTER TABLE cryophase1.objects ADD COLUMN IF NOT EXISTS policy_version text NOT NULL DEFAULT 'phase1-dual-v1'
    REFERENCES cryophase1.policy_versions(id);
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='directory_batches_policy_fk'
        AND conrelid='cryophase1.directory_batches'::regclass) THEN
        ALTER TABLE cryophase1.directory_batches ADD CONSTRAINT directory_batches_policy_fk
            FOREIGN KEY(policy_version) REFERENCES cryophase1.policy_versions(id);
    END IF;
END $$;
ALTER TABLE cryophase1.directory_batches ADD COLUMN IF NOT EXISTS transferred_from uuid UNIQUE
    REFERENCES cryophase1.directory_batches(id);
ALTER TABLE cryophase1.directory_batch_entries ADD COLUMN IF NOT EXISTS transferred_to uuid
    REFERENCES cryophase1.directory_batches(id);

CREATE TABLE IF NOT EXISTS cryophase1.placement_tombstones (
    kind text NOT NULL CHECK (kind IN ('pool','policy')),
    id text NOT NULL,
    PRIMARY KEY(kind,id)
);
