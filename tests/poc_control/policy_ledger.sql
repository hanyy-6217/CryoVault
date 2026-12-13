BEGIN;
CREATE TABLE desired (singleton bool PRIMARY KEY CHECK (singleton), generation bigint NOT NULL);
INSERT INTO desired VALUES (TRUE, 0);
CREATE TABLE policy (
    generation bigint PRIMARY KEY CHECK (generation > 0),
    body bytea NOT NULL
);
CREATE TABLE outbox (
    generation bigint PRIMARY KEY REFERENCES policy(generation),
    operation text UNIQUE NOT NULL
);
CREATE TABLE policy_audit (
    operation text PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 0),
    body_sha256 text NOT NULL CHECK (body_sha256 ~ '^[0-9a-f]{64}$'),
    actor text NOT NULL CHECK (actor <> ''),
    recorded_at_utc timestamp NOT NULL DEFAULT (clock_timestamp() AT TIME ZONE 'UTC')
);

CREATE FUNCTION submit_policy(request_generation bigint, request_operation text,
                              request_body bytea, request_actor text)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    current_generation bigint;
    request_digest text := encode(sha256(request_body), 'hex');
    receipt policy_audit%ROWTYPE;
BEGIN
    -- This singleton serializes revisions. The next statement takes a fresh
    -- READ COMMITTED snapshot after any earlier writer releases the lock.
    SELECT generation INTO STRICT current_generation FROM desired FOR UPDATE;
    SELECT * INTO receipt FROM policy_audit WHERE operation = request_operation;
    IF FOUND THEN
        IF (receipt.generation, receipt.body_sha256, receipt.actor)
                IS DISTINCT FROM (request_generation, request_digest, request_actor) THEN
            RAISE unique_violation USING MESSAGE = 'policy operation identity already used';
        END IF;
        RETURN to_jsonb(receipt);
    END IF;
    IF request_generation IS DISTINCT FROM current_generation + 1 THEN
        RETURN NULL;
    END IF;

    UPDATE desired SET generation = request_generation;
    INSERT INTO policy (generation, body) VALUES (request_generation, request_body);
    INSERT INTO outbox (generation, operation) VALUES (request_generation, request_operation);
    INSERT INTO policy_audit (operation, generation, body_sha256, actor)
    VALUES (request_operation, request_generation, request_digest, request_actor)
    RETURNING * INTO receipt;
    RETURN to_jsonb(receipt);
END
$$;
REVOKE ALL ON FUNCTION submit_policy(bigint, text, bytea, text) FROM PUBLIC;
COMMIT;
