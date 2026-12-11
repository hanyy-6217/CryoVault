package archive

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// ReceiptBinding is supplied by the trusted upstream adapter at admission.
// SourceVersion identifies the source bytes whose size and digest are admitted.
type ReceiptBinding struct {
	Principal      string
	SourceInstance string
	SourceKey      string
	SourceVersion  string
	Bucket         string
	ObjectKey      string
}

func (b ReceiptBinding) validate() error {
	for _, value := range []string{b.Principal, b.SourceInstance, b.SourceKey, b.SourceVersion, b.Bucket, b.ObjectKey} {
		if strings.TrimSpace(value) == "" || !utf8.ValidString(value) || strings.ContainsRune(value, 0) || len(value) > 4096 {
			return errors.New("receipt requires a valid principal, source instance, key and version, and archive bucket and key")
		}
	}
	if strings.Contains(b.Bucket, "/") || len(b.Bucket) > 63 || len(b.ObjectKey) > 1024 {
		return errors.New("invalid archive bucket or key")
	}
	return nil
}

type ArchiveReceipt struct {
	OperationID    string `json:"operation_id"`
	SourceInstance string `json:"source_instance"`
	SourceKey      string `json:"source_key"`
	SourceVersion  string `json:"source_version"`
	ArchiveBucket  string `json:"archive_bucket"`
	ArchiveKey     string `json:"archive_key"`
	ArchiveVersion string `json:"archive_version_id"`
	Bytes          int64  `json:"length"`
	SHA256         string `json:"sha256"`
	Protection     string `json:"protection_status"`
	TargetCopies   int    `json:"target_copies"`
	ActualCopies   int    `json:"actual_copies"`
}

type ReceiptStatus struct {
	OperationID        string          `json:"operation_id"`
	Status             string          `json:"status"`
	FirstCopyConfirmed bool            `json:"first_copy_confirmed"`
	Protected          bool            `json:"protected"`
	Receipt            *ArchiveReceipt `json:"receipt,omitempty"`
}

func checkReceiptBinding(ctx context.Context, tx pgx.Tx, id string, expected ReceiptBinding) error {
	var actual ReceiptBinding
	err := tx.QueryRow(ctx, `SELECT principal,source_instance,source_key,source_version,bucket,object_key
		FROM cryophase1.archive_bindings WHERE operation_id=$1`, id).
		Scan(&actual.Principal, &actual.SourceInstance, &actual.SourceKey, &actual.SourceVersion, &actual.Bucket, &actual.ObjectKey)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if actual != expected {
		return errors.New("job UUID already has a different receipt binding")
	}
	return nil
}

func insertReceiptBinding(ctx context.Context, tx pgx.Tx, id string, b ReceiptBinding) error {
	if b == (ReceiptBinding{}) {
		return nil
	}
	var occupied bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM cryophase1.objects WHERE id=$1)", id).Scan(&occupied); err != nil {
		return err
	}
	if occupied {
		return errors.New("receipt operation UUID already identifies an existing archive object")
	}
	_, err := tx.Exec(ctx, `INSERT INTO cryophase1.archive_bindings
		(operation_id,principal,source_instance,source_key,source_version,bucket,object_key)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`, id, b.Principal, b.SourceInstance, b.SourceKey, b.SourceVersion, b.Bucket, b.ObjectKey)
	return err
}

// freezeReceipt runs inside the same transaction as the publication write.
// A failed or unknown commit cannot yield a receipt without publication proof.
func freezeReceipt(ctx context.Context, tx pgx.Tx, id string) error {
	var bound, matches bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM cryophase1.archive_bindings WHERE operation_id=$1),
		EXISTS(SELECT 1 FROM cryophase1.jobs j JOIN cryophase1.objects o ON o.id=j.id
		WHERE j.id=$1 AND (j.bytes,j.digest,j.policy_version)=(o.bytes,o.digest,o.policy_version)
		AND NOT EXISTS (SELECT 1 FROM cryophase1.jobs_copies c WHERE c.job_id=j.id
			AND NOT EXISTS (SELECT 1 FROM cryophase1.replicas r WHERE r.object_id=j.id
			  AND r.copy=c.copy AND r.volume_id=c.volume_id AND r.cataloged)))`, id).Scan(&bound, &matches)
	if err != nil || !bound {
		return err
	}
	if !matches {
		return errors.New("published object does not match the admitted source or replica placements")
	}
	_, err = tx.Exec(ctx, `INSERT INTO cryophase1.archive_receipts
		(operation_id,archive_version,publication,bytes,digest,target_copies,actual_copies)
		SELECT o.id,o.id,o.publication,o.bytes,o.digest,
			(SELECT count(*) FROM cryophase1.jobs_copies c WHERE c.job_id=o.id),
			(SELECT count(*) FROM cryophase1.replicas r WHERE r.object_id=o.id AND r.cataloged)
		FROM cryophase1.objects o WHERE o.id=$1
		ON CONFLICT(operation_id) DO NOTHING`, id)
	return err
}

// QueryReceipt accepts only an authenticated principal and authorized bucket
// from the transport. Missing and unauthorized IDs have the same result.
func (s *Service) QueryReceipt(ctx context.Context, id, bucket, principal string) (ReceiptStatus, error) {
	if !uuidPattern.MatchString(id) || bucket == "" || principal == "" {
		return ReceiptStatus{}, pgx.ErrNoRows
	}
	db, err := s.primary(ctx)
	if err != nil {
		return ReceiptStatus{}, err
	}
	defer db.Close(ctx)
	var r ArchiveReceipt
	r.OperationID = id
	err = db.QueryRow(ctx, `SELECT source_instance,source_key,source_version,bucket,object_key
		FROM cryophase1.archive_bindings WHERE operation_id=$1 AND bucket=$2 AND principal=$3`, id, bucket, principal).
		Scan(&r.SourceInstance, &r.SourceKey, &r.SourceVersion, &r.ArchiveBucket, &r.ArchiveKey)
	if err != nil {
		return ReceiptStatus{}, err
	}
	reply := ReceiptStatus{OperationID: id, Status: "IN_PROGRESS"}
	st, err := s.readState(ctx, db, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return reply, nil
	}
	if err != nil {
		return ReceiptStatus{}, err
	}
	reply.FirstCopyConfirmed, reply.Protected = st.First, st.Protected
	if !st.Published {
		return reply, nil
	}
	err = db.QueryRow(ctx, `SELECT archive_version::text,bytes,digest,target_copies,actual_copies
		FROM cryophase1.archive_receipts WHERE operation_id=$1 AND publication=$2`, id, st.Publication).
		Scan(&r.ArchiveVersion, &r.Bytes, &r.SHA256, &r.TargetCopies, &r.ActualCopies)
	if err != nil {
		// An authorized operation exists. A missing published receipt indicates
		// inconsistent metadata, not an authorization failure.
		if errors.Is(err, pgx.ErrNoRows) {
			return ReceiptStatus{}, errors.New("confirmed publication is missing its stored receipt")
		}
		return ReceiptStatus{}, err
	}
	r.Protection = "PROTECTED"
	reply.Status, reply.Receipt = "SUCCEEDED", &r
	return reply, nil
}
