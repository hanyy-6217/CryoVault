package archive

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// TransferDirectory freezes a successor with only the never-admitted entries.
// The old batch lock serializes it against admission and closing. Both
// manifests and both snapshot references are committed together.
func (s *Service) TransferDirectory(ctx context.Context, id, successor, principal, targetPolicy string) (DirectoryBatch, error) {
	if !uuidPattern.MatchString(id) || !uuidPattern.MatchString(successor) || id == successor ||
		principal == "" || !placementName.MatchString(targetPolicy) {
		return DirectoryBatch{}, errors.New("source and new batch UUIDs, principal and target policy are required")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return DirectoryBatch{}, err
	}
	defer db.Close(ctx)
	oldRevision, newRevision := randomID(), randomID()
	err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		var closed bool
		var oldPolicy string
		if err := tx.QueryRow(ctx, "SELECT closed,policy_version FROM cryophase1.directory_batches WHERE id=$1 AND principal=$2 FOR UPDATE",
			id, principal).Scan(&closed, &oldPolicy); err != nil {
			return err
		}
		var existing, version string
		err := tx.QueryRow(ctx, "SELECT id::text,policy_version FROM cryophase1.directory_batches WHERE transferred_from=$1",
			id).Scan(&existing, &version)
		if err == nil {
			if existing != successor || version != targetPolicy {
				return errors.New("source batch has already been transferred to a different batch or policy")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if closed || oldPolicy == targetPolicy {
			return errors.New("transfer requires an open source batch and a different policy version")
		}
		if _, err := activePolicy(ctx, tx, targetPolicy); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO cryophase1.directory_batches
			(id,principal,fingerprint,source_instance,snapshot_version,policy_version,overhead_bytes,revision,transferred_from)
			SELECT $2,principal,'transfer:'||id::text,source_instance,snapshot_version,$3,overhead_bytes,$4,id
			FROM cryophase1.directory_batches WHERE id=$1 ON CONFLICT (id) DO NOTHING`, id, successor, targetPolicy, newRevision)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("destination batch ID already belongs to another request")
		}
		tag, err = tx.Exec(ctx, `INSERT INTO cryophase1.directory_batch_entries
			(batch_id,position,operation_id,source_key,archive_key,archive_bucket,source_ref,bytes,digest)
			SELECT $2,position,gen_random_uuid(),source_key,archive_key,archive_bucket,source_ref,bytes,digest
			FROM cryophase1.directory_batch_entries WHERE batch_id=$1 AND NOT admitted AND transferred_to IS NULL`, id, successor)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errors.New("source batch has no unadmitted entries to transfer")
		}
		if _, err := tx.Exec(ctx, `UPDATE cryophase1.directory_batch_entries SET transferred_to=$2,reason=NULL
			WHERE batch_id=$1 AND NOT admitted AND transferred_to IS NULL`, id, successor); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE cryophase1.directory_batches SET closed=true,revision=$2 WHERE id=$1", id, oldRevision)
		return err
	})
	if err != nil {
		return DirectoryBatch{}, err
	}
	return s.DirectoryStatus(ctx, successor, principal)
}
