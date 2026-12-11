package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

type DirectoryManifest struct {
	Principal      string
	IdempotencyKey string
	SourceInstance string
	Snapshot       string
	Policy         string
	Overhead       int64
	Entries        []DirectoryEntry
}

type DirectoryEntry struct {
	SourceKey  string `json:"source_key"`
	Bucket     string `json:"archive_bucket"`
	ArchiveKey string `json:"archive_key"`
	SourceRef  string `json:"-"`
	Bytes      int64  `json:"length"`
	SHA256     string `json:"sha256"`
}

type DirectoryEntryStatus struct {
	DirectoryEntry
	OperationID   string `json:"operation_id,omitempty"`
	State         string `json:"state"`
	Reason        string `json:"reason,omitempty"`
	TransferredTo string `json:"transferred_to,omitempty"`

	position int
	id       string
}

type DirectoryBatch struct {
	ID                string                 `json:"batch_id"`
	SourceInstance    string                 `json:"source_instance"`
	Snapshot          string                 `json:"snapshot_version"`
	Policy            string                 `json:"policy_version"`
	Closed            bool                   `json:"closed"`
	ReferenceReleased bool                   `json:"snapshot_reference_released"`
	TransferredFrom   string                 `json:"transferred_from,omitempty"`
	Entries           []DirectoryEntryStatus `json:"entries"`

	revision string
	overhead int64
}

func (s *Service) FreezeDirectory(ctx context.Context, id string, manifest DirectoryManifest) (string, error) {
	if !uuidPattern.MatchString(id) || !placementName.MatchString(manifest.Policy) || manifest.Overhead <= 0 ||
		len(manifest.IdempotencyKey) > 256 || strings.ContainsRune(manifest.IdempotencyKey, 0) || len(manifest.Entries) == 0 {
		return "", errors.New("directory batch requires a UUID, supported policy, overhead and nonempty snapshot manifest")
	}
	manifest.Entries = slices.Clone(manifest.Entries)
	slices.SortFunc(manifest.Entries, func(a, b DirectoryEntry) int { return strings.Compare(a.SourceKey, b.SourceKey) })
	digest := sha256.New()
	encoder := json.NewEncoder(digest)
	if err := encoder.Encode(manifest); err != nil {
		return "", err
	}
	for _, entry := range manifest.Entries {
		binding := entry.binding(manifest.Principal, manifest.SourceInstance, manifest.Snapshot)
		if err := binding.validate(); err != nil {
			return "", err
		}
		sum, err := hex.DecodeString(entry.SHA256)
		if err != nil || len(sum) != 32 || hex.EncodeToString(sum) != entry.SHA256 ||
			entry.SourceRef == "" || entry.Bytes < 0 || entry.Bytes >= math.MaxInt64-manifest.Overhead {
			return "", errors.New("directory entry requires a stable source, length and SHA-256")
		}
		if err := encoder.Encode(entry.SourceRef); err != nil {
			return "", err
		}
	}
	fingerprint := hex.EncodeToString(digest.Sum(nil))
	db, err := s.primary(ctx)
	if err != nil {
		return "", err
	}
	defer db.Close(ctx)
	batchID, revision := id, randomID()
	err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		policy, err := loadPolicy(ctx, tx, manifest.Policy, true)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO cryophase1.directory_batches
			(id,principal,idempotency_key,fingerprint,source_instance,snapshot_version,policy_version,overhead_bytes,revision)
			VALUES($1,$2,NULLIF($3,''),$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING`,
			id, manifest.Principal, manifest.IdempotencyKey, fingerprint, manifest.SourceInstance, manifest.Snapshot, manifest.Policy, manifest.Overhead, revision)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var stored string
			err = tx.QueryRow(ctx, `SELECT id::text,fingerprint,revision::text FROM cryophase1.directory_batches
				WHERE principal=$1 AND (id=$2 OR idempotency_key=NULLIF($3,''))
				ORDER BY (id=$2) DESC LIMIT 1 FOR UPDATE`, manifest.Principal, id, manifest.IdempotencyKey).
				Scan(&batchID, &stored, &revision)
			if errors.Is(err, pgx.ErrNoRows) || (err == nil && stored != fingerprint) {
				return errors.New("batch ID or idempotency key already has a different frozen request")
			}
			return err
		}
		if policy.Retired {
			return fmt.Errorf("policy version %s is retired for new bindings", policy.ID)
		}
		for i, entry := range manifest.Entries {
			if _, err = tx.Exec(ctx, `INSERT INTO cryophase1.directory_batch_entries
				(batch_id,position,operation_id,source_key,archive_key,archive_bucket,source_ref,bytes,digest)
				VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, id, i, randomID(), entry.SourceKey,
				entry.ArchiveKey, entry.Bucket, entry.SourceRef, entry.Bytes, entry.SHA256); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	// The retry branch may have committed no new WAL. Prove that the
	// revision read from the primary has reached a synchronous standby.
	return batchID, requireDirectoryConfirmation(ctx, db, batchID, revision)
}

func (e DirectoryEntry) binding(principal, instance, version string) ReceiptBinding {
	return ReceiptBinding{Principal: principal, SourceInstance: instance, SourceVersion: version,
		SourceKey: e.SourceKey, Bucket: e.Bucket, ObjectKey: e.ArchiveKey}
}

func requireDirectoryConfirmation(ctx context.Context, db *database, id, revision string) error {
	ok, err := confirmRecord(ctx, db, "directory-batch", id, revision, nil, 0)
	if err == nil && !ok {
		return errSyncUnknown
	}
	return err
}

// DirectoryStatus reads one consistent revision and withholds it while the
// synchronous outcome is unknown. Pending entries have no operation to query.
func (s *Service) DirectoryStatus(ctx context.Context, id, principal string) (DirectoryBatch, error) {
	if !uuidPattern.MatchString(id) || principal == "" {
		return DirectoryBatch{}, errors.New("batch UUID and principal are required")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return DirectoryBatch{}, err
	}
	defer db.Close(ctx)
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return DirectoryBatch{}, err
	}
	defer tx.Rollback(ctx)
	batch := DirectoryBatch{ID: id, Entries: []DirectoryEntryStatus{}}
	err = tx.QueryRow(ctx, `SELECT source_instance,snapshot_version,policy_version,overhead_bytes,closed,snapshot_released,revision::text,COALESCE(transferred_from::text,'')
		FROM cryophase1.directory_batches WHERE id=$1 AND principal=$2`, id, principal).
		Scan(&batch.SourceInstance, &batch.Snapshot, &batch.Policy, &batch.overhead, &batch.Closed, &batch.ReferenceReleased, &batch.revision, &batch.TransferredFrom)
	if err != nil {
		return DirectoryBatch{}, err
	}
	rows, err := tx.Query(ctx, `SELECT position,operation_id::text,source_key,archive_key,archive_bucket,source_ref,bytes,digest,admitted,COALESCE(reason,''),COALESCE(transferred_to::text,'')
		FROM cryophase1.directory_batch_entries WHERE batch_id=$1 ORDER BY position`, id)
	if err != nil {
		return DirectoryBatch{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var entry DirectoryEntryStatus
		var admitted bool
		if err := rows.Scan(&entry.position, &entry.id, &entry.SourceKey, &entry.ArchiveKey, &entry.Bucket,
			&entry.SourceRef, &entry.Bytes, &entry.SHA256, &admitted, &entry.Reason, &entry.TransferredTo); err != nil {
			return DirectoryBatch{}, err
		}
		switch {
		case admitted:
			entry.State, entry.OperationID = "ADMITTED", entry.id
		case entry.TransferredTo != "":
			entry.State, entry.Reason = "TRANSFERRED", ""
		case batch.Closed:
			entry.State, entry.Reason = "ABANDONED", ""
		default:
			entry.State = "PENDING"
		}
		batch.Entries = append(batch.Entries, entry)
	}
	if err := rows.Err(); err != nil {
		return DirectoryBatch{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return DirectoryBatch{}, err
	}
	if err := requireDirectoryConfirmation(ctx, db, id, batch.revision); err != nil {
		return DirectoryBatch{}, err
	}
	return batch, nil
}

// ResumeDirectory admits only pending entries. Each entry and both of its
// capacity reservations commit together. The batch lock orders competing
// resumes against each other and against closing the batch.
func (s *Service) ResumeDirectory(ctx context.Context, id, principal string, placement [2]Placement, open OpenSource) (DirectoryBatch, error) {
	batch, err := s.DirectoryStatus(ctx, id, principal)
	if err != nil || batch.Closed {
		return batch, err
	}
	db, err := s.primary(ctx)
	if err != nil {
		return DirectoryBatch{}, err
	}
	defer db.Close(ctx)
	for _, entry := range batch.Entries {
		if entry.State != "PENDING" {
			continue
		}
		req := JobRequest{ID: entry.id, Policy: batch.Policy, SourceRef: entry.SourceRef, Bytes: entry.Bytes, SHA256: entry.SHA256, Copies: placement,
			Receipt: entry.binding(principal, batch.SourceInstance, batch.Snapshot)}
		for i := range req.Copies {
			req.Copies[i].BudgetBytes = entry.Bytes + batch.overhead
		}
		if err := req.validate(); err != nil {
			return DirectoryBatch{}, err
		}
		reader, openErr := open(ctx, req.SourceRef)
		if openErr == nil {
			reader.Close()
		} else if ctx.Err() != nil {
			return DirectoryBatch{}, ctx.Err()
		}
		if err := admitDirectoryEntry(ctx, db, batch, entry, req, openErr != nil); err != nil {
			return DirectoryBatch{}, err
		}
	}
	return s.DirectoryStatus(ctx, id, principal)
}

func admitDirectoryEntry(ctx context.Context, db *database, batch DirectoryBatch, entry DirectoryEntryStatus, req JobRequest, unavailable bool) error {
	revision := randomID()
	changed := false
	err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
		var closed, admitted bool
		if err := tx.QueryRow(ctx, "SELECT closed FROM cryophase1.directory_batches WHERE id=$1 FOR UPDATE", batch.ID).Scan(&closed); err != nil || closed {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT admitted FROM cryophase1.directory_batch_entries
			WHERE batch_id=$1 AND position=$2 AND transferred_to IS NULL`, batch.ID, entry.position).Scan(&admitted); err != nil || admitted {
			return err
		}
		reason := ""
		if unavailable {
			reason = "snapshot source is currently unavailable"
		} else {
			// Roll back this entire entry on insufficient capacity, including
			// a possible successful reservation on the first volume.
			savepoint, err := tx.Begin(ctx)
			if err != nil {
				return err
			}
			err = admitJob(ctx, savepoint, req, true)
			if errors.Is(err, ErrCapacity) || errors.Is(err, ErrObjectTooLarge) {
				if undo := savepoint.Rollback(ctx); undo != nil {
					return undo
				}
				reason = err.Error()
			} else if err != nil {
				return err
			} else if err := savepoint.Commit(ctx); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `UPDATE cryophase1.directory_batch_entries SET admitted=$3,reason=NULLIF($4,'')
			WHERE batch_id=$1 AND position=$2`, batch.ID, entry.position, reason == "", reason)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE cryophase1.directory_batches SET revision=$2 WHERE id=$1", batch.ID, revision)
		changed = err == nil
		return err
	})
	if err != nil || !changed {
		return err
	}
	return rememberConfirmation(ctx, db, "directory-batch", batch.ID, revision, nil, 0)
}

// ChangeDirectoryReference closes pending work or releases this batch's
// reference after its last admitted archive has been published.
func (s *Service) ChangeDirectoryReference(ctx context.Context, id, principal string, release bool) (DirectoryBatch, error) {
	if !uuidPattern.MatchString(id) || principal == "" {
		return DirectoryBatch{}, errors.New("batch UUID and principal are required")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return DirectoryBatch{}, err
	}
	defer db.Close(ctx)
	revision := randomID()
	err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		var closed, released bool
		if err := tx.QueryRow(ctx, `SELECT closed,snapshot_released FROM cryophase1.directory_batches
			WHERE id=$1 AND principal=$2 FOR UPDATE`, id, principal).Scan(&closed, &released); err != nil {
			return err
		}
		if release {
			if released {
				return nil
			}
			var hasDependencies bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM cryophase1.directory_batch_entries e
				LEFT JOIN cryophase1.objects o ON o.id=e.operation_id
				WHERE e.batch_id=$1 AND ((e.admitted AND o.publication IS NULL) OR (NOT e.admitted AND e.transferred_to IS NULL AND NOT $2)))`,
				id, closed).Scan(&hasDependencies); err != nil {
				return err
			}
			if hasDependencies {
				return fmt.Errorf("batch %s still depends on the snapshot", id)
			}
		} else if closed || released {
			return nil
		}
		_, err := tx.Exec(ctx, `UPDATE cryophase1.directory_batches SET closed=true,
			snapshot_released=snapshot_released OR $2,revision=$3 WHERE id=$1`, id, release, revision)
		return err
	})
	if err != nil {
		return DirectoryBatch{}, err
	}
	return s.DirectoryStatus(ctx, id, principal)
}
