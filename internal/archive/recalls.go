package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5"
)

var errReplicaRead = errors.New("replica read or verification failed")

type RecallProgress struct {
	ID        string `json:"id"`
	ObjectID  string `json:"object_id"`
	Output    string `json:"output"`
	Stage     string `json:"stage"`
	AttemptID string `json:"attempt_id,omitempty"`
	Copy      int    `json:"copy,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// RequestRecall freezes the object version and local output destination.
// Reissuing the same request ID is safe even after the output has been published.
func (s *Service) RequestRecall(ctx context.Context, id, objectID, output string) error {
	if !uuidPattern.MatchString(id) || !uuidPattern.MatchString(objectID) || !filepath.IsAbs(output) {
		return errors.New("recall UUID, object UUID and absolute output path are required")
	}
	output = filepath.Clean(output)
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	prior, err := queryRecall(ctx, db, id)
	if err == nil {
		if prior.ObjectID != objectID || prior.Output != output {
			return errors.New("recall UUID already has different parameters")
		}
		confirmed, err := confirmRecord(ctx, db, "recall-admission", id, id, nil, 0)
		if err != nil {
			return err
		}
		if !confirmed {
			return errSyncUnknown
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	st, err := s.readState(ctx, db, objectID)
	if err != nil {
		return err
	}
	if !st.Published {
		return errors.New("object is not synchronously published")
	}
	if _, err := os.Lstat(output); err == nil {
		return errors.New("recall output already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO cryophase1.recall_jobs(id,object_id,output_path) VALUES ($1,$2,$3)
			ON CONFLICT(id) DO UPDATE SET id=EXCLUDED.id
			WHERE recall_jobs.object_id=EXCLUDED.object_id AND recall_jobs.output_path=EXCLUDED.output_path`, id, objectID, output)
		if err == nil && tag.RowsAffected() != 1 {
			return errors.New("recall UUID already has different parameters")
		}
		return err
	})
	if err != nil {
		return err
	}
	return rememberConfirmation(ctx, db, "recall-admission", id, id, nil, 0)
}

func queryRecall(ctx context.Context, db *database, id string) (RecallProgress, error) {
	var r RecallProgress
	err := db.QueryRow(ctx, `SELECT id::text,object_id::text,output_path,stage,
		COALESCE(attempt_id::text,''), COALESCE(copy,0), COALESCE(reason,'')
		FROM cryophase1.recall_jobs WHERE id=$1`, id).
		Scan(&r.ID, &r.ObjectID, &r.Output, &r.Stage, &r.AttemptID, &r.Copy, &r.Reason)
	return r, err
}

func (s *Service) RecallJob(ctx context.Context, id string) (RecallProgress, error) {
	if !uuidPattern.MatchString(id) {
		return RecallProgress{}, errors.New("valid recall UUID required")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return RecallProgress{}, err
	}
	defer db.Close(ctx)
	job, err := queryRecall(ctx, db, id)
	if err != nil {
		return job, err
	}
	if job.Stage == "COMPLETE" || job.Stage == "FAILED" {
		kind := "recall-terminal"
		confirmed, err := confirmRecord(ctx, db, kind, job.ID, job.AttemptID+":"+job.Stage, nil, 0)
		if err != nil {
			return job, err
		}
		if !confirmed {
			job.Stage = "RUNNING"
			job.Reason = "awaiting synchronous confirmation"
		}
	}
	return job, nil
}

// WorkRecallNext selects the oldest runnable request on a mounted replica.
// The worker owns a per-volume lock until the read and result commit finish.
func (s *Service) WorkRecallNext(ctx context.Context, volumes []Volume) (bool, error) {
	byID := make(map[string]Volume, len(volumes))
	var ids []string
	for _, v := range volumes {
		if v.Verify() == nil {
			byID[v.ID()] = v
			ids = append(ids, v.ID())
		}
	}
	if len(ids) == 0 {
		return false, nil
	}
	db, err := s.primary(ctx)
	if err != nil {
		return false, err
	}
	defer db.Close(context.Background())
	var id, vid string
	var copy int
	err = db.QueryRow(ctx, `SELECT j.id::text,r.volume_id,r.copy
		FROM cryophase1.recall_jobs j JOIN cryophase1.replicas r ON r.object_id=j.object_id
		WHERE j.stage IN ('QUEUED','RUNNING') AND r.cataloged AND r.volume_id=ANY($1)
		AND NOT EXISTS (SELECT 1 FROM cryophase1.recall_failures f WHERE f.recall_id=j.id AND f.volume_id=r.volume_id)
		ORDER BY j.created_at,j.id,r.copy LIMIT 1`, ids).Scan(&id, &vid, &copy)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	for _, key := range []string{"recall:" + id, "volume:" + vid} {
		var locked bool
		if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1,0))", key).Scan(&locked); err != nil {
			return false, err
		}
		if !locked {
			return true, ErrBusy
		}
	}
	job, err := queryRecall(ctx, db, id)
	if err != nil {
		return false, err
	}
	if job.Stage != "QUEUED" && job.Stage != "RUNNING" {
		return false, nil
	}
	var rejected bool
	if err := db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM cryophase1.recall_failures WHERE recall_id=$1 AND volume_id=$2)", id, vid).Scan(&rejected); err != nil {
		return false, err
	}
	if rejected {
		return false, nil
	}
	st, err := s.readState(ctx, db, job.ObjectID)
	if err != nil {
		return true, err
	}
	if !st.Published {
		return true, errors.New("object is not synchronously published")
	}
	v := byID[vid]
	r := Replica{ObjectID: job.ObjectID, Copy: copy}
	_, size, sha, _, err := lookup(ctx, db, v, r)
	if err != nil {
		return true, err
	}
	if job.Stage == "RUNNING" {
		found, checkErr := checkRecallOutput(ctx, job.Output, size, sha)
		if errors.Is(checkErr, os.ErrExist) {
			return true, failRecallOutput(ctx, db, id, job.AttemptID)
		}
		if checkErr != nil {
			return true, checkErr
		}
		if found {
			if err := syncOutputDirectory(job.Output); err != nil {
				return true, err
			}
			return true, completeRecall(ctx, db, id, job.AttemptID)
		}
	}
	attempt := randomID()
	err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE cryophase1.recall_jobs SET stage='RUNNING',attempt_id=$2,copy=$3,reason=NULL WHERE id=$1", id, attempt, copy)
		return err
	})
	if err != nil {
		return true, err
	}
	err = recall(ctx, db, v, r, job.Output)
	if err == nil {
		return true, completeRecall(ctx, db, id, attempt)
	}
	if ctx.Err() != nil {
		return true, ctx.Err()
	}
	if !errors.Is(err, errReplicaRead) {
		// Leave a possible output for restart reconciliation when publication's
		// result is ambiguous. Explicit output clashes are terminal.
		if !errors.Is(err, os.ErrExist) {
			return true, err
		}
		return true, failRecallOutput(ctx, db, id, attempt)
	}
	reason := err.Error()
	return true, syncTransaction(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO cryophase1.recall_failures(recall_id,volume_id,reason) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING", id, vid, reason); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE cryophase1.recall_jobs j SET reason=$3,
		stage=CASE WHEN EXISTS (
			SELECT 1 FROM cryophase1.replicas r WHERE r.object_id=j.object_id AND r.cataloged
			AND NOT EXISTS (SELECT 1 FROM cryophase1.recall_failures f WHERE f.recall_id=j.id AND f.volume_id=r.volume_id)
		) THEN 'QUEUED' ELSE 'FAILED' END WHERE j.id=$1 AND j.attempt_id=$2`, id, attempt, reason)
		return err
	})
}

func completeRecall(ctx context.Context, db *database, id, attempt string) error {
	err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE cryophase1.recall_jobs SET stage='COMPLETE',reason=NULL WHERE id=$1 AND attempt_id=$2 AND stage='RUNNING'", id, attempt)
		if err == nil && tag.RowsAffected() != 1 {
			return errors.New("recall attempt changed before completion")
		}
		return err
	})
	if err != nil {
		return err
	}
	return rememberConfirmation(ctx, db, "recall-terminal", id, attempt+":COMPLETE", nil, 0)
}

func failRecallOutput(ctx context.Context, db *database, id, attempt string) error {
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE cryophase1.recall_jobs SET stage='FAILED',reason='recall output already exists' WHERE id=$1 AND attempt_id=$2", id, attempt)
		return err
	})
}

func checkRecallOutput(ctx context.Context, path string, size int64, digest string) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return false, fmt.Errorf("%w: conflicting recall output", os.ErrExist)
	}
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, contextReader{ctx, f})
	if err != nil {
		return false, err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != digest {
		return false, fmt.Errorf("%w: conflicting recall output", os.ErrExist)
	}
	return true, nil
}
