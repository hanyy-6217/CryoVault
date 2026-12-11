package archive

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

// Maintain reconciles the database ledger with immutable files on the shared
// spool. Unknown writes retain their reservation.
func (g *Gateway) Maintain(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if err := g.maintain(ctx); err != nil && ctx.Err() == nil {
			log.Printf("S3 staging: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (g *Gateway) maintain(ctx context.Context) error {
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	type upload struct {
		id, key, request string
		multipart        bool
	}
	rows, err := db.Query(ctx, `SELECT u.id::text,u.object_key,u.request_key,u.multipart
		FROM cryophase1.s3_uploads u JOIN cryophase1.objects o ON o.id=u.id
		WHERE u.bucket=$1 AND u.stage='ADMITTED' AND o.publication IS NOT NULL`, g.config.Bucket)
	if err != nil {
		return err
	}
	uploads, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (upload, error) {
		var item upload
		err := row.Scan(&item.id, &item.key, &item.request, &item.multipart)
		return item, err
	})
	if err != nil {
		return err
	}
	for _, u := range uploads {
		st, err := g.service.readState(ctx, db, u.id)
		if err != nil {
			return err
		}
		if !st.Published {
			continue
		}
		lock := "upload:" + g.config.Bucket + "/" + u.key + "/" + u.request
		if u.multipart {
			lock = "multipart:" + u.id
		}
		err = withStagingLock(ctx, db, lock, func() error {
			if u.multipart {
				if err := g.cleanupParts(ctx, db, u.id, true); err != nil {
					return err
				}
			} else if err := removeStaged(g.uploadPath(u.id)); err != nil {
				return err
			}
			return syncTransaction(ctx, db, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "UPDATE cryophase1.s3_uploads SET stage='RELEASED' WHERE id=$1 AND stage='ADMITTED'", u.id)
				return err
			})
		})
		if err != nil {
			return err
		}
	}
	if err := g.maintainMultipart(ctx, db); err != nil {
		return err
	}
	rows, err = db.Query(ctx, `SELECT object_id::text FROM cryophase1.s3_restores
		WHERE bucket=$1 AND NOT released AND (expires IS NULL OR expires<=clock_timestamp())`, g.config.Bucket)
	if err != nil {
		return err
	}
	objects, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range objects {
		err = withStagingLock(ctx, db, "s3-restore:"+id, func() error { return g.reconcileRestore(ctx, db, id) })
		if err != nil {
			return err
		}
	}
	return nil
}

func withStagingLock(ctx context.Context, db *database, key string, work func() error) error {
	var ok bool
	if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1,0))", key).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return nil
	}
	err := work()
	_, unlockErr := db.Exec(ctx, "SELECT pg_advisory_unlock(hashtextextended($1,0))", key)
	return errors.Join(err, unlockErr)
}

func (g *Gateway) reconcileRestore(ctx context.Context, db *database, id string) error {
	v, confirmedExpiry, err := g.confirmedRestore(ctx, db, id)
	if err != nil || v.released {
		return err
	}
	var expired bool
	if v.expires != nil {
		confirmed, err := isConfirmed(ctx, db, "restore", v.id, v.revision)
		if err != nil || !confirmed || confirmedExpiry == nil {
			return err
		}
		if err = db.QueryRow(ctx, "SELECT $1::timestamptz<=clock_timestamp()", confirmedExpiry).Scan(&expired); err != nil || !expired {
			return err
		}
	} else {
		job, err := queryRecall(ctx, db, v.id)
		if errors.Is(err, pgx.ErrNoRows) {
			// The gateway may have stopped after reserving capacity but before queueing.
			return g.service.RequestRecall(ctx, v.id, id, g.recallPath(v.id))
		}
		if err != nil {
			return err
		}
		if job.Stage == "COMPLETE" {
			revision := randomID()
			err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `UPDATE cryophase1.s3_restores
					SET expires=clock_timestamp()+days*interval '1 day',
					revision=$2,completion_revision=$2 WHERE object_id=$1 AND expires IS NULL AND NOT released`, id, revision)
				return err
			})
			if err != nil {
				return err
			}
			return rememberConfirmation(ctx, db, "restore", v.id, revision, nil, v.days)
		}
		if job.Stage != "FAILED" {
			return nil
		}
		confirmed, err := confirmRecord(ctx, db, "recall-terminal", job.ID, job.AttemptID+":FAILED", nil, 0)
		if err != nil || !confirmed {
			return err
		}
	}
	if err := removeStaged(g.recallPath(v.id)); err != nil {
		return err
	}
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE cryophase1.s3_restores SET released=true WHERE object_id=$1 AND recall_id=$2", id, v.id)
		return err
	})
}

func removeStaged(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncOutputDirectory(path)
}
