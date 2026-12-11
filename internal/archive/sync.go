package archive

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	errNoSync      = errors.New("no configured streaming synchronous standby")
	errSyncUnknown = errors.New("synchronous commit outcome requires verification")
)

func syncTransaction(ctx context.Context, db *database, work func(pgx.Tx) error) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var config string
	var synced bool
	err = tx.QueryRow(ctx, `SELECT current_setting('synchronous_standby_names'), EXISTS (
		SELECT 1 FROM pg_stat_replication WHERE state='streaming' AND sync_state IN ('sync','quorum'))`).Scan(&config, &synced)
	if err != nil {
		return err
	}
	if config == "" || !synced {
		return errNoSync
	}
	if _, err = tx.Exec(ctx, "SET LOCAL synchronous_commit='on'"); err != nil {
		return err
	}
	if err = work(tx); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "SET LOCAL statement_timeout='3s'"); err != nil {
		return err
	}
	db.commitNotice = false
	commitCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if err = tx.Commit(commitCtx); err != nil {
		return fmt.Errorf("%w: %w", errSyncUnknown, err)
	}
	if db.commitNotice {
		return errSyncUnknown
	}
	var after string
	if err = db.QueryRow(ctx, "SHOW synchronous_standby_names").Scan(&after); err != nil {
		return fmt.Errorf("%w: %w", errSyncUnknown, err)
	}
	if config != after {
		return errSyncUnknown
	}
	return nil
}

func isConfirmed(ctx context.Context, db *database, kind, subject, version string) (bool, error) {
	var ok bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM cryophase1.sync_confirmations
		WHERE kind=$1 AND subject=$2 AND version=$3 AND confirmed_at IS NOT NULL)`,
		kind, subject, version).Scan(&ok)
	return ok, err
}

// Cover the record observed on this primary with a local flush position
// sampled after the read. A current synchronous sender must report durable
// flush through that position. This verifies uncertain records without
// holding a synchronous COMMIT open on the read path.
func confirmRecord(ctx context.Context, db *database, kind, subject, version string, deadline *time.Time, days int) (bool, error) {
	ok, err := isConfirmed(ctx, db, kind, subject, version)
	if err != nil || ok {
		return ok, err
	}
	var target string
	if err = db.QueryRow(ctx, "SELECT pg_current_wal_flush_lsn()::text").Scan(&target); err != nil {
		return false, err
	}
	for attempt := 0; attempt < 3; attempt++ {
		err = db.QueryRow(ctx, `SELECT NOT pg_is_in_recovery() AND current_setting('synchronous_standby_names')<>''
			AND EXISTS (SELECT 1 FROM pg_stat_replication WHERE state='streaming'
				AND sync_state IN ('sync','quorum') AND flush_lsn >= $1::pg_lsn)`, target).Scan(&ok)
		if err != nil {
			return false, err
		}
		if ok {
			if err = rememberConfirmation(ctx, db, kind, subject, version, deadline, days); err != nil {
				return false, err
			}
			return true, nil
		}
		if attempt < 2 {
			timer := time.NewTimer(25 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return false, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return false, nil
}

// This is a cache of an already observed synchronous acknowledgement. A
// locally durable cache write may be lost on failover; readers then re-prove
// the original record before using it.
func rememberConfirmation(ctx context.Context, db *database, kind, subject, version string, deadline *time.Time, days int) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SET LOCAL synchronous_commit='local'"); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO cryophase1.sync_confirmations(kind,subject,version,confirmed_at,deadline)
		SELECT $1,$2,$3,seen,CASE WHEN $5::int>0 THEN seen+$5*interval '1 day' ELSE $4::timestamptz END
		FROM (SELECT clock_timestamp() AS seen) t
		ON CONFLICT(kind,subject,version) DO UPDATE SET confirmed_at=EXCLUDED.confirmed_at,deadline=EXCLUDED.deadline
		WHERE sync_confirmations.confirmed_at IS NULL`, kind, subject, version, deadline, days)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
