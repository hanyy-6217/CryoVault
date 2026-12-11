package archive

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5"
)

func (g *Gateway) maintainMultipart(ctx context.Context, db *database) error {
	rows, err := db.Query(ctx, `SELECT m.id::text FROM cryophase1.multipart_uploads m WHERE m.bucket=$1 AND (
		(m.state IN ('OPEN','FROZEN') AND last_activity<clock_timestamp()-$2*interval '1 second'
		  AND NOT EXISTS (SELECT 1 FROM cryophase1.jobs j WHERE j.id=m.id))
		OR EXISTS (SELECT 1 FROM cryophase1.multipart_parts p WHERE p.upload_id=m.id
		  AND (p.state IN ('WRITING','SUPERSEDED') OR m.state='ABORTED')))`, g.config.Bucket, g.config.MultipartIdle.Seconds())
	if err != nil {
		return err
	}
	sessions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range sessions {
		err = withStagingLock(ctx, db, "multipart:"+id, func() error {
			var state string
			if err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, `UPDATE cryophase1.multipart_uploads SET state='ABORTED'
					WHERE id=$1 AND state IN ('OPEN','FROZEN') AND last_activity<clock_timestamp()-$2*interval '1 second'
					AND NOT EXISTS (SELECT 1 FROM cryophase1.jobs WHERE id=$1)`, id, g.config.MultipartIdle.Seconds()); err != nil {
					return err
				}
				return tx.QueryRow(ctx, "UPDATE cryophase1.multipart_uploads SET state=state WHERE id=$1 RETURNING state", id).Scan(&state)
			}); err != nil {
				return err
			}
			if err := g.cleanupParts(ctx, db, id, state == "ABORTED"); err != nil {
				return err
			}
			if state != "ABORTED" {
				return nil
			}
			return syncTransaction(ctx, db, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "DELETE FROM cryophase1.s3_uploads WHERE id=$1 AND multipart AND stage='STAGING'", id)
				return err
			})
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// The caller holds the session lock. A nonterminal session may shed only
// parts that cannot be selected by a completion request.
func (g *Gateway) cleanupParts(ctx context.Context, db *database, id string, all bool) error {
	rows, err := db.Query(ctx, `SELECT id::text,state FROM cryophase1.multipart_parts WHERE upload_id=$1
		AND ($2 OR state IN ('WRITING','SUPERSEDED'))`, id, all)
	if err != nil {
		return err
	}
	type part struct{ id, state string }
	parts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (part, error) {
		var p part
		err := row.Scan(&p.id, &p.state)
		return p, err
	})
	if err != nil {
		return err
	}
	dir := g.multipartDir(id)
	for _, p := range parts {
		if err := discardPart(ctx, db, dir, p.id, p.state); err != nil {
			return err
		}
	}
	if !all {
		return nil
	}
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	for _, name := range []string{"manifest.json", "manifest.json.incoming"} {
		if err := removeStaged(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncOutputDirectory(dir)
}
