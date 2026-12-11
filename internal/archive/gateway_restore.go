package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

type s3Restore struct {
	id                 string
	days               int
	expires            *time.Time
	completionRevision string
	revision           string
	released           bool
}

func readRestore(ctx context.Context, db *database, object string) (s3Restore, error) {
	var v s3Restore
	err := db.QueryRow(ctx, `SELECT recall_id::text,days,expires,COALESCE(revision::text,''),released,COALESCE(completion_revision::text,'')
		FROM cryophase1.s3_restores WHERE object_id=$1`, object).
		Scan(&v.id, &v.days, &v.expires, &v.revision, &v.released, &v.completionRevision)
	return v, err
}

func (g *Gateway) restore(w http.ResponseWriter, r *http.Request, key, digest string) error {
	ctx := r.Context()
	body, err := io.ReadAll(io.LimitReader(r.Body, 4097))
	if err != nil {
		return err
	}
	sum := sha256.Sum256(body)
	if len(body) > 4096 || hex.EncodeToString(sum[:]) != digest {
		return apiError(400, "BadDigest", "Invalid restore payload.")
	}
	var req struct {
		XMLName xml.Name `xml:"RestoreRequest"`
		Days    int
	}
	if err = xml.Unmarshal(body, &req); err != nil || req.Days < 1 || req.Days > g.config.MaxRestoreDays {
		return apiError(400, "InvalidArgument", "Invalid restore retention days.")
	}
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	o, err := g.current(ctx, db, key, r.URL.Query().Get("versionId"))
	if err != nil {
		return err
	}
	if err = lockGateway(ctx, db, "s3-restore:"+o.id); err != nil {
		return err
	}
	v, err := readRestore(ctx, db, o.id)
	switch {
	case errors.Is(err, pgx.ErrNoRows) || err == nil && v.released:
		id := randomID()
		err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
			if err := reserveStaging(ctx, tx, "recall", o.bytes, g.config.RecallQuota); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO cryophase1.s3_restores(object_id,recall_id,bucket,bytes,days)
				VALUES ($1,$2,$3,$4,$5) ON CONFLICT(object_id) DO UPDATE
				SET recall_id=EXCLUDED.recall_id,days=EXCLUDED.days,expires=NULL,revision=NULL,completion_revision=NULL,released=false
				WHERE s3_restores.released`, o.id, id, g.config.Bucket, o.bytes, req.Days)
			return err
		})
		if err != nil {
			return err
		}
		v = s3Restore{id: id, days: req.Days}
	case err != nil:
		return err
	case v.expires != nil:
		// Preserve the already confirmed deadline while a renewal is pending.
		_, existing, err := g.confirmedRestore(ctx, db, o.id)
		if err != nil {
			return err
		}
		var revision string
		var expires time.Time
		err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `UPDATE cryophase1.s3_restores SET revision=$3,
				expires=greatest(expires,$4::timestamptz,clock_timestamp()+$2*interval '1 day')
				WHERE object_id=$1 RETURNING revision::text,expires`, o.id, req.Days, randomID(), existing).Scan(&revision, &expires)
		})
		if err != nil {
			return err
		}
		if err = rememberConfirmation(ctx, db, "restore", v.id, revision, &expires, 0); err != nil {
			return err
		}
	case req.Days > v.days:
		err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "UPDATE cryophase1.s3_restores SET days=$2 WHERE object_id=$1", o.id, req.Days)
			return err
		})
		if err != nil {
			return err
		}
	}
	if err = g.service.RequestRecall(ctx, v.id, o.id, g.recallPath(v.id)); err != nil {
		return err
	}
	w.Header().Set("x-amz-version-id", o.id)
	w.WriteHeader(http.StatusAccepted)
	return nil
}

// confirmedRestore returns the greatest previously confirmed deadline for
// this exact recall, even if a later renewal has an unknown outcome.
func (g *Gateway) confirmedRestore(ctx context.Context, db *database, id string) (s3Restore, *time.Time, error) {
	v, err := readRestore(ctx, db, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, nil, nil
	}
	if err != nil || v.released || v.expires == nil {
		return v, nil, err
	}
	days := 0
	if v.revision == v.completionRevision {
		days = v.days
	}
	if _, err = confirmRecord(ctx, db, "restore", v.id, v.revision, v.expires, days); err != nil {
		return v, nil, err
	}
	var expires *time.Time
	err = db.QueryRow(ctx, `SELECT max(deadline) FROM cryophase1.sync_confirmations
		WHERE kind='restore' AND subject=$1 AND confirmed_at IS NOT NULL`, v.id).Scan(&expires)
	return v, expires, err
}

func (g *Gateway) download(w http.ResponseWriter, r *http.Request, key string) error {
	ctx := r.Context()
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	o, err := g.current(ctx, db, key, r.URL.Query().Get("versionId"))
	if err != nil {
		return err
	}
	// A shared lock pins the file across the download. Cleanup uses the
	// exclusive form of the same lock and cannot race the open file.
	if _, err = db.Exec(ctx, "SELECT pg_advisory_lock_shared(hashtextextended($1,0))", "s3-restore:"+o.id); err != nil {
		return err
	}
	v, expires, err := g.confirmedRestore(ctx, db, o.id)
	if err != nil {
		return err
	}
	if expires != nil {
		var valid bool
		if err = db.QueryRow(ctx, "SELECT $1::timestamptz>clock_timestamp()", expires).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			expires = nil
		}
	}
	w.Header().Set("x-amz-version-id", o.id)
	w.Header().Set("x-amz-storage-class", "GLACIER")
	w.Header().Set("Content-Type", o.contentType)
	w.Header().Set("ETag", etag(o.etag))
	if expires != nil {
		w.Header().Set("x-amz-restore", fmt.Sprintf(`ongoing-request="false", expiry-date="%s"`, expires.UTC().Format(http.TimeFormat)))
	} else if v.id != "" && !v.released {
		w.Header().Set("x-amz-restore", `ongoing-request="true"`)
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", fmt.Sprint(o.bytes))
		w.WriteHeader(http.StatusOK)
		return nil
	}
	if expires == nil {
		return apiError(403, "InvalidObjectState", "Object must be restored before download.")
	}
	f, err := os.Open(g.recallPath(v.id))
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != o.bytes {
		return errors.New("restored output is missing or has inconsistent length")
	}
	http.ServeContent(w, r, key, time.Time{}, f)
	return nil
}
