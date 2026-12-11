package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type GatewayConfig struct {
	Principal                              string
	MultipartIdle                          time.Duration
	Bucket, Region, AccessKey, SecretKey   string
	StagingRoot                            string
	UploadQuota, RecallQuota, CopyOverhead int64
	MaxRestoreDays                         int
	Copies                                 [2]Placement
}

type Gateway struct {
	service *Service
	config  GatewayConfig
}

func NewGateway(s *Service, c GatewayConfig) (*Gateway, error) {
	if c.Principal == "" {
		c.Principal = c.AccessKey
	}
	if c.MultipartIdle <= 0 {
		c.MultipartIdle = 24 * time.Hour
	}
	if s == nil || c.Bucket == "" || c.Region == "" || c.AccessKey == "" || c.SecretKey == "" ||
		c.CopyOverhead <= 0 || c.UploadQuota <= 0 || c.RecallQuota <= 0 || c.MaxRestoreDays < 1 || c.MaxRestoreDays > 365 ||
		!filepath.IsAbs(c.StagingRoot) || c.Copies[0].VolumeID == "" || c.Copies[1].VolumeID == "" ||
		c.Copies[0].VolumeID == c.Copies[1].VolumeID || c.Copies[0].Barcode == c.Copies[1].Barcode {
		return nil, errors.New("invalid S3 gateway configuration")
	}
	for _, name := range []string{"uploads", "recalls", "multipart"} {
		if err := os.MkdirAll(filepath.Join(c.StagingRoot, name), 0700); err != nil {
			return nil, err
		}
	}
	return &Gateway{service: s, config: c}, nil
}

type s3Error struct {
	status  int
	code    string
	message string
}

func (e *s3Error) Error() string                      { return e.message }
func apiError(status int, code, message string) error { return &s3Error{status, code, message} }

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	err := g.serve(w, r)
	if err == nil || r.Context().Err() != nil {
		return
	}
	var api *s3Error
	if !errors.As(err, &api) {
		log.Printf("S3 %s: %v", r.Method, err)
		api = &s3Error{http.StatusServiceUnavailable, "ServiceUnavailable", "Request could not be completed. Retry later."}
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(api.status)
	if r.Method != http.MethodHead {
		_ = xml.NewEncoder(w).Encode(struct {
			XMLName xml.Name `xml:"Error"`
			Code    string
			Message string
		}{Code: api.code, Message: api.message})
	}
}

func (g *Gateway) serve(w http.ResponseWriter, r *http.Request) error {
	digest, err := verifyS3(r, g.config, time.Now())
	if err != nil {
		return err
	}
	q := r.URL.Query()
	bucket, key, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if q.Has("cryo-receipt") {
		if r.Method != http.MethodGet || len(q) != 1 || len(q["cryo-receipt"]) != 1 || key != "" {
			return apiError(400, "InvalidArgument", "Use GET on the bucket with exactly one cryo-receipt ID.")
		}
		if bucket != g.config.Bucket {
			return apiError(403, "AccessDenied", "Bucket access denied.")
		}
		return g.getReceipt(w, r, q.Get("cryo-receipt"))
	}
	if !ok || key == "" || len(key) > 1024 {
		return apiError(400, "InvalidArgument", "An object key is required.")
	}
	if bucket != g.config.Bucket {
		return apiError(403, "AccessDenied", "Bucket access denied.")
	}
	for header := range r.Header {
		name := strings.ToLower(header)
		if strings.HasPrefix(name, "x-amz-object-lock-") || strings.HasPrefix(name, "x-amz-server-side-encryption") ||
			strings.HasPrefix(name, "x-amz-meta-") || name == "x-amz-copy-source" || name == "x-amz-tagging" || name == "x-amz-acl" ||
			r.Method == http.MethodPut && (name == "if-match" || name == "if-none-match") {
			return apiError(501, "NotImplemented", "This object option is not implemented.")
		}
	}
	switch {
	case r.Method == http.MethodPost && len(q) == 1 && q.Has("uploads"):
		return g.createMultipart(w, r, key, digest)
	case r.Method == http.MethodPut && len(q) == 2 && q.Has("uploadId") && q.Has("partNumber"):
		return g.uploadPart(w, r, key, digest)
	case r.Method == http.MethodPost && len(q) == 1 && q.Has("uploadId"):
		return g.completeMultipart(w, r, key, digest)
	case r.Method == http.MethodDelete && len(q) == 1 && q.Has("uploadId"):
		return g.abortMultipart(w, r, key)
	case r.Method == http.MethodPut && len(q) == 0:
		return g.put(w, r, key, digest)
	case r.Method == http.MethodPost && q.Has("restore") && (len(q) == 1 || (len(q) == 2 && q.Has("versionId"))):
		return g.restore(w, r, key, digest)
	case (r.Method == http.MethodGet || r.Method == http.MethodHead) && (len(q) == 0 || (len(q) == 1 && q.Has("versionId"))):
		return g.download(w, r, key)
	default:
		return apiError(501, "NotImplemented", "This operation is not implemented.")
	}
}

func (g *Gateway) getReceipt(w http.ResponseWriter, r *http.Request, id string) error {
	result, err := g.service.QueryReceipt(r.Context(), id, g.config.Bucket, g.config.Principal)
	if errors.Is(err, pgx.ErrNoRows) {
		return apiError(404, "NoSuchOperation", "Archive operation not found.")
	}
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if result.Receipt == nil {
		w.WriteHeader(http.StatusAccepted)
	}
	return json.NewEncoder(w).Encode(result)
}

type s3Object struct {
	id, digest, contentType, etag string
	bytes                         int64
}

func (g *Gateway) current(ctx context.Context, db *database, key, version string) (s3Object, error) {
	if version != "" && !uuidPattern.MatchString(version) {
		return s3Object{}, apiError(404, "NoSuchVersion", "Version not found.")
	}
	rows, err := db.Query(ctx, `SELECT id::text,digest,content_type,bytes,etag FROM (
		SELECT u.id,u.digest,u.content_type,u.bytes,COALESCE(m.etag,u.digest) AS etag,o.publication_order
		FROM cryophase1.s3_uploads u JOIN cryophase1.objects o ON o.id=u.id
		LEFT JOIN cryophase1.multipart_uploads m ON m.id=u.id
		WHERE u.bucket=$1 AND u.object_key=$2 AND ($3='' OR u.id::text=$3) AND o.publication_order IS NOT NULL
		UNION ALL
		SELECT r.archive_version,r.digest,'application/octet-stream',r.bytes,r.digest,o.publication_order
		FROM cryophase1.archive_bindings b JOIN cryophase1.archive_receipts r USING(operation_id)
		JOIN cryophase1.objects o ON o.id=r.archive_version AND o.publication=r.publication
		WHERE b.bucket=$1 AND b.object_key=$2 AND ($3='' OR r.archive_version::text=$3)
	) candidates ORDER BY publication_order DESC`, g.config.Bucket, key, version)
	if err != nil {
		return s3Object{}, err
	}
	candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (s3Object, error) {
		var o s3Object
		err := row.Scan(&o.id, &o.digest, &o.contentType, &o.bytes, &o.etag)
		return o, err
	})
	if err != nil {
		return s3Object{}, err
	}
	for _, o := range candidates {
		st, err := g.service.readState(ctx, db, o.id)
		if err != nil {
			return s3Object{}, err
		}
		if st.Published {
			return o, nil
		}
	}
	return s3Object{}, apiError(404, "NoSuchKey", "Object not found.")
}

var clientKey = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func (g *Gateway) put(w http.ResponseWriter, r *http.Request, key, digest string) error {
	ctx := r.Context()
	n := r.ContentLength
	if n < 0 {
		return apiError(411, "MissingContentLength", "A known content length is required.")
	}
	if n > g.config.UploadQuota || n > math.MaxInt64-g.config.CopyOverhead-1 {
		return apiError(413, "EntityTooLarge", "Object exceeds the upload limit.")
	}
	idKey := r.Header.Get("X-Cryo-Idempotency-Key")
	if idKey == "" {
		idKey = randomID()
	} else if !clientKey.MatchString(idKey) {
		return apiError(400, "InvalidArgument", "Invalid idempotency key.")
	}
	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	if err := lockGateway(ctx, db, "upload:"+g.config.Bucket+"/"+key+"/"+idKey); err != nil {
		return err
	}
	var id, stage, haveDigest, haveType string
	var haveBytes int64
	err = db.QueryRow(ctx, `SELECT id::text,stage,digest,content_type,bytes FROM cryophase1.s3_uploads
		WHERE bucket=$1 AND object_key=$2 AND request_key=$3`, g.config.Bucket, key, idKey).
		Scan(&id, &stage, &haveDigest, &haveType, &haveBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
			if err := reserveStaging(ctx, tx, "upload", n, g.config.UploadQuota); err != nil {
				return err
			}
			id, stage = randomID(), "STAGING"
			_, err := tx.Exec(ctx, `INSERT INTO cryophase1.s3_uploads(id,bucket,object_key,request_key,digest,bytes,content_type,stage)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, id, g.config.Bucket, key, idKey, digest, n, contentType, stage)
			return err
		})
	} else if err == nil {
		if haveDigest != digest || haveType != contentType || haveBytes != n {
			return apiError(409, "Conflict", "Idempotency key has different parameters.")
		}
		if stage == "STAGING" {
			confirmed, err := confirmRecord(ctx, db, "upload-reservation", id, id, nil, 0)
			if err != nil {
				return err
			}
			if !confirmed {
				return errSyncUnknown
			}
		}
	}
	if err != nil {
		return err
	}
	path := g.uploadPath(id)
	if stage == "STAGING" {
		exists, err := checkRecallOutput(ctx, path, n, digest)
		if err != nil {
			return err
		}
		if !exists {
			if err = writeStaged(ctx, path, r.Body, n, digest); err != nil {
				var api *s3Error
				if errors.As(err, &api) {
					if cleanErr := removeStaged(path + ".incoming"); cleanErr != nil {
						return errors.Join(err, cleanErr)
					}
					cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if cleanErr := syncTransaction(cleanupCtx, db, func(tx pgx.Tx) error {
						_, e := tx.Exec(cleanupCtx, "DELETE FROM cryophase1.s3_uploads WHERE id=$1 AND stage='STAGING'", id)
						return e
					}); cleanErr != nil {
						return cleanErr
					}
				}
				return err
			}
		}
		copies := g.config.Copies
		for i := range copies {
			copies[i].BudgetBytes = n + g.config.CopyOverhead
		}
		if err := g.service.Admit(ctx, JobRequest{ID: id, SourceRef: path, Bytes: n, SHA256: digest, Copies: copies}); err != nil {
			return err
		}
		if err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "UPDATE cryophase1.s3_uploads SET stage='ADMITTED' WHERE id=$1", id)
			return err
		}); err != nil {
			return err
		}
	}
	if _, err := db.Exec(ctx, "SELECT pg_advisory_unlock(hashtextextended($1,0))", "upload:"+g.config.Bucket+"/"+key+"/"+idKey); err != nil {
		return err
	}
	if err := g.awaitPublication(ctx, db, id); err != nil {
		return err
	}
	w.Header().Set("ETag", etag(digest))
	w.Header().Set("x-amz-version-id", id)
	w.WriteHeader(http.StatusOK)
	return nil
}

func (g *Gateway) awaitPublication(ctx context.Context, db *database, id string) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		st, err := g.service.readState(ctx, db, id)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if st.Published {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	return nil
}

func (g *Gateway) uploadPath(id string) string {
	return filepath.Join(g.config.StagingRoot, "uploads", id)
}
func (g *Gateway) recallPath(id string) string {
	return filepath.Join(g.config.StagingRoot, "recalls", id)
}
func etag(digest string) string { return `"` + digest + `"` }

func lockGateway(ctx context.Context, db *database, key string) error {
	var ok bool
	if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1,0))", key).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return apiError(503, "SlowDown", "The operation is already being processed.")
	}
	return nil
}

func reserveStaging(ctx context.Context, tx pgx.Tx, kind string, n, limit int64) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "staging-quota:"+kind); err != nil {
		return err
	}
	var used int64
	query := `SELECT ((SELECT COALESCE(sum(bytes),0) FROM cryophase1.s3_uploads WHERE stage <> 'RELEASED' AND NOT multipart)
		+ (SELECT COALESCE(sum(bytes),0) FROM cryophase1.multipart_parts))::bigint`
	if kind == "recall" {
		query = "SELECT COALESCE(sum(bytes),0)::bigint FROM cryophase1.s3_restores WHERE NOT released"
	}
	if err := tx.QueryRow(ctx, query).Scan(&used); err != nil {
		return err
	}
	if n > limit-used {
		return apiError(503, "SlowDown", "Shared "+kind+" staging quota is exhausted.")
	}
	return nil
}

func writeStaged(ctx context.Context, path string, body io.Reader, n int64, want string) error {
	tmp := path + ".incoming"
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	h := sha256.New()
	got, copyErr := io.Copy(io.MultiWriter(f, h), io.LimitReader(contextReader{ctx, body}, n+1))
	if err := errors.Join(copyErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	if got != n || hex.EncodeToString(h.Sum(nil)) != want {
		return apiError(400, "BadDigest", "The payload length or SHA-256 differs.")
	}
	if err := os.Link(tmp, path); err != nil {
		return err
	}
	return syncOutputDirectory(path)
}
