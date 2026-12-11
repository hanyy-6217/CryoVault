package archive

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const minMultipartPart = 5 << 20

type multipartSession struct {
	id, key, contentType, state, fingerprint, etag string
}

func (g *Gateway) multipartDir(id string) string {
	return filepath.Join(g.config.StagingRoot, "multipart", id)
}

func s3XML(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	return xml.NewEncoder(w).Encode(v)
}

func (g *Gateway) createMultipart(w http.ResponseWriter, r *http.Request, key, digest string) error {
	sum := sha256.Sum256(nil)
	if r.ContentLength != 0 || digest != hex.EncodeToString(sum[:]) {
		return apiError(400, "InvalidRequest", "Expected empty initiation request.")
	}
	ctx := r.Context()
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	id := randomID()
	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	if err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO cryophase1.multipart_uploads(id,bucket,object_key,content_type,state)
			VALUES ($1,$2,$3,$4,'OPEN')`, id, g.config.Bucket, key, contentType)
		return err
	}); err != nil {
		return err
	}
	return s3XML(w, 200, struct {
		XMLName               xml.Name `xml:"InitiateMultipartUploadResult"`
		Bucket, Key, UploadId string
	}{Bucket: g.config.Bucket, Key: key, UploadId: id})
}

func (g *Gateway) multipart(ctx context.Context, db *database, id, key string) (multipartSession, error) {
	var m multipartSession
	if !uuidPattern.MatchString(id) {
		return m, apiError(404, "NoSuchUpload", "Multipart upload not found.")
	}
	err := db.QueryRow(ctx, `SELECT id::text,object_key,content_type,state,
		COALESCE(manifest_digest,''),COALESCE(etag,'') FROM cryophase1.multipart_uploads
		WHERE id=$1 AND bucket=$2 AND object_key=$3 AND state<>'ABORTED'`, id, g.config.Bucket, key).
		Scan(&m.id, &m.key, &m.contentType, &m.state, &m.fingerprint, &m.etag)
	if errors.Is(err, pgx.ErrNoRows) {
		err = apiError(404, "NoSuchUpload", "Multipart upload not found.")
	}
	return m, err
}

func (g *Gateway) uploadPart(w http.ResponseWriter, r *http.Request, key, digest string) error {
	ctx := r.Context()
	id := r.URL.Query().Get("uploadId")
	number, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || number < 1 || number > 10000 {
		return apiError(400, "InvalidArgument", "Invalid part number.")
	}
	n := r.ContentLength
	if n < 0 {
		return apiError(411, "MissingContentLength", "A known part length is required.")
	}
	if n > g.config.UploadQuota || n > 5<<30 {
		return apiError(413, "EntityTooLarge", "Part exceeds the upload limit.")
	}
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	if err = lockGateway(ctx, db, "multipart:"+id); err != nil {
		return err
	}
	m, err := g.multipart(ctx, db, id, key)
	if err != nil {
		return err
	}
	if m.state != "OPEN" {
		return apiError(409, "Conflict", "The part list is frozen.")
	}
	dir := g.multipartDir(id)
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err = syncOutputDirectory(dir); err != nil {
		return err
	}
	partID := randomID()
	if err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		if err := reserveStaging(ctx, tx, "upload", n, g.config.UploadQuota); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO cryophase1.multipart_parts(id,upload_id,number,bytes,digest,etag,state)
			VALUES ($1,$2,$3,$4,$5,'','WRITING')`, partID, id, number, n, digest)
		return err
	}); err != nil {
		return err
	}
	path := filepath.Join(dir, partID)
	hash := md5.New() // S3 part ETag, independent of the archive SHA-256.
	if err = writeStaged(ctx, path, io.TeeReader(r.Body, hash), n, digest); err != nil {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return errors.Join(err, discardPart(cleanCtx, db, dir, partID, "WRITING"))
	}
	tag := hex.EncodeToString(hash.Sum(nil))
	if err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE cryophase1.multipart_parts SET state='SUPERSEDED'
			WHERE upload_id=$1 AND number=$2 AND state='CURRENT'`, id, number); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE cryophase1.multipart_parts SET state='CURRENT',etag=$2 WHERE id=$1 AND state='WRITING'", partID, tag); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE cryophase1.multipart_uploads SET last_activity=clock_timestamp() WHERE id=$1", id)
		return err
	}); err != nil {
		return err
	}
	w.Header().Set("ETag", etag(tag))
	w.WriteHeader(200)
	return nil
}

func discardPart(ctx context.Context, db *database, dir, id, state string) error {
	for _, n := range []string{id, id + ".incoming"} {
		if err := removeStaged(filepath.Join(dir, n)); err != nil {
			return err
		}
	}
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "DELETE FROM cryophase1.multipart_parts WHERE id=$1 AND state=$2", id, state)
		return err
	})
}

type completedPart struct {
	PartNumber int
	ETag       string
}

func parseComplete(body io.Reader, digest string) ([]completedPart, string, error) {
	raw, err := io.ReadAll(io.LimitReader(body, (2<<20)+1))
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(raw)
	if len(raw) > 2<<20 || hex.EncodeToString(sum[:]) != digest {
		return nil, "", apiError(400, "BadDigest", "Invalid completion payload.")
	}
	var document struct {
		XMLName xml.Name        `xml:"CompleteMultipartUpload"`
		Parts   []completedPart `xml:"Part"`
	}
	if err = xml.Unmarshal(raw, &document); err != nil || len(document.Parts) < 1 || len(document.Parts) > 10000 {
		return nil, "", apiError(400, "MalformedXML", "Invalid completion XML.")
	}
	canonical := sha256.New()
	for i, p := range document.Parts {
		p.ETag = strings.Trim(strings.TrimSpace(p.ETag), `"`)
		document.Parts[i] = p
		tag, err := hex.DecodeString(p.ETag)
		if err != nil || len(tag) != 16 || p.PartNumber < 1 || p.PartNumber > 10000 {
			return nil, "", apiError(400, "InvalidPart", "Invalid part number or ETag.")
		}
		if i > 0 && p.PartNumber <= document.Parts[i-1].PartNumber {
			return nil, "", apiError(400, "InvalidPartOrder", "Part numbers must increase.")
		}
		fmt.Fprintf(canonical, "%d:%s\n", p.PartNumber, p.ETag)
	}
	return document.Parts, hex.EncodeToString(canonical.Sum(nil)), nil
}

type frozenPart struct {
	id, tag, digest string
	size            int64
}

func (g *Gateway) freezeMultipart(ctx context.Context, db *database, m multipartSession, parts []completedPart, fingerprint string) (string, error) {
	rows, err := db.Query(ctx, `SELECT number,id::text,etag,bytes,digest FROM cryophase1.multipart_parts
		WHERE upload_id=$1 AND state='CURRENT'`, m.id)
	if err != nil {
		return "", err
	}
	current := map[int]frozenPart{}
	for rows.Next() {
		var number int
		var p frozenPart
		if err = rows.Scan(&number, &p.id, &p.tag, &p.size, &p.digest); err != nil {
			rows.Close()
			return "", err
		}
		current[number] = p
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	dir := g.multipartDir(m.id)
	ids := make([]string, 0, len(parts))
	tags := md5.New()
	var size int64
	for i, p := range parts {
		part, ok := current[p.PartNumber]
		if !ok || part.tag != p.ETag {
			return "", apiError(400, "InvalidPart", "A confirmed part does not match its ETag.")
		}
		if i < len(parts)-1 && part.size < minMultipartPart {
			return "", apiError(400, "EntityTooSmall", "Non-final parts must be at least 5 MiB.")
		}
		if part.size > 5<<40-size || part.size > math.MaxInt64-g.config.CopyOverhead-size {
			return "", apiError(413, "EntityTooLarge", "Object exceeds the upload limit.")
		}
		size += part.size
		decoded, _ := hex.DecodeString(part.tag)
		tags.Write(decoded)
		ids = append(ids, part.id)
	}
	manifest := filepath.Join(dir, "manifest.json")
	raw, err := json.Marshal(ids)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	// An earlier completion may have stopped before committing the freeze.
	if err = os.Remove(manifest); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err = writeStaged(ctx, manifest, bytes.NewReader(raw), int64(len(raw)), hex.EncodeToString(sum[:])); err != nil {
		return "", err
	}
	hash := sha256.New()
	for _, p := range parts {
		part := current[p.PartNumber]
		source, err := os.Open(filepath.Join(dir, part.id))
		if err != nil {
			return "", err
		}
		partHash := sha256.New()
		n, readErr := io.Copy(io.MultiWriter(hash, partHash), contextReader{ctx, source})
		if err := errors.Join(readErr, source.Close()); err != nil {
			return "", err
		}
		if n != part.size || hex.EncodeToString(partHash.Sum(nil)) != part.digest {
			return "", apiError(400, "InvalidPart", "Staged part does not match its confirmed size and digest.")
		}
	}
	var capable int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM cryophase1.media WHERE volume_id=ANY($1)
		AND total_bytes-maintenance_bytes >= $2`, []string{g.config.Copies[0].VolumeID, g.config.Copies[1].VolumeID}, size+g.config.CopyOverhead).Scan(&capable); err != nil {
		return "", err
	}
	if capable != 2 {
		return "", apiError(413, "EntityTooLarge", "Object exceeds a configured volume's capacity.")
	}
	tag := fmt.Sprintf("%x-%d", tags.Sum(nil), len(parts))
	err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE cryophase1.multipart_parts SET state=CASE WHEN id::text=ANY($2) THEN 'FROZEN' ELSE 'SUPERSEDED' END
			WHERE upload_id=$1 AND state='CURRENT'`, m.id, ids); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE cryophase1.multipart_uploads SET state='FROZEN',manifest_digest=$2,etag=$3,last_activity=clock_timestamp() WHERE id=$1 AND state='OPEN'`, m.id, fingerprint, tag); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO cryophase1.s3_uploads(id,bucket,object_key,request_key,digest,bytes,content_type,stage,multipart)
			VALUES ($1,$2,$3,$4,$5,$6,$7,'STAGING',true)`, m.id, g.config.Bucket, m.key, ":"+m.id, hex.EncodeToString(hash.Sum(nil)), size, m.contentType)
		return err
	})
	return tag, err
}

func (g *Gateway) completeMultipart(w http.ResponseWriter, r *http.Request, key, digest string) error {
	ctx := r.Context()
	parts, fingerprint, err := parseComplete(r.Body, digest)
	if err != nil {
		return err
	}
	id := r.URL.Query().Get("uploadId")
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	if err = lockGateway(ctx, db, "multipart:"+id); err != nil {
		return err
	}
	m, err := g.multipart(ctx, db, id, key)
	if err != nil {
		return err
	}
	if m.state == "OPEN" {
		m.etag, err = g.freezeMultipart(ctx, db, m, parts, fingerprint)
		if err != nil {
			return err
		}
		m.state = "FROZEN"
	} else if m.fingerprint != fingerprint {
		return apiError(409, "Conflict", "Completion manifest differs from the original.")
	}
	if m.state == "FROZEN" {
		var size int64
		var sha string
		if err = db.QueryRow(ctx, "SELECT bytes,digest FROM cryophase1.s3_uploads WHERE id=$1", id).Scan(&size, &sha); err != nil {
			return err
		}
		copies := g.config.Copies
		for i := range copies {
			copies[i].BudgetBytes = size + g.config.CopyOverhead
		}
		ref := MultipartSourcePrefix + filepath.Join(g.multipartDir(id), "manifest.json")
		if err = g.service.Admit(ctx, JobRequest{ID: id, SourceRef: ref, Bytes: size, SHA256: sha, Copies: copies}); err != nil {
			return err
		}
		if err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "UPDATE cryophase1.multipart_uploads SET state='ADMITTED' WHERE id=$1", id); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "UPDATE cryophase1.s3_uploads SET stage='ADMITTED' WHERE id=$1", id)
			return err
		}); err != nil {
			return err
		}
	}
	if _, err = db.Exec(ctx, "SELECT pg_advisory_unlock(hashtextextended($1,0))", "multipart:"+id); err != nil {
		return err
	}
	if err = g.awaitPublication(ctx, db, id); err != nil {
		return err
	}
	w.Header().Set("x-amz-version-id", id)
	w.Header().Set("ETag", etag(m.etag))
	return s3XML(w, 200, struct {
		XMLName           xml.Name `xml:"CompleteMultipartUploadResult"`
		Bucket, Key, ETag string
	}{Bucket: g.config.Bucket, Key: key, ETag: etag(m.etag)})
}

func (g *Gateway) abortMultipart(w http.ResponseWriter, r *http.Request, key string) error {
	ctx := r.Context()
	id := r.URL.Query().Get("uploadId")
	db, err := g.service.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	if err = lockGateway(ctx, db, "multipart:"+id); err != nil {
		return err
	}
	m, err := g.multipart(ctx, db, id, key)
	if err != nil {
		return err
	}
	if m.state == "ADMITTED" {
		return apiError(409, "Conflict", "The upload has entered the archive queue.")
	}
	if err = syncTransaction(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE cryophase1.multipart_uploads SET state='ABORTED'
			WHERE id=$1 AND state IN ('OPEN','FROZEN')
			AND NOT EXISTS (SELECT 1 FROM cryophase1.jobs WHERE id=$1)`, id)
		if err == nil && tag.RowsAffected() != 1 {
			return apiError(409, "Conflict", "The upload has entered the archive queue.")
		}
		return err
	}); err != nil {
		return err
	}
	w.WriteHeader(204)
	return nil
}
