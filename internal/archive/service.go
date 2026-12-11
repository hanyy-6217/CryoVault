package archive

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

//go:embed schema.sql
var schema string

var uuidPattern = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

type State struct {
	Copies       int    `json:"committed_copies"`
	TargetCopies int    `json:"target_copies"`
	Catalogs     int    `json:"durable_catalogs"`
	First        bool   `json:"first_copy_confirmed"`
	Protected    bool   `json:"protected"`
	Published    bool   `json:"sync_published"`
	Publication  string `json:"publication,omitempty"`
}

// Config points to the current writable PostgreSQL service.
type Config struct {
	PrimaryDSN string
}

// Service owns the single-file archive and recall workflow. It opens a
// connection per operation so callers may submit independent requests concurrently.
type Service struct {
	config Config
}

func New(config Config) *Service {
	return &Service{config: config}
}

// Replica identifies one of the two copies in the single-file workflow.
type Replica struct {
	ObjectID string
	Copy     int
}

func (r Replica) validate(v Volume) error {
	if !uuidPattern.MatchString(r.ObjectID) {
		return errors.New("valid lowercase object UUID required")
	}
	if r.Copy != 1 && r.Copy != 2 {
		return errors.New("copy must be 1 or 2")
	}
	if v == nil || v.ID() == "" || v.Barcode() == "" {
		return errors.New("identified volume is required")
	}
	return v.Verify()
}

func (s *Service) primary(ctx context.Context) (*database, error) {
	return connectPrimary(ctx, s.config.PrimaryDSN)
}

func (s *Service) Init(ctx context.Context) error {
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, schema)
		return err
	})
}

// ArchiveCopy writes and indexes a replica before its synchronous metadata commit.
// An error during commit requires checking the original object and copy before retrying.
func (s *Service) ArchiveCopy(ctx context.Context, r Replica, v Volume, source io.Reader, size int64, digest string) error {
	if err := r.validate(v); err != nil {
		return err
	}
	if source == nil || size < 0 || len(digest) != 64 {
		return errors.New("source, size and expected SHA-256 are required")
	}
	b, err := hex.DecodeString(digest)
	if err != nil || hex.EncodeToString(b) != digest {
		return errors.New("invalid lowercase expected SHA-256")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	return writeCopy(ctx, db, v, r, source, size, digest, randomID())
}

// PersistCatalog writes the recovery entry for an already committed replica.
func (s *Service) PersistCatalog(ctx context.Context, r Replica, v Volume) error {
	if err := r.validate(v); err != nil {
		return err
	}
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	return writeCatalog(ctx, db, v, r)
}

// Protect records that both replicas and their catalogs are durable. External
// publication is exposed only after synchronous confirmation.
func (s *Service) Protect(ctx context.Context, id string) error {
	if !uuidPattern.MatchString(id) {
		return errors.New("valid lowercase object UUID required")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	return protect(ctx, db, id)
}

func (s *Service) Status(ctx context.Context, id string) (State, error) {
	if !uuidPattern.MatchString(id) {
		return State{}, errors.New("valid lowercase object UUID required")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return State{}, err
	}
	defer db.Close(ctx)
	return s.readState(ctx, db, id)
}

// Recall publishes a new output file only after synchronous publication and a successful checksum.
func (s *Service) Recall(ctx context.Context, r Replica, v Volume, output string) error {
	if err := r.validate(v); err != nil {
		return err
	}
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	st, err := s.readState(ctx, db, r.ObjectID)
	if err != nil {
		return err
	}
	if !st.Published {
		return errors.New("object is not synchronously published")
	}
	return recall(ctx, db, v, r, output)
}

type contextReader struct {
	ctx    context.Context
	source io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.source.Read(p)
}

type database struct {
	*pgx.Conn
	commitNotice bool
}

func connectPrimary(ctx context.Context, dsn string) (*database, error) {
	if dsn == "" {
		return nil, errors.New("CRYO_PRIMARY_DSN is required")
	}
	conf, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	db := &database{}
	conf.OnNotice = func(_ *pgconn.PgConn, n *pgconn.Notice) {
		// PostgreSQL can return COMMIT successfully after canceling SyncRepWait.
		// Treat any commit warning conservatively, including translated notices.
		if n.SeverityUnlocalized == "WARNING" || n.Severity == "WARNING" || n.Code == "57P01" {
			db.commitNotice = true
		}
	}
	db.Conn, err = pgx.ConnectConfig(ctx, conf)
	if err != nil {
		return nil, err
	}
	var recovery bool
	if err = db.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&recovery); err != nil || recovery {
		db.Close(ctx)
		if err != nil {
			return nil, err
		}
		return nil, errors.New("PostgreSQL connection is not the writable primary")
	}
	return db, nil
}

func randomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func copyPath(r Replica, attempt string) string {
	return "cryo-" + r.ObjectID + "-" + attempt + ".bin"
}

func writeCopy(ctx context.Context, db *database, v Volume, o Replica, source io.Reader, sourceBytes int64, sourceDigest, attempt string) error {
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO cryophase1.objects(id,bytes,digest,policy_version)
			VALUES ($1,$2,$3,COALESCE((SELECT policy_version FROM cryophase1.jobs WHERE id=$1),$4))
			ON CONFLICT DO NOTHING`, o.ObjectID, sourceBytes, sourceDigest, DefaultPolicy); err != nil {
			return err
		}
		var size int64
		var digest string
		var published, allowed bool
		if err := tx.QueryRow(ctx, `SELECT o.bytes,o.digest,o.publication IS NOT NULL,
			NOT EXISTS (SELECT 1 FROM cryophase1.jobs WHERE id=o.id)
			OR EXISTS (SELECT 1 FROM cryophase1.jobs_copies
				WHERE job_id=o.id AND copy=$2 AND volume_id=$3
				AND (stage='RESERVED' OR (stage='WRITING' AND attempt_id=$4)))
			FROM cryophase1.objects o WHERE id=$1 FOR UPDATE`, o.ObjectID, o.Copy, v.ID(), attempt).
			Scan(&size, &digest, &published, &allowed); err != nil {
			return err
		}
		if !allowed {
			return errors.New("write must match the admitted copy and active attempt")
		}
		if size != sourceBytes || digest != sourceDigest {
			return errors.New("source differs from registered object")
		}
		var existingTape, existingVolume string
		err := tx.QueryRow(ctx, "SELECT tape,volume_id FROM cryophase1.replicas WHERE object_id=$1 AND copy=$2", o.ObjectID, o.Copy).Scan(&existingTape, &existingVolume)
		if err == nil {
			if existingTape != v.Barcode() || existingVolume != v.ID() {
				return errors.New("copy already committed on another volume")
			}
			_, err := tx.Exec(ctx, "UPDATE cryophase1.replicas SET path=path WHERE object_id=$1 AND copy=$2", o.ObjectID, o.Copy)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if published {
			return errors.New("cannot change a protected object")
		}
		if o.Copy == 2 {
			var first bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM cryophase1.replicas WHERE object_id=$1 AND copy=1)", o.ObjectID).Scan(&first); err != nil {
				return err
			}
			if !first {
				return errors.New("copy 1 must be committed before copy 2")
			}
		}
		path := copyPath(o, attempt)
		if _, err := tx.Exec(ctx, "INSERT INTO cryophase1.replicas(object_id,copy,tape,volume_id,path) VALUES ($1,$2,$3,$4,$5)", o.ObjectID, o.Copy, v.Barcode(), v.ID(), path); err != nil {
			return err
		}
		hash := sha256.New()
		n, err := v.Write(path, io.TeeReader(contextReader{ctx, source}, hash))
		if err != nil {
			return err
		}
		if n != size || hex.EncodeToString(hash.Sum(nil)) != digest {
			return errors.New("source changed or does not match expected SHA-256")
		}
		return v.Sync()
	})
}

func lookup(ctx context.Context, tx interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, v Volume, o Replica) (string, int64, string, bool, error) {
	var path, digest string
	var size int64
	var cataloged bool
	err := tx.QueryRow(ctx, `SELECT r.path, o.bytes, o.digest, r.cataloged
		FROM cryophase1.replicas r JOIN cryophase1.objects o ON o.id=r.object_id
		WHERE r.object_id=$1 AND r.copy=$2 AND r.tape=$3 AND r.volume_id=$4`, o.ObjectID, o.Copy, v.Barcode(), v.ID()).Scan(&path, &size, &digest, &cataloged)
	if err == nil && (filepath.Base(path) != path || path == "." || path == ".." || path == "") {
		err = errors.New("invalid replica path")
	}
	return path, size, digest, cataloged, err
}

func writeCatalog(ctx context.Context, db *database, v Volume, o Replica) error {
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		var id string
		if err := tx.QueryRow(ctx, "SELECT id::text FROM cryophase1.objects WHERE id=$1 FOR UPDATE", o.ObjectID).Scan(&id); err != nil {
			return err
		}
		path, size, digest, cataloged, err := lookup(ctx, tx, v, o)
		if err != nil {
			return err
		}
		if cataloged {
			_, err := tx.Exec(ctx, "UPDATE cryophase1.replicas SET cataloged=true WHERE object_id=$1 AND copy=$2", o.ObjectID, o.Copy)
			return err
		}
		if err := v.Verify(); err != nil {
			return err
		}
		info, err := v.Stat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() != size {
			return errors.New("committed replica does not match on-volume path and length")
		}
		entry, err := json.Marshal(map[string]any{"format": 1, "object_id": o.ObjectID, "copy": o.Copy, "tape": v.Barcode(), "volume_id": v.ID(), "path": path, "bytes": size, "sha256": digest})
		if err != nil {
			return err
		}
		name := "cryo-catalog-" + o.ObjectID + "-" + randomID() + ".json"
		if _, err := v.Write(name, bytes.NewReader(entry)); err != nil {
			return err
		}
		if err := v.Sync(); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE cryophase1.replicas SET cataloged=true WHERE object_id=$1 AND copy=$2", o.ObjectID, o.Copy)
		return err
	})
}

func protect(ctx context.Context, db *database, id string) error {
	var publication string
	err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
		// Serialize competing versions in publication transaction order.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('object-publication',0))"); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `UPDATE cryophase1.objects SET publication=COALESCE(publication,$2),
			publication_order=COALESCE(publication_order,nextval('cryophase1.publication_order'))
			WHERE id=$1 AND (SELECT count(*) FROM cryophase1.replicas WHERE object_id=$1 AND cataloged)=
				(SELECT CASE WHEN second_pool IS NULL THEN 1 ELSE 2 END
				 FROM cryophase1.policy_versions WHERE id=objects.policy_version)
			RETURNING publication::text`, id, randomID()).Scan(&publication)
		if errors.Is(err, pgx.ErrNoRows) {
			var single bool
			if err := tx.QueryRow(ctx, `SELECT p.second_pool IS NULL FROM cryophase1.objects o
				JOIN cryophase1.policy_versions p ON p.id=o.policy_version WHERE o.id=$1`, id).Scan(&single); err != nil {
				return err
			}
			if single {
				return errors.New("copy needs a durable on-volume catalog")
			}
			return errors.New("both copies need durable on-volume catalogs")
		}
		if err != nil {
			return err
		}
		return freezeReceipt(ctx, tx, id)
	})
	if err != nil {
		return err
	}
	return rememberConfirmation(ctx, db, "publication", id, publication, nil, 0)
}

func (s *Service) readState(ctx context.Context, db *database, id string) (State, error) {
	var st State
	var rawCopies, rawCatalogs int
	var publication, firstPath, snapshot string
	err := db.QueryRow(ctx, `SELECT count(r.copy),count(*) FILTER (WHERE r.cataloged),
		COALESCE(o.publication::text,''),COALESCE(max(r.path) FILTER (WHERE r.copy=1),''),
		COALESCE(string_agg(r.path||':'||r.cataloged::text,',' ORDER BY r.copy),''),
		CASE WHEN p.second_pool IS NULL THEN 1 ELSE 2 END
		FROM cryophase1.objects o JOIN cryophase1.policy_versions p ON p.id=o.policy_version
		LEFT JOIN cryophase1.replicas r ON r.object_id=o.id
		WHERE o.id=$1 GROUP BY o.id,p.id`, id).Scan(&rawCopies, &rawCatalogs, &publication, &firstPath, &snapshot, &st.TargetCopies)
	if err != nil {
		return st, err
	}
	if publication != "" {
		st.Published, err = isConfirmed(ctx, db, "publication", id, publication)
		if err != nil {
			return st, err
		}
		if st.Published {
			return State{Copies: rawCopies, TargetCopies: st.TargetCopies, Catalogs: rawCatalogs, First: true, Protected: true, Published: true, Publication: publication}, nil
		}
	}
	if firstPath != "" {
		st.First, err = confirmRecord(ctx, db, "first-copy", id, firstPath, nil, 0)
		if err != nil {
			return st, err
		}
		if st.First {
			st.Copies = 1
		}
	}
	if rawCopies > 0 {
		confirmed, err := confirmRecord(ctx, db, "replica-snapshot", id, snapshot, nil, 0)
		if err != nil {
			return st, err
		}
		if confirmed {
			st.Copies, st.Catalogs = rawCopies, rawCatalogs
			st.Protected = rawCatalogs == st.TargetCopies
		}
	}
	if publication != "" && st.Protected {
		st.Published, err = confirmRecord(ctx, db, "publication", id, publication, nil, 0)
		if st.Published {
			st.Publication = publication
		}
	}
	return st, err
}

func recall(ctx context.Context, db *database, v Volume, o Replica, output string) error {
	if output == "" {
		return errors.New("recall output path is required")
	}
	path, size, digest, _, err := lookup(ctx, db, v, o)
	if err != nil {
		return err
	}
	if err := v.Verify(); err != nil {
		return errors.Join(errReplicaRead, err)
	}
	src, err := v.Open(path)
	if err != nil {
		return errors.Join(errReplicaRead, err)
	}
	defer src.Close()
	out, err := os.CreateTemp(filepath.Dir(output), ".cryo-recall-*")
	if err != nil {
		return err
	}
	defer os.Remove(out.Name())
	hash := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(out, hash), contextReader{ctx, replicaReader{src}})
	if err := errors.Join(copyErr, out.Sync(), out.Close()); err != nil {
		return err
	}
	if n != size || hex.EncodeToString(hash.Sum(nil)) != digest {
		return fmt.Errorf("%w: recalled data failed length or SHA-256 check", errReplicaRead)
	}
	if err := os.Link(out.Name(), output); err != nil {
		return err
	}
	return syncOutputDirectory(output)
}

type replicaReader struct{ io.Reader }

func (r replicaReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		err = errors.Join(errReplicaRead, err)
	}
	return n, err
}

func syncOutputDirectory(output string) error {
	f, err := os.Open(filepath.Dir(output))
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
