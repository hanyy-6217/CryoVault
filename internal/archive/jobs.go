package archive

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"
)

var (
	ErrCapacity = errors.New("insufficient reservable tape capacity")
	ErrBusy     = errors.New("archive job or volume is busy")
	ErrBlocked  = errors.New("copy requires reconciliation before retry")
)

type Placement struct {
	VolumeID    string
	Barcode     string
	BudgetBytes int64
}

type JobRequest struct {
	ID        string
	Policy    string
	SourceRef string
	Bytes     int64
	SHA256    string
	Copies    [2]Placement
	Receipt   ReceiptBinding
}

type CopyProgress struct {
	Copy        int    `json:"copy"`
	VolumeID    string `json:"volume_id"`
	Barcode     string `json:"barcode"`
	BudgetBytes int64  `json:"budget_bytes"`
	Stage       string `json:"stage"`
	AttemptID   string `json:"attempt_id,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

type JobProgress struct {
	Policy       string         `json:"policy_version"`
	Copies       []CopyProgress `json:"copies"`
	Confirmation State          `json:"confirmation"`
}

type jobReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// RegisterMedia sets an initial capacity snapshot. Existing balances cannot be
// reset by registering a volume again.
func (s *Service) RegisterMedia(ctx context.Context, v Volume, total, maintenance int64, pool, mediaType string) error {
	if v == nil || v.ID() == "" || v.Barcode() == "" || maintenance < 0 || maintenance >= total {
		return errors.New("identified medium and valid capacity are required")
	}
	if err := v.Verify(); err != nil {
		return err
	}
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO cryophase1.media(volume_id,barcode,total_bytes,maintenance_bytes,pool_id)
			SELECT $1,$2,$3,$4,id FROM cryophase1.storage_pools WHERE id=$5 AND media_type=$6
			ON CONFLICT(volume_id) DO UPDATE SET barcode=EXCLUDED.barcode
			WHERE media.barcode=EXCLUDED.barcode AND media.total_bytes=EXCLUDED.total_bytes
			  AND media.maintenance_bytes=EXCLUDED.maintenance_bytes AND media.pool_id=EXCLUDED.pool_id`,
			v.ID(), v.Barcode(), total, maintenance, pool, mediaType)
		if err == nil && tag.RowsAffected() != 1 {
			return errors.New("media capacity, identity or pool differs from registration, or target pool media type does not match")
		}
		return err
	})
}

// Admit reserves both media in one transaction. The caller supplies the
// per-copy overhead budget, including index, catalog and end-of-tape margin.
func (s *Service) Admit(ctx context.Context, req JobRequest) error {
	if req.Policy == "" {
		req.Policy = DefaultPolicy
	}
	if err := req.validate(); err != nil {
		return err
	}
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		return admitJob(ctx, tx, req, false)
	})
}

func (req JobRequest) validate() error {
	if req.Receipt != (ReceiptBinding{}) {
		if err := req.Receipt.validate(); err != nil {
			return err
		}
	}
	sum, err := hex.DecodeString(req.SHA256)
	if !uuidPattern.MatchString(req.ID) || req.SourceRef == "" || req.Bytes < 0 ||
		req.Bytes == math.MaxInt64 || err != nil || len(sum) != 32 || hex.EncodeToString(sum) != req.SHA256 {
		return errors.New("valid job UUID, source reference, size and lowercase SHA-256 are required")
	}
	if !placementName.MatchString(req.Policy) {
		return errors.New("valid policy version required")
	}
	return nil
}

func admitJob(ctx context.Context, tx pgx.Tx, req JobRequest, pinned bool) error {
	policy, err := loadPolicy(ctx, tx, req.Policy, true)
	if err != nil {
		return err
	}
	count := policy.TargetCopies()
	for _, p := range req.Copies[:count] {
		if p.VolumeID == "" || p.Barcode == "" || p.BudgetBytes <= req.Bytes {
			return fmt.Errorf("%w: identified media and per-copy budget required for policy %s", ErrCapacity, policy.ID)
		}
	}
	if count == 2 && (req.Copies[0].VolumeID == req.Copies[1].VolumeID || req.Copies[0].Barcode == req.Copies[1].Barcode) {
		return errors.New("copies require distinct media")
	}
	tag, err := tx.Exec(ctx, `INSERT INTO cryophase1.jobs(id,source_ref,bytes,digest,policy_version)
		VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, req.ID, req.SourceRef, req.Bytes, req.SHA256, req.Policy)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		var ref, digest, storedPolicy string
		var size int64
		if err := tx.QueryRow(ctx, "SELECT source_ref,bytes,digest,policy_version FROM cryophase1.jobs WHERE id=$1 FOR UPDATE", req.ID).Scan(&ref, &size, &digest, &storedPolicy); err != nil {
			return err
		}
		copies, err := readCopies(ctx, tx, req.ID)
		if err != nil {
			return err
		}
		if ref != req.SourceRef || size != req.Bytes || digest != req.SHA256 || storedPolicy != req.Policy || len(copies) != count {
			return errors.New("job UUID already has a different request")
		}
		for i, c := range copies {
			if req.Copies[i] != (Placement{c.VolumeID, c.Barcode, c.BudgetBytes}) {
				return errors.New("job UUID already has a different placement")
			}
		}
		if err := checkReceiptBinding(ctx, tx, req.ID, req.Receipt); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE cryophase1.jobs SET source_ref=source_ref WHERE id=$1", req.ID)
		return err
	}
	if policy.Retired && !pinned {
		return fmt.Errorf("policy version %s is retired for new bindings", policy.ID)
	}
	targets := [2]string{policy.FirstPool, policy.SecondPool}
	order := []int{0, 1}[:count]
	if count == 2 && req.Copies[0].VolumeID > req.Copies[1].VolumeID {
		slices.Reverse(order)
	}
	for _, i := range order {
		p := req.Copies[i]
		pool := targets[i]
		var limit int64
		if err := tx.QueryRow(ctx, "SELECT max_copy_bytes FROM cryophase1.storage_pools WHERE id=$1 FOR SHARE", pool).Scan(&limit); err != nil {
			return err
		}
		if p.BudgetBytes > limit {
			return fmt.Errorf("%w: pool %s requires %d bytes including overhead; limit %d", ErrObjectTooLarge, pool, p.BudgetBytes, limit)
		}
	}
	for _, i := range order {
		p := req.Copies[i]
		pool := targets[i]
		tag, err := tx.Exec(ctx, `UPDATE cryophase1.media m SET reserved_bytes=m.reserved_bytes+$3
			FROM cryophase1.storage_pools sp WHERE m.volume_id=$1 AND m.barcode=$2 AND m.pool_id=$4 AND sp.id=m.pool_id
			AND $3 <= m.total_bytes-GREATEST(m.maintenance_bytes,sp.maintenance_bytes)-m.reserved_bytes-m.charged_bytes`,
			p.VolumeID, p.Barcode, p.BudgetBytes, pool)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("%w: %s (pool %s, need %d bytes)", ErrCapacity, p.Barcode, pool, p.BudgetBytes)
		}
		if _, err = tx.Exec(ctx, `INSERT INTO cryophase1.jobs_copies(job_id,copy,volume_id,budget)
			VALUES ($1,$2,$3,$4)`, req.ID, i+1, p.VolumeID, p.BudgetBytes); err != nil {
			return err
		}
	}
	return insertReceiptBinding(ctx, tx, req.ID, req.Receipt)
}

func readCopies(ctx context.Context, db jobReader, id string) ([]CopyProgress, error) {
	rows, err := db.Query(ctx, `SELECT c.copy,c.volume_id,m.barcode,c.budget,c.stage,
		COALESCE(c.attempt_id::text,''),COALESCE(c.reason,'')
		FROM cryophase1.jobs_copies c JOIN cryophase1.media m USING(volume_id)
		WHERE c.job_id=$1 ORDER BY c.copy`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var copies []CopyProgress
	for rows.Next() {
		var c CopyProgress
		if err := rows.Scan(&c.Copy, &c.VolumeID, &c.Barcode, &c.BudgetBytes, &c.Stage, &c.AttemptID, &c.Reason); err != nil {
			return nil, err
		}
		copies = append(copies, c)
	}
	return copies, rows.Err()
}

func (s *Service) Job(ctx context.Context, id string) (JobProgress, error) {
	if !uuidPattern.MatchString(id) {
		return JobProgress{}, errors.New("valid job UUID required")
	}
	db, err := s.primary(ctx)
	if err != nil {
		return JobProgress{}, err
	}
	defer db.Close(ctx)
	copies, err := readCopies(ctx, db, id)
	if err != nil {
		return JobProgress{}, err
	}
	if len(copies) == 0 {
		return JobProgress{}, pgx.ErrNoRows
	}
	progress := JobProgress{Copies: copies}
	if err := db.QueryRow(ctx, "SELECT policy_version FROM cryophase1.jobs WHERE id=$1", id).Scan(&progress.Policy); err != nil {
		return JobProgress{}, err
	}
	progress.Confirmation, err = s.readState(ctx, db, id)
	if errors.Is(err, pgx.ErrNoRows) {
		progress.Confirmation.TargetCopies = len(copies)
		err = nil
	}
	return progress, err
}

type OpenSource func(context.Context, string) (io.ReadCloser, error)

// WorkCopy is dispatched separately from admission. A disconnected worker
// leaves an attempt record; only a proven committed replica can advance it.
// Hardware fencing and failed-write capacity reconciliation belong to the HAL.
func (s *Service) WorkCopy(ctx context.Context, r Replica, v Volume, open OpenSource) error {
	if err := r.validate(v); err != nil {
		return err
	}
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	for _, lock := range []string{"job:" + r.ObjectID, "volume:" + v.ID()} {
		var locked bool
		if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1,0))", lock).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return ErrBusy
		}
	}
	copies, err := readCopies(ctx, db, r.ObjectID)
	if err != nil {
		return err
	}
	if len(copies) < r.Copy {
		return errors.New("copy not admitted by this job policy")
	}
	c := copies[r.Copy-1]
	if c.VolumeID != v.ID() || c.Barcode != v.Barcode() {
		return errors.New("medium does not match reserved placement")
	}
	if r.Copy == 2 && copies[0].Stage != "CATALOGED" {
		return errors.New("primary copy and its catalog must complete first")
	}
	if c.Stage == "BLOCKED" {
		return fmt.Errorf("%w: %s", ErrBlocked, c.Reason)
	}
	if c.Stage == "WRITING" {
		path, _, _, _, err := lookup(ctx, db, v, r)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && path != copyPath(r, c.AttemptID)) {
			return s.blockUnknown(ctx, db, r, c.AttemptID)
		} else if err != nil {
			return err
		}
		if err := chargeCopy(ctx, db, r, c); err != nil {
			return err
		}
		c.Stage = "COMMITTED"
	}
	if c.Stage == "RESERVED" {
		if open == nil {
			return errors.New("source resolver is required")
		}
		var ref, digest string
		var size int64
		if err := db.QueryRow(ctx, "SELECT source_ref,bytes,digest FROM cryophase1.jobs WHERE id=$1", r.ObjectID).Scan(&ref, &size, &digest); err != nil {
			return err
		}
		source, err := open(ctx, ref)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			waitErr := syncTransaction(ctx, db, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `UPDATE cryophase1.jobs_copies SET reason='source is currently unavailable',
					retry_after=clock_timestamp() + interval '5 seconds'
					WHERE job_id=$1 AND copy=$2 AND stage='RESERVED'`, r.ObjectID, r.Copy)
				return err
			})
			return errors.Join(err, waitErr)
		}
		defer source.Close()
		c.AttemptID = randomID()
		if err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "UPDATE cryophase1.jobs_copies SET stage='WRITING',attempt_id=$3,reason=NULL,retry_after=NULL WHERE job_id=$1 AND copy=$2 AND stage='RESERVED'", r.ObjectID, r.Copy, c.AttemptID)
			return err
		}); err != nil {
			return err
		}
		if err := writeCopy(ctx, db, v, r, source, size, digest, c.AttemptID); err != nil {
			return err
		}
		if err := chargeCopy(ctx, db, r, c); err != nil {
			return err
		}
		c.Stage = "COMMITTED"
	}
	if c.Stage == "COMMITTED" {
		if err := writeCatalog(ctx, db, v, r); err != nil {
			return err
		}
		if err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "UPDATE cryophase1.jobs_copies SET stage='CATALOGED' WHERE job_id=$1 AND copy=$2 AND stage='COMMITTED'", r.ObjectID, r.Copy)
			return err
		}); err != nil {
			return err
		}
	}
	if r.Copy == len(copies) {
		return protect(ctx, db, r.ObjectID)
	}
	return nil
}

func (s *Service) blockUnknown(ctx context.Context, db *database, r Replica, attempt string) error {
	const reason = "previous attempt has no confirmed replica; physical usage is unknown"
	err := syncTransaction(ctx, db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "UPDATE cryophase1.jobs_copies SET stage='BLOCKED',reason=$4 WHERE job_id=$1 AND copy=$2 AND attempt_id=$3 AND stage='WRITING'", r.ObjectID, r.Copy, attempt, reason)
		return err
	})
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: %s", ErrBlocked, reason)
}

func chargeCopy(ctx context.Context, db *database, r Replica, c CopyProgress) error {
	return syncTransaction(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE cryophase1.jobs_copies SET stage='COMMITTED' WHERE job_id=$1 AND copy=$2 AND attempt_id=$3 AND stage='WRITING'
			AND EXISTS (SELECT 1 FROM cryophase1.replicas WHERE object_id=$1 AND copy=$2 AND volume_id=$4 AND path=$5)`,
			r.ObjectID, r.Copy, c.AttemptID, c.VolumeID, copyPath(r, c.AttemptID))
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("copy attempt changed before capacity settlement")
		}
		_, err = tx.Exec(ctx, "UPDATE cryophase1.media SET reserved_bytes=reserved_bytes-$2,charged_bytes=charged_bytes+$2 WHERE volume_id=$1", c.VolumeID, c.BudgetBytes)
		return err
	})
}

// WorkNext finds the next runnable copy on this worker's mounted media.
// WorkCopy revalidates the placement and claims it before touching the volume.
func (s *Service) WorkNext(ctx context.Context, volumes []Volume, open OpenSource) (bool, error) {
	if len(volumes) == 0 {
		return false, nil
	}
	byID := make(map[string]Volume, len(volumes))
	var ids []string
	for _, v := range volumes {
		byID[v.ID()] = v
		ids = append(ids, v.ID())
	}
	db, err := s.primary(ctx)
	if err != nil {
		return false, err
	}
	var r Replica
	var volumeID string
	err = db.QueryRow(ctx, `SELECT c.job_id::text,c.copy,c.volume_id
		FROM cryophase1.jobs_copies c
		LEFT JOIN cryophase1.objects o ON o.id=c.job_id
		WHERE c.volume_id=ANY($1) AND (c.retry_after IS NULL OR c.retry_after <= clock_timestamp())
		AND (c.stage IN ('RESERVED','WRITING','COMMITTED')
		  OR (c.stage='CATALOGED' AND o.publication IS NULL AND NOT EXISTS (
		    SELECT 1 FROM cryophase1.jobs_copies next WHERE next.job_id=c.job_id AND next.copy>c.copy)))
		AND (c.copy=1 OR EXISTS (SELECT 1 FROM cryophase1.jobs_copies p
		  WHERE p.job_id=c.job_id AND p.copy=1 AND p.stage='CATALOGED'))
		ORDER BY c.copy DESC,c.job_id LIMIT 1`, ids).Scan(&r.ObjectID, &r.Copy, &volumeID)
	db.Close(context.Background())
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, s.WorkCopy(ctx, r, byID[volumeID], open)
}
