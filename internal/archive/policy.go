package archive

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
)

const (
	DefaultPool   = "phase1-default"
	DefaultPolicy = "phase1-dual-v1"
)

var (
	ErrObjectTooLarge = errors.New("object exceeds the single-volume size limit")
	placementName     = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$")
)

type StoragePool struct {
	ID                 string `json:"pool_id"`
	MediaType          string `json:"media_type"`
	MaxCopyBytes       int64  `json:"max_copy_bytes"`
	MaintenanceBytes   int64  `json:"maintenance_bytes"`
	AcceptsNewPolicies bool   `json:"accepts_new_policies"`
}

type PolicyVersion struct {
	ID         string `json:"policy_version"`
	FirstPool  string `json:"first_pool"`
	SecondPool string `json:"second_pool,omitempty"`
	Retired    bool   `json:"retired"`
}

func (p PolicyVersion) TargetCopies() int {
	if p.SecondPool == "" {
		return 1
	}
	return 2
}

type policyReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func loadPolicy(ctx context.Context, db policyReader, id string, lock bool) (PolicyVersion, error) {
	p := PolicyVersion{ID: id}
	query := "SELECT first_pool,COALESCE(second_pool,''),retired FROM cryophase1.policy_versions WHERE id=$1"
	if lock {
		query += " FOR SHARE"
	}
	err := db.QueryRow(ctx, query, id).Scan(&p.FirstPool, &p.SecondPool, &p.Retired)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, fmt.Errorf("unknown policy version %q", id)
	}
	return p, err
}

func activePolicy(ctx context.Context, tx pgx.Tx, id string) (PolicyVersion, error) {
	p, err := loadPolicy(ctx, tx, id, true)
	if err == nil && p.Retired {
		err = fmt.Errorf("policy version %s is retired for new bindings", id)
	}
	return p, err
}

func (s *Service) Policy(ctx context.Context, id string) (PolicyVersion, error) {
	db, err := s.primary(ctx)
	if err != nil {
		return PolicyVersion{}, err
	}
	defer db.Close(ctx)
	return loadPolicy(ctx, db, id, false)
}

func (s *Service) Pool(ctx context.Context, id string) (StoragePool, error) {
	db, err := s.primary(ctx)
	if err != nil {
		return StoragePool{}, err
	}
	defer db.Close(ctx)
	p := StoragePool{ID: id}
	err = db.QueryRow(ctx, `SELECT media_type,max_copy_bytes,maintenance_bytes,accepts_new_policies
		FROM cryophase1.storage_pools WHERE id=$1`, id).
		Scan(&p.MediaType, &p.MaxCopyBytes, &p.MaintenanceBytes, &p.AcceptsNewPolicies)
	return p, err
}

func (s *Service) CreatePool(ctx context.Context, p StoragePool) error {
	if !placementName.MatchString(p.ID) || !placementName.MatchString(p.MediaType) ||
		p.MaxCopyBytes <= 0 || p.MaintenanceBytes < 0 {
		return errors.New("pool requires a valid ID, media type, copy size limit and maintenance reserve")
	}
	return s.changePlacementConfig(ctx, func(tx pgx.Tx) error {
		if err := lockPlacementID(ctx, tx, "pool", p.ID); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO cryophase1.storage_pools(id,media_type,max_copy_bytes,maintenance_bytes)
			VALUES($1,$2,$3,$4) ON CONFLICT(id) DO UPDATE SET id=EXCLUDED.id
			WHERE (storage_pools.media_type,storage_pools.max_copy_bytes)=(EXCLUDED.media_type,EXCLUDED.max_copy_bytes)`,
			p.ID, p.MediaType, p.MaxCopyBytes, p.MaintenanceBytes)
		if err == nil && tag.RowsAffected() != 1 {
			err = errors.New("pool placement rules are immutable; choose a new pool ID")
		}
		return err
	})
}

func (s *Service) UpdatePool(ctx context.Context, id string, maintenance *int64, acceptsNew *bool) error {
	if (maintenance != nil && *maintenance < 0) || !placementName.MatchString(id) || (maintenance == nil && acceptsNew == nil) {
		return errors.New("pool and nonnegative maintenance reserve are required")
	}
	return s.changePlacementConfig(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE cryophase1.storage_pools SET maintenance_bytes=COALESCE($2,maintenance_bytes),accepts_new_policies=COALESCE($3,accepts_new_policies) WHERE id=$1`,
			id, maintenance, acceptsNew)
		if err == nil && tag.RowsAffected() != 1 {
			err = pgx.ErrNoRows
		}
		return err
	})
}

func (s *Service) CreatePolicy(ctx context.Context, p PolicyVersion, mode string) error {
	if mode != "ASYNC" {
		return errors.New("only ASYNC policy versions are implemented")
	}
	if !placementName.MatchString(p.ID) || !placementName.MatchString(p.FirstPool) ||
		(p.SecondPool != "" && !placementName.MatchString(p.SecondPool)) {
		return errors.New("policy version and one or two valid target pool IDs are required")
	}
	return s.changePlacementConfig(ctx, func(tx pgx.Tx) error {
		// Serialize first creation with retries of the same definition.
		if err := lockPlacementID(ctx, tx, "policy", p.ID); err != nil {
			return err
		}
		var first, second string
		err := tx.QueryRow(ctx, "SELECT first_pool,COALESCE(second_pool,'') FROM cryophase1.policy_versions WHERE id=$1", p.ID).Scan(&first, &second)
		if err == nil {
			if first != p.FirstPool || second != p.SecondPool {
				return errors.New("policy placement is immutable; choose a new policy version")
			}
			_, err = tx.Exec(ctx, "UPDATE cryophase1.policy_versions SET id=id WHERE id=$1", p.ID)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		pools := []string{p.FirstPool}
		if p.SecondPool != "" && p.SecondPool != p.FirstPool {
			pools = append(pools, p.SecondPool)
		}
		rows, err := tx.Query(ctx, `SELECT id,accepts_new_policies FROM cryophase1.storage_pools
			WHERE id=ANY($1) ORDER BY id FOR SHARE`, pools)
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			var id string
			var accepts bool
			if err := rows.Scan(&id, &accepts); err != nil {
				rows.Close()
				return err
			}
			if !accepts {
				rows.Close()
				return fmt.Errorf("pool %s is closed to new policies", id)
			}
			count++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if count != len(pools) {
			return errors.New("policy references an unknown storage pool")
		}
		_, err = tx.Exec(ctx, `INSERT INTO cryophase1.policy_versions(id,first_pool,second_pool)
			VALUES($1,$2,NULLIF($3,''))`, p.ID, p.FirstPool, p.SecondPool)
		return err
	})
}

func (s *Service) RetirePolicy(ctx context.Context, id string) error {
	if id == DefaultPolicy {
		return errors.New("the default compatibility policy cannot be retired")
	}
	return s.changePlacementConfig(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE cryophase1.policy_versions SET retired=true WHERE id=$1", id)
		if err == nil && tag.RowsAffected() != 1 {
			err = pgx.ErrNoRows
		}
		return err
	})
}

func (s *Service) DeletePool(ctx context.Context, id string) error {
	if id == DefaultPool {
		return errors.New("the default compatibility pool cannot be deleted")
	}
	return s.deletePlacement(ctx, "pool", id, "DELETE FROM cryophase1.storage_pools WHERE id=$1")
}

func (s *Service) DeletePolicy(ctx context.Context, id string) error {
	if id == DefaultPolicy {
		return errors.New("the default compatibility policy cannot be deleted")
	}
	return s.deletePlacement(ctx, "policy", id, "DELETE FROM cryophase1.policy_versions WHERE id=$1 AND retired")
}

func lockPlacementID(ctx context.Context, tx pgx.Tx, kind, id string) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", kind+":"+id); err != nil {
		return err
	}
	var deleted bool
	err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM cryophase1.placement_tombstones WHERE kind=$1 AND id=$2)", kind, id).Scan(&deleted)
	if err == nil && deleted {
		return fmt.Errorf("deleted %s ID %s cannot be reused", kind, id)
	}
	return err
}

func (s *Service) deletePlacement(ctx context.Context, kind, id, deleteSQL string) error {
	return s.changePlacementConfig(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", kind+":"+id); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, deleteSQL, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			_, err = tx.Exec(ctx, "INSERT INTO cryophase1.placement_tombstones(kind,id) VALUES($1,$2)", kind, id)
			return err
		}
		var deleted bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM cryophase1.placement_tombstones WHERE kind=$1 AND id=$2)", kind, id).Scan(&deleted); err != nil {
			return err
		}
		if !deleted {
			return fmt.Errorf("%s must exist and policies must be retired before deletion", kind)
		}
		return nil
	})
}

func (s *Service) changePlacementConfig(ctx context.Context, work func(pgx.Tx) error) error {
	db, err := s.primary(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	return syncTransaction(ctx, db, work)
}
