//go:build foundationdb && cgo

package fdbmirror

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"cryovault/internal/safety"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

// RecoveryAuthority returns a durable receipt only for the currently effective
// recovery transition, never just a RUNNING status or an unconsumed permit.
type RecoveryAuthority interface {
	ReadRecovery(context.Context, string) (safety.RecoveryResult, error)
}

// ReconcileRecovery publishes a verified recovery in the mirror. It requires the
// exact preceding HALTED fence and writes an immutable receipt with RUNNING in
// the same FDB transaction. Dispatch must still consult the live authority.
func (m *Mirror) ReconcileRecovery(ctx context.Context, authority RecoveryAuthority, recoveryID string) (safety.State, error) {
	if authority == nil || !clusterID.MatchString(recoveryID) {
		return safety.State{}, safety.ErrDenied
	}
	ctx, cancel := context.WithTimeout(ctx, transactionTimeout)
	defer cancel()
	result, err := authority.ReadRecovery(ctx, recoveryID)
	if err != nil {
		return safety.State{}, err
	}
	if !validRecovery(m.cluster, recoveryID, result) {
		return safety.State{}, safety.ErrMismatch
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return safety.State{}, err
	}
	digest := sha256.Sum256(encoded)
	key := fdb.Key(tuple.Tuple{"safety_admission_recovery", m.cluster,
		result.State.Fence.Incarnation, result.State.Fence.Epoch}.Pack())

	committed := false
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = m.commitRecovery(ctx, key, digest[:], result)
		if err == nil {
			committed = true
			break
		}
		if errors.Is(err, safety.ErrConflict) {
			return safety.State{}, err
		}
		var cause fdb.Error
		if !errors.As(err, &cause) || (cause.Code != 1020 && cause.Code != 1021) {
			break
		}
	}
	if !committed {
		return safety.State{}, unavailable(err)
	}
	// A new stop may have won in etcd while FDB was committing. Do not report
	// usable recovery based on the earlier read; dispatch also checks both.
	confirmed, err := authority.ReadRecovery(ctx, recoveryID)
	if err != nil {
		return safety.State{}, err
	}
	if confirmed != result {
		return safety.State{}, safety.ErrConflict
	}
	return result.State, nil
}

func validRecovery(cluster, id string, result safety.RecoveryResult) bool {
	from, to := result.Request.Fence, result.State.Fence
	return result.Request.Scope == cluster && result.Request.ID == id &&
		clusterID.MatchString(result.Request.StopID) && result.State.Mode == safety.Running &&
		validState(result.State) && from.Incarnation == to.Incarnation && from.Epoch < ^uint64(0) &&
		to.Epoch == from.Epoch+1
}

func (m *Mirror) commitRecovery(ctx context.Context, receiptKey fdb.Key, digest []byte,
	result safety.RecoveryResult) error {
	tr, done, err := m.transaction(ctx)
	if err != nil {
		return err
	}
	defer done()
	current, err := m.read(tr)
	if err != nil {
		return err
	}
	existing, err := tr.Get(receiptKey).Get()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if current == result.State {
		if bytes.Equal(digest, existing) {
			return nil
		}
		return safety.ErrConflict
	}
	expected := safety.State{Fence: result.Request.Fence, Mode: safety.Halted}
	if current != expected || existing != nil {
		return safety.ErrConflict
	}
	tr.Set(m.key, encode(result.State))
	tr.Set(receiptKey, digest)
	if err := tr.Commit().Get(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return errors.Join(ctxErr, err)
		}
		return err
	}
	return nil
}
