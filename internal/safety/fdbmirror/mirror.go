//go:build foundationdb && cgo

// Package fdbmirror persists the safety admission mirror in FoundationDB.
package fdbmirror

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"cryovault/internal/safety"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

const (
	transactionTimeout = 3 * time.Second
	maxAttempts        = 4
	maxStateBytes      = 512
)

var clusterID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

// Mirror is the FoundationDB safety_admission record for one configured cluster.
// The caller keeps the FDB database open for the mirror's lifetime.
// A separate installation or recovery authority initializes the record and any
// return to RUNNING. ReconcileStop only mirrors restrictive states.
type Mirror struct {
	db      fdb.Database
	cluster string
	key     fdb.Key
}

func New(db fdb.Database, cluster string) (*Mirror, error) {
	if db == (fdb.Database{}) {
		return nil, fmt.Errorf("missing FDB database handle")
	}
	if !clusterID.MatchString(cluster) {
		return nil, fmt.Errorf("invalid safety mirror cluster identity")
	}
	return &Mirror{db: db, cluster: cluster, key: tuple.Tuple{"safety_admission", cluster}.Pack()}, nil
}

// ReadSafety uses a normal FDB read transaction with a bounded deadline and
// implements safety.Reader for dispatch admission.
func (m *Mirror) ReadSafety(ctx context.Context) (safety.State, error) {
	ctx, cancel := context.WithTimeout(ctx, transactionTimeout)
	defer cancel()
	tr, done, err := m.transaction(ctx)
	if err != nil {
		return safety.State{}, unavailable(err)
	}
	defer done()
	state, err := m.read(tr)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return safety.State{}, unavailable(ctxErr)
	}
	if err != nil {
		return safety.State{}, unavailable(err)
	}
	return state, nil
}

// ReconcileStop reads authority before opening the FDB transaction. Concurrent
// FDB mirror writes conflict, and a stale authority observation cannot regress a
// newer mirror. Command admission independently re-reads live authority.
func (m *Mirror) ReconcileStop(ctx context.Context, authority safety.Reader) (safety.State, error) {
	if authority == nil {
		return safety.State{}, safety.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, transactionTimeout)
	defer cancel()
	observed, err := authority.ReadSafety(ctx)
	if err != nil {
		return safety.State{}, unavailable(err)
	}
	if !validState(observed) || !isStop(observed.Mode) {
		return safety.State{}, safety.ErrDenied
	}

	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = m.commitStop(ctx, observed)
		if err == nil {
			return observed, nil
		}
		if errors.Is(err, safety.ErrConflict) {
			return safety.State{}, err
		}
		var cause fdb.Error
		if !errors.As(err, &cause) || (cause.Code != 1020 && cause.Code != 1021) {
			break
		}
	}
	return safety.State{}, unavailable(err)
}

func (m *Mirror) commitStop(ctx context.Context, next safety.State) error {
	tr, done, err := m.transaction(ctx)
	if err != nil {
		return err
	}
	defer done()
	current, err := m.read(tr)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		return err
	}
	if current == next {
		return nil
	}
	if !advance(current, next) {
		return safety.ErrConflict
	}
	tr.Set(m.key, encode(next))
	if err := tr.Commit().Get(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("safety mirror commit outcome needs reconciliation: %w: %w", ctxErr, err)
		}
		return err
	}
	return nil
}

func (m *Mirror) transaction(ctx context.Context) (fdb.Transaction, func(), error) {
	if err := ctx.Err(); err != nil {
		return fdb.Transaction{}, nil, err
	}
	tr, err := m.db.CreateTransaction()
	if err != nil {
		return fdb.Transaction{}, nil, err
	}
	stop := context.AfterFunc(ctx, tr.Cancel)
	done := func() {
		stop()
		tr.Cancel()
	}
	deadline, _ := ctx.Deadline()
	if err := tr.Options().SetTimeout(max(1, time.Until(deadline).Milliseconds())); err != nil {
		done()
		return fdb.Transaction{}, nil, err
	}
	return tr, done, nil
}

func (m *Mirror) read(tr fdb.Transaction) (safety.State, error) {
	raw, err := tr.Get(m.key).Get()
	if err != nil {
		return safety.State{}, err
	}
	return decode(raw)
}

func advance(current, next safety.State) bool {
	if current.Fence.Incarnation != next.Fence.Incarnation || !isStop(next.Mode) ||
		current.Mode == safety.RecoveryReadonly || current.Mode == safety.Maintenance {
		return false
	}
	if current.Fence.Epoch == next.Fence.Epoch {
		return current.Mode == safety.HaltImmediate && next.Mode == safety.Halted
	}
	if current.Fence.Epoch > next.Fence.Epoch {
		return false
	}
	// This reconciler never relaxes a locally recorded stop. A higher-epoch
	// drain can replace RUNNING or DRAIN, but not a more restrictive halt.
	return next.Mode != safety.DrainScheduling || current.Mode == safety.Running || current.Mode == safety.DrainScheduling
}

func isStop(mode safety.Mode) bool {
	return mode == safety.DrainScheduling || mode == safety.HaltImmediate || mode == safety.Halted
}

func validState(state safety.State) bool {
	switch state.Mode {
	case safety.Running, safety.DrainScheduling, safety.HaltImmediate, safety.Halted, safety.Maintenance, safety.RecoveryReadonly:
		return len(state.Fence.Incarnation) > 0 && len(state.Fence.Incarnation) <= 128
	default:
		return false
	}
}

func encode(state safety.State) []byte {
	return tuple.Tuple{state.Fence.Incarnation, state.Fence.Epoch, string(state.Mode)}.Pack()
}

func decode(raw []byte) (safety.State, error) {
	if len(raw) == 0 || len(raw) > maxStateBytes {
		return safety.State{}, errors.New("missing or oversized safety_admission record")
	}
	parts, err := unpack(raw)
	if err != nil || len(parts) != 3 {
		return safety.State{}, errors.New("invalid safety_admission tuple")
	}
	incarnation, incarnationOK := parts[0].(string)
	mode, modeOK := parts[2].(string)
	var epoch uint64
	switch amount := parts[1].(type) {
	case int64:
		if amount < 0 {
			return safety.State{}, errors.New("negative safety_admission epoch")
		}
		epoch = uint64(amount)
	case uint64:
		epoch = amount
	default:
		return safety.State{}, errors.New("invalid safety_admission epoch")
	}
	state := safety.State{Fence: safety.Fence{Incarnation: incarnation, Epoch: epoch}, Mode: safety.Mode(mode)}
	if !incarnationOK || !modeOK || !validState(state) {
		return safety.State{}, errors.New("invalid safety_admission identity or mode")
	}
	return state, nil
}

func unpack(raw []byte) (parts tuple.Tuple, err error) {
	// The 7.4.8 binding can panic on a truncated string or integer operand.
	defer func() {
		if recover() != nil {
			parts, err = nil, errors.New("invalid safety_admission tuple payload")
		}
	}()
	return tuple.Unpack(raw)
}

func unavailable(err error) error {
	return fmt.Errorf("%w: FDB safety mirror: %w", safety.ErrUnavailable, err)
}
