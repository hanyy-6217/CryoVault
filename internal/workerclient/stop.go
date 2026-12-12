package workerclient

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cryovault/internal/safety"
)

// ControlStore is the durable stop authority.
type ControlStore interface {
	safety.Reader
	ApplyScopedHalt(context.Context, safety.StopCommand, []safety.WorkerIdentity) (safety.StopResult, error)
	AcknowledgeStop(context.Context, string, safety.Confirmation) error
	FinalizeHalt(context.Context, string, safety.Fence) (safety.State, error)
}

// StopMirror mirrors restrictive authoritative states. It cannot restore RUNNING.
type StopMirror interface {
	ReconcileStop(context.Context, safety.Reader) (safety.State, error)
}

// DrainEndpoint addresses one authenticated worker session from the stop roster.
type DrainEndpoint interface {
	DrainStop(context.Context, safety.Fence) (safety.Confirmation, error)
}

type Coordinator struct {
	Control ControlStore
	Mirror  StopMirror
}

// Halt accepts the scoped stop, drains sessions in parallel, and persists only
// queue-drain proof matching the requested session and epoch. It does not infer
// physical isolation from RPC errors. The roster is selected by the caller's
// authenticated worker registry and is immutable in etcd after acceptance.
//
// On an error, a nonzero result is the last durable state this call confirmed for
// the requested stop. A retry uses the original stop ID and roster.
func (c Coordinator) Halt(ctx context.Context, command safety.StopCommand, roster []safety.WorkerIdentity,
	workers map[safety.WorkerIdentity]DrainEndpoint) (safety.State, error) {
	if c.Control == nil || c.Mirror == nil {
		return safety.State{}, safety.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	accepted, err := c.Control.ApplyScopedHalt(ctx, command, roster)
	if err != nil {
		return safety.State{}, err
	}
	last := accepted.State
	deadline, _ := ctx.Deadline()
	check, finishCheck := context.WithTimeout(ctx, min(time.Until(deadline)/4, time.Second))
	current, err := c.Control.ReadSafety(check)
	finishCheck()
	if err != nil {
		// The stop is already durable. Close reachable entrances even if
		// etcd fails after acceptance. Persisting an ACK still requires the
		// authority to revalidate the exact stop and worker scope.
		return last, errors.Join(err, c.drain(ctx, command.ID, last.Fence, roster, workers))
	}
	if current.Fence != last.Fence || (current.Mode != safety.HaltImmediate && current.Mode != safety.Halted) {
		return last, safety.ErrConflict
	}

	var drainErr error
	if current.Mode == safety.HaltImmediate {
		// A failed mirror update blocks new dispatch, but must not keep an
		// accepted stop from closing the worker's own entrance.
		mirrorResult := make(chan error, 1)
		go func() {
			_, err := c.Mirror.ReconcileStop(ctx, c.Control)
			mirrorResult <- err
		}()
		drainErr = c.drain(ctx, command.ID, last.Fence, roster, workers)
		drainErr = errors.Join(drainErr, <-mirrorResult)
	}
	final, err := c.Control.FinalizeHalt(ctx, command.ID, last.Fence)
	if err != nil {
		return last, errors.Join(err, drainErr)
	}
	if final.Fence != last.Fence || final.Mode != safety.Halted {
		return last, safety.ErrMismatch
	}
	mirrored, err := c.Mirror.ReconcileStop(ctx, c.Control)
	if err != nil {
		return final, err
	}
	if mirrored != final {
		return final, safety.ErrMismatch
	}
	return final, nil
}

func (c Coordinator) drain(ctx context.Context, stopID string, fence safety.Fence,
	roster []safety.WorkerIdentity, workers map[safety.WorkerIdentity]DrainEndpoint) error {
	finished := make(chan error, len(roster))
	for _, worker := range roster {
		endpoint := workers[worker]
		go func() {
			finished <- c.drainOne(ctx, stopID, fence, worker, endpoint)
		}()
	}
	outcomes := make([]error, 0, len(roster))
	for range roster {
		outcomes = append(outcomes, <-finished)
	}
	return errors.Join(outcomes...)
}

func (c Coordinator) drainOne(ctx context.Context, stopID string, fence safety.Fence,
	worker safety.WorkerIdentity, endpoint DrainEndpoint) error {
	if endpoint == nil {
		return fmt.Errorf("%w: worker %+v has no drain endpoint", safety.ErrUnavailable, worker)
	}
	evidence, err := endpoint.DrainStop(ctx, fence)
	if err != nil {
		return fmt.Errorf("drain worker %+v: %w", worker, err)
	}
	if evidence.Fence != fence || evidence.Worker != worker || !evidence.QueueDrained || evidence.PhysicallyFenced {
		return fmt.Errorf("%w: invalid queue-drain evidence from worker %+v", safety.ErrMismatch, worker)
	}
	return c.Control.AcknowledgeStop(ctx, stopID, evidence)
}
