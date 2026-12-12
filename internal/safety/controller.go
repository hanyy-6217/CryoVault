// Package safety implements the command admission and stop acknowledgement rules
// for CV-020. The control and mirror readers are separate consistency boundaries.
package safety

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Mode string

const (
	Running          Mode = "RUNNING"
	DrainScheduling  Mode = "DRAIN_SCHEDULING"
	HaltImmediate    Mode = "HALT_IMMEDIATE"
	Halted           Mode = "HALTED"
	Maintenance      Mode = "MAINTENANCE"
	RecoveryReadonly Mode = "RECOVERY_READONLY"
)

type Action string

const (
	Schedule Action = "SCHEDULE"
	Upload   Action = "UPLOAD"
	Load     Action = "LOAD"
	Read     Action = "READ"
	Write    Action = "WRITE"
	Destroy  Action = "DESTROY"
)

var (
	ErrUnavailable = errors.New("safety state unavailable")
	ErrMismatch    = errors.New("safety state mismatch")
	ErrDenied      = errors.New("operation denied by safety mode")
	ErrExpired     = errors.New("operation safety deadline expired")
	ErrConflict    = errors.New("stop command conflicts with durable state")
)

// Fence binds admission to a cluster incarnation and a durable Stop Epoch.
type Fence struct {
	Incarnation string
	Epoch       uint64
}

type State struct {
	Fence Fence
	Mode  Mode
}

// Admission binds an already authorized operation to its safety fence and local deadline.
// Protection and device-specific guards still apply after this check.
type Admission struct {
	OperationID string
	Fence       Fence
	Action      Action
	Deadline    time.Time
}

type Reader interface {
	// ReadSafety must return current authoritative state, independently of watches.
	ReadSafety(context.Context) (State, error)
}

// Check is invoked immediately before dispatch. A mode change after a successful
// check still requires the stop/ACK or physical isolation protocol.
func Check(ctx context.Context, control, mirror Reader, request Admission, clock func() time.Time) error {
	if request.OperationID == "" || request.Fence.Incarnation == "" || !knownAction(request.Action) {
		return ErrDenied
	}
	if !clock().Before(request.Deadline) {
		return ErrExpired
	}
	reflected, err := mirror.ReadSafety(ctx)
	if err != nil {
		return fmt.Errorf("%w: mirror: %w", ErrUnavailable, err)
	}
	current, err := control.ReadSafety(ctx)
	if err != nil {
		return fmt.Errorf("%w: control: %w", ErrUnavailable, err)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if current != reflected || current.Fence != request.Fence {
		return ErrMismatch
	}
	// Restricted maintenance and recovery run via separate, scoped permits.
	if current.Mode != Running {
		return ErrDenied
	}
	if !clock().Before(request.Deadline) {
		return ErrExpired
	}
	return nil
}

func knownAction(action Action) bool {
	switch action {
	case Schedule, Upload, Load, Read, Write:
		return true
	default:
		return false
	}
}

// StopCommand carries the identity and input that a durable CAS must record together.
type StopCommand struct {
	ID     string
	Actor  string
	Reason string
	Fence  Fence
	Target Mode
}

type StopResult struct {
	Command StopCommand
	State   State
}

// PlanStop calculates a monotonic, idempotent stop transition. The backing store
// must compare the state and record the new state and command receipt atomically.
// The caller authenticates the actor before requesting a transition.
func PlanStop(current State, command StopCommand, prior *StopResult) (StopResult, error) {
	if command.ID == "" || command.Actor == "" || command.Reason == "" {
		return StopResult{}, ErrDenied
	}
	if command.Target != DrainScheduling && command.Target != HaltImmediate {
		return StopResult{}, ErrDenied
	}
	if prior != nil {
		if prior.Command != command {
			return StopResult{}, ErrConflict
		}
		return *prior, nil
	}
	if current.Fence.Incarnation == "" || command.Fence != current.Fence ||
		current.Fence.Epoch == ^uint64(0) {
		return StopResult{}, ErrConflict
	}
	if current.Mode != Running && (current.Mode != DrainScheduling || command.Target != HaltImmediate) {
		return StopResult{}, ErrDenied
	}
	next := current
	next.Fence.Epoch++
	next.Mode = command.Target
	return StopResult{Command: command, State: next}, nil
}

type Confirmation struct {
	Worker           WorkerIdentity
	Fence            Fence
	QueueDrained     bool
	PhysicallyFenced bool
}

// WorkerIdentity identifies one execution unit even when worker display names repeat.
type WorkerIdentity struct {
	Node, Worker, Session string
}

// CompleteHalt requires current evidence for every worker in the durable stop roster.
// The caller CASes the returned state against the same stop epoch and roster.
func CompleteHalt(state State, roster []WorkerIdentity, confirmations []Confirmation) (State, error) {
	if state.Mode != HaltImmediate || state.Fence.Incarnation == "" || len(roster) == 0 {
		return State{}, ErrDenied
	}
	confirmed := make(map[WorkerIdentity]bool, len(confirmations))
	for _, evidence := range confirmations {
		if evidence.Fence == state.Fence && (evidence.QueueDrained || evidence.PhysicallyFenced) {
			confirmed[evidence.Worker] = true
		}
	}
	seen := make(map[WorkerIdentity]bool, len(roster))
	for _, worker := range roster {
		if worker.Node == "" || worker.Worker == "" || worker.Session == "" || seen[worker] {
			return State{}, fmt.Errorf("%w: invalid stop roster entry %+v", ErrDenied, worker)
		}
		if !confirmed[worker] {
			return State{}, fmt.Errorf("%w: worker %+v lacks current stop evidence", ErrDenied, worker)
		}
		seen[worker] = true
	}
	state.Mode = Halted
	return state, nil
}
