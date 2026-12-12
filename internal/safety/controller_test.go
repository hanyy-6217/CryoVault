package safety

import (
	"context"
	"errors"
	"testing"
	"time"
)

type readFunc func(context.Context) (State, error)

func (f readFunc) ReadSafety(ctx context.Context) (State, error) { return f(ctx) }

func reading(state State) readFunc {
	return func(context.Context) (State, error) { return state, nil }
}

func TestAdmissionFailsClosed(t *testing.T) {
	fence := Fence{Incarnation: "cluster-a", Epoch: 8}
	running := State{Fence: fence, Mode: Running}
	stale := State{Fence: Fence{Incarnation: fence.Incarnation, Epoch: fence.Epoch - 1}, Mode: Running}
	otherCluster := State{Fence: Fence{Incarnation: "cluster-old", Epoch: fence.Epoch}, Mode: Running}
	now := time.Unix(1, 0)
	admission := Admission{OperationID: "recall-1", Fence: fence, Action: Read, Deadline: now.Add(time.Second)}
	broken := readFunc(func(context.Context) (State, error) { return State{}, errors.New("partition") })

	for _, tc := range []struct {
		name            string
		control, mirror readFunc
		expected        error
	}{
		{"normal running", reading(running), reading(running), nil},
		{"stale mirror", reading(running), reading(stale), ErrMismatch},
		{"wrong incarnation", reading(otherCluster), reading(otherCluster), ErrMismatch},
		{"control unavailable", broken, reading(running), ErrUnavailable},
		{"FDB mirror unavailable", reading(running), broken, ErrUnavailable},
		{"drain blocks new reads", reading(State{Fence: fence, Mode: DrainScheduling}), reading(State{Fence: fence, Mode: DrainScheduling}), ErrDenied},
		{"unknown mode", reading(State{Fence: fence, Mode: "FUTURE"}), reading(State{Fence: fence, Mode: "FUTURE"}), ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := Check(context.Background(), tc.control, tc.mirror, admission, func() time.Time { return now })
			if !errors.Is(got, tc.expected) {
				t.Fatalf("got %v, want %v", got, tc.expected)
			}
		})
	}
	destruction := admission
	destruction.Action = Destroy
	if err := Check(context.Background(), reading(running), reading(running), destruction, func() time.Time { return now }); !errors.Is(err, ErrDenied) {
		t.Fatalf("destruction without Volume Guard authorization: got %v", err)
	}
	current := running
	laggingMirror := readFunc(func(context.Context) (State, error) {
		current = State{Fence: Fence{Incarnation: fence.Incarnation, Epoch: fence.Epoch + 1}, Mode: HaltImmediate}
		return running, nil
	})
	latest := readFunc(func(context.Context) (State, error) { return current, nil })
	if err := Check(context.Background(), latest, laggingMirror, admission, func() time.Time { return now }); !errors.Is(err, ErrMismatch) {
		t.Fatalf("stop committed during mirror read: got %v", err)
	}

	late := readFunc(func(context.Context) (State, error) {
		now = admission.Deadline
		return running, nil
	})
	if err := Check(context.Background(), reading(running), late, admission, func() time.Time { return now }); !errors.Is(err, ErrExpired) {
		t.Fatalf("deadline on return: got %v", err)
	}
}

func TestStopReceiptAndAcknowledgements(t *testing.T) {
	running := State{Fence: Fence{Incarnation: "cluster-a", Epoch: 5}, Mode: Running}
	stop := StopCommand{
		ID: "stop-1", Actor: "admin-a", Reason: "device check", Fence: running.Fence, Target: DrainScheduling,
	}
	drain, err := PlanStop(running, stop, nil)
	if err != nil || drain.State.Mode != DrainScheduling || drain.State.Fence.Epoch != 6 {
		t.Fatalf("invalid drain: %v, %v", drain, err)
	}
	replay, err := PlanStop(drain.State, stop, &drain)
	if err != nil || replay != drain {
		t.Fatalf("invalid replay: %v, %v", replay, err)
	}
	stop.Reason = "different scope"
	if _, err := PlanStop(drain.State, stop, &drain); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed command replay: got %v", err)
	}
	if _, err := PlanStop(drain.State, stop, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale CAS: got %v", err)
	}

	halt := StopCommand{ID: "stop-2", Actor: "admin-a", Reason: "stop", Fence: drain.State.Fence, Target: HaltImmediate}
	stopping, err := PlanStop(drain.State, halt, nil)
	if err != nil || stopping.State.Fence.Epoch != 7 {
		t.Fatalf("invalid escalation: %v, %v", stopping, err)
	}
	if _, err := PlanStop(stopping.State, StopCommand{ID: "resume", Actor: "admin-a", Reason: "resume",
		Fence: stopping.State.Fence, Target: Running}, nil); !errors.Is(err, ErrDenied) {
		t.Fatalf("implicit resume: got %v", err)
	}

	roster := []WorkerIdentity{{Node: "node-a", Worker: "tape", Session: "session-1"},
		{Node: "node-b", Worker: "tape", Session: "session-2"}}
	confirmations := []Confirmation{
		{Worker: roster[0], Fence: stopping.State.Fence, QueueDrained: true},
		{Worker: roster[1], Fence: drain.State.Fence, QueueDrained: true},
	}
	if _, err := CompleteHalt(stopping.State, roster, confirmations); !errors.Is(err, ErrDenied) {
		t.Fatalf("stale acknowledgement: got %v", err)
	}
	staleSession := roster[1]
	staleSession.Session = "previous"
	confirmations[1] = Confirmation{Worker: staleSession, Fence: stopping.State.Fence, QueueDrained: true}
	if _, err := CompleteHalt(stopping.State, roster, confirmations); !errors.Is(err, ErrDenied) {
		t.Fatalf("stale worker session: got %v", err)
	}
	if _, err := CompleteHalt(stopping.State, []WorkerIdentity{roster[0], roster[0]}, confirmations); !errors.Is(err, ErrDenied) {
		t.Fatalf("duplicate roster entry: got %v", err)
	}
	confirmations[1] = Confirmation{Worker: roster[1], Fence: stopping.State.Fence, PhysicallyFenced: true}
	halted, err := CompleteHalt(stopping.State, roster, confirmations)
	if err != nil || halted.Mode != Halted || halted.Fence != stopping.State.Fence {
		t.Fatalf("invalid final halt: %v, %v", halted, err)
	}
}
