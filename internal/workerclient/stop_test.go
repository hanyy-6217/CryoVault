package workerclient

import (
	"context"
	"errors"
	"testing"

	"cryovault/internal/safety"
)

type drainFunc func(context.Context, safety.Fence) (safety.Confirmation, error)

func (f drainFunc) DrainStop(ctx context.Context, fence safety.Fence) (safety.Confirmation, error) {
	return f(ctx, fence)
}

type ackRecorder struct {
	ControlStore
	ack *safety.Confirmation
}

func (r *ackRecorder) AcknowledgeStop(_ context.Context, _ string, ack safety.Confirmation) error {
	r.ack = &ack
	return nil
}

func TestDrainNeverPromotesUnverifiedEvidence(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fence := safety.Fence{Incarnation: "inc-a", Epoch: 4}
	worker := safety.WorkerIdentity{Node: "node-a", Worker: "tape", Session: "session-a"}
	valid := safety.Confirmation{Fence: fence, Worker: worker, QueueDrained: true}
	anotherSession := valid
	anotherSession.Worker.Session = "obsolete"
	oldEpoch := valid
	oldEpoch.Fence.Epoch--
	isolationClaim := valid
	isolationClaim.PhysicallyFenced = true
	for _, scenario := range []struct {
		name     string
		evidence safety.Confirmation
		rpcErr   error
		want     error
	}{
		{"correct session", valid, nil, nil},
		{"wrong session", anotherSession, nil, safety.ErrMismatch},
		{"old epoch", oldEpoch, nil, safety.ErrMismatch},
		{"unverified physical isolation", isolationClaim, nil, safety.ErrMismatch},
		{"unknown RPC result", valid, context.DeadlineExceeded, context.DeadlineExceeded},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &ackRecorder{}
			c := Coordinator{Control: store}
			endpoint := drainFunc(func(context.Context, safety.Fence) (safety.Confirmation, error) {
				return scenario.evidence, scenario.rpcErr
			})
			err := c.drainOne(ctx, "halt-1", fence, worker, endpoint)
			if !errors.Is(err, scenario.want) || (store.ack != nil) != (scenario.want == nil) {
				t.Fatalf("got persisted=%+v err=%v, expected err=%v", store.ack, err, scenario.want)
			}
		})
	}
}
