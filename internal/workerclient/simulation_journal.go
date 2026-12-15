package workerclient

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/operation"
	"cryovault/internal/safety"
)

var ErrSimulationOutcomeUnknown = errors.New("simulated command needs outcome reconciliation")

// InvokeJournaled persists the intention to dispatch before sending a
// simulated command. A lost RPC result keeps the operation unknown across
// process replacement. The same journal must be retained for the operation's
// lifetime. A saved receipt only reports the outcome of the prior RPC.
func (s *SimulationSession) InvokeJournaled(ctx context.Context, journal operation.Journal, control registeredAdmission, mirror safety.Reader,
	admission safety.Admission, duration time.Duration) (operation.Outcome, error) {
	ms := duration.Milliseconds()
	if ms <= 0 || ms > int64(^uint32(0)) || control == nil || mirror == nil {
		return operation.Outcome{}, safety.ErrDenied
	}
	// Bind the business request to the logical Worker and fence. Do not
	// make a new process session or a renewed deadline change its identity.
	binding := struct {
		Node, Worker   string
		Role           workerpb.DeviceKind
		Fence          safety.Fence
		Action         safety.Action
		DurationMillis int64
	}{s.id.Node, s.id.Worker, s.kind, admission.Fence, admission.Action, ms}
	encoded, err := json.Marshal(binding)
	if err != nil {
		return operation.Outcome{}, err
	}
	intent := operation.Intent{ID: admission.OperationID, Fingerprint: fmt.Sprintf("%x", sha256.Sum256(encoded))}
	outcome, err := journal.Lookup(intent)
	if !errors.Is(err, operation.ErrAbsent) {
		return priorSimulationOutcome(outcome, err)
	}
	if !validSimulationCommand(admission.OperationID, ms) {
		return operation.Outcome{}, safety.ErrDenied
	}
	if err := s.checkAdmission(ctx, control, mirror, admission); err != nil {
		return operation.Outcome{}, err
	}
	outcome, first, err := journal.Begin(intent)
	if err != nil || !first {
		return priorSimulationOutcome(outcome, err)
	}
	if err := s.Invoke(ctx, control, mirror, admission, duration); err != nil {
		return outcome, errors.Join(ErrSimulationOutcomeUnknown, err)
	}
	acknowledged := operation.Outcome{State: operation.Succeeded, Evidence: "simulator-rpc-confirmed"}
	resolved, err := journal.Resolve(intent, acknowledged)
	if err != nil {
		return outcome, errors.Join(ErrSimulationOutcomeUnknown, err)
	}
	return resolved, nil
}

func priorSimulationOutcome(outcome operation.Outcome, err error) (operation.Outcome, error) {
	if err == nil && outcome.State == operation.Unknown {
		return outcome, ErrSimulationOutcomeUnknown
	}
	return outcome, err
}
