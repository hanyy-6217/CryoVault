package safety

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// Bound the finalization read and CAS below the standard etcd transaction
// operation limit, including state, receipt, and roster comparisons.
const maxStopWorkers = 64

type stopRoster struct {
	CommandID string
	Fence     Fence
	Workers   []WorkerIdentity
}

func validWorker(worker WorkerIdentity) bool {
	return etcdIdentity.MatchString(worker.Node) && etcdIdentity.MatchString(worker.Worker) &&
		etcdIdentity.MatchString(worker.Session)
}

func workerKey(worker WorkerIdentity) string {
	return worker.Node + "/" + worker.Worker + "/" + worker.Session
}

func normalizeRoster(workers []WorkerIdentity) ([]WorkerIdentity, error) {
	if len(workers) == 0 || len(workers) > maxStopWorkers {
		return nil, fmt.Errorf("%w: invalid stop roster size", ErrDenied)
	}
	normalized := slices.Clone(workers)
	for _, worker := range normalized {
		if !validWorker(worker) {
			return nil, fmt.Errorf("%w: invalid stop worker identity", ErrDenied)
		}
	}
	slices.SortFunc(normalized, func(a, b WorkerIdentity) int {
		return strings.Compare(workerKey(a), workerKey(b))
	})
	for index := 1; index < len(normalized); index++ {
		if normalized[index-1] == normalized[index] {
			return nil, fmt.Errorf("%w: duplicate worker session in stop roster", ErrDenied)
		}
	}
	return normalized, nil
}

func (s *EtcdStops) rosterKey(stopID string) string {
	return s.prefix + "halts/" + stopID + "/roster"
}

func (s *EtcdStops) ackKey(stopID string, worker WorkerIdentity) string {
	return s.prefix + "halts/" + stopID + "/ack/" + workerKey(worker)
}

func readRoster(kv gatewayKV, stop StopResult) (stopRoster, error) {
	if kv.Mod == "" {
		return stopRoster{}, ErrConflict
	}
	var roster stopRoster
	if json.Unmarshal(kv.Value, &roster) != nil || roster.CommandID != stop.Command.ID ||
		roster.Fence != stop.State.Fence || stop.State.Mode != HaltImmediate {
		return stopRoster{}, fmt.Errorf("%w: invalid scoped halt roster", ErrUnavailable)
	}
	normalized, err := normalizeRoster(roster.Workers)
	if err != nil || !slices.Equal(normalized, roster.Workers) {
		return stopRoster{}, fmt.Errorf("%w: invalid durable stop roster membership", ErrUnavailable)
	}
	return roster, nil
}

// ApplyScopedHalt atomically records a HALT_IMMEDIATE transition, its receipt,
// and the complete roster of authorized worker sessions. The caller must first
// obtain this roster from the authoritative Worker inventory and authorize the
// actor. Reordering the same sessions is an equivalent replay.
func (s *EtcdStops) ApplyScopedHalt(ctx context.Context, command StopCommand, roster []WorkerIdentity) (StopResult, error) {
	if command.Target != HaltImmediate {
		return StopResult{}, ErrDenied
	}
	normalized, err := normalizeRoster(roster)
	if err != nil {
		return StopResult{}, err
	}
	return s.applyStop(ctx, command, normalized)
}

// RequestRegisteredHalt uses the durable Worker roster. A replay uses the
// frozen roster recorded by the original stop, even if registration later changes.
func (s *EtcdStops) RequestRegisteredHalt(ctx context.Context, command StopCommand) (StopResult, error) {
	if command.Target != HaltImmediate || !etcdIdentity.MatchString(command.ID) {
		return StopResult{}, ErrDenied
	}
	records, err := s.view(ctx, s.prefix+"state", s.prefix+"commands/"+command.ID,
		s.rosterKey(command.ID), s.workerRegistryKey())
	if err != nil {
		return StopResult{}, err
	}
	current, err := stateFromKV(records[0])
	if err != nil {
		return StopResult{}, err
	}
	if records[1].Mod != "" {
		prior, err := stopFromKV(records[1], command.ID, current)
		if err != nil {
			return StopResult{}, err
		}
		if prior.Command != command {
			return StopResult{}, ErrConflict
		}
		if _, err := readRoster(records[2], prior); err != nil {
			return StopResult{}, err
		}
		return prior, nil
	}
	if current.Fence != command.Fence {
		return StopResult{}, ErrConflict
	}
	registry, err := readWorkerRegistration(records[3], current.Fence.Incarnation)
	if err != nil {
		return StopResult{}, err
	}
	// ApplyScopedHalt compares this roster with the registry again, and
	// includes the registry revision in the same CAS as the new stop.
	return s.ApplyScopedHalt(ctx, command, registry.Sessions)
}

type haltSnapshot struct {
	state   State
	roster  stopRoster
	keys    []string
	records []gatewayKV
}

// loadHalt checks state, originating command, roster, and any requested ACKs in
// one linearizable etcd transaction. The caller may CAS the observed revisions.
func (s *EtcdStops) loadHalt(ctx context.Context, stopID string, fence Fence, ackKeys ...string) (haltSnapshot, error) {
	if !etcdIdentity.MatchString(stopID) || fence.Incarnation == "" {
		return haltSnapshot{}, ErrDenied
	}
	keys := append([]string{s.prefix + "state", s.prefix + "commands/" + stopID, s.rosterKey(stopID)}, ackKeys...)
	kvs, err := s.view(ctx, keys...)
	if err != nil {
		return haltSnapshot{}, err
	}
	current, err := stateFromKV(kvs[0])
	if err != nil {
		return haltSnapshot{}, err
	}
	if current.Fence != fence || (current.Mode != HaltImmediate && current.Mode != Halted) || kvs[1].Mod == "" {
		return haltSnapshot{}, ErrConflict
	}
	result, err := stopFromKV(kvs[1], stopID, current)
	if err != nil {
		return haltSnapshot{}, err
	}
	if result.State.Fence != current.Fence {
		return haltSnapshot{}, ErrConflict
	}
	roster, err := readRoster(kvs[2], result)
	if err != nil {
		return haltSnapshot{}, err
	}
	return haltSnapshot{state: current, roster: roster, keys: keys, records: kvs}, nil
}

func (snapshot haltSnapshot) revisions() []gatewayCompare {
	out := make([]gatewayCompare, len(snapshot.keys))
	for i, key := range snapshot.keys {
		out[i] = revisionOf(key, snapshot.records[i])
	}
	return out
}

func validAck(ack Confirmation) bool {
	return validWorker(ack.Worker) && (ack.QueueDrained || ack.PhysicallyFenced)
}

func readAck(kv gatewayKV, worker WorkerIdentity, fence Fence) (Confirmation, error) {
	if kv.Mod == "" {
		return Confirmation{}, fmt.Errorf("%w: worker %+v has no durable stop acknowledgement", ErrDenied, worker)
	}
	var record Confirmation
	if json.Unmarshal(kv.Value, &record) != nil || record.Worker != worker ||
		record.Fence != fence || !validAck(record) {
		return Confirmation{}, fmt.Errorf("%w: invalid durable stop acknowledgement", ErrUnavailable)
	}
	return record, nil
}

// AcknowledgeStop durably records one worker session's evidence. The caller
// must authenticate its source and verify queue drain or physical fencing.
func (s *EtcdStops) AcknowledgeStop(ctx context.Context, stopID string, ack Confirmation) error {
	if !validAck(ack) || !etcdIdentity.MatchString(stopID) {
		return ErrDenied
	}
	key := s.ackKey(stopID, ack.Worker)
	encoded, _ := json.Marshal(ack)
	for attempt := 0; attempt < 3; attempt++ {
		snapshot, err := s.loadHalt(ctx, stopID, ack.Fence, key)
		if err != nil {
			return err
		}
		if !slices.Contains(snapshot.roster.Workers, ack.Worker) {
			return ErrDenied
		}
		if stored := snapshot.records[3]; stored.Mod != "" {
			original, err := readAck(stored, ack.Worker, ack.Fence)
			if err != nil {
				return err
			}
			if original != ack {
				return ErrConflict
			}
			return nil
		}
		if snapshot.state.Mode != HaltImmediate {
			return ErrDenied
		}
		ok, err := s.putCAS(ctx, snapshot.revisions(), gatewayPut{Key: []byte(key), Value: encoded})
		if err != nil || ok {
			return err
		}
	}
	return ErrConflict
}

// FinalizeHalt verifies every durable roster member and CASes HALTED at the
// unchanged Stop Epoch. A lost commit reply can be reconciled with the same
// stop ID and fence, including after a process restart.
func (s *EtcdStops) FinalizeHalt(ctx context.Context, stopID string, fence Fence) (State, error) {
	for attempt := 0; attempt < 3; attempt++ {
		initial, err := s.loadHalt(ctx, stopID, fence)
		if err != nil {
			return State{}, err
		}
		members := initial.roster.Workers
		ackKeys := make([]string, len(members))
		for i, worker := range members {
			ackKeys[i] = s.ackKey(stopID, worker)
		}
		snapshot, err := s.loadHalt(ctx, stopID, fence, ackKeys...)
		if err != nil {
			return State{}, err
		}
		if snapshot.records[2].Mod != initial.records[2].Mod {
			return State{}, ErrConflict
		}
		acks := make([]Confirmation, len(members))
		for i, worker := range members {
			if acks[i], err = readAck(snapshot.records[i+3], worker, fence); err != nil {
				return State{}, err
			}
		}
		transition := snapshot.state
		transition.Mode = HaltImmediate
		halted, err := CompleteHalt(transition, members, acks)
		if err != nil {
			return State{}, err
		}
		if snapshot.state == halted {
			return halted, nil
		}
		state, _ := json.Marshal(halted)
		ok, err := s.putCAS(ctx, snapshot.revisions(), gatewayPut{Key: []byte(snapshot.keys[0]), Value: state})
		if err != nil {
			return State{}, err
		}
		if ok {
			return halted, nil
		}
	}
	return State{}, ErrConflict
}
