package safety

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
)

type registeredWorkers struct {
	Incarnation string
	Sessions    []WorkerIdentity
}

func (s *EtcdStops) workerRegistryKey() string { return s.prefix + "worker-registry" }

func readWorkerRegistration(record gatewayKV, incarnation string) (registeredWorkers, error) {
	if record.Mod == "" {
		return registeredWorkers{}, ErrDenied
	}
	var registry registeredWorkers
	if json.Unmarshal(record.Value, &registry) != nil || registry.Incarnation == "" {
		return registeredWorkers{}, fmt.Errorf("%w: invalid durable Worker registry", ErrUnavailable)
	}
	if registry.Incarnation != incarnation {
		return registeredWorkers{}, ErrConflict
	}
	normalized, err := normalizeRoster(registry.Sessions)
	if err != nil || !slices.Equal(normalized, registry.Sessions) {
		return registeredWorkers{}, fmt.Errorf("%w: invalid durable Worker registry sessions", ErrUnavailable)
	}
	return registry, nil
}

// RegisterWorkerSessions adds authenticated sessions to the current authority.
// It is called before those sessions become eligible for dispatch. Reachability
// does not remove a session, and automatic replacement preserves the original
// session until an independent retirement protocol can verify its fencing.
func (s *EtcdStops) RegisterWorkerSessions(ctx context.Context, fence Fence, sessions []WorkerIdentity) error {
	normalized, err := normalizeRoster(sessions)
	if err != nil {
		return err
	}
	stateKey, registryKey := s.prefix+"state", s.workerRegistryKey()
	for range 3 {
		records, err := s.view(ctx, stateKey, registryKey)
		if err != nil {
			return err
		}
		current, err := stateFromKV(records[0])
		if err != nil {
			return err
		}
		if current.Mode != Running || current.Fence != fence {
			return ErrConflict
		}
		registered := registeredWorkers{Incarnation: fence.Incarnation}
		if records[1].Mod != "" {
			registered, err = readWorkerRegistration(records[1], fence.Incarnation)
			if err != nil {
				return err
			}
		}
		merged := slices.Clone(registered.Sessions)
		for _, session := range normalized {
			if !slices.Contains(merged, session) {
				merged = append(merged, session)
			}
		}
		merged, err = normalizeRoster(merged)
		if err != nil {
			return err
		}
		if slices.Equal(merged, registered.Sessions) {
			return nil
		}
		registered.Sessions = merged
		encoded, _ := json.Marshal(registered)
		ok, err := s.putCAS(ctx, []gatewayCompare{
			revisionOf(stateKey, records[0]), revisionOf(registryKey, records[1]),
		}, gatewayPut{Key: []byte(registryKey), Value: encoded})
		if err != nil || ok {
			return err
		}
	}
	return ErrConflict
}

// ReadRegisteredWorkers returns the current incarnation's durable sessions.
// It does not treat health checks, missing endpoints, or leases as retirement.
func (s *EtcdStops) ReadRegisteredWorkers(ctx context.Context) ([]WorkerIdentity, error) {
	records, err := s.view(ctx, s.prefix+"state", s.workerRegistryKey())
	if err != nil {
		return nil, err
	}
	current, err := stateFromKV(records[0])
	if err != nil {
		return nil, err
	}
	registered, err := readWorkerRegistration(records[1], current.Fence.Incarnation)
	if err != nil {
		return nil, err
	}
	return registered.Sessions, nil
}

// CheckRegisteredWorker checks the running state and session membership at
// one linearizable read point just before dispatch.
func (s *EtcdStops) CheckRegisteredWorker(ctx context.Context, fence Fence, session WorkerIdentity) error {
	if !validWorker(session) {
		return ErrDenied
	}
	records, err := s.view(ctx, s.prefix+"state", s.workerRegistryKey())
	if err != nil {
		return err
	}
	current, err := stateFromKV(records[0])
	if err != nil {
		return err
	}
	if current.Fence != fence {
		return ErrMismatch
	}
	if current.Mode != Running {
		return ErrDenied
	}
	registry, err := readWorkerRegistration(records[1], fence.Incarnation)
	if err != nil {
		return err
	}
	if !slices.Contains(registry.Sessions, session) {
		return ErrDenied
	}
	return nil
}
