package safety

import (
	"context"
	"fmt"
	"slices"
)

// Inspection reports authority state and the observed receipt of each
// frozen session. A nil acknowledgment indicates evidence has not arrived.
type Inspection struct {
	State          State              `json:"state"`
	StopID         string             `json:"stop_id,omitempty"`
	SessionsSource string             `json:"sessions_source"`
	Sessions       []InspectedSession `json:"sessions"`
}

type InspectedSession struct {
	Worker         WorkerIdentity `json:"worker"`
	Acknowledgment *Confirmation  `json:"acknowledgment,omitempty"`
}

// Inspect is read-only. With a Stop ID it obtains the accepted stop's
// sessions and their receipts in the same etcd read transaction.
func (s *EtcdStops) Inspect(ctx context.Context, stopID string) (Inspection, error) {
	if stopID == "" {
		records, err := s.view(ctx, s.prefix+"state", s.workerRegistryKey())
		if err != nil {
			return Inspection{}, err
		}
		state, err := stateFromKV(records[0])
		if err != nil {
			return Inspection{}, err
		}
		report := Inspection{State: state, SessionsSource: "uninitialized_registry", Sessions: []InspectedSession{}}
		if records[1].Mod != "" {
			registry, err := readWorkerRegistration(records[1], state.Fence.Incarnation)
			if err != nil {
				return Inspection{}, err
			}
			report.SessionsSource = "registry"
			for _, worker := range registry.Sessions {
				report.Sessions = append(report.Sessions, InspectedSession{Worker: worker})
			}
		}
		return report, nil
	}
	if !etcdIdentity.MatchString(stopID) {
		return Inspection{}, ErrDenied
	}
	current, err := s.ReadSafety(ctx)
	if err != nil {
		return Inspection{}, err
	}
	first, err := s.loadHalt(ctx, stopID, current.Fence)
	if err != nil {
		return Inspection{}, err
	}
	keys := make([]string, len(first.roster.Workers))
	for i, worker := range first.roster.Workers {
		keys[i] = s.ackKey(stopID, worker)
	}
	final, err := s.loadHalt(ctx, stopID, current.Fence, keys...)
	if err != nil {
		return Inspection{}, err
	}
	if !slices.Equal(first.roster.Workers, final.roster.Workers) {
		return Inspection{}, ErrConflict
	}
	report := Inspection{State: final.state, StopID: stopID, SessionsSource: "frozen_stop", Sessions: make([]InspectedSession, len(keys))}
	for i, worker := range final.roster.Workers {
		item := InspectedSession{Worker: worker}
		record := final.records[3+i]
		if record.Mod != "" {
			ack, err := readAck(record, worker, final.state.Fence)
			if err != nil {
				return Inspection{}, err
			}
			item.Acknowledgment = &ack
		} else if final.state.Mode == Halted {
			return Inspection{}, fmt.Errorf("%w: halted state has an incomplete stop receipt", ErrUnavailable)
		}
		report.Sessions[i] = item
	}
	return report, nil
}
