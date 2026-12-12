package safety

import (
	"context"
	"time"
)

type InspectedRecoveryApprover struct {
	Principal       string `json:"principal"`
	SignerKeySHA256 string `json:"signer_key_sha256,omitempty"`
}

// RecoveryInspection describes the current etcd authority, not the FDB mirror
// or the observed readiness of the Worker fleet.
type RecoveryInspection struct {
	AuthorityState        State                        `json:"authority_state"`
	Status                string                       `json:"status"`
	Request               RecoveryRequest              `json:"request"`
	Approvers             [2]InspectedRecoveryApprover `json:"approvers"`
	PermitSignerRevision  string                       `json:"permit_signer_revision,omitempty"`
	CurrentSignerRevision string                       `json:"current_signer_revision,omitempty"`
	CommittedState        *State                       `json:"committed_state,omitempty"`
}

// InspectRecovery reads the permit, result, current state and signer registry
// in one etcd transaction. Historical results are not valid to reopen the mirror.
func (s *EtcdStops) InspectRecovery(ctx context.Context, id string) (RecoveryInspection, error) {
	view, err := s.loadRecoveryView(ctx, id, true)
	if err != nil {
		return RecoveryInspection{}, err
	}
	if view.permitKV.Mod == "" {
		return RecoveryInspection{}, ErrDenied
	}
	permit := view.record.Permit
	report := RecoveryInspection{
		AuthorityState: view.state, Request: permit.Request,
		PermitSignerRevision: view.record.SignerRevision, CurrentSignerRevision: view.signerRevision,
	}
	for i, approval := range permit.Approvals {
		report.Approvers[i] = InspectedRecoveryApprover{Principal: approval.Approver,
			SignerKeySHA256: approval.SignerKeySHA256}
	}
	switch {
	case view.result != (RecoveryResult{}):
		report.CommittedState = &view.result.State
		report.Status = "superseded"
		if view.result.State == view.state {
			report.Status = "committed"
		}
	case view.state != (State{Fence: permit.Request.Fence, Mode: Halted}) ||
		view.record.SignerRevision != view.signerRevision:
		report.Status = "superseded"
	case time.Now().Unix() >= permit.Request.ExpiresAt:
		report.Status = "expired"
	default:
		report.Status = "pending"
	}
	return report, nil
}
