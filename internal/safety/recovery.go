package safety

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const maxRecoveryValidity = 10 * time.Minute

// RecoveryRequest binds a global RUNNING transition to the configured cluster,
// the exact preceding scoped stop, and evidence verified by the caller.
// ExpiresAt is a Unix timestamp in seconds.
type RecoveryRequest struct {
	ID, StopID, Scope                     string
	Fence                                 Fence
	DeviceSHA256, UnknownOperationsSHA256 string
	Reason                                string
	ExpiresAt                             int64
}

// RecoveryApproval is an authenticated principal's approval of the exact
// request. The caller verifies the principal and approval before calling.
type RecoveryApproval struct {
	Approver        string
	Request         RecoveryRequest
	SignerKeySHA256 string `json:",omitempty"`
}

type RecoveryPermit struct {
	Request   RecoveryRequest
	Approvals [2]RecoveryApproval
}

type RecoveryResult struct {
	Request RecoveryRequest
	State   State
}

type recoveryRecord struct {
	Permit               RecoveryPermit
	HaltedRevisionSHA256 string
	SignerRevision       string `json:",omitempty"`
}

func (s *EtcdStops) signerRegistryKey() string { return s.prefix + "recovery-signers" }

func signerRevision(guard gatewayCompare) string {
	if guard.Mod == "0" {
		return ""
	}
	return guard.Mod
}

type recoveryView struct {
	permitKey, resultKey string
	record               recoveryRecord
	result               RecoveryResult
	permitKV             gatewayKV
	state                State
	signerRevision       string
}

func isSHA256(digest string) bool {
	if len(digest) != 2*sha256.Size {
		return false
	}
	bytes, err := hex.DecodeString(digest)
	return err == nil && hex.EncodeToString(bytes) == digest
}

func (s *EtcdStops) validRecovery(req RecoveryRequest) bool {
	return validRecoveryRequest(req, s.cluster)
}

func validRecoveryRequest(req RecoveryRequest, scope string) bool {
	return etcdIdentity.MatchString(req.ID) && etcdIdentity.MatchString(req.StopID) &&
		etcdIdentity.MatchString(scope) && req.Scope == scope &&
		req.Fence.Incarnation != "" && len(req.Fence.Incarnation) <= 128 &&
		utf8.ValidString(req.Fence.Incarnation) && req.Fence.Epoch < ^uint64(0) &&
		isSHA256(req.DeviceSHA256) && isSHA256(req.UnknownOperationsSHA256) &&
		len(req.Reason) <= 512 && strings.TrimSpace(req.Reason) != "" && utf8.ValidString(req.Reason) &&
		req.ExpiresAt > 0
}

func recoveryApprovals(req RecoveryRequest, approvals [2]RecoveryApproval) ([2]RecoveryApproval, error) {
	signed := approvals[0].SignerKeySHA256 != "" || approvals[1].SignerKeySHA256 != ""
	if approvals[0].Approver == approvals[1].Approver ||
		(signed && approvals[0].SignerKeySHA256 == approvals[1].SignerKeySHA256) {
		return [2]RecoveryApproval{}, ErrDenied
	}
	for _, approval := range approvals {
		if !etcdIdentity.MatchString(approval.Approver) || approval.Request != req ||
			(signed && !isSHA256(approval.SignerKeySHA256)) {
			return [2]RecoveryApproval{}, ErrDenied
		}
	}
	if approvals[0].Approver > approvals[1].Approver {
		approvals[0], approvals[1] = approvals[1], approvals[0]
	}
	return approvals, nil
}

func (req RecoveryRequest) runningState() State {
	return State{Fence: Fence{Incarnation: req.Fence.Incarnation, Epoch: req.Fence.Epoch + 1}, Mode: Running}
}

func (s *EtcdStops) readRecoveryView(ctx context.Context, id string) (recoveryView, error) {
	view, err := s.loadRecoveryView(ctx, id, false)
	if err != nil {
		return recoveryView{}, err
	}
	if view.result != (RecoveryResult{}) && view.result.State != view.state {
		return recoveryView{}, ErrConflict
	}
	return view, nil
}

func (s *EtcdStops) loadRecoveryView(ctx context.Context, id string, inspectSigners bool) (recoveryView, error) {
	if !etcdIdentity.MatchString(id) {
		return recoveryView{}, ErrDenied
	}
	prefix := s.prefix + "recovery/" + id + "/"
	view := recoveryView{permitKey: prefix + "permit", resultKey: prefix + "result"}
	keys := []string{s.prefix + "state", view.permitKey, view.resultKey}
	if inspectSigners {
		keys = append(keys, s.signerRegistryKey())
	}
	kvs, err := s.view(ctx, keys...)
	if err != nil {
		return recoveryView{}, err
	}
	view.state, err = stateFromKV(kvs[0])
	if err != nil {
		return recoveryView{}, err
	}
	view.permitKV = kvs[1]
	if inspectSigners {
		view.signerRevision = kvs[3].Mod
	}
	if kvs[1].Mod != "" {
		if json.Unmarshal(kvs[1].Value, &view.record) != nil {
			return recoveryView{}, fmt.Errorf("%w: invalid recovery permit", ErrUnavailable)
		}
		permit := view.record.Permit
		normalized, approvalErr := recoveryApprovals(permit.Request, permit.Approvals)
		if permit.Request.ID != id || !s.validRecovery(permit.Request) || approvalErr != nil ||
			normalized != permit.Approvals || !isSHA256(view.record.HaltedRevisionSHA256) {
			return recoveryView{}, fmt.Errorf("%w: inconsistent recovery permit", ErrUnavailable)
		}
		if view.record.SignerRevision != "" {
			revision, err := strconv.ParseUint(view.record.SignerRevision, 10, 64)
			if err != nil || revision == 0 || permit.Approvals[0].SignerKeySHA256 == "" {
				return recoveryView{}, fmt.Errorf("%w: invalid recovery signer revision", ErrUnavailable)
			}
		}
	}
	if kvs[2].Mod != "" {
		if kvs[1].Mod == "" || json.Unmarshal(kvs[2].Value, &view.result) != nil ||
			view.result.Request != view.record.Permit.Request || view.result.State != view.result.Request.runningState() {
			return recoveryView{}, fmt.Errorf("%w: inconsistent recovery receipt", ErrUnavailable)
		}
	}
	return view, nil
}

// ReadRecovery reads a committed receipt with the current authoritative state
// in the same linearizable etcd transaction. A superseded receipt never
// authorizes mirroring RUNNING, even if its approval records remain durable.
func (s *EtcdStops) ReadRecovery(ctx context.Context, id string) (RecoveryResult, error) {
	view, err := s.readRecoveryView(ctx, id)
	if err != nil {
		return RecoveryResult{}, err
	}
	if view.result.State.Mode != Running {
		return RecoveryResult{}, ErrDenied
	}
	return view.result, nil
}

func (s *EtcdStops) recoveryProof(ctx context.Context, req RecoveryRequest) (haltSnapshot, error) {
	initial, err := s.loadHalt(ctx, req.StopID, req.Fence)
	if err != nil {
		return haltSnapshot{}, err
	}
	workers := initial.roster.Workers
	keys := make([]string, len(workers))
	for index, worker := range workers {
		keys[index] = s.ackKey(req.StopID, worker)
	}
	snapshot, err := s.loadHalt(ctx, req.StopID, req.Fence, keys...)
	if err != nil {
		return haltSnapshot{}, err
	}
	if snapshot.state.Mode != Halted || initial.records[2].Mod != snapshot.records[2].Mod {
		return haltSnapshot{}, ErrConflict
	}
	for index, worker := range workers {
		if _, err := readAck(snapshot.records[index+3], worker, req.Fence); err != nil {
			return haltSnapshot{}, err
		}
	}
	return snapshot, nil
}

func revisionsSHA256(comparisons []gatewayCompare) string {
	encoded, _ := json.Marshal(comparisons)
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func witnessHalted(ctx context.Context, mirror Reader, req RecoveryRequest) error {
	state, err := mirror.ReadSafety(ctx)
	if err != nil {
		return fmt.Errorf("%w: recovery mirror check: %w", ErrUnavailable, err)
	}
	if state != (State{Fence: req.Fence, Mode: Halted}) {
		return ErrMismatch
	}
	return ctx.Err()
}

func recoveryWindow(ctx context.Context, req RecoveryRequest) (context.Context, context.CancelFunc, error) {
	now, deadline := time.Now(), time.Unix(req.ExpiresAt, 0)
	if !now.Before(deadline) {
		return nil, nil, ErrExpired
	}
	if deadline.After(now.Add(maxRecoveryValidity)) {
		return nil, nil, ErrDenied
	}
	// A deadline limits submission, not the outcome of an already sent CAS.
	// The caller reconciles an ambiguous commit with the same request ID.
	limited, cancel := context.WithDeadline(ctx, deadline)
	return limited, cancel, nil
}

// AuthorizeRecovery freezes two independent approvals and the exact revisions
// of the halted state, roster, stop receipt, and all acknowledgements. An
// existing permit is historical evidence, never an instruction to reopen.
func (s *EtcdStops) AuthorizeRecovery(ctx context.Context, req RecoveryRequest, approvals [2]RecoveryApproval,
	mirror Reader) (RecoveryPermit, error) {
	if approvals[0].SignerKeySHA256 != "" || approvals[1].SignerKeySHA256 != "" {
		return RecoveryPermit{}, ErrDenied
	}
	return s.authorizeVerifiedRecovery(ctx, req, approvals, mirror, revisionOf(s.signerRegistryKey(), gatewayKV{}))
}

func (s *EtcdStops) authorizeVerifiedRecovery(ctx context.Context, req RecoveryRequest, approvals [2]RecoveryApproval,
	mirror Reader, signerGuard gatewayCompare) (RecoveryPermit, error) {
	if mirror == nil || !s.validRecovery(req) {
		return RecoveryPermit{}, ErrDenied
	}
	normalized, err := recoveryApprovals(req, approvals)
	if err != nil {
		return RecoveryPermit{}, err
	}
	permit := RecoveryPermit{Request: req, Approvals: normalized}
	for attempt := 0; attempt < 3; attempt++ {
		view, err := s.readRecoveryView(ctx, req.ID)
		if err != nil {
			return RecoveryPermit{}, err
		}
		if view.permitKV.Mod != "" {
			if view.record.Permit != permit || view.record.SignerRevision != signerRevision(signerGuard) ||
				(view.result == (RecoveryResult{}) &&
					view.state != (State{Fence: req.Fence, Mode: Halted})) {
				return RecoveryPermit{}, ErrConflict
			}
			return permit, nil
		}
		created, err := s.authorizeRecovery(ctx, view, permit, mirror, signerGuard)
		if err != nil && !errors.Is(err, ErrConflict) {
			return RecoveryPermit{}, err
		}
		if created {
			return permit, nil
		}
	}
	return RecoveryPermit{}, ErrConflict
}

func (s *EtcdStops) authorizeRecovery(ctx context.Context, view recoveryView, permit RecoveryPermit,
	mirror Reader, signerGuard gatewayCompare) (bool, error) {
	req := permit.Request
	ctx, cancel, err := recoveryWindow(ctx, req)
	if err != nil {
		return false, err
	}
	defer cancel()
	snapshot, err := s.recoveryProof(ctx, req)
	if err != nil {
		return false, err
	}
	if err := witnessHalted(ctx, mirror, req); err != nil {
		return false, err
	}
	revisions := snapshot.revisions()
	record, _ := json.Marshal(recoveryRecord{Permit: permit, HaltedRevisionSHA256: revisionsSHA256(revisions),
		SignerRevision: signerRevision(signerGuard)})
	revisions = append(revisions, revisionOf(view.permitKey, gatewayKV{}), revisionOf(view.resultKey, gatewayKV{}))
	revisions = append(revisions, signerGuard)
	return s.putCAS(ctx, revisions, gatewayPut{Key: []byte(view.permitKey), Value: record})
}

// ApplyRecovery consumes the exact current permit by atomically recording the
// recovery result and advancing to RUNNING in a new epoch. A transport error
// may leave the result unknown; retry the same request or use ReadRecovery.
func (s *EtcdStops) ApplyRecovery(ctx context.Context, req RecoveryRequest, mirror Reader) (RecoveryResult, error) {
	return s.applyVerifiedRecovery(ctx, req, [2]RecoveryApproval{}, mirror, revisionOf(s.signerRegistryKey(), gatewayKV{}))
}

func (s *EtcdStops) applyVerifiedRecovery(ctx context.Context, req RecoveryRequest, proofs [2]RecoveryApproval,
	mirror Reader, signerGuard gatewayCompare) (RecoveryResult, error) {
	if mirror == nil || !s.validRecovery(req) {
		return RecoveryResult{}, ErrDenied
	}
	wanted := RecoveryResult{Request: req, State: req.runningState()}
	for attempt := 0; attempt < 3; attempt++ {
		view, err := s.readRecoveryView(ctx, req.ID)
		if err != nil {
			return RecoveryResult{}, err
		}
		if view.permitKV.Mod == "" {
			return RecoveryResult{}, ErrDenied
		}
		if view.record.Permit.Request != req {
			return RecoveryResult{}, ErrConflict
		}
		if view.record.SignerRevision != signerRevision(signerGuard) {
			return RecoveryResult{}, ErrConflict
		}
		stored := view.record.Permit.Approvals
		if stored[0].SignerKeySHA256 != "" || proofs != ([2]RecoveryApproval{}) {
			if stored != proofs {
				return RecoveryResult{}, ErrDenied
			}
		}
		if view.result == wanted {
			return wanted, nil
		}
		applied, err := s.applyRecovery(ctx, view, wanted, mirror, signerGuard)
		if err != nil && !errors.Is(err, ErrConflict) {
			return RecoveryResult{}, err
		}
		if applied {
			return wanted, nil
		}
	}
	return RecoveryResult{}, ErrConflict
}

func (s *EtcdStops) applyRecovery(ctx context.Context, view recoveryView, result RecoveryResult,
	mirror Reader, signerGuard gatewayCompare) (bool, error) {
	req := result.Request
	ctx, cancel, err := recoveryWindow(ctx, req)
	if err != nil {
		return false, err
	}
	defer cancel()
	snapshot, err := s.recoveryProof(ctx, req)
	if err != nil {
		return false, err
	}
	revisions := snapshot.revisions()
	if revisionsSHA256(revisions) != view.record.HaltedRevisionSHA256 {
		return false, ErrConflict
	}
	if err := witnessHalted(ctx, mirror, req); err != nil {
		return false, err
	}
	revisions = append(revisions, revisionOf(view.permitKey, view.permitKV), revisionOf(view.resultKey, gatewayKV{}))
	revisions = append(revisions, signerGuard)
	state, _ := json.Marshal(result.State)
	receipt, _ := json.Marshal(result)
	return s.putCAS(ctx, revisions, gatewayPut{Key: []byte(snapshot.keys[0]), Value: state},
		gatewayPut{Key: []byte(view.resultKey), Value: receipt})
}
