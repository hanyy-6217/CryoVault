package resource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"cryovault/internal/operation"
	"cryovault/internal/safety"
)

var (
	ErrStaticBinding = errors.New("no-PR static binding is not established")
	ErrStaleOwner    = errors.New("no-PR device owner or epoch changed")
	ErrHandoffProof  = errors.New("no-PR handoff lacks independent current proof")
	ErrHandoffTarget = errors.New("no-PR handoff target identity disagrees with inventory")
)

type PRCapability string

const PRUnsupported PRCapability = "UNSUPPORTED"

type StaticState string

const (
	StaticActive  StaticState = "ACTIVE"
	StaticFencing StaticState = "FENCING"
)

type DeviceIdentity struct {
	Role       DeviceRole
	WWID       string
	UnitSerial string
}

type StaticEndpoint struct {
	Worker     safety.WorkerIdentity
	Initiators []string
}

// StaticBinding is an authoritative observation supplied by the caller.
// An ACTIVE observation still requires other command admission checks.
type StaticBinding struct {
	Device      DeviceIdentity
	Owner       StaticEndpoint
	Incarnation string
	OwnerEpoch  uint64
	Capability  PRCapability
	State       StaticState
}

type StaticClaim struct {
	Device      DeviceIdentity
	Owner       StaticEndpoint
	Incarnation string
	OwnerEpoch  uint64
}

type ManualHandoff struct {
	OperationID string
	Actor       string
	From        StaticClaim
	To          StaticEndpoint
	Target      DeviceBinding
}

type TargetInventory struct {
	Owner     StaticEndpoint
	Inventory Inventory
}

type HandoffProofKind string

const (
	PathIsolation  HandoffProofKind = "OLD_PATHS_ISOLATED"
	QueueDrained   HandoffProofKind = "OLD_QUEUE_DRAINED"
	ManualApproval HandoffProofKind = "MANUAL_APPROVAL"
)

type HandoffProof struct {
	Authority string
	Kind      HandoffProofKind
	Intent    operation.Intent
	Outcome   operation.Outcome
	// Revision identifies the current authority record. Revocation and
	// reissuance must both change it, even when the evidence text repeats.
	Revision   uint64
	ValidUntil time.Time
}

// HandoffReader is supplied by trusted deployment wiring. Read must
// authenticate the evidence independently of the transfer request and report
// whether it remains current for this operation. Authority identifies that
// trust source; each evidence category must have a distinct authority.
type HandoffReader struct {
	Authority string
	Read      func(context.Context, operation.Intent) (HandoffProof, error)
}

type ManualHandoffReaders struct {
	PathIsolation  HandoffReader
	QueueDrain     HandoffReader
	ManualApproval HandoffReader
}

type StaticHandoffPlan struct {
	Intent   operation.Intent
	Previous StaticBinding
	Next     StaticBinding
	// Evidence is the exact authority snapshot for the ownership CAS.
	Evidence   [3]HandoffProof
	ValidUntil time.Time
}

var (
	ownerLabel = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	fcWWPN     = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

func staticDeviceValid(device DeviceIdentity) bool {
	return (device.Role == TapeRole || device.Role == ChangerRole) &&
		device.WWID != "" && strings.TrimSpace(device.WWID) == device.WWID &&
		validSerial(device.WWID) && device.UnitSerial != "" &&
		strings.TrimSpace(device.UnitSerial) == device.UnitSerial && validSerial(device.UnitSerial)
}

func endpointIdentity(endpoint StaticEndpoint) (StaticEndpoint, error) {
	worker := endpoint.Worker
	if !ownerLabel.MatchString(worker.Node) || !ownerLabel.MatchString(worker.Worker) ||
		!ownerLabel.MatchString(worker.Session) || len(endpoint.Initiators) == 0 {
		return StaticEndpoint{}, ErrStaticBinding
	}
	endpoint.Initiators = slices.Clone(endpoint.Initiators)
	slices.Sort(endpoint.Initiators)
	for i, name := range endpoint.Initiators {
		if !fcWWPN.MatchString(name) || name == "0000000000000000" ||
			(i > 0 && name == endpoint.Initiators[i-1]) {
			return StaticEndpoint{}, ErrStaticBinding
		}
	}
	return endpoint, nil
}

func validateStaticClaim(current StaticBinding, expected StaticClaim, phase StaticState) error {
	if current.Capability != PRUnsupported || current.State != phase ||
		!staticDeviceValid(current.Device) || !ownerLabel.MatchString(current.Incarnation) {
		return ErrStaticBinding
	}
	owner, err := endpointIdentity(current.Owner)
	if err != nil {
		return err
	}
	wanted, err := endpointIdentity(expected.Owner)
	if err != nil {
		return err
	}
	if current.Device != expected.Device || current.Incarnation != expected.Incarnation ||
		current.OwnerEpoch != expected.OwnerEpoch || owner.Worker != wanted.Worker ||
		!slices.Equal(owner.Initiators, wanted.Initiators) {
		return ErrStaleOwner
	}
	return nil
}

// CheckStaticOwner checks assignment identity only. It neither grants
// a device lease nor permits dispatch without the normal command gates.
func CheckStaticOwner(current StaticBinding, expected StaticClaim) error {
	return validateStaticClaim(current, expected, StaticActive)
}

func normalizedHandoff(request ManualHandoff) (ManualHandoff, error) {
	if !ownerLabel.MatchString(request.OperationID) || !ownerLabel.MatchString(request.Actor) ||
		!ownerLabel.MatchString(request.From.Incarnation) || request.From.OwnerEpoch == ^uint64(0) ||
		!staticDeviceValid(request.From.Device) {
		return ManualHandoff{}, ErrStaticBinding
	}
	source, err := endpointIdentity(request.From.Owner)
	if err != nil {
		return ManualHandoff{}, err
	}
	target, err := endpointIdentity(request.To)
	if err != nil {
		return ManualHandoff{}, err
	}
	if source.Worker.Node == target.Worker.Node {
		return ManualHandoff{}, ErrHandoffTarget
	}
	for _, initiator := range source.Initiators {
		if slices.Contains(target.Initiators, initiator) {
			return ManualHandoff{}, ErrHandoffTarget
		}
	}
	expected := request.Target
	targetDevice := DeviceIdentity{Role: expected.Role, WWID: expected.WWID, UnitSerial: expected.UnitSerial}
	if targetDevice != request.From.Device || len(expected.Paths) == 0 {
		return ManualHandoff{}, ErrHandoffTarget
	}

	request.From.Owner, request.To = source, target
	request.Target.Paths = slices.Clone(expected.Paths)
	slices.SortFunc(request.Target.Paths, func(a, b PathIdentity) int {
		if compared := strings.Compare(a.KernelName, b.KernelName); compared != 0 {
			return compared
		}
		return strings.Compare(a.SCSIAddress, b.SCSIAddress)
	})
	return request, nil
}

// StaticHandoffIntent binds approvals and operational evidence to the exact
// device, source and target identity, initiators, aliases and owner epoch.
func StaticHandoffIntent(request ManualHandoff) (operation.Intent, error) {
	request, err := normalizedHandoff(request)
	if err != nil {
		return operation.Intent{}, err
	}
	return handoffIntent(request), nil
}

func handoffIntent(request ManualHandoff) operation.Intent {
	body, _ := json.Marshal(struct {
		Domain string
		Input  ManualHandoff
	}{"cryovault.no-pr.manual-handoff.v1", request})
	digest := sha256.Sum256(body)
	return operation.Intent{ID: request.OperationID, Fingerprint: hex.EncodeToString(digest[:])}
}

// PlanStaticHandoff creates a proposal for the authoritative CAS. The
// proposed owner remains FENCING until the new owner and device are
// verified at the later HAL command boundary.
func PlanStaticHandoff(ctx context.Context, current StaticBinding, request ManualHandoff,
	inventory TargetInventory, readers ManualHandoffReaders, clock func() time.Time) (StaticHandoffPlan, error) {
	request, err := normalizedHandoff(request)
	if err != nil {
		return StaticHandoffPlan{}, err
	}
	// Preserve the exact binding compared below while the evidence readers run.
	current.Owner.Initiators = slices.Clone(current.Owner.Initiators)
	if err := validateStaticClaim(current, request.From, StaticFencing); err != nil {
		return StaticHandoffPlan{}, err
	}
	observedOwner, err := endpointIdentity(inventory.Owner)
	if err != nil || observedOwner.Worker != request.To.Worker ||
		!slices.Equal(observedOwner.Initiators, request.To.Initiators) {
		return StaticHandoffPlan{}, ErrHandoffTarget
	}
	report, err := CompareDeviceBinding(request.Target, inventory.Inventory)
	if err != nil {
		return StaticHandoffPlan{}, fmt.Errorf("%w: %w", ErrHandoffTarget, err)
	}
	if report.State != BindingMatched {
		return StaticHandoffPlan{}, fmt.Errorf("%w: %s", ErrHandoffTarget, report.State)
	}
	intent := handoffIntent(request)
	proofs, validUntil, err := verifyHandoffProofs(ctx, intent, readers, clock)
	if err != nil {
		return StaticHandoffPlan{}, err
	}
	next := current
	next.Owner = request.To
	next.OwnerEpoch++
	return StaticHandoffPlan{Intent: intent, Previous: current, Next: next, Evidence: proofs, ValidUntil: validUntil}, nil
}

func verifyHandoffProofs(ctx context.Context, intent operation.Intent, readers ManualHandoffReaders,
	clock func() time.Time) ([3]HandoffProof, time.Time, error) {
	checks := [...]struct {
		kind   HandoffProofKind
		reader HandoffReader
	}{{PathIsolation, readers.PathIsolation}, {QueueDrained, readers.QueueDrain}, {ManualApproval, readers.ManualApproval}}

	if clock == nil {
		return [3]HandoffProof{}, time.Time{}, ErrHandoffProof
	}
	authorities := make(map[string]bool, len(checks))
	for _, check := range checks {
		reader := check.reader
		if !ownerLabel.MatchString(reader.Authority) || authorities[reader.Authority] || reader.Read == nil {
			return [3]HandoffProof{}, time.Time{}, fmt.Errorf("%w: invalid independent authority for %s", ErrHandoffProof, check.kind)
		}
		authorities[reader.Authority] = true
	}

	var proofs [3]HandoffProof
	var deadline time.Time
	for i, check := range checks {
		if err := ctx.Err(); err != nil {
			return [3]HandoffProof{}, time.Time{}, fmt.Errorf("%w: %w", ErrHandoffProof, err)
		}
		proof, err := check.reader.Read(ctx, intent)
		if err != nil {
			return [3]HandoffProof{}, time.Time{}, fmt.Errorf("%w: %s: %w", ErrHandoffProof, check.kind, err)
		}
		if proof.Authority != check.reader.Authority || proof.Kind != check.kind || proof.Intent != intent ||
			proof.Revision == 0 || proof.Outcome.State != operation.Succeeded || strings.TrimSpace(proof.Outcome.Evidence) == "" {
			return [3]HandoffProof{}, time.Time{}, fmt.Errorf("%w: mismatched or inconclusive %s", ErrHandoffProof, check.kind)
		}
		proofs[i] = proof
		if deadline.IsZero() || proof.ValidUntil.Before(deadline) {
			deadline = proof.ValidUntil
		}
		if !clock().Before(proof.ValidUntil) {
			return [3]HandoffProof{}, time.Time{}, fmt.Errorf("%w: expired %s", ErrHandoffProof, check.kind)
		}
	}
	if err := ctx.Err(); err != nil {
		return [3]HandoffProof{}, time.Time{}, fmt.Errorf("%w: %w", ErrHandoffProof, err)
	}
	if !clock().Before(deadline) {
		return [3]HandoffProof{}, time.Time{}, fmt.Errorf("%w: proof expired during verification", ErrHandoffProof)
	}
	return proofs, deadline, nil
}
