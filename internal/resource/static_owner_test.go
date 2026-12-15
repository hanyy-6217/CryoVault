package resource_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"cryovault/internal/operation"
	"cryovault/internal/resource"
	"cryovault/internal/safety"
)

var proofTime = time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)

func staticFixture() (resource.StaticBinding, resource.ManualHandoff, resource.TargetInventory) {
	device := resource.DeviceIdentity{Role: resource.TapeRole, WWID: "naa.stable", UnitSerial: "serial-a"}
	source := resource.StaticEndpoint{Worker: safety.WorkerIdentity{Node: "old-node", Worker: "tape", Session: "old-session"},
		Initiators: []string{"1000000000000002", "1000000000000001"}}
	target := resource.StaticEndpoint{Worker: safety.WorkerIdentity{Node: "new-node", Worker: "tape", Session: "new-session"},
		Initiators: []string{"2000000000000002", "2000000000000001"}}
	current := resource.StaticBinding{Device: device, Owner: source, Incarnation: "incarnation", OwnerEpoch: 12,
		Capability: resource.PRUnsupported, State: resource.StaticFencing}

	paths := []resource.PathIdentity{{KernelName: "st4", SCSIAddress: "8:0:0:0"},
		{KernelName: "st3", SCSIAddress: "7:0:0:0"}}
	discovered := make([]resource.SCSIPath, 0, len(paths))
	for _, found := range paths {
		discovered = append(discovered, resource.SCSIPath{KernelName: found.KernelName, SCSIAddress: found.SCSIAddress,
			WWID: device.WWID, UnitSerial: device.UnitSerial, SerialStatus: resource.SerialReported})
	}
	request := resource.ManualHandoff{OperationID: "manual-transfer", Actor: "operator",
		From: resource.StaticClaim{Device: device, Owner: source, Incarnation: current.Incarnation, OwnerEpoch: current.OwnerEpoch},
		To:   target, Target: resource.DeviceBinding{Role: device.Role, WWID: device.WWID, UnitSerial: device.UnitSerial, Paths: paths}}
	return current, request, resource.TargetInventory{Owner: target, Inventory: resource.GroupInventory(discovered, nil)}
}

func evidenceReader(authority string, kind resource.HandoffProofKind, validUntil time.Time) resource.HandoffReader {
	return resource.HandoffReader{Authority: authority,
		Read: func(_ context.Context, intent operation.Intent) (resource.HandoffProof, error) {
			return resource.HandoffProof{Authority: authority, Kind: kind, Intent: intent,
				Outcome:  operation.Outcome{State: operation.Succeeded, Evidence: authority + "-record"},
				Revision: 1, ValidUntil: validUntil}, nil
		}}
}

func verifiedEvidence() resource.ManualHandoffReaders {
	return resource.ManualHandoffReaders{
		PathIsolation:  evidenceReader("fabric-control", resource.PathIsolation, proofTime.Add(time.Minute)),
		QueueDrain:     evidenceReader("queue-supervisor", resource.QueueDrained, proofTime.Add(2*time.Minute)),
		ManualApproval: evidenceReader("change-control", resource.ManualApproval, proofTime.Add(3*time.Minute)),
	}
}

func TestNoPRStaticAssignmentIsExclusive(t *testing.T) {
	current, request, _ := staticFixture()
	current.State = resource.StaticActive
	request.From.Owner.Initiators = []string{"1000000000000001", "1000000000000002"}
	if err := resource.CheckStaticOwner(current, request.From); err != nil {
		t.Fatal(err)
	}
	wrongSession := request.From
	wrongSession.Owner.Worker.Session = "after-restart"
	if err := resource.CheckStaticOwner(current, wrongSession); !errors.Is(err, resource.ErrStaleOwner) {
		t.Fatalf("stale Worker succeeded: %v", err)
	}
	otherNode := request.From
	otherNode.Owner = request.To
	if err := resource.CheckStaticOwner(current, otherNode); !errors.Is(err, resource.ErrStaleOwner) {
		t.Fatalf("other node could take static assignment: %v", err)
	}
	missingInitiator := request.From
	missingInitiator.Owner.Initiators = missingInitiator.Owner.Initiators[0:1]
	if err := resource.CheckStaticOwner(current, missingInitiator); !errors.Is(err, resource.ErrStaleOwner) {
		t.Fatalf("partial initiators succeeded: %v", err)
	}
	unknown := current
	unknown.Capability = ""
	if err := resource.CheckStaticOwner(unknown, request.From); !errors.Is(err, resource.ErrStaticBinding) {
		t.Fatalf("unknown PR capability accepted: %v", err)
	}
	current.State = resource.StaticFencing
	if err := resource.CheckStaticOwner(current, request.From); !errors.Is(err, resource.ErrStaticBinding) {
		t.Fatalf("fencing assignment could dispatch: %v", err)
	}
}

func TestManualNoPRHandoffBindsBothEndpointsAndAdvancesEpoch(t *testing.T) {
	current, request, observed := staticFixture()
	intent, err := resource.StaticHandoffIntent(request)
	if err != nil {
		t.Fatal(err)
	}
	reordered := request
	reordered.From.Owner.Initiators = slices.Clone(request.From.Owner.Initiators)
	reordered.To.Initiators = slices.Clone(request.To.Initiators)
	reordered.Target.Paths = slices.Clone(request.Target.Paths)
	slices.Reverse(reordered.From.Owner.Initiators)
	slices.Reverse(reordered.To.Initiators)
	slices.Reverse(reordered.Target.Paths)
	equivalent, err := resource.StaticHandoffIntent(reordered)
	if err != nil || equivalent != intent {
		t.Fatalf("equivalent path sets changed the intent: %+v (%v)", equivalent, err)
	}
	replaced := request
	replaced.To.Worker.Session = "replacement"
	changed, err := resource.StaticHandoffIntent(replaced)
	if err != nil || changed.Fingerprint == intent.Fingerprint {
		t.Fatalf("target session was not bound to the intent: %+v (%v)", changed, err)
	}

	plan, err := resource.PlanStaticHandoff(t.Context(), current, request, observed, verifiedEvidence(),
		func() time.Time { return proofTime })
	if err != nil {
		t.Fatal(err)
	}
	if plan.Intent != intent || !reflect.DeepEqual(plan.Previous, current) ||
		plan.Next.Device != current.Device || plan.Next.Owner.Worker != request.To.Worker ||
		plan.Next.OwnerEpoch != current.OwnerEpoch+1 || plan.Next.State != resource.StaticFencing ||
		plan.Next.Incarnation != current.Incarnation || !plan.ValidUntil.Equal(proofTime.Add(time.Minute)) {
		t.Fatalf("unsafe plan: %+v", plan)
	}
	claim := resource.StaticClaim{Device: plan.Next.Device, Owner: plan.Next.Owner,
		Incarnation: plan.Next.Incarnation, OwnerEpoch: plan.Next.OwnerEpoch}
	if err := resource.CheckStaticOwner(plan.Next, claim); !errors.Is(err, resource.ErrStaticBinding) {
		t.Fatalf("handoff incorrectly opened the new command entrance: %v", err)
	}
	if _, err := resource.PlanStaticHandoff(t.Context(), plan.Next, request, observed, verifiedEvidence(),
		func() time.Time { return proofTime }); !errors.Is(err, resource.ErrStaleOwner) {
		t.Fatalf("old proof replay accepted after ownership advance: %v", err)
	}
}

func TestManualNoPRHandoffRejectsUnsafeIdentityAndUnknownEvidence(t *testing.T) {
	type alteration func(*resource.StaticBinding, *resource.ManualHandoff, *resource.TargetInventory,
		*resource.ManualHandoffReaders)
	for _, tc := range []struct {
		name  string
		want  error
		alter alteration
	}{
		{"no automatic takeover from active assignment", resource.ErrStaticBinding,
			func(state *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				state.State = resource.StaticActive
			}},
		{"unknown PR support", resource.ErrStaticBinding,
			func(state *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				state.Capability = ""
			}},
		{"owner epoch changed", resource.ErrStaleOwner,
			func(state *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				state.OwnerEpoch++
			}},
		{"epoch overflow", resource.ErrStaticBinding,
			func(state *resource.StaticBinding, request *resource.ManualHandoff, _ *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				state.OwnerEpoch = ^uint64(0)
				request.From.OwnerEpoch = state.OwnerEpoch
			}},
		{"old FC remains on target", resource.ErrHandoffTarget,
			func(_ *resource.StaticBinding, request *resource.ManualHandoff, _ *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				request.To.Initiators = slices.Clone(request.From.Owner.Initiators)
			}},
		{"wrong target session", resource.ErrHandoffTarget,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, observed *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				observed.Owner.Worker.Session = "different"
			}},
		{"wrong target FC initiator", resource.ErrHandoffTarget,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, observed *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				observed.Owner.Initiators = []string{"2000000000000002"}
			}},
		{"target aliases drifted", resource.ErrHandoffTarget,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, observed *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				observed.Inventory.TapeDrives[0].Paths[0].KernelName = "st9"
			}},
		{"target serial unknown", resource.ErrHandoffTarget,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, observed *resource.TargetInventory, _ *resource.ManualHandoffReaders) {
				observed.Inventory.TapeDrives[0].SerialStatus = resource.SerialMissing
			}},
		{"no manual approval", resource.ErrHandoffProof,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, readers *resource.ManualHandoffReaders) {
				readers.ManualApproval = resource.HandoffReader{}
			}},
		{"same trust authority cannot prove isolation and drain", resource.ErrHandoffProof,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, readers *resource.ManualHandoffReaders) {
				readers.QueueDrain = evidenceReader(readers.PathIsolation.Authority, resource.QueueDrained, proofTime.Add(time.Minute))
			}},
		{"missing old-path evidence", resource.ErrHandoffProof,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, readers *resource.ManualHandoffReaders) {
				readers.PathIsolation.Read = func(context.Context, operation.Intent) (resource.HandoffProof, error) {
					return resource.HandoffProof{}, operation.ErrAbsent
				}
			}},
		{"unknown queue drain", resource.ErrHandoffProof,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, readers *resource.ManualHandoffReaders) {
				read := readers.QueueDrain.Read
				readers.QueueDrain.Read = func(ctx context.Context, intent operation.Intent) (resource.HandoffProof, error) {
					result, err := read(ctx, intent)
					result.Outcome.State = operation.Unknown
					return result, err
				}
			}},
		{"stale source session in proof", resource.ErrHandoffProof,
			func(_ *resource.StaticBinding, request *resource.ManualHandoff, _ *resource.TargetInventory, readers *resource.ManualHandoffReaders) {
				outdated := *request
				outdated.From.Owner.Worker.Session = "another-process"
				intent, err := resource.StaticHandoffIntent(outdated)
				if err != nil {
					panic(err)
				}
				read := readers.PathIsolation.Read
				readers.PathIsolation.Read = func(ctx context.Context, _ operation.Intent) (resource.HandoffProof, error) {
					return read(ctx, intent)
				}
			}},
		{"missing authority revision", resource.ErrHandoffProof,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, readers *resource.ManualHandoffReaders) {
				read := readers.QueueDrain.Read
				readers.QueueDrain.Read = func(ctx context.Context, intent operation.Intent) (resource.HandoffProof, error) {
					proof, err := read(ctx, intent)
					proof.Revision = 0
					return proof, err
				}
			}},
		{"proof expiry", resource.ErrHandoffProof,
			func(_ *resource.StaticBinding, _ *resource.ManualHandoff, _ *resource.TargetInventory, readers *resource.ManualHandoffReaders) {
				readers.PathIsolation = evidenceReader("fabric-control", resource.PathIsolation, proofTime)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current, request, observed := staticFixture()
			readers := verifiedEvidence()
			tc.alter(&current, &request, &observed, &readers)
			plan, err := resource.PlanStaticHandoff(t.Context(), current, request, observed, readers,
				func() time.Time { return proofTime })
			if !errors.Is(err, tc.want) || !reflect.DeepEqual(plan, resource.StaticHandoffPlan{}) {
				t.Fatalf("expected withheld plan and %v, got %+v (%v)", tc.want, plan, err)
			}
		})
	}
}

func TestManualNoPRHandoffRejectsProofThatExpiresDuringVerification(t *testing.T) {
	current, request, observed := staticFixture()
	readers := verifiedEvidence()
	now := proofTime
	read := readers.ManualApproval.Read
	readers.ManualApproval.Read = func(ctx context.Context, intent operation.Intent) (resource.HandoffProof, error) {
		now = proofTime.Add(time.Minute)
		return read(ctx, intent)
	}
	if _, err := resource.PlanStaticHandoff(t.Context(), current, request, observed, readers,
		func() time.Time { return now }); !errors.Is(err, resource.ErrHandoffProof) {
		t.Fatalf("proof expired before all trusted replies and still succeeded: %v", err)
	}
}

func TestManualNoPRHandoffKeepsComparedOwnerWhileReadingProofs(t *testing.T) {
	current, request, observed := staticFixture()
	expected := current
	expected.Owner.Initiators = slices.Clone(current.Owner.Initiators)
	intent, err := resource.StaticHandoffIntent(request)
	if err != nil {
		t.Fatal(err)
	}

	readers := verifiedEvidence()
	read := readers.ManualApproval.Read
	readers.ManualApproval.Read = func(ctx context.Context, intent operation.Intent) (resource.HandoffProof, error) {
		current.Owner.Initiators[0] = "1000000000000003"
		return read(ctx, intent)
	}

	plan, err := resource.PlanStaticHandoff(t.Context(), current, request, observed, readers,
		func() time.Time { return proofTime })
	if err != nil {
		t.Fatal(err)
	}
	if plan.Intent != intent || !reflect.DeepEqual(plan.Previous, expected) {
		t.Fatalf("handoff compared against an owner outside the proof intent: %+v", plan.Previous)
	}
	if reflect.DeepEqual(plan.Previous, current) || plan.Next.State != resource.StaticFencing {
		t.Fatalf("changed owner must fail the authoritative comparison: %+v", plan)
	}
}
