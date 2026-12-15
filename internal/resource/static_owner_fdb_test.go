//go:build foundationdb && cgo

package resource_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"slices"
	"testing"
	"time"

	"cryovault/internal/operation"
	"cryovault/internal/resource"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

func TestManualNoPRHandoffFDBRejectsStaleBinding(t *testing.T) {
	clusterFile := os.Getenv("CRYOVAULT_TEST_FDB_CLUSTER")
	if clusterFile == "" {
		t.Skip("run with a disposable cluster from tests.poc_safety.run_go_mirror")
	}
	config, err := os.ReadFile(clusterFile)
	if err != nil || !regexp.MustCompile(`^cryovault:poc4@127\.0\.0\.1:[0-9]+\n$`).Match(config) {
		t.Fatalf("expected a disposable loopback cluster: %v", err)
	}
	fdb.MustAPIVersion(740)
	db, err := fdb.OpenDatabase(clusterFile)
	if err != nil {
		t.Fatal(err)
	}

	binding, request, inventory := staticFixture()
	key := fdb.Key(tuple.Tuple{"no-pr-handoff-test", string(binding.Device.Role), binding.Device.WWID}.Pack())
	encode := func(state any) []byte {
		t.Helper()
		value, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	transaction := func() fdb.Transaction {
		t.Helper()
		tr, err := db.CreateTransaction()
		if err != nil {
			t.Fatal(err)
		}
		if err := tr.Options().SetTimeout(4000); err != nil {
			t.Fatal(err)
		}
		return tr
	}
	write := func(state resource.StaticBinding) {
		t.Helper()
		tr := transaction()
		tr.Set(key, encode(state))
		if err := tr.Commit().Get(); err != nil {
			t.Fatal(err)
		}
	}
	proofKey := func(kind resource.HandoffProofKind, intent operation.Intent) fdb.Key {
		return fdb.Key(tuple.Tuple{"no-pr-handoff-test", "evidence", intent.ID, string(kind)}.Pack())
	}
	receiptKey := func(intent operation.Intent) fdb.Key {
		return fdb.Key(tuple.Tuple{"no-pr-handoff-test", "receipt", intent.ID}.Pack())
	}
	writeProof := func(proof resource.HandoffProof) {
		t.Helper()
		tr := transaction()
		tr.Set(proofKey(proof.Kind, proof.Intent), encode(proof))
		if err := tr.Commit().Get(); err != nil {
			t.Fatal(err)
		}
	}
	readersFor := func(req resource.ManualHandoff) resource.ManualHandoffReaders {
		t.Helper()
		intent, err := resource.StaticHandoffIntent(req)
		if err != nil {
			t.Fatal(err)
		}
		readers := verifiedEvidence()
		for _, slot := range []struct {
			kind   resource.HandoffProofKind
			reader *resource.HandoffReader
		}{{resource.PathIsolation, &readers.PathIsolation}, {resource.QueueDrained, &readers.QueueDrain},
			{resource.ManualApproval, &readers.ManualApproval}} {
			proof, err := slot.reader.Read(t.Context(), intent)
			if err != nil {
				t.Fatal(err)
			}
			writeProof(proof)
			slot.reader.Read = func(_ context.Context, wanted operation.Intent) (resource.HandoffProof, error) {
				tr := transaction()
				defer tr.Cancel()
				body, err := tr.Get(proofKey(slot.kind, wanted)).Get()
				if err != nil {
					return resource.HandoffProof{}, err
				}
				var found resource.HandoffProof
				err = json.Unmarshal(body, &found)
				return found, err
			}
		}
		return readers
	}
	now := proofTime
	clock := func() time.Time { return now }
	prepare := func(plan resource.StaticHandoffPlan) (fdb.Transaction, bool) {
		t.Helper()
		tr := transaction()
		value, err := tr.Get(key).Get()
		if err != nil {
			t.Fatal(err)
		}
		if !clock().Before(plan.ValidUntil) || !bytes.Equal(value, encode(plan.Previous)) {
			tr.Cancel()
			return fdb.Transaction{}, false
		}
		for _, proof := range plan.Evidence {
			observed, err := tr.Get(proofKey(proof.Kind, plan.Intent)).Get()
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(observed, encode(proof)) {
				tr.Cancel()
				return fdb.Transaction{}, false
			}
		}
		resultKey := receiptKey(plan.Intent)
		if prior, err := tr.Get(resultKey).Get(); err != nil {
			t.Fatal(err)
		} else if prior != nil {
			tr.Cancel()
			return fdb.Transaction{}, false
		}
		tr.Set(key, encode(plan.Next))
		tr.Set(resultKey, encode(plan))
		return tr, true
	}

	write(binding)
	oldPlan, err := resource.PlanStaticHandoff(t.Context(), binding, request, inventory, readersFor(request), clock)
	if err != nil {
		t.Fatal(err)
	}
	delayed, ok := prepare(oldPlan)
	if !ok {
		t.Fatal("initial plan did not match the original binding")
	}
	binding.Owner.Initiators = slices.Clone(binding.Owner.Initiators)
	binding.Owner.Initiators[0] = "1000000000000003"
	write(binding)
	var conflict fdb.Error
	if err := delayed.Commit().Get(); !errors.As(err, &conflict) || conflict.Code != 1020 {
		t.Fatalf("late write must conflict with the FC binding change: %v", err)
	}
	if _, ok := prepare(oldPlan); ok {
		t.Fatal("old binding matched on retry")
	}

	request.OperationID = "manual-transfer-reverified"
	request.From.Owner = binding.Owner
	readers := readersFor(request)
	newPlan, err := resource.PlanStaticHandoff(t.Context(), binding, request, inventory, readers, clock)
	if err != nil {
		t.Fatal(err)
	}
	if newPlan.Intent.Fingerprint == oldPlan.Intent.Fingerprint {
		t.Fatal("new evidence did not bind the changed initiators")
	}
	for index := range newPlan.Evidence {
		waiting, ok := prepare(newPlan)
		if !ok {
			t.Fatal("proof set was current before revocation")
		}
		proof := newPlan.Evidence[index]
		revoked := proof
		revoked.Revision++
		revoked.Outcome.State = operation.Failed
		writeProof(revoked)
		if err := waiting.Commit().Get(); !errors.As(err, &conflict) || conflict.Code != 1020 {
			t.Fatalf("late %s revocation did not fence the prepared CAS: %v", proof.Kind, err)
		}
		if _, err := resource.PlanStaticHandoff(t.Context(), binding, request, inventory, readers, clock); !errors.Is(err, resource.ErrHandoffProof) {
			t.Fatalf("fresh plan accepted revoked %s: %v", proof.Kind, err)
		}
		proof.Revision = revoked.Revision + 1
		writeProof(proof)
		if _, ok := prepare(newPlan); ok {
			t.Fatalf("reissued %s restored old comparison authority", proof.Kind)
		}
		newPlan, err = resource.PlanStaticHandoff(t.Context(), binding, request, inventory, readers, clock)
		if err != nil {
			t.Fatal(err)
		}
	}
	now = newPlan.ValidUntil
	if _, ok := prepare(newPlan); ok {
		t.Fatal("CAS accepted a plan after its earliest expiry")
	}
	now = proofTime
	reverified, ok := prepare(newPlan)
	if !ok {
		t.Fatal("new plan did not match the updated binding")
	}
	if err := reverified.Commit().Get(); err != nil {
		t.Fatal(err)
	}

	// Treat the return value as lost. Read back the same operation and confirm
	// that retry cannot advance the owner epoch a second time.
	receipt, err := transaction().Get(receiptKey(newPlan.Intent)).Get()
	if err != nil || !bytes.Equal(receipt, encode(newPlan)) {
		t.Fatalf("could not reconcile the exact persistent handoff receipt: %v", err)
	}
	if _, ok := prepare(newPlan); ok {
		t.Fatal("retry advanced an already committed handoff")
	}
	value, err := transaction().Get(key).Get()
	if err != nil {
		t.Fatal(err)
	}
	var persisted resource.StaticBinding
	if err := json.Unmarshal(value, &persisted); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(value, encode(newPlan.Next)) || persisted.OwnerEpoch != binding.OwnerEpoch+1 {
		t.Fatalf("unexpected persistent handoff state: %+v", persisted)
	}
	claim := resource.StaticClaim{Device: persisted.Device, Owner: persisted.Owner,
		Incarnation: persisted.Incarnation, OwnerEpoch: persisted.OwnerEpoch}
	if err := resource.CheckStaticOwner(persisted, claim); !errors.Is(err, resource.ErrStaticBinding) {
		t.Fatalf("target can dispatch without separate device admission: %v", err)
	}
	t.Log("changed FC binding rejected the pending transaction with FDB 1020 and rejected old plan retry; reverified owner persisted in FENCING")
	t.Log("all three proof revocations conflicted with the prepared CAS (1020); reissuance and expiry rejected old plans, one durable receipt reconciled the exact handoff")
}
