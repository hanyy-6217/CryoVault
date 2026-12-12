//go:build foundationdb && cgo

package resource_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"slices"
	"testing"
	"time"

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
	encode := func(state resource.StaticBinding) []byte {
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
	prepare := func(plan resource.StaticHandoffPlan) (fdb.Transaction, bool) {
		t.Helper()
		tr := transaction()
		value, err := tr.Get(key).Get()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(value, encode(plan.Previous)) {
			tr.Cancel()
			return fdb.Transaction{}, false
		}
		tr.Set(key, encode(plan.Next))
		return tr, true
	}

	clock := func() time.Time { return proofTime }
	write(binding)
	oldPlan, err := resource.PlanStaticHandoff(t.Context(), binding, request, inventory, verifiedEvidence(), clock)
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
	newPlan, err := resource.PlanStaticHandoff(t.Context(), binding, request, inventory, verifiedEvidence(), clock)
	if err != nil {
		t.Fatal(err)
	}
	if newPlan.Intent.Fingerprint == oldPlan.Intent.Fingerprint {
		t.Fatal("new evidence did not bind the changed initiators")
	}
	reverified, ok := prepare(newPlan)
	if !ok {
		t.Fatal("new plan did not match the updated binding")
	}
	if err := reverified.Commit().Get(); err != nil {
		t.Fatal(err)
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
}
