package safety

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func recoveryKey(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return public, private
}

func signedVote(req RecoveryRequest, principal string, key ed25519.PrivateKey) SignedRecoveryVote {
	return SignedRecoveryVote{Principal: principal, Signature: ed25519.Sign(key, RecoveryVotePayload(req, principal))}
}

func TestRecoveryApproverBindings(t *testing.T) {
	public, private := recoveryKey(t)
	other, otherPrivate := recoveryKey(t)
	grants := []RecoverySigner{{"a", "cluster", public}, {"b", "cluster", other}}
	auth, err := NewRecoveryAuthorizer(grants)
	if err != nil {
		t.Fatal(err)
	}
	// A change to the caller's key slice cannot change the verifier's policy.
	public[0] ^= 1
	req := RecoveryRequest{Scope: "cluster"}
	votes := [2]SignedRecoveryVote{signedVote(req, "b", otherPrivate), signedVote(req, "a", private)}
	approvals, err := auth.verify(req, votes)
	if err != nil || approvals[0].Approver != "a" || approvals[1].Approver != "b" ||
		approvals[0].SignerKeySHA256 == approvals[1].SignerKeySHA256 {
		t.Fatalf("distinct scoped grants failed: %+v, %v", approvals, err)
	}
	for _, entries := range [][]RecoverySigner{
		{{"a", "cluster", other}, {"b", "elsewhere", other}},
		{{"b", "cluster", other}, {"b", "cluster", other}},
		{{"b", "cluster", other[:1]}},
	} {
		if _, err := NewRecoveryAuthorizer(entries); !errors.Is(err, ErrDenied) {
			t.Fatalf("invalid or shared binding accepted: %v", err)
		}
	}
}

func TestEtcdSignedRecoveryPreservesScopeAndAudit(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	start()
	store, err := NewEtcdStops(address, "signed-recovery", client)
	if err != nil {
		t.Fatal(err)
	}
	halted, stop, acks := prepareRecoveryStop(t, ctx, store)
	for _, ack := range acks {
		if err := store.AcknowledgeStop(ctx, stop.ID, ack); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.FinalizeHalt(ctx, stop.ID, halted.Fence); err != nil {
		t.Fatal(err)
	}
	req, legacy := requestRecovery(store, stop, halted, "signed-permit")
	mirror := reading(halted)
	pubA, keyA := recoveryKey(t)
	pubB, keyB := recoveryKey(t)
	other, otherKey := recoveryKey(t)
	grants := []RecoverySigner{
		{"operator-a", req.Scope, pubA},
		{"operator-b", req.Scope, pubB},
		{"other-cluster-operator", "other-cluster", other},
	}
	auth, err := NewRecoveryAuthorizer(grants)
	if err != nil {
		t.Fatal(err)
	}
	votes := [2]SignedRecoveryVote{signedVote(req, "operator-a", keyA), signedVote(req, "operator-b", keyB)}
	revised := req
	revised.Reason = "different reason"
	for _, invalid := range [][2]SignedRecoveryVote{
		{votes[0], votes[0]},
		{votes[0], {Principal: "operator-b", Signature: votes[0].Signature}},
		{votes[0], signedVote(req, "other-cluster-operator", otherKey)},
		{votes[0], signedVote(revised, "operator-b", keyB)},
	} {
		if _, err := store.AuthorizeSignedRecovery(ctx, req, auth, invalid, mirror); !errors.Is(err, ErrDenied) {
			t.Fatalf("invalid votes entered the approval flow: %v", err)
		}
	}
	view, err := store.readRecoveryView(ctx, req.ID)
	if err != nil || view.permitKV.Mod != "" {
		t.Fatalf("invalid votes wrote a permit: %v", err)
	}
	legacy[0].SignerKeySHA256 = req.DeviceSHA256
	legacy[1].SignerKeySHA256 = req.UnknownOperationsSHA256
	if _, err := store.AuthorizeRecovery(ctx, req, legacy, mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("unverified audit fingerprints accepted: %v", err)
	}

	permit, err := store.AuthorizeSignedRecovery(ctx, req, auth, votes, mirror)
	if err != nil {
		t.Fatal(err)
	}
	view, err = store.readRecoveryView(ctx, req.ID)
	if err != nil || view.record.Permit != permit || !isSHA256(permit.Approvals[0].SignerKeySHA256) ||
		!isSHA256(permit.Approvals[1].SignerKeySHA256) {
		t.Fatalf("durable actor and key audit missing: %+v, %v", permit, err)
	}
	if _, err := store.ApplyRecovery(ctx, req, mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("unsigned path applied a signed permit: %v", err)
	}
	rotated, rotatedKey := recoveryKey(t)
	grants[1].Key = rotated
	current, err := NewRecoveryAuthorizer(grants)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplySignedRecovery(ctx, req, current, votes, mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("retired credential still usable: %v", err)
	}
	replaced := [2]SignedRecoveryVote{votes[0], signedVote(req, "operator-b", rotatedKey)}
	if _, err := store.ApplySignedRecovery(ctx, req, current, replaced, mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("rotated credential applied the old permit: %v", err)
	}
	verifyHalted(t, ctx, store, halted)
	for range 2 {
		got, err := store.ApplySignedRecovery(ctx, req, auth, votes, mirror)
		if err != nil || got.State != req.runningState() {
			t.Fatalf("verified recovery did not converge: %+v, %v", got, err)
		}
	}
}

func TestEtcdRegisteredRecoveryFencesSignerUpdates(t *testing.T) {
	ctx, address, client, start := isolatedEtcd(t)
	start()
	store, err := NewEtcdStops(address, "registered-recovery", client)
	if err != nil {
		t.Fatal(err)
	}
	halted, stop, acks := prepareRecoveryStop(t, ctx, store)
	for _, ack := range acks {
		if err := store.AcknowledgeStop(ctx, stop.ID, ack); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.FinalizeHalt(ctx, stop.ID, halted.Fence); err != nil {
		t.Fatal(err)
	}
	pubA, keyA := recoveryKey(t)
	pubB, keyB := recoveryKey(t)
	nextKey, _ := recoveryKey(t)
	grants := []RecoverySigner{{"operator-a", store.cluster, pubA}, {"operator-b", store.cluster, pubB}}
	write := func(grants []RecoverySigner) {
		t.Helper()
		raw, err := json.Marshal(grants)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := store.txn(ctx, gatewayTxn{Success: []gatewayOperation{
			{Put: &gatewayPut{Key: []byte(store.signerRegistryKey()), Value: raw}},
		}})
		if err != nil || !reply.Succeeded {
			t.Fatalf("write disposable signer registry: %+v, %v", reply, err)
		}
	}
	sign := func(req RecoveryRequest) [2]SignedRecoveryVote {
		return [2]SignedRecoveryVote{signedVote(req, "operator-a", keyA), signedVote(req, "operator-b", keyB)}
	}
	rotateAndRestore := readFunc(func(context.Context) (State, error) {
		write([]RecoverySigner{grants[0], {"operator-b", store.cluster, nextKey}})
		write(grants)
		return halted, nil
	})
	mirror := reading(halted)
	req, legacy := requestRecovery(store, stop, halted, "registry-race")
	if _, err := store.AuthorizeRegisteredRecovery(ctx, req, sign(req), mirror); !errors.Is(err, ErrDenied) {
		t.Fatalf("missing registry permitted signed recovery: %v", err)
	}
	write(grants)
	if _, err := store.AuthorizeRegisteredRecovery(ctx, req, sign(req), rotateAndRestore); !errors.Is(err, ErrConflict) {
		t.Fatalf("signer changes during permit CAS were ignored: %v", err)
	}
	view, err := store.readRecoveryView(ctx, req.ID)
	if err != nil || view.permitKV.Mod != "" {
		t.Fatalf("failed permit submission wrote a record: %v", err)
	}
	if _, err := store.AuthorizeRecovery(ctx, req, legacy, mirror); !errors.Is(err, ErrConflict) {
		t.Fatalf("unregistered path bypassed a managed signer policy: %v", err)
	}
	if _, err := store.AuthorizeRegisteredRecovery(ctx, req, sign(req), mirror); err != nil {
		t.Fatal(err)
	}
	view, err = store.readRecoveryView(ctx, req.ID)
	if err != nil || view.record.SignerRevision == "" {
		t.Fatalf("permit omitted its signer revision: %v", err)
	}
	pending, err := store.InspectRecovery(ctx, req.ID)
	if err != nil || pending.Status != "pending" || pending.AuthorityState != halted ||
		pending.PermitSignerRevision != pending.CurrentSignerRevision || pending.CommittedState != nil {
		t.Fatalf("pending permit inspection: %+v, %v", pending, err)
	}
	if _, err := store.ApplyRegisteredRecovery(ctx, req, sign(req), rotateAndRestore); !errors.Is(err, ErrConflict) {
		t.Fatalf("signer changes during RUNNING CAS were ignored: %v", err)
	}
	if _, err := store.ApplyRegisteredRecovery(ctx, req, sign(req), mirror); !errors.Is(err, ErrConflict) {
		t.Fatalf("restoring the old keys reactivated a superseded permit: %v", err)
	}
	verifyHalted(t, ctx, store, halted)
	if _, err := store.ReadRecovery(ctx, req.ID); !errors.Is(err, ErrDenied) {
		t.Fatalf("superseded permit produced an activation receipt: %v", err)
	}
	obsolete, err := store.InspectRecovery(ctx, req.ID)
	if err != nil || obsolete.Status != "superseded" || obsolete.CommittedState != nil ||
		obsolete.PermitSignerRevision == obsolete.CurrentSignerRevision {
		t.Fatalf("obsolete signer policy inspection: %+v, %v", obsolete, err)
	}
	expiring, _ := requestRecovery(store, stop, halted, "expiring-registry")
	expiring.ExpiresAt = time.Now().Add(3 * time.Second).Unix()
	if _, err := store.AuthorizeRegisteredRecovery(ctx, expiring, sign(expiring), mirror); err != nil {
		t.Fatal(err)
	}
	expiry := time.NewTimer(time.Until(time.Unix(expiring.ExpiresAt, 0)))
	defer expiry.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-expiry.C:
	}
	expired, err := store.InspectRecovery(ctx, expiring.ID)
	if err != nil || expired.Status != "expired" || expired.CommittedState != nil {
		t.Fatalf("expired recovery permit inspection: %+v, %v", expired, err)
	}
	if _, err := store.ApplyRegisteredRecovery(ctx, expiring, sign(expiring), mirror); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired permit advanced the stopped authority: %v", err)
	}

	fresh, _ := requestRecovery(store, stop, halted, "current-registry")
	if _, err := store.AuthorizeRegisteredRecovery(ctx, fresh, sign(fresh), mirror); err != nil {
		t.Fatal(err)
	}
	detached, err := NewRecoveryAuthorizer(grants)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplySignedRecovery(ctx, fresh, detached, sign(fresh), mirror); !errors.Is(err, ErrConflict) {
		t.Fatalf("detached verifier applied a registry-bound permit: %v", err)
	}
	for range 2 {
		got, err := store.ApplyRegisteredRecovery(ctx, fresh, sign(fresh), mirror)
		if err != nil || got.State != fresh.runningState() {
			t.Fatalf("current registry and permit did not converge: %+v, %v", got, err)
		}
	}
	report, err := store.InspectRecovery(ctx, fresh.ID)
	if err != nil || report.Status != "committed" || report.CommittedState == nil ||
		*report.CommittedState != fresh.runningState() {
		t.Fatalf("current recovery receipt inspection: %+v, %v", report, err)
	}
	if _, err := store.ApplyStop(ctx, StopCommand{ID: "after-registry-recovery", Actor: "operator",
		Reason: "new drain", Fence: fresh.runningState().Fence, Target: DrainScheduling}); err != nil {
		t.Fatal(err)
	}
	report, err = store.InspectRecovery(ctx, fresh.ID)
	if err != nil || report.Status != "superseded" || report.CommittedState == nil ||
		report.AuthorityState.Mode != DrainScheduling {
		t.Fatalf("historical recovery receipt inspection: %+v, %v", report, err)
	}
	if _, err := store.ReadRecovery(ctx, fresh.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("a historical receipt could still reopen the FDB mirror: %v", err)
	}
	t.Log("etcd fenced signer updates during authorization and application; restored keys could not reuse the old permit")
}
