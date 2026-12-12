//go:build foundationdb && cgo

package workerclient_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cryovault/api/workerpb"
	"cryovault/internal/operation"
	"cryovault/internal/safety"
	"cryovault/internal/safety/fdbmirror"
	"cryovault/internal/workerclient"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

const disasterScope = "disaster-site-integration"

func siteGateway(t *testing.T, ctx context.Context, client *http.Client, endpoint, method string, input, output any) {
	t.Helper()
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+method, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	reply, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		t.Fatalf("disposable etcd RPC %s: %s", method, reply.Status)
	}
	if err := json.NewDecoder(reply.Body).Decode(output); err != nil {
		t.Fatal(err)
	}
}

func siteFDB(t *testing.T, file string) fdb.Database {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil || !strings.HasPrefix(string(raw), "cryovault:poc4@127.0.0.1:") {
		t.Fatalf("expected disposable site FDB: %v", err)
	}
	db, err := fdb.OpenDatabase(file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

func siteMirrorSeed(t *testing.T, db fdb.Database, state safety.State) {
	t.Helper()
	_, err := db.Transact(func(tr fdb.Transaction) (interface{}, error) {
		tr.Set(fdb.Key(tuple.Tuple{"safety_admission", disasterScope}.Pack()),
			tuple.Tuple{state.Fence.Incarnation, state.Fence.Epoch, string(state.Mode)}.Pack())
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func siteRecoveryVote(t *testing.T, request safety.RecoveryRequest) (*safety.RecoveryAuthorizer, [2]safety.SignedRecoveryVote) {
	t.Helper()
	var grants [2]safety.RecoverySigner
	var votes [2]safety.SignedRecoveryVote
	for i, principal := range []string{"site-reviewer-a", "site-reviewer-b"} {
		public, private, err := ed25519.GenerateKey(nil)
		if err != nil {
			t.Fatal(err)
		}
		grants[i] = safety.RecoverySigner{Principal: principal, Scope: request.Scope, Key: public}
		votes[i] = safety.SignedRecoveryVote{Principal: principal,
			Signature: ed25519.Sign(private, safety.RecoveryVotePayload(request, principal))}
	}
	authority, err := safety.NewRecoveryAuthorizer(grants[:])
	if err != nil {
		t.Fatal(err)
	}
	return authority, votes
}

func seedRestoredSite(t *testing.T, ctx context.Context, client *http.Client, sourceURL, targetURL string,
	source, target fdb.Database, recovery safety.RecoveryResult, readonly safety.State) {
	t.Helper()
	// Copy committed old control evidence to the isolated restore. Seed
	// target authority in readonly atomically with the historical records.
	prefix := "/cryovault/safety/" + disasterScope + "/"
	puts := make([]map[string]any, 0, 3)
	for _, suffix := range []string{"permit", "result"} {
		key := []byte(prefix + "recovery/" + recovery.Request.ID + "/" + suffix)
		var reply struct{ Kvs []struct{ Key, Value []byte } }
		siteGateway(t, ctx, client, sourceURL, "/v3/kv/range", map[string][]byte{"key": key}, &reply)
		if len(reply.Kvs) != 1 || !bytes.Equal(reply.Kvs[0].Key, key) || len(reply.Kvs[0].Value) == 0 {
			t.Fatalf("missing original source recovery %s", suffix)
		}
		puts = append(puts, map[string]any{"request_put": map[string][]byte{"key": key, "value": reply.Kvs[0].Value}})
	}
	state, err := json.Marshal(readonly)
	if err != nil {
		t.Fatal(err)
	}
	puts = append(puts, map[string]any{"request_put": map[string][]byte{"key": []byte(prefix + "state"), "value": state}})
	var committed struct{ Succeeded bool }
	siteGateway(t, ctx, client, targetURL, "/v3/kv/txn", map[string]any{"success": puts}, &committed)
	if !committed.Succeeded {
		t.Fatal("restored control records did not commit")
	}

	keys := []fdb.Key{
		fdb.Key(tuple.Tuple{"safety_admission", disasterScope}.Pack()),
		fdb.Key(tuple.Tuple{"safety_admission_recovery", disasterScope,
			recovery.State.Fence.Incarnation, recovery.State.Fence.Epoch}.Pack()),
	}
	records, err := source.ReadTransact(func(tr fdb.ReadTransaction) (interface{}, error) {
		values := make([][]byte, len(keys))
		for i, key := range keys {
			value, err := tr.Get(key).Get()
			if err != nil {
				return nil, err
			}
			if len(value) == 0 {
				return nil, errors.New("missing source FDB authority or receipt")
			}
			values[i] = value
		}
		return values, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = target.Transact(func(tr fdb.Transaction) (interface{}, error) {
		for i, key := range keys {
			tr.Set(key, records.([][]byte)[i])
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRealWorkerDisasterSiteFence(t *testing.T) {
	sourceFile, targetFile := os.Getenv("CRYOVAULT_TEST_FDB_CLUSTER"), os.Getenv("CRYOVAULT_TEST_RESTORED_FDB_CLUSTER")
	sourceURL, targetURL := os.Getenv("CRYOVAULT_TEST_ETCD_URL"), os.Getenv("CRYOVAULT_TEST_RESTORED_ETCD_URL")
	bins := os.Getenv("CRYOVAULT_TEST_WORKER_BIN")
	if sourceFile == "" || targetFile == "" || sourceURL == "" || targetURL == "" || bins == "" {
		t.Skip("requires the disposable two-site Worker launcher")
	}
	if sourceFile == targetFile || sourceURL == targetURL ||
		!strings.HasPrefix(sourceURL, "http://127.0.0.1:") || !strings.HasPrefix(targetURL, "http://127.0.0.1:") {
		t.Fatal("site integration requires distinct loopback services")
	}
	sourceConfig, err := os.ReadFile(sourceFile)
	if err != nil {
		t.Fatal(err)
	}
	targetConfig, err := os.ReadFile(targetFile)
	if err != nil || bytes.Equal(sourceConfig, targetConfig) {
		t.Fatalf("site integration requires distinct FoundationDB configurations: %v", err)
	}
	if err := fdb.APIVersion(740); err != nil {
		t.Fatal(err)
	}
	source, target := siteFDB(t, sourceFile), siteFDB(t, targetFile)
	client := &http.Client{Timeout: 2 * time.Second}
	oldControl, err := safety.NewEtcdStops(sourceURL, disasterScope, client)
	if err != nil {
		t.Fatal(err)
	}
	newControl, err := safety.NewEtcdStops(targetURL, disasterScope, client)
	if err != nil {
		t.Fatal(err)
	}
	oldMirror, err := fdbmirror.New(source, disasterScope)
	if err != nil {
		t.Fatal(err)
	}
	newMirror, err := fdbmirror.New(target, disasterScope)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	running, err := oldControl.ReadSafety(ctx)
	if err != nil || running.Mode != safety.Running {
		t.Fatalf("old site authority: %+v, %v", running, err)
	}
	siteMirrorSeed(t, source, running)
	exe := filepath.Join(bins, "cryo-tape-worker")
	worker := startSimulation(t, ctx, exe, workerpb.DeviceKind_DEVICE_KIND_TAPE, "source-node", "tape", running.Fence)
	if err := oldControl.RegisterWorkerSessions(ctx, running.Fence, []safety.WorkerIdentity{worker.Identity()}); err != nil {
		t.Fatal(err)
	}
	stop := safety.StopCommand{ID: "original-site-stop", Actor: "test-operator", Reason: "capture a real old recovery vote",
		Fence: running.Fence, Target: safety.HaltImmediate}
	controller := workerclient.Coordinator{Control: oldControl, Mirror: oldMirror}
	halted, err := controller.Halt(ctx, stop, []safety.WorkerIdentity{worker.Identity()},
		map[safety.WorkerIdentity]workerclient.DrainEndpoint{worker.Identity(): worker})
	if err != nil || halted.Mode != safety.Halted {
		t.Fatalf("original site stop: %+v, %v", halted, err)
	}
	request := safety.RecoveryRequest{ID: "original-site-recover", StopID: stop.ID, Scope: disasterScope,
		Fence: halted.Fence, DeviceSHA256: strings.Repeat("1", 64), UnknownOperationsSHA256: strings.Repeat("2", 64),
		Reason: "approve prior simulated site", ExpiresAt: time.Now().Add(time.Minute).Unix()}
	authorizer, votes := siteRecoveryVote(t, request)
	if _, err := oldControl.AuthorizeSignedRecovery(ctx, request, authorizer, votes, oldMirror); err != nil {
		t.Fatal(err)
	}
	recovery, err := oldControl.ApplySignedRecovery(ctx, request, authorizer, votes, oldMirror)
	if err != nil || recovery.State.Mode != safety.Running {
		t.Fatalf("old signed recovery: %+v, %v", recovery, err)
	}
	if _, err := oldMirror.ReconcileRecovery(ctx, oldControl, request.ID); err != nil {
		t.Fatal(err)
	}

	oldFence := recovery.State.Fence
	oldWorker := startSimulation(t, ctx, exe, workerpb.DeviceKind_DEVICE_KIND_TAPE, "source-node", "tape", oldFence)
	if err := oldControl.RegisterWorkerSessions(ctx, oldFence, []safety.WorkerIdentity{oldWorker.Identity()}); err != nil {
		t.Fatal(err)
	}
	oldCommand := safety.Admission{OperationID: "source-before-isolation", Action: safety.Write, Fence: oldFence,
		Deadline: time.Now().Add(10 * time.Second)}
	if err := oldWorker.Invoke(ctx, oldControl, oldMirror, oldCommand, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	// Simulate isolating the old device entrance while the stale site
	// keeps serving RUNNING and its original signed recovery receipt.
	isolationFence := safety.Fence{Incarnation: oldFence.Incarnation, Epoch: oldFence.Epoch + 1}
	ack, err := oldWorker.DrainStop(ctx, isolationFence)
	if err != nil || !ack.QueueDrained || ack.Fence != isolationFence || ack.Worker != oldWorker.Identity() {
		t.Fatalf("old Worker isolation proof: %+v, %v", ack, err)
	}

	restored := safety.State{Fence: safety.Fence{Incarnation: "restore-inc", Epoch: oldFence.Epoch}, Mode: safety.RecoveryReadonly}
	seedRestoredSite(t, ctx, client, sourceURL, targetURL, source, target, recovery, restored)
	if snapshot, err := newMirror.ReadSafety(ctx); err != nil || snapshot != recovery.State {
		t.Fatalf("restored FDB did not contain the old snapshot: %+v, %v", snapshot, err)
	}
	if _, err := oldControl.ReadRecovery(ctx, request.ID); err != nil {
		t.Fatalf("source receipt vanished during isolation: %v", err)
	}
	if _, err := newControl.ReadRecovery(ctx, request.ID); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("new site accepted prior recovery receipt: %v", err)
	}
	if _, err := newControl.ApplySignedRecovery(ctx, request, authorizer, votes, newMirror); !errors.Is(err, safety.ErrConflict) {
		t.Fatalf("new site accepted the valid old signed vote: %v", err)
	}

	targetWorker := startSimulation(t, ctx, exe, workerpb.DeviceKind_DEVICE_KIND_TAPE, "restored-node", "tape", restored.Fence)
	oldJournal, targetJournal := operation.Journal{Directory: t.TempDir()}, operation.Journal{Directory: t.TempDir()}
	oldCommand.OperationID = "source-after-isolation"
	if err := safety.Check(ctx, oldControl, oldMirror, oldCommand, time.Now); err != nil {
		t.Fatalf("old site stopped advertising its stale running epoch: %v", err)
	}
	if got, err := oldWorker.InvokeJournaled(ctx, oldJournal, oldControl, oldMirror, oldCommand, 5*time.Millisecond); got != (operation.Outcome{}) || !errors.Is(err, safety.ErrMismatch) {
		t.Fatalf("isolated source Worker admitted a new intent: %+v, %v", got, err)
	}

	for _, mirrored := range []bool{false, true} {
		if mirrored {
			// Test-only bootstrap of the new-isolated authority.
			siteMirrorSeed(t, target, restored)
			if _, err := newMirror.ReconcileRecovery(ctx, oldControl, request.ID); !errors.Is(err, safety.ErrConflict) {
				t.Fatalf("old site's live recovery receipt regressed the mirror: %v", err)
			}
		}
		for i, fence := range []safety.Fence{oldFence, {Incarnation: restored.Fence.Incarnation, Epoch: oldFence.Epoch - 1}, restored.Fence} {
			command := oldCommand
			command.Fence = fence
			expected := safety.ErrMismatch
			if mirrored && i == 2 {
				expected = safety.ErrDenied
			}
			if got, err := targetWorker.InvokeJournaled(ctx, targetJournal, newControl, newMirror, command, 5*time.Millisecond); got != (operation.Outcome{}) || !errors.Is(err, expected) {
				t.Fatalf("restore admitted old or readonly command at %+v: outcome=%+v, err=%v", fence, got, err)
			}
		}
	}
	for _, journal := range []operation.Journal{oldJournal, targetJournal} {
		if entries, err := os.ReadDir(journal.Directory); err != nil || len(entries) != 0 {
			t.Fatalf("rejected work left command intent: %v, %v", entries, err)
		}
	}
	oldStatus, err := oldWorker.Status(ctx)
	if err != nil || !oldStatus.EntranceClosed || oldStatus.InFlight != 0 {
		t.Fatalf("old endpoint did not stay isolated: %+v, %v", oldStatus, err)
	}
	for _, reader := range []safety.Reader{newControl, newMirror} {
		if current, err := reader.ReadSafety(ctx); err != nil || current != restored {
			t.Fatalf("restored authority changed after the replay: %+v, %v", current, err)
		}
	}
	t.Log("AT-046: old authority still RUNNING and old signed receipt live; isolated source and restored site produced zero new intents, readonly survived snapshot and token replay")
}
