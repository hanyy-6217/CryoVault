package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cryovault/internal/operation"
	"cryovault/internal/resource"
	"golang.org/x/sys/unix"
)

func tapeFixtureField[T any](value T) *T { return &value }

func testTapeSimulatorFixture(t *testing.T) tapeSimulatorFixture {
	t.Helper()
	file, err := os.Open("testdata/tape-simulator.json")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	fixture, err := readEvidence[tapeSimulatorFixture](file, "test tape simulator fixture")
	if err != nil {
		t.Fatal(err)
	}
	return fixture
}

func testImportRequest() tapeTransferRequest {
	return tapeTransferRequest{ID: "import-1", Actor: "test", Barcode: "TEST001", Pool: "archive",
		Source: resource.VolumeLocation{Library: "sim-library", Kind: resource.ImportExport, Address: 20},
		Target: resource.VolumeLocation{Library: "sim-library", Kind: resource.StorageElement, Address: 10}}
}

func tapeTestCommand(t *testing.T, directory, command string, payload any, options ...string) (any, error) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return tapeSimulationCommand(command, append([]string{"--simulator", directory}, options...), bytes.NewReader(body))
}

func setupTapeTest(t *testing.T, fixture tapeSimulatorFixture) string {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "simulator")
	if _, err := tapeTestCommand(t, directory, "simulate-init", fixture); err != nil {
		t.Fatal(err)
	}
	return directory
}

func editTapeState(t *testing.T, directory string, edit func(*tapeSimulator)) {
	t.Helper()
	store, release, err := openTapeSimulator(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	edit(&store.data)
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
}

func TestTapeSimulatorImportRecoveryAndExport(t *testing.T) {
	directory := setupTapeTest(t, testTapeSimulatorFixture(t))
	request := testImportRequest()
	if _, err := tapeTestCommand(t, directory, "import", request, "--check"); err != nil {
		t.Fatal(err)
	}
	if _, err := tapeTestCommand(t, directory, "status", nil, "--id", request.ID); err == nil {
		t.Fatal("read-only preflight recorded an operation")
	}
	moved, err := tapeTestCommand(t, directory, "import", request, "--simulate-interruption", "after-move")
	if err != nil {
		t.Fatal(err)
	}
	pending := moved.(tapeTransferRecord)
	if !pending.Simulated || pending.State != operation.Unknown || pending.MoveRevision != 1 {
		t.Fatalf("unexpected moved state: %+v", pending)
	}
	editTapeState(t, directory, func(state *tapeSimulator) {
		if len(state.Fixture.Topology.Bindings) != 0 {
			t.Fatal("pool registration preceded landing verification")
		}
		for i := range state.Fixture.Topology.ElementSnapshots {
			state.Fixture.Topology.ElementSnapshots[i].Elements[2].Barcode = tapeFixtureField("WRONG")
		}
	})
	observed, err := tapeTestCommand(t, directory, "reconcile", nil, "--id", request.ID)
	if err != nil || observed.(tapeTransferRecord).State != operation.Unknown ||
		!strings.Contains(observed.(tapeTransferRecord).Observation, "barcode") {
		t.Fatalf("wrong landing lost quarantine: %+v %v", observed, err)
	}

	conflicting := request
	conflicting.Actor = "other"
	if _, err := tapeTestCommand(t, directory, "import", conflicting); err == nil {
		t.Fatal("conflicting idempotency request was accepted")
	}
	other := request
	other.ID = "other-import"
	if _, err := tapeTestCommand(t, directory, "import", other); err == nil {
		t.Fatal("new transfer was admitted while landing was unresolved")
	}
	editTapeState(t, directory, func(state *tapeSimulator) {
		for i := range state.Fixture.Topology.ElementSnapshots {
			state.Fixture.Topology.ElementSnapshots[i].Elements[2].Barcode = tapeFixtureField("TEST001")
		}
	})
	completed, err := tapeTestCommand(t, directory, "reconcile", nil, "--id", request.ID)
	if err != nil || completed.(tapeTransferRecord).State != operation.Succeeded ||
		completed.(tapeTransferRecord).Placement != "IN_POOL" {
		t.Fatalf("could not reconcile observed move: %+v %v", completed, err)
	}
	replay, err := tapeTestCommand(t, directory, "import", request)
	if err != nil || replay.(tapeTransferRecord).MoveRevision != 1 ||
		!replay.(tapeTransferRecord).CompletedAt.Equal(*completed.(tapeTransferRecord).CompletedAt) {
		t.Fatalf("import replay did not preserve its original result: %+v %v", replay, err)
	}

	export := request
	export.ID, export.Source, export.Target = "export-1", request.Target, request.Source
	export.Target.Address = 21
	exported, err := tapeTestCommand(t, directory, "export", export)
	if err != nil || exported.(tapeTransferRecord).State != operation.Succeeded ||
		exported.(tapeTransferRecord).Placement != "AT_EXPORT_SLOT" ||
		exported.(tapeTransferRecord).Protection != "PROTECTED" {
		t.Fatalf("unexpected export: %+v %v", exported, err)
	}
	editTapeState(t, directory, func(state *tapeSimulator) {
		binding := state.Fixture.Topology.Bindings[0]
		if state.Revision != 2 || len(state.Fixture.Topology.Bindings) != 1 ||
			binding.Pool != export.Pool || binding.Expected != export.Target || state.PendingID != "" {
			t.Fatalf("unexpected finalized state: %+v", state)
		}
	})
}

func TestTapeSimulatorPreflightDenialsAndUnknownBeforeMove(t *testing.T) {
	directory := setupTapeTest(t, testTapeSimulatorFixture(t))
	request := testImportRequest()
	occupied := request
	occupied.Target.Address = 11
	if _, err := tapeTestCommand(t, directory, "import", occupied); err == nil || !strings.Contains(err.Error(), "occupied") {
		t.Fatalf("occupied target: %v", err)
	}
	wrong := request
	wrong.Barcode = "WRONG"
	if _, err := tapeTestCommand(t, directory, "import", wrong); err == nil || !strings.Contains(err.Error(), "barcode") {
		t.Fatalf("wrong source barcode: %v", err)
	}
	unconfigured := request
	unconfigured.Pool = "invalid"
	if _, err := tapeTestCommand(t, directory, "import", unconfigured); err == nil || !strings.Contains(err.Error(), "configured pool") {
		t.Fatalf("unconfigured pool: %v", err)
	}
	first, err := tapeTestCommand(t, directory, "import", request, "--simulate-interruption", "before-move")
	if err != nil || first.(tapeTransferRecord).State != operation.Unknown {
		t.Fatalf("unexpected intent: %+v %v", first, err)
	}
	replayed, err := tapeTestCommand(t, directory, "import", request)
	if err != nil || replayed.(tapeTransferRecord).State != operation.Unknown || replayed.(tapeTransferRecord).MoveRevision != 0 {
		t.Fatalf("import replay dispatched the unknown intent: %+v %v", replayed, err)
	}
	unchanged, err := tapeTestCommand(t, directory, "reconcile", nil, "--id", request.ID)
	if err != nil || unchanged.(tapeTransferRecord).State != operation.Failed ||
		unchanged.(tapeTransferRecord).Placement != "UNCHANGED" {
		t.Fatalf("reconcile did not verify unchanged simulated placement: %+v %v", unchanged, err)
	}
	replayed, err = tapeTestCommand(t, directory, "import", request)
	if err != nil || replayed.(tapeTransferRecord).State != operation.Failed || replayed.(tapeTransferRecord).MoveRevision != 0 {
		t.Fatalf("completed failed request moved tape on replay: %+v %v", replayed, err)
	}
	request.ID = "new-import"
	restarted, err := tapeTestCommand(t, directory, "import", request)
	if err != nil || restarted.(tapeTransferRecord).State != operation.Succeeded ||
		restarted.(tapeTransferRecord).MoveRevision != 1 {
		t.Fatalf("new transfer after verified no-effect failed: %+v %v", restarted, err)
	}

}

func TestTapeSimulatorExportRejectsBusyUnprotectedAndOccupied(t *testing.T) {
	directory := setupTapeTest(t, testTapeSimulatorFixture(t))
	request := testImportRequest()
	if _, err := tapeTestCommand(t, directory, "import", request); err != nil {
		t.Fatal(err)
	}
	request.ID, request.Source, request.Target = "export-1", request.Target, request.Source
	request.Target.Address = 22
	if _, err := tapeTestCommand(t, directory, "export", request); err == nil || !strings.Contains(err.Error(), "occupied") {
		t.Fatalf("occupied export slot: %v", err)
	}
	request.Target.Address = 21
	editTapeState(t, directory, func(state *tapeSimulator) {
		evidence := state.Fixture.Export[request.Barcode]
		evidence.ActiveTasks = tapeFixtureField(1)
		state.Fixture.Export[request.Barcode] = evidence
	})
	if _, err := tapeTestCommand(t, directory, "export", request); err == nil || !strings.Contains(err.Error(), "in-flight") {
		t.Fatalf("in-flight use: %v", err)
	}
	editTapeState(t, directory, func(state *tapeSimulator) {
		evidence := state.Fixture.Export[request.Barcode]
		evidence.ActiveTasks = tapeFixtureField(0)
		evidence.Versions[0].VerifiedOnlineDomainsAfter = []string{"rack-a", "rack-a"}
		state.Fixture.Export[request.Barcode] = evidence
	})
	if _, err := tapeTestCommand(t, directory, "export", request); err == nil || !strings.Contains(err.Error(), "reduce protection") {
		t.Fatalf("loss of failure domains: %v", err)
	}
	if _, err := tapeTestCommand(t, directory, "status", nil, "--id", request.ID); err == nil {
		t.Fatal("failed export recorded or dispatched a move")
	}
}

func TestTapeSimulatorFormatPreflightAndStatusOnlyRead(t *testing.T) {
	fixture := testTapeSimulatorFixture(t)
	request := tapeFormatRequest{ID: "format-1", Actor: "test", Barcode: "TEST001", Volume: "uuid-test", Generation: 3}
	fixture.Format = map[string]tapeFormatEvidence{request.Barcode: {
		Volume: request.Volume, Generation: request.Generation, DedicatedOwner: true,
		AdmissionClosed: true, WorkerDrained: true, LiveReferences: tapeFixtureField(uint64(0)),
		UnknownOperations: tapeFixtureField(uint64(0)), RetentionClear: true, RecoveryPathsSafe: true,
		Authorization: &request,
	}}
	fixture.FormatOps = make(map[string]tapeFormatObservation)
	for index, status := range []string{"UNKNOWN", "COMPLETION_CANDIDATE", "VERIFIED_NO_EFFECT"} {
		operation := request
		operation.ID = "format-" + strings.ToLower(status)
		observation := tapeFormatObservation{Request: operation, ObservedVolume: request.Volume,
			ObservedGeneration: request.Generation, RemountVerified: true, OriginalIntact: index != 1}
		if index == 1 {
			observation.ObservedGeneration++
			observation.ObservedOperation = operation.ID
		}
		observation.VerifiedNoExecution = index == 2
		fixture.FormatOps[operation.ID] = observation
	}
	directory := setupTapeTest(t, fixture)
	if _, err := tapeTestCommand(t, directory, "import", testImportRequest()); err != nil {
		t.Fatal(err)
	}
	stateFile := filepath.Join(directory, "state.json")
	before, err := os.ReadFile(stateFile)
	if err != nil {
		t.Fatal(err)
	}
	result, err := tapeTestCommand(t, directory, "format-preflight", request)
	if err != nil || result.(tapeFormatReport).State != "SIMULATION_PREFLIGHT_PASSED" {
		t.Fatalf("simulated preflight: %+v %v", result, err)
	}
	wrong := request
	wrong.Generation++
	result, err = tapeTestCommand(t, directory, "format-preflight", wrong)
	if err != nil || result.(tapeFormatReport).State != "BLOCKED" {
		t.Fatalf("stale generation preflight: %+v %v", result, err)
	}
	for _, status := range []string{"UNKNOWN", "COMPLETION_CANDIDATE", "VERIFIED_NO_EFFECT"} {
		result, err := tapeTestCommand(t, directory, "format-status", nil, "--id", "format-"+strings.ToLower(status))
		if err != nil || result.(tapeFormatReport).State != status {
			t.Fatalf("expected format observation %s: %+v %v", status, result, err)
		}
	}
	after, err := os.ReadFile(stateFile)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("read-only format commands changed simulator state")
	}
}

func TestTapeSimulatorLockReplacementCannotAdmitSecondOwner(t *testing.T) {
	directory := setupTapeTest(t, testTapeSimulatorFixture(t))
	request := testImportRequest()
	owner, release, err := openTapeSimulator(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := owner.transfer("import", request, "after-move"); err != nil {
		t.Fatal(err)
	}
	lockPath := filepath.Join(directory, "state.lock")
	if err := os.Rename(lockPath, lockPath+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lockPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := tapeTestCommand(t, directory, "reconcile", nil, "--id", request.ID); err == nil {
		t.Fatal("second operator acquired the namespace via the replacement lock")
	}
	if _, err := owner.reconcile(request.ID); err == nil {
		t.Fatal("old owner wrote the result after the recorded lock identity changed")
	}
	release()
	result, err := tapeTestCommand(t, directory, "reconcile", nil, "--id", request.ID)
	if err != nil || result.(tapeTransferRecord).State != operation.Succeeded ||
		result.(tapeTransferRecord).MoveRevision != 1 {
		t.Fatalf("original move did not reconcile exactly once: %+v %v", result, err)
	}
}

func TestTapeSimulatorRejectsReboundDirectoryAndStateSymlink(t *testing.T) {
	directory := setupTapeTest(t, testTapeSimulatorFixture(t))
	owner, release, err := openTapeSimulator(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	original := directory + ".original"
	if err := os.Rename(directory, original); err != nil {
		t.Fatal(err)
	}
	if _, err := tapeTestCommand(t, directory, "simulate-init", testTapeSimulatorFixture(t)); err != nil {
		t.Fatal(err)
	}
	request := testImportRequest()
	if _, err := owner.transfer("import", request, ""); err == nil {
		t.Fatal("operator published its intent to the replacement directory")
	}
	if _, err := tapeTestCommand(t, directory, "status", nil, "--id", request.ID); err == nil {
		t.Fatal("replacement simulator contains an intent from the old owner")
	}
	release()
	statePath := filepath.Join(directory, "state.json")
	if err := os.Remove(statePath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(original, "state.json"), statePath); err != nil {
		t.Fatal(err)
	}
	if _, err := tapeTestCommand(t, directory, "import", request); err == nil {
		t.Fatal("simulator accepted a state file from another namespace")
	}
}

func TestTapeSimulatorKeepsLegacyLockAndExistingInitialization(t *testing.T) {
	fixture := testTapeSimulatorFixture(t)
	directory := setupTapeTest(t, fixture)
	legacy, err := os.OpenFile(filepath.Join(directory, "state.lock"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if err := unix.Flock(int(legacy.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	request := testImportRequest()
	if _, err := tapeTestCommand(t, directory, "import", request); err == nil {
		t.Fatal("new operator bypassed an old process holding the original lock")
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := tapeTestCommand(t, directory, "import", request, "--simulate-interruption", "after-move"); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(filepath.Join(directory, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tapeTestCommand(t, directory, "simulate-init", fixture); err == nil {
		t.Fatal("initialization replaced an existing simulator")
	}
	after, err := os.Stat(filepath.Join(directory, "state.json"))
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("failed initialization replaced state: %v", err)
	}
	pending, err := tapeTestCommand(t, directory, "status", nil, "--id", request.ID)
	if err != nil || pending.(tapeTransferRecord).State != operation.Unknown ||
		pending.(tapeTransferRecord).MoveRevision != 1 {
		t.Fatalf("pending move was lost during competing initialization: %v %v", pending, err)
	}
}
