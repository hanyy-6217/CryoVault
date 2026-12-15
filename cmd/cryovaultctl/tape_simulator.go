package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"cryovault/internal/operation"
	"cryovault/internal/resource"
	"golang.org/x/sys/unix"
)

const tapeSimulatorMode = "cryovault-tape-simulator-v1"

var tapeOperationID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type tapeTransferRequest struct {
	ID      string                  `json:"id"`
	Actor   string                  `json:"actor"`
	Barcode string                  `json:"barcode"`
	Pool    string                  `json:"pool"`
	Source  resource.VolumeLocation `json:"source"`
	Target  resource.VolumeLocation `json:"target"`
}

type tapeExportVersion struct {
	VersionID                  string   `json:"version_id"`
	RequiredDomains            int      `json:"required_domains"`
	VerifiedOnlineDomainsAfter []string `json:"verified_online_domains_after"`
}

type tapeExportEvidence struct {
	ActiveTasks *int                `json:"active_tasks"`
	Versions    []tapeExportVersion `json:"versions"`
}

type tapeSimulatorFixture struct {
	Topology  resource.TopologyInput           `json:"topology"`
	Pools     []string                         `json:"pools"`
	Export    map[string]tapeExportEvidence    `json:"export_evidence,omitempty"`
	Format    map[string]tapeFormatEvidence    `json:"format_evidence,omitempty"`
	FormatOps map[string]tapeFormatObservation `json:"format_observations,omitempty"`
}

type tapeTransferRecord struct {
	Simulated     bool                `json:"simulated"`
	Request       tapeTransferRequest `json:"request"`
	Direction     string              `json:"direction"`
	State         operation.State     `json:"state"`
	StartedAt     time.Time           `json:"started_at"`
	StartRevision uint64              `json:"start_revision"`
	MoveRevision  uint64              `json:"move_revision,omitempty"`
	CompletedAt   *time.Time          `json:"completed_at,omitempty"`
	Placement     string              `json:"placement,omitempty"`
	Protection    string              `json:"protection,omitempty"`
	Observation   string              `json:"observation,omitempty"`
}

type tapeSimulator struct {
	Mode       string                        `json:"mode"`
	Fixture    tapeSimulatorFixture          `json:"fixture"`
	Revision   uint64                        `json:"revision"`
	PendingID  string                        `json:"pending_id,omitempty"`
	Operations map[string]tapeTransferRecord `json:"operations"`
}

type tapeSimulationStore struct {
	directory string
	folder    *os.File
	lock      *os.File
	data      tapeSimulator
}

func (store *tapeSimulationStore) checkBinding() error {
	current, err := os.Lstat(store.directory)
	if err != nil {
		return err
	}
	opened, err := store.folder.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(current, opened) {
		return fmt.Errorf("tape simulator directory changed")
	}
	return checkTapeStateFile(store.folder, "state.lock", store.lock)
}

func checkTapeStateFile(folder *os.File, name string, file *os.File) error {
	var named, opened unix.Stat_t
	if err := unix.Fstatat(int(folder.Fd()), name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if err := unix.Fstat(int(file.Fd()), &opened); err != nil {
		return err
	}
	if named.Dev != opened.Dev || named.Ino != opened.Ino {
		return fmt.Errorf("tape simulator %s changed", name)
	}
	return nil
}

func syncTapeSimulatorParent(directory string) error {
	parent, err := os.Open(filepath.Dir(directory))
	if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), parent.Close())
}

func (store *tapeSimulationStore) save() error {
	if err := store.checkBinding(); err != nil {
		return err
	}
	directory := int(store.folder.Fd())
	name := ".tape-state-" + rand.Text()
	fd, err := unix.Openat(directory, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), name)
	defer unix.Unlinkat(directory, name, 0)
	if err := json.NewEncoder(file).Encode(store.data); err != nil {
		file.Close()
		return err
	}
	syncErr := file.Sync()
	if err := errors.Join(syncErr, file.Close()); err != nil {
		return err
	}
	if err := store.checkBinding(); err != nil {
		return err
	}
	if err := unix.Renameat(directory, name, directory, "state.json"); err != nil {
		return err
	}
	if err := store.folder.Sync(); err != nil {
		return err
	}
	return store.checkBinding()
}

func lockTapeSimulator(directory string, create bool) (*tapeSimulationStore, func(), error) {
	if !filepath.IsAbs(directory) {
		return nil, nil, fmt.Errorf("simulator directory must be an absolute path")
	}
	fd, err := unix.Open(directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	folder := os.NewFile(uintptr(fd), directory)
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		folder.Close()
		return nil, nil, fmt.Errorf("lock tape simulator directory: %w", err)
	}
	flags := unix.O_RDWR | unix.O_NOFOLLOW | unix.O_CLOEXEC | unix.O_NONBLOCK
	if create {
		flags |= unix.O_CREAT | unix.O_EXCL
	}
	lockFD, err := unix.Openat(fd, "state.lock", flags, 0600)
	if err != nil {
		folder.Close()
		return nil, nil, err
	}
	lock := os.NewFile(uintptr(lockFD), "state.lock")
	release := func() { lock.Close(); folder.Close() }
	info, err := lock.Stat()
	if err != nil || !info.Mode().IsRegular() {
		release()
		return nil, nil, fmt.Errorf("tape simulator lock must be a regular file")
	}
	// Keep the file lock for processes using the original lock protocol.
	if err := unix.Flock(lockFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		release()
		return nil, nil, fmt.Errorf("lock tape simulator sidecar: %w", err)
	}
	store := &tapeSimulationStore{directory: directory, folder: folder, lock: lock}
	if err := store.checkBinding(); err != nil {
		release()
		return nil, nil, err
	}
	return store, release, nil
}

func openTapeSimulator(directory string) (*tapeSimulationStore, func(), error) {
	store, release, err := lockTapeSimulator(directory, false)
	if err != nil {
		return nil, nil, err
	}
	if err := store.load(); err != nil {
		release()
		return nil, nil, err
	}
	return store, release, nil
}

func (store *tapeSimulationStore) load() error {
	fd, err := unix.Openat(int(store.folder.Fd()), "state.json", unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), "state.json")
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return fmt.Errorf("tape simulator state must be a regular file")
	}
	data, err := readEvidence[tapeSimulator](file, "simulator state")
	if err != nil {
		return err
	}
	if data.Mode != tapeSimulatorMode || data.Operations == nil {
		return fmt.Errorf("unsupported tape simulator state")
	}
	// A previous publisher may have exited after rename and before sync.
	if err := errors.Join(store.folder.Sync(), syncTapeSimulatorParent(store.directory)); err != nil {
		return err
	}
	if err := store.checkBinding(); err != nil {
		return err
	}
	if err := checkTapeStateFile(store.folder, "state.json", file); err != nil {
		return err
	}
	store.data = data
	return nil
}

func initTapeSimulator(directory string, input io.Reader) (tapeSimulator, error) {
	fixture, err := readEvidence[tapeSimulatorFixture](input, "tape simulator fixture")
	if err != nil {
		return tapeSimulator{}, err
	}
	if !filepath.IsAbs(directory) || len(fixture.Pools) == 0 || len(fixture.Topology.ElementSnapshots) == 0 {
		return tapeSimulator{}, fmt.Errorf("initialization requires a new absolute directory, configured pools and element snapshots")
	}
	seen := make(map[string]bool)
	for _, name := range fixture.Pools {
		if name == "" || strings.TrimSpace(name) != name || seen[name] {
			return tapeSimulator{}, fmt.Errorf("invalid or repeated pool %q", name)
		}
		seen[name] = true
	}
	if _, err := resource.ReconcileTopology(fixture.Topology); err != nil {
		return tapeSimulator{}, err
	}
	for _, binding := range fixture.Topology.Bindings {
		if !seen[binding.Pool] {
			return tapeSimulator{}, fmt.Errorf("binding for %q refers to an unknown pool", binding.Barcode)
		}
	}
	parentPath := filepath.Dir(directory)
	candidate, err := os.MkdirTemp(parentPath, ".tape-simulator-")
	if err != nil {
		return tapeSimulator{}, err
	}
	defer os.RemoveAll(candidate)
	store, release, err := lockTapeSimulator(candidate, true)
	if err != nil {
		return tapeSimulator{}, err
	}
	defer release()
	if err := store.lock.Sync(); err != nil {
		return tapeSimulator{}, err
	}
	store.data = tapeSimulator{Mode: tapeSimulatorMode, Fixture: fixture, Operations: make(map[string]tapeTransferRecord)}
	if err := store.save(); err != nil {
		return tapeSimulator{}, err
	}
	if err := unix.Renameat2(unix.AT_FDCWD, candidate, unix.AT_FDCWD, directory, unix.RENAME_NOREPLACE); err != nil {
		return tapeSimulator{}, err
	}
	return store.data, syncTapeSimulatorParent(directory)
}

func (store *tapeSimulationStore) preflight(direction string, request tapeTransferRequest) error {
	if !tapeOperationID.MatchString(request.ID) || !tapeOperationID.MatchString(request.Actor) ||
		!tapeOperationID.MatchString(request.Barcode) || !slices.Contains(store.data.Fixture.Pools, request.Pool) {
		return fmt.Errorf("a valid operation ID, actor, barcode and configured pool are required")
	}
	if _, found := store.data.Operations[request.ID]; found {
		return fmt.Errorf("operation %q is already recorded; inspect its status", request.ID)
	}
	if store.data.PendingID != "" {
		return fmt.Errorf("transfer %q is awaiting reconciliation", store.data.PendingID)
	}
	sourceKind := resource.ImportExport
	if direction == "export" {
		sourceKind = resource.StorageElement
	}
	if request.Source.Kind != sourceKind {
		return fmt.Errorf("%s source must be a %s element", direction, sourceKind)
	}
	topology := store.data.Fixture.Topology
	if err := resource.VerifyTapeTransferEndpoints(topology, request.Source, request.Target, request.Barcode, ""); err != nil {
		return err
	}
	bound := false
	for _, binding := range topology.Bindings {
		if binding.Barcode == request.Barcode {
			if binding.Pool != request.Pool || binding.Expected != request.Source {
				return fmt.Errorf("volume %q is already bound to a different pool or element", request.Barcode)
			}
			bound = true
		}
		if binding.Expected == request.Target {
			return fmt.Errorf("target element %d is assigned to volume %q", request.Target.Address, binding.Barcode)
		}
	}
	if direction == "export" {
		if !bound {
			return fmt.Errorf("volume %q is not registered in pool %q", request.Barcode, request.Pool)
		}
		return verifyTapeExport(store.data.Fixture.Export[request.Barcode])
	}
	return nil
}

func verifyTapeExport(evidence tapeExportEvidence) error {
	if evidence.ActiveTasks == nil || evidence.Versions == nil {
		return fmt.Errorf("export requires task and effective version evidence")
	}
	if *evidence.ActiveTasks != 0 {
		return fmt.Errorf("volume has in-flight tasks or unknown task state")
	}
	versions := make(map[string]bool)
	for _, version := range evidence.Versions {
		if version.VersionID == "" || versions[version.VersionID] || version.RequiredDomains < 1 {
			return fmt.Errorf("export evidence contains an invalid or repeated version policy")
		}
		versions[version.VersionID] = true
		domains := make(map[string]bool)
		for _, domain := range version.VerifiedOnlineDomainsAfter {
			if domain == "" || strings.TrimSpace(domain) != domain {
				return fmt.Errorf("version %q has an invalid surviving failure domain", version.VersionID)
			}
			domains[domain] = true
		}
		if len(domains) < version.RequiredDomains {
			return fmt.Errorf("export would reduce protection for version %q", version.VersionID)
		}
	}
	return nil
}

func (store *tapeSimulationStore) transfer(direction string, request tapeTransferRequest, interrupt string) (tapeTransferRecord, error) {
	if previous, found := store.data.Operations[request.ID]; found {
		if previous.Direction != direction || previous.Request != request {
			return tapeTransferRecord{}, fmt.Errorf("operation %q conflicts with its recorded request", request.ID)
		}
		return previous, nil
	}
	if err := store.preflight(direction, request); err != nil {
		return tapeTransferRecord{}, err
	}
	record := tapeTransferRecord{Simulated: true, Request: request, Direction: direction, State: operation.Unknown,
		StartedAt: time.Now().UTC(), StartRevision: store.data.Revision}
	store.data.Operations[request.ID] = record
	store.data.PendingID = request.ID
	if err := store.save(); err != nil {
		return tapeTransferRecord{}, err
	}
	if interrupt == "before-move" {
		return record, nil
	}
	store.move(record)
	if err := store.save(); err != nil {
		return tapeTransferRecord{}, err
	}
	if interrupt == "after-move" {
		return store.data.Operations[request.ID], nil
	}
	return store.reconcile(request.ID)
}

// move models the changers' effect only, before any pool registration.
func (store *tapeSimulationStore) move(record tapeTransferRecord) {
	request := record.Request
	for i := range store.data.Fixture.Topology.ElementSnapshots {
		snapshot := &store.data.Fixture.Topology.ElementSnapshots[i]
		if snapshot.WWID != request.Source.Library {
			continue
		}
		for j := range snapshot.Elements {
			element := &snapshot.Elements[j]
			switch uint32(*element.Address) {
			case request.Source.Address:
				full := false
				element.Full, element.Barcode = &full, nil
			case request.Target.Address:
				full := true
				element.Full, element.Barcode = &full, &request.Barcode
			}
		}
		snapshot.Observed = nil
		snapshot.ObservedAt = time.Now().UTC()
	}
	store.data.Revision++
	record.MoveRevision = store.data.Revision
	store.data.Operations[request.ID] = record
}

func (store *tapeSimulationStore) reconcile(id string) (tapeTransferRecord, error) {
	record, found := store.data.Operations[id]
	if !found {
		return tapeTransferRecord{}, fmt.Errorf("unknown tape operation %q", id)
	}
	if record.State != operation.Unknown {
		return record, nil
	}
	request := record.Request
	topology := &store.data.Fixture.Topology
	if store.data.PendingID == id && record.MoveRevision == 0 && record.StartRevision == store.data.Revision {
		// The simulator applies the move and its receipt in the same atomic state
		// replacement. The original placement plus unchanged revision therefore
		// proves no effect here; real hardware would require a separate proof.
		if err := resource.VerifyTapeTransferEndpoints(*topology, request.Source, request.Target, request.Barcode, ""); err == nil {
			record.State, record.Placement = operation.Failed, "UNCHANGED"
			record.Observation = "simulated original placement and revision proved no move"
			return store.finish(record)
		}
	}
	if store.data.PendingID != id || record.MoveRevision <= record.StartRevision || record.MoveRevision != store.data.Revision {
		record.Observation = "no matching simulated move receipt"
		return record, nil
	}
	if err := resource.VerifyTapeTransferEndpoints(*topology, request.Source, request.Target, "", request.Barcode); err != nil {
		record.Observation = err.Error()
		return record, nil
	}
	if record.Direction == "export" {
		if err := verifyTapeExport(store.data.Fixture.Export[request.Barcode]); err != nil {
			record.Observation = err.Error()
			return record, nil
		}
	}
	binding := resource.VolumeBinding{Barcode: request.Barcode, Pool: request.Pool, Expected: request.Target}
	at := slices.IndexFunc(topology.Bindings, func(existing resource.VolumeBinding) bool {
		return existing.Barcode == request.Barcode
	})
	if at < 0 {
		topology.Bindings = append(topology.Bindings, binding)
	} else {
		topology.Bindings[at] = binding
	}
	if _, err := resource.ReconcileTopology(*topology); err != nil {
		return tapeTransferRecord{}, err
	}
	record.State, record.Placement = operation.Succeeded, "IN_POOL"
	if record.Direction == "export" {
		record.Placement, record.Protection = "AT_EXPORT_SLOT", "PROTECTED"
	}
	record.Observation = ""
	return store.finish(record)
}

func (store *tapeSimulationStore) finish(record tapeTransferRecord) (tapeTransferRecord, error) {
	now := time.Now().UTC()
	record.CompletedAt = &now
	store.data.PendingID = ""
	store.data.Operations[record.Request.ID] = record
	if err := store.save(); err != nil {
		return tapeTransferRecord{}, err
	}
	return record, nil
}

func tapeSimulationCommand(command string, args []string, input io.Reader) (any, error) {
	flags := flag.NewFlagSet("tape "+command, flag.ContinueOnError)
	directory := flags.String("simulator", "", "isolated tape simulator directory")
	id := flags.String("id", "", "recorded operation ID for status or reconcile")
	interrupt := flags.String("simulate-interruption", "", "before-move or after-move")
	check := flags.Bool("check", false, "check transfer prerequisites without recording or moving")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() != 0 || *directory == "" {
		return nil, fmt.Errorf("an explicit simulator directory is required")
	}
	switch command {
	case "simulate-init", "import", "export", "status", "reconcile", "format-preflight", "format-status":
	default:
		return nil, fmt.Errorf("unknown tape simulator command %q", command)
	}
	lookup := command == "status" || command == "reconcile" || command == "format-status"
	if *check && ((command != "import" && command != "export") || *interrupt != "") {
		return nil, fmt.Errorf("preflight applies to import or export without a simulated interruption")
	}
	if (lookup && !tapeOperationID.MatchString(*id)) || (!lookup && *id != "") ||
		(*interrupt != "" && ((command != "import" && command != "export") ||
			(*interrupt != "before-move" && *interrupt != "after-move"))) {
		return nil, fmt.Errorf("invalid operation ID or simulator interruption for %s", command)
	}
	if command == "simulate-init" {
		state, err := initTapeSimulator(*directory, input)
		if err != nil {
			return nil, err
		}
		return struct {
			Mode  string   `json:"mode"`
			Pools []string `json:"pools"`
		}{state.Mode, state.Fixture.Pools}, nil
	}
	store, release, err := openTapeSimulator(*directory)
	if err != nil {
		return nil, err
	}
	defer release()
	switch command {
	case "status":
		record, found := store.data.Operations[*id]
		if !found {
			return nil, fmt.Errorf("unknown tape operation %q", *id)
		}
		return record, nil
	case "reconcile":
		return store.reconcile(*id)
	case "format-preflight":
		request, err := readEvidence[tapeFormatRequest](input, "simulated format request")
		if err != nil {
			return nil, err
		}
		return store.formatPreflight(request), nil
	case "format-status":
		return store.formatStatus(*id)
	default:
		request, err := readEvidence[tapeTransferRequest](input, "tape transfer request")
		if err != nil {
			return nil, err
		}
		if *check {
			if err := store.preflight(command, request); err != nil {
				return nil, err
			}
			return struct {
				Simulated bool                `json:"simulated"`
				Direction string              `json:"direction"`
				Revision  uint64              `json:"revision"`
				Request   tapeTransferRequest `json:"request"`
				Ready     bool                `json:"ready"`
			}{true, command, store.data.Revision, request, true}, nil
		}
		return store.transfer(command, request, *interrupt)
	}
}
