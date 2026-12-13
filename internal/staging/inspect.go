package staging

import (
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

type ReservationStatus string

const (
	ReservationReserved  ReservationStatus = "reserved"
	ReservationUncertain ReservationStatus = "uncertain"
	ReservationSettled   ReservationStatus = "settled"
	ReservationClosed    ReservationStatus = "closed"
)

type PublishedEvidence string

const (
	PublishedMissing    PublishedEvidence = "missing"
	PublishedUnverified PublishedEvidence = "unverified"
	PublishedVerified   PublishedEvidence = "verified"
)

type FileStatus string

const (
	FileReferencedBlob   FileStatus = "referenced-blob"
	FileUnclaimedBlob    FileStatus = "unclaimed-blob"
	FilePayloadCandidate FileStatus = "payload-candidate"
	FileLedgerCandidate  FileStatus = "ledger-candidate"
	FileUnexpected       FileStatus = "unexpected"
)

type ReservationObservation struct {
	Request      Request
	Status       ReservationStatus
	ChargedBytes int64
	Receipt      Blob
	Published    PublishedEvidence
}

type FileObservation struct {
	Name    string
	Status  FileStatus
	Size    int64
	Regular bool
}

type DirectoryReport struct {
	Usage        Usage
	Reservations []ReservationObservation
	Files        []FileObservation
}

// InspectDirectory compares the live ledger of a quiescent durable owner with
// its directory. It verifies the on-disk snapshot agrees with owner state and
// reads referenced contents to verify the recorded receipt.
// Candidates have anonymous names and are never assigned to an operation by
// inspection. Observations do not authorize adoption, release, or deletion.
func (b *Budget) InspectDirectory() (DirectoryReport, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ledger == nil {
		return DirectoryReport{}, fmt.Errorf("%w: inspection requires a durable owner", ErrBudgetLedger)
	}
	if err := b.checkOwner(); err != nil {
		return DirectoryReport{}, err
	}
	claimed := make(map[string]struct{})
	for _, entry := range b.reservations {
		if entry.writing {
			return DirectoryReport{}, ErrReservationBusy
		}
		if entry.started && !entry.closed {
			claimed[entry.receipt.SHA256] = struct{}{}
		}
	}

	files, err := listStagingFiles(int(b.ledger.dir.Fd()), claimed)
	if err != nil {
		return DirectoryReport{}, err
	}
	report := DirectoryReport{Usage: b.usage}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		report.Files = append(report.Files, files[name])
	}

	verified := make(map[Blob]bool)
	for _, id := range slices.Sorted(maps.Keys(b.reservations)) {
		entry := b.reservations[id]
		observation := ReservationObservation{Request: entry.request, Receipt: entry.receipt}
		switch {
		case entry.closed:
			observation.Status = ReservationClosed
		case entry.staged:
			observation.Status = ReservationSettled
			observation.ChargedBytes = entry.receipt.Size
		case entry.started:
			observation.Status = ReservationUncertain
			observation.ChargedBytes = entry.request.Bytes
		default:
			observation.Status = ReservationReserved
			observation.ChargedBytes = entry.request.Bytes
		}
		if observation.Status == ReservationSettled || observation.Status == ReservationUncertain {
			file, found := files[entry.receipt.SHA256]
			observation.Published = PublishedMissing
			if found {
				observation.Published = PublishedUnverified
				if file.Regular && file.Size == entry.receipt.Size {
					match, checked := verified[entry.receipt]
					if !checked {
						match = verifyExistingAt(int(b.ledger.dir.Fd()), entry.receipt) == nil
						verified[entry.receipt] = match
					}
					if match {
						observation.Published = PublishedVerified
					}
				}
			}
		}
		report.Reservations = append(report.Reservations, observation)
	}
	if err := b.verifyInspectionSnapshot(); err != nil {
		return DirectoryReport{}, err
	}
	if err := b.checkOwner(); err != nil {
		return DirectoryReport{}, err
	}
	return report, nil
}

func (b *Budget) verifyInspectionSnapshot() error {
	snapshot, err := b.ledger.readSnapshot(nil)
	if err != nil {
		return fmt.Errorf("%w: inspect durable snapshot: %w", ErrBudgetLedger, err)
	}
	if snapshot.Version != ledgerVersion || snapshot.Reservations == nil ||
		len(snapshot.Reservations) != len(b.reservations) || snapshot.Throttled != b.usage.Throttled ||
		!reflect.DeepEqual(snapshot.Config, b.config) {
		return fmt.Errorf("%w: durable snapshot differs from the live budget", ErrBudgetLedger)
	}
	for id, r := range b.reservations {
		actual, found := snapshot.Reservations[id]
		if !found || actual != r.ledgerRecord() {
			return fmt.Errorf("%w: durable snapshot disagrees on reservation %q", ErrBudgetLedger, id)
		}
	}
	return nil
}

func listStagingFiles(dirFD int, claimed map[string]struct{}) (map[string]FileObservation, error) {
	// Opening "." relative to the pinned directory gets an independent read
	// position for every call, including after Create read the directory.
	fd, err := unix.Openat(dirFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), ".")
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	files := make(map[string]FileObservation)
	for _, name := range names {
		var status FileStatus
		switch {
		case name == ledgerName || name == lockName:
			continue
		case strings.HasPrefix(name, ".incoming-"):
			status = FilePayloadCandidate
		case strings.HasPrefix(name, ".budget-tmp-"):
			status = FileLedgerCandidate
		case validReceipt(Blob{SHA256: name}):
			if _, found := claimed[name]; found {
				status = FileReferencedBlob
			} else {
				status = FileUnclaimedBlob
			}
		default:
			status = FileUnexpected
		}
		var info unix.Stat_t
		if err := unix.Fstatat(fd, name, &info, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return nil, fmt.Errorf("inspect staging entry %q: %w", name, err)
		}
		files[name] = FileObservation{Name: name, Status: status, Size: info.Size,
			Regular: info.Mode&unix.S_IFMT == unix.S_IFREG}
	}
	return files, nil
}
