package staging

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	ledgerName    = ".budget.json"
	lockName      = ".budget.lock"
	ledgerVersion = 1
)

var (
	ErrBudgetOwned  = errors.New("staging directory already has a budget owner")
	ErrBudgetLedger = errors.New("staging budget ledger requires reconciliation")
)

type budgetLedger struct {
	dir           *os.File
	lock          *os.File
	syncDirectory func(*os.File) error
}

type ledgerRecord struct {
	Request   Request
	Receipt   Blob
	Started   bool
	Staged    bool
	Closed    bool
	Uncertain bool
}

func (r *reservation) ledgerRecord() ledgerRecord {
	return ledgerRecord{Request: r.request, Receipt: r.receipt,
		Started: r.started, Staged: r.staged, Closed: r.closed,
		Uncertain: r.uncertain || (r.writing && !r.staged)}
}

type budgetSnapshot struct {
	Version      int
	Config       BudgetConfig
	Throttled    bool
	Reservations map[string]ledgerRecord
}

// CreateDurableBudget initializes a directory dedicated to one local budget.
// It requires an empty directory so existing data cannot lose its charges.
func CreateDurableBudget(dir string, cfg BudgetConfig) (*Budget, error) {
	return openDurableBudget(dir, cfg, true, (*os.File).Sync)
}

// OpenDurableBudget reopens an existing local budget with the same limits.
// Interrupted writes retain their full reservations until reconciled.
func OpenDurableBudget(dir string, cfg BudgetConfig) (*Budget, error) {
	return openDurableBudget(dir, cfg, false, (*os.File).Sync)
}

func openDurableBudget(dir string, cfg BudgetConfig, create bool, syncDirectory func(*os.File) error) (*Budget, error) {
	b, err := NewBudget(dir, cfg)
	if err != nil {
		return nil, err
	}
	for tenant := range b.config.Tenants {
		if !utf8.ValidString(tenant) {
			return nil, errors.New("durable staging tenant identity must be valid UTF-8")
		}
	}
	directory, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	dirFD := int(directory.Fd())
	// Lock the pinned directory so replacing the sidecar cannot open a
	// second owner of the same staging namespace. Keep the sidecar lock
	// for existing markers and owners that use the original protocol.
	if err := tryOwnerLock(dirFD); err != nil {
		directory.Close()
		return nil, err
	}
	flags := unix.O_RDWR | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	if create {
		flags |= unix.O_CREAT | unix.O_EXCL
	}
	fd, err := unix.Openat(dirFD, lockName, flags, 0o600)
	if err != nil {
		directory.Close()
		return nil, fmt.Errorf("%w: open lock: %w", ErrBudgetLedger, err)
	}
	b.ledger = &budgetLedger{dir: directory, lock: os.NewFile(uintptr(fd), lockName), syncDirectory: syncDirectory}
	info, err := b.ledger.lock.Stat()
	if err != nil || !info.Mode().IsRegular() {
		b.Close()
		return nil, fmt.Errorf("%w: invalid owner lock", ErrBudgetLedger)
	}
	if err := tryOwnerLock(fd); err != nil {
		b.Close()
		return nil, err
	}
	if create {
		var names []string
		names, err = directory.Readdirnames(-1)
		if err == nil {
			if len(names) != 1 || names[0] != lockName {
				err = errors.New("initialization requires an empty staging directory")
			} else {
				err = b.persist()
			}
		}
	} else {
		_, err = b.ledger.readSnapshot(func(snapshot budgetSnapshot) error {
			if err := b.restoreSnapshot(snapshot); err != nil {
				return err
			}
			// A previous owner can exit after replacing the snapshot and
			// before syncing the directory. Keep the decoded inode pinned
			// through the sync and check that the public name still matches.
			return b.ledger.syncDirectory(directory)
		})
	}
	if err == nil {
		err = b.checkOwner()
	}
	if err != nil {
		b.Close()
		return nil, fmt.Errorf("%w: %w", ErrBudgetLedger, err)
	}
	return b, nil
}

func tryOwnerLock(fd int) error {
	err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrBudgetOwned
	}
	return err
}

// Close relinquishes the local owner locks. Running writes keep ownership.
func (b *Budget) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	for _, entry := range b.reservations {
		if entry.writing {
			return ErrReservationBusy
		}
	}
	b.closed = true
	if b.ledger == nil {
		return nil
	}
	return errors.Join(b.ledger.lock.Close(), b.ledger.dir.Close())
}

func (b *Budget) checkOwner() error {
	if b.closed {
		return ErrBudgetClosed
	}
	if b.ledger == nil {
		return nil
	}
	if b.ledgerErr == nil {
		if err := checkDirectory(b.dir, b.ledger.dir); err != nil {
			b.ledgerErr = fmt.Errorf("%w: %w", ErrBudgetLedger, err)
		}
	}
	return b.ledgerErr
}

func (b *Budget) persist() error {
	if b.ledger == nil {
		return nil
	}
	if err := b.checkOwner(); err != nil {
		return err
	}
	snapshot := budgetSnapshot{Version: ledgerVersion, Config: b.config, Throttled: b.usage.Throttled,
		Reservations: make(map[string]ledgerRecord, len(b.reservations))}
	for id, r := range b.reservations {
		snapshot.Reservations[id] = r.ledgerRecord()
	}
	if err := b.ledger.writeSnapshot(snapshot); err != nil {
		b.ledgerErr = fmt.Errorf("%w: save state: %w", ErrBudgetLedger, err)
		return b.ledgerErr
	}
	return b.checkOwner()
}

func (l *budgetLedger) writeSnapshot(snapshot budgetSnapshot) error {
	dirFD := int(l.dir.Fd())
	temp, err := createTemporary(dirFD, ".budget-tmp-")
	if err != nil {
		return err
	}
	defer unix.Unlinkat(dirFD, temp.Name(), 0)
	defer temp.Close()
	digest := sha256.New()
	if err := json.NewEncoder(io.MultiWriter(temp, digest)).Encode(snapshot); err != nil {
		return err
	}
	var written unix.Stat_t
	if err := unix.Fstat(int(temp.Fd()), &written); err != nil {
		return err
	}
	if err := temp.Sync(); err != nil {
		return err
	}
	if err := unix.Renameat(dirFD, temp.Name(), dirFD, ledgerName); err != nil {
		return err
	}
	var published unix.Stat_t
	if err := unix.Fstat(int(temp.Fd()), &published); err != nil {
		return err
	}
	// Rename can change ctime. Use the post-rename ctime when checking
	// the published name, and preserve the synced content attributes.
	if !sameLedgerContent(written, published) {
		return errors.New("ledger changed while publishing its snapshot")
	}
	if err := l.syncDirectory(l.dir); err != nil {
		return err
	}
	if err := verifyLedgerBytes(temp, published.Size, digest.Sum(nil)); err != nil {
		return err
	}
	if err := verifyLedgerName(dirFD, published); err != nil {
		return err
	}
	return temp.Close()
}

func (l *budgetLedger) readSnapshot(validate func(budgetSnapshot) error) (budgetSnapshot, error) {
	dirFD := int(l.dir.Fd())
	fd, err := unix.Openat(dirFD, ledgerName,
		unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return budgetSnapshot{}, err
	}
	file := os.NewFile(uintptr(fd), ledgerName)
	defer file.Close()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return budgetSnapshot{}, err
	}
	if opened.Mode&unix.S_IFMT != unix.S_IFREG {
		return budgetSnapshot{}, errors.New("ledger is not a regular file")
	}
	var snapshot budgetSnapshot
	digest := sha256.New()
	decoder := json.NewDecoder(io.TeeReader(file, digest))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return budgetSnapshot{}, err
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return budgetSnapshot{}, errors.New("ledger has trailing data")
	}
	if validate != nil {
		if err := validate(snapshot); err != nil {
			return budgetSnapshot{}, err
		}
		if err := verifyLedgerBytes(file, opened.Size, digest.Sum(nil)); err != nil {
			return budgetSnapshot{}, err
		}
	}
	if err := verifyLedgerName(dirFD, opened); err != nil {
		return budgetSnapshot{}, err
	}
	return snapshot, nil
}

// Multiple writes can share a filesystem timestamp. Verify the actual bytes
// of the open snapshot across an acknowledgement boundary.
func verifyLedgerBytes(file *os.File, size int64, expected []byte) error {
	actual := sha256.New()
	if _, err := io.Copy(actual, io.NewSectionReader(file, 0, size)); err != nil {
		return err
	}
	if !bytes.Equal(expected, actual.Sum(nil)) {
		return errors.New("ledger bytes changed while verifying its snapshot")
	}
	return nil
}

func verifyLedgerName(dirFD int, expected unix.Stat_t) error {
	var current unix.Stat_t
	if err := unix.Fstatat(dirFD, ledgerName, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if !sameLedgerContent(expected, current) || expected.Ctim != current.Ctim {
		return errors.New("ledger changed while verifying its snapshot")
	}
	return nil
}

func sameLedgerContent(expected, current unix.Stat_t) bool {
	return expected.Dev == current.Dev && expected.Ino == current.Ino && expected.Mode == current.Mode &&
		expected.Size == current.Size && expected.Mtim == current.Mtim
}

func (b *Budget) restoreSnapshot(snapshot budgetSnapshot) error {
	if snapshot.Version != ledgerVersion || snapshot.Reservations == nil || !reflect.DeepEqual(snapshot.Config, b.config) {
		return errors.New("ledger version or configured limits differ")
	}
	for id, record := range snapshot.Reservations {
		if err := b.restoreRecord(id, record); err != nil {
			return err
		}
	}
	if (snapshot.Throttled && b.usage.OrdinaryBytes <= b.config.LowWater) ||
		(!snapshot.Throttled && b.usage.OrdinaryBytes == b.config.HighWater) {
		return errors.New("ledger has inconsistent watermarks")
	}
	b.usage.Throttled = snapshot.Throttled
	return nil
}

func (b *Budget) restoreRecord(id string, r ledgerRecord) error {
	req := r.Request
	if id == "" || req.ID != id || req.Tenant == "" || req.Class > Recovery || req.Bytes < 0 ||
		(r.Started && (!validReceipt(r.Receipt) || r.Receipt.Size > req.Bytes)) ||
		(!r.Started && r.Receipt != (Blob{})) ||
		(r.Staged && !r.Started) || r.Uncertain != (r.Started && !r.Staged && !r.Closed) {
		return fmt.Errorf("invalid ledger reservation %q", id)
	}
	b.reservations[id] = &reservation{request: req, receipt: r.Receipt, started: r.Started,
		staged: r.Staged, closed: r.Closed, uncertain: r.Uncertain}
	if r.Closed {
		return nil
	}
	charge := req.Bytes
	if r.Staged {
		charge = r.Receipt.Size
	}
	used, limit := b.tenants[req.Tenant], b.config.DefaultTenant
	if custom, exists := b.config.Tenants[req.Tenant]; exists {
		limit = custom
	}
	if charge > limit.Bytes-used.bytes || (!r.Staged && used.active == limit.Concurrent) {
		return fmt.Errorf("ledger exceeds tenant limits for %q", req.Tenant)
	}
	if req.Class == Recovery {
		if b.config.RecoveryReserve == 0 || charge > b.config.RecoveryReserve-b.usage.RecoveryBytes {
			return errors.New("ledger exceeds recovery reserve")
		}
		b.usage.RecoveryBytes += charge
	} else {
		limit := b.config.Classes[req.Class]
		if limit.Hard == 0 || charge > limit.Hard-b.classBytes[req.Class] ||
			charge > b.config.HighWater-b.usage.OrdinaryBytes {
			return errors.New("ledger exceeds ordinary staging capacity")
		}
		b.classBytes[req.Class] += charge
		b.usage.OrdinaryBytes += charge
	}
	used.bytes += charge
	if !r.Staged {
		used.active++
	}
	b.tenants[req.Tenant] = used
	return nil
}
