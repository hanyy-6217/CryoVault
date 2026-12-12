// Package operation records single-host operation intents and results on a
// trusted POSIX filesystem. A journal does not authorize or execute commands.
package operation

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"golang.org/x/sys/unix"
)

var (
	ErrInvalid  = errors.New("invalid operation record")
	ErrConflict = errors.New("operation identity or result conflicts with the journal")
	ErrAbsent   = errors.New("operation intent is absent")
	ErrCorrupt  = errors.New("operation journal record is corrupt")
)

const maxRecordBytes = 4096

var token = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type State string

const (
	Unknown   State = "UNKNOWN"
	Succeeded State = "SUCCEEDED"
	Failed    State = "FAILED"
)

type Intent struct {
	ID          string `json:"id"`
	Fingerprint string `json:"fingerprint"`
}

// Outcome holds a known terminal result and an opaque reference to evidence.
// Unknown is returned by Lookup when the durable intent lacks a terminal record.
type Outcome struct {
	State    State  `json:"state"`
	Evidence string `json:"evidence"`
}

type completion struct {
	Intent  Intent  `json:"intent"`
	Outcome Outcome `json:"outcome"`
}

type Journal struct {
	// Directory is the absolute path of an existing, trusted local directory.
	// Journal records are immutable and must outlive their operation IDs.
	Directory string
	sync      func(*os.File) error
}

// Begin records an intent before any external effect. First is true only for
// the caller that installed and synced a new intent. On replay, an unknown
// result requires reconciliation even when the first caller may never have
// dispatched the command. A Begin error does not authorize dispatch either.
func (j Journal) Begin(intent Intent) (out Outcome, first bool, err error) {
	directory, err := j.open(intent)
	if err != nil {
		return Outcome{}, false, err
	}
	defer directory.file.Close()
	out, err = directory.lookup(intent)
	if !errors.Is(err, ErrAbsent) {
		return out, false, err
	}
	installed, err := directory.install(recordName(intent.ID, ".intent"), intent)
	if err != nil {
		return Outcome{}, false, err
	}
	out, err = directory.lookup(intent)
	return out, err == nil && installed && out.State == Unknown, err
}

// Lookup verifies the original fingerprint and yields the durable outcome.
// An intent without proof of a terminal result remains Unknown.
func (j Journal) Lookup(intent Intent) (Outcome, error) {
	directory, err := j.open(intent)
	if err != nil {
		return Outcome{}, err
	}
	defer directory.file.Close()
	return directory.lookup(intent)
}

type journalDirectory struct {
	file *os.File
	sync func(*os.File) error
}

func (j Journal) open(intent Intent) (journalDirectory, error) {
	if !filepath.IsAbs(j.Directory) {
		return journalDirectory{}, ErrInvalid
	}
	if err := validateIntent(intent); err != nil {
		return journalDirectory{}, err
	}
	fd, err := unix.Open(j.Directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return journalDirectory{}, err
	}
	return journalDirectory{file: os.NewFile(uintptr(fd), j.Directory), sync: j.sync}, nil
}

func (d journalDirectory) lookup(intent Intent) (Outcome, error) {
	intentName := recordName(intent.ID, ".intent")
	resultName := recordName(intent.ID, ".result")
	var stored Intent
	intentRecord, err := d.readRecord(intentName, &stored)
	if errors.Is(err, os.ErrNotExist) {
		var resultStat unix.Stat_t
		statErr := unix.Fstatat(int(d.file.Fd()), resultName, &resultStat, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(statErr, os.ErrNotExist) {
			if err := d.checkDirectory(); err != nil {
				return Outcome{}, err
			}
			return Outcome{}, ErrAbsent
		} else if statErr != nil {
			return Outcome{}, statErr
		}
		// A competing writer may have published both records since our first
		// open. Recheck before treating the result as an orphan.
		intentRecord, err = d.readRecord(intentName, &stored)
		if errors.Is(err, os.ErrNotExist) {
			return Outcome{}, fmt.Errorf("%w: result without intent", ErrCorrupt)
		}
	}
	if err != nil {
		return Outcome{}, err
	}
	defer intentRecord.file.Close()
	if err := validateIntent(stored); err != nil || stored.ID != intent.ID {
		return Outcome{}, fmt.Errorf("%w: on-disk intent does not match identity", ErrCorrupt)
	}
	if stored != intent {
		return Outcome{}, ErrConflict
	}
	var result completion
	resultRecord, err := d.readRecord(resultName, &result)
	out := Outcome{State: Unknown}
	if err == nil {
		defer resultRecord.file.Close()
		if result.Intent != intent || !terminal(result.Outcome) {
			return Outcome{}, fmt.Errorf("%w: terminal record does not match intent", ErrCorrupt)
		}
		out = result.Outcome
	} else if !errors.Is(err, os.ErrNotExist) {
		return Outcome{}, err
	}
	// Another process may have just linked an intent or result. Sync the
	// directory before making that visible record a durable response.
	if err := d.syncReceipt(); err != nil {
		return Outcome{}, err
	}
	if err := d.checkRecord(intentRecord); err != nil {
		return Outcome{}, err
	}
	if resultRecord.file != nil {
		if err := d.checkRecord(resultRecord); err != nil {
			return Outcome{}, err
		}
	}
	if err := d.checkDirectory(); err != nil {
		return Outcome{}, err
	}
	return out, nil
}

// Resolve records a terminal result after the caller has verified independent
// evidence. The first proof wins. A matching replay returns the same outcome.
func (j Journal) Resolve(intent Intent, result Outcome) (Outcome, error) {
	if !terminal(result) {
		return Outcome{}, ErrInvalid
	}
	directory, err := j.open(intent)
	if err != nil {
		return Outcome{}, err
	}
	defer directory.file.Close()
	previous, err := directory.lookup(intent)
	if err != nil {
		return Outcome{}, err
	}
	if previous.State == Unknown {
		if _, err := directory.install(recordName(intent.ID, ".result"), completion{intent, result}); err != nil {
			return Outcome{}, err
		}
		previous, err = directory.lookup(intent)
		if err != nil {
			return Outcome{}, err
		}
	}
	if previous != result {
		return Outcome{}, ErrConflict
	}
	return previous, nil
}

func validateIntent(intent Intent) error {
	if !token.MatchString(intent.ID) || len(intent.Fingerprint) != sha256.Size*2 {
		return ErrInvalid
	}
	decoded, err := hex.DecodeString(intent.Fingerprint)
	if err != nil || hex.EncodeToString(decoded) != intent.Fingerprint {
		return ErrInvalid
	}
	return nil
}

func terminal(result Outcome) bool {
	return (result.State == Succeeded || result.State == Failed) && token.MatchString(result.Evidence)
}

func recordName(id, suffix string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:]) + suffix
}

func (d journalDirectory) checkDirectory() error {
	pinned, err := d.file.Stat()
	if err != nil {
		return err
	}
	current, err := os.Stat(d.file.Name())
	if err != nil || !os.SameFile(pinned, current) {
		return fmt.Errorf("%w: journal directory changed", ErrConflict)
	}
	return nil
}

func (d journalDirectory) syncReceipt() error {
	sync := d.sync
	if sync == nil {
		sync = (*os.File).Sync
	}
	return sync(d.file)
}

type journalRecord struct {
	file *os.File
	name string
	stat unix.Stat_t
}

func (d journalDirectory) checkRecord(record journalRecord) error {
	var now unix.Stat_t
	err := unix.Fstatat(int(d.file.Fd()), record.name, &now, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil || now.Dev != record.stat.Dev || now.Ino != record.stat.Ino || now.Mode != record.stat.Mode ||
		now.Size != record.stat.Size || now.Mtim != record.stat.Mtim {
		return fmt.Errorf("%w: journal record changed", ErrConflict)
	}
	return nil
}

func (d journalDirectory) install(name string, record any) (bool, error) {
	data, err := json.Marshal(record)
	if err != nil {
		return false, err
	}
	directory := int(d.file.Fd())
	temporary := ".operation-" + rand.Text()
	fd, err := unix.Openat(directory, temporary,
		unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return false, err
	}
	file := os.NewFile(uintptr(fd), temporary)
	defer unix.Unlinkat(directory, temporary, 0)
	defer file.Close()
	if _, err := file.Write(data); err != nil {
		return false, err
	}
	if err := file.Sync(); err != nil {
		return false, err
	}
	published := journalRecord{file: file, name: name}
	if err := unix.Fstat(fd, &published.stat); err != nil {
		return false, err
	}
	if err := unix.Linkat(directory, temporary, directory, name, 0); err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		return false, err
	}
	if err := d.syncReceipt(); err != nil {
		return false, err
	}
	if err := d.checkRecord(published); err != nil {
		return false, err
	}
	if err := d.checkDirectory(); err != nil {
		return false, err
	}
	return true, file.Close()
}

func (d journalDirectory) readRecord(name string, value any) (_ journalRecord, err error) {
	// Inspect a pinned entry before opening it for data I/O. A symlink,
	// named pipe, or device in the journal must never be opened for reading.
	entry, err := unix.Openat(int(d.file.Fd()), name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return journalRecord{}, err
	}
	defer unix.Close(entry)
	record := journalRecord{name: name}
	if err := unix.Fstat(entry, &record.stat); err != nil {
		return journalRecord{}, err
	}
	if record.stat.Mode&unix.S_IFMT != unix.S_IFREG || record.stat.Size > maxRecordBytes {
		return journalRecord{}, ErrCorrupt
	}
	filePath := fmt.Sprintf("/proc/self/fd/%d", entry)
	fd, err := unix.Open(filePath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return journalRecord{}, err
	}
	file := os.NewFile(uintptr(fd), name)
	record.file = file
	defer func() {
		if err != nil {
			file.Close()
		}
	}()
	data, err := io.ReadAll(io.LimitReader(file, maxRecordBytes+1))
	if err != nil {
		return journalRecord{}, err
	}
	if len(data) > maxRecordBytes || json.Unmarshal(data, value) != nil {
		return journalRecord{}, ErrCorrupt
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(data, canonical) {
		return journalRecord{}, ErrCorrupt
	}
	return record, nil
}
