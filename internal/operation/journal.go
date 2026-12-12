// Package operation records single-host operation intents and results on a
// trusted POSIX filesystem. A journal does not authorize or execute commands.
package operation

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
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
}

// Begin records an intent before any external effect. First is true only for
// the caller that installed and synced a new intent. On replay, an unknown
// result requires reconciliation even when the first caller may never have
// dispatched the command. A Begin error does not authorize dispatch either.
func (j Journal) Begin(intent Intent) (out Outcome, first bool, err error) {
	out, err = j.Lookup(intent)
	if !errors.Is(err, ErrAbsent) {
		return out, false, err
	}
	installed, err := j.install(j.path(intent.ID, ".intent"), intent)
	if err != nil {
		return Outcome{}, false, err
	}
	out, err = j.Lookup(intent)
	return out, err == nil && installed && out.State == Unknown, err
}

// Lookup verifies the original fingerprint and yields the durable outcome.
// An intent without proof of a terminal result remains Unknown.
func (j Journal) Lookup(intent Intent) (Outcome, error) {
	if !filepath.IsAbs(j.Directory) {
		return Outcome{}, ErrInvalid
	}
	if err := validateIntent(intent); err != nil {
		return Outcome{}, err
	}
	var stored Intent
	err := readRecord(j.path(intent.ID, ".intent"), &stored)
	if errors.Is(err, os.ErrNotExist) {
		if _, statErr := os.Lstat(j.path(intent.ID, ".result")); errors.Is(statErr, os.ErrNotExist) {
			return Outcome{}, ErrAbsent
		} else if statErr != nil {
			return Outcome{}, statErr
		}
		return Outcome{}, fmt.Errorf("%w: result without intent", ErrCorrupt)
	}
	if err != nil {
		return Outcome{}, err
	}
	if err := validateIntent(stored); err != nil || stored.ID != intent.ID {
		return Outcome{}, fmt.Errorf("%w: on-disk intent does not match identity", ErrCorrupt)
	}
	if stored != intent {
		return Outcome{}, ErrConflict
	}
	var result completion
	err = readRecord(j.path(intent.ID, ".result"), &result)
	out := Outcome{State: Unknown}
	if err == nil {
		if result.Intent != intent || !terminal(result.Outcome) {
			return Outcome{}, fmt.Errorf("%w: terminal record does not match intent", ErrCorrupt)
		}
		out = result.Outcome
	} else if !errors.Is(err, os.ErrNotExist) {
		return Outcome{}, err
	}
	// Another process may have just linked an intent or result. Sync the
	// directory before making that visible record a durable response.
	if err := j.syncDirectory(); err != nil {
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
	previous, err := j.Lookup(intent)
	if err != nil {
		return Outcome{}, err
	}
	if previous.State == Unknown {
		if _, err := j.install(j.path(intent.ID, ".result"), completion{intent, result}); err != nil {
			return Outcome{}, err
		}
		previous, err = j.Lookup(intent)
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

func (j Journal) path(id, suffix string) string {
	sum := sha256.Sum256([]byte(id))
	return filepath.Join(j.Directory, hex.EncodeToString(sum[:])+suffix)
}

func (j Journal) syncDirectory() error {
	dir, err := os.Open(j.Directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (j Journal) install(path string, record any) (bool, error) {
	data, err := json.Marshal(record)
	if err != nil {
		return false, err
	}
	file, err := os.CreateTemp(j.Directory, ".operation-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if _, err := file.Write(data); err != nil {
		return false, err
	}
	if err := file.Sync(); err != nil {
		return false, err
	}
	if err := file.Close(); err != nil {
		return false, err
	}
	if err := os.Link(file.Name(), path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		return false, err
	}
	return true, j.syncDirectory()
}

func readRecord(path string, value any) error {
	entry, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !entry.Mode().IsRegular() || entry.Size() > maxRecordBytes {
		return ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxRecordBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxRecordBytes || json.Unmarshal(data, value) != nil {
		return ErrCorrupt
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(data, canonical) {
		return ErrCorrupt
	}
	return nil
}
