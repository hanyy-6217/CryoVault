// Package staging stores immutable byte blobs in a Linux staging directory.
// The caller provides a trusted directory and owns admission, metadata
// registration and reclamation. Shared-storage semantics require a separate
// durability and failure test.
package staging

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type Blob struct {
	SHA256 string
	Size   int64
}

// Store writes and syncs bytes in dir before making them available by content ID.
// An existing file is accepted only if the bytes still match that ID.
func Store(dir string, source io.Reader) (Blob, error) {
	directory, err := os.Open(dir)
	if err != nil {
		return Blob{}, err
	}
	defer directory.Close()

	temp, err := os.CreateTemp(dir, ".incoming-*")
	if err != nil {
		return Blob{}, err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()

	digest := sha256.New()
	size, err := io.Copy(io.MultiWriter(temp, digest), source)
	if err != nil {
		return Blob{}, err
	}
	if err := temp.Sync(); err != nil {
		return Blob{}, err
	}
	if err := temp.Close(); err != nil {
		return Blob{}, err
	}

	blob := Blob{SHA256: hex.EncodeToString(digest.Sum(nil)), Size: size}
	destination := filepath.Join(dir, blob.SHA256)
	if err := os.Link(temp.Name(), destination); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return Blob{}, err
		}
		if err := verifyExisting(destination, blob); err != nil {
			return Blob{}, err
		}
	}
	if err := os.Remove(temp.Name()); err != nil {
		return Blob{}, err
	}
	if err := directory.Sync(); err != nil {
		return Blob{}, err
	}
	return blob, nil
}

func verifyExisting(path string, expected Blob) error {
	entry, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !entry.Mode().IsRegular() || entry.Size() != expected.Size {
		return fmt.Errorf("invalid existing staging blob %s", expected.SHA256)
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	digest := sha256.New()
	n, err := io.Copy(digest, file)
	if err != nil {
		return err
	}
	if n != expected.Size || hex.EncodeToString(digest.Sum(nil)) != expected.SHA256 {
		return fmt.Errorf("corrupt existing staging blob %s", expected.SHA256)
	}
	return nil
}
