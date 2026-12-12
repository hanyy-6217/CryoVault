// Package staging stores immutable byte blobs in a Linux staging directory.
// The caller provides a trusted directory and owns metadata registration and
// reclamation. Admission may use a local Budget. Shared-storage semantics
// require a separate durability and failure test.
package staging

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

type Blob struct {
	SHA256 string
	Size   int64
}

// ErrBlobMismatch reports that a recalled stream disagrees with its committed receipt.
var ErrBlobMismatch = errors.New("staging blob does not match its receipt")

// Store writes and syncs bytes in dir before making them available by content ID.
// An existing file is accepted only if the bytes still match that ID.
func Store(dir string, source io.Reader) (Blob, error) {
	return store(dir, source, nil)
}

// StoreVerified stages a recalled stream only if its size and SHA-256 match the
// expected receipt. Additional input is detected without copying it in full.
func StoreVerified(dir string, source io.Reader, expected Blob) (Blob, error) {
	if !validReceipt(expected) {
		return Blob{}, fmt.Errorf("%w: invalid expected receipt", ErrBlobMismatch)
	}
	return store(dir, source, &expected)
}

func validReceipt(expected Blob) bool {
	digest, err := hex.DecodeString(expected.SHA256)
	return err == nil && len(digest) == sha256.Size && hex.EncodeToString(digest) == expected.SHA256 &&
		expected.Size >= 0
}

func store(dir string, source io.Reader, expected *Blob) (Blob, error) {
	directory, err := os.Open(dir)
	if err != nil {
		return Blob{}, err
	}
	defer directory.Close()
	return storeAt(dir, directory, source, expected, (*os.File).Sync, (*os.File).Sync)
}

func storeAt(dir string, directory *os.File, source io.Reader, expected *Blob, syncExisting, syncDirectory func(*os.File) error) (Blob, error) {
	dirFD := int(directory.Fd())
	temp, err := createTemporary(dirFD, ".incoming-")
	if err != nil {
		return Blob{}, err
	}
	candidateNamed := true
	defer func() {
		if candidateNamed {
			_ = unix.Unlinkat(dirFD, temp.Name(), 0)
		}
	}()
	defer temp.Close()

	digest := sha256.New()
	input := source
	if expected != nil {
		input = io.LimitReader(source, expected.Size)
	}
	size, err := io.Copy(io.MultiWriter(temp, digest), input)
	if err != nil {
		return Blob{}, err
	}
	blob := Blob{SHA256: hex.EncodeToString(digest.Sum(nil)), Size: size}
	if expected != nil {
		if blob != *expected {
			return Blob{}, ErrBlobMismatch
		}
		// Check for extra bytes without writing beyond the reserved size.
		var extra [1]byte
		if n, err := io.ReadFull(source, extra[:]); n != 0 {
			return Blob{}, ErrBlobMismatch
		} else if err != io.EOF {
			return Blob{}, err
		}
	}
	var candidate unix.Stat_t
	if err := unix.Fstat(int(temp.Fd()), &candidate); err != nil {
		return Blob{}, err
	}
	if candidate.Size != blob.Size {
		return Blob{}, ErrBlobMismatch
	}
	if err := temp.Sync(); err != nil {
		return Blob{}, err
	}

	if err := checkDirectory(dir, directory); err != nil {
		return Blob{}, err
	}
	published := &verifiedBlob{file: temp, info: candidate}
	if err := unix.Linkat(dirFD, temp.Name(), dirFD, blob.SHA256, 0); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return Blob{}, fmt.Errorf("publish staging blob %s: %w", blob.SHA256, err)
		}
		retained, err := openVerifiedBlobAt(dirFD, blob)
		if err != nil {
			return Blob{}, err
		}
		defer retained.file.Close()
		published = retained
		// The inode we keep may come from a preexisting writer. Syncing the
		// candidate and directory does not make that inode's data durable.
		if err := syncExisting(retained.file); err != nil {
			return Blob{}, fmt.Errorf("sync existing staging blob %s: %w", blob.SHA256, err)
		}
	}
	if err := unix.Unlinkat(dirFD, temp.Name(), 0); err != nil {
		return Blob{}, fmt.Errorf("remove staging candidate %s: %w", temp.Name(), err)
	}
	candidateNamed = false
	if err := syncDirectory(directory); err != nil {
		return Blob{}, err
	}
	if err := checkDirectory(dir, directory); err != nil {
		return Blob{}, err
	}
	if err := published.verifyName(dirFD, blob.SHA256); err != nil {
		return Blob{}, err
	}
	if err := temp.Close(); err != nil {
		return Blob{}, err
	}
	return blob, nil
}

// Keep all namespace operations and the final sync on the same directory,
// including cleanup if the configured path is replaced while reading input.
func createTemporary(dirFD int, prefix string) (*os.File, error) {
	for range 10 {
		var token [16]byte
		rand.Read(token[:])
		name := prefix + hex.EncodeToString(token[:])
		fd, err := unix.Openat(dirFD, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o600)
		switch {
		case err == nil:
			return os.NewFile(uintptr(fd), name), nil
		case !errors.Is(err, os.ErrExist):
			return nil, fmt.Errorf("create staging candidate: %w", err)
		}
	}
	return nil, fmt.Errorf("create unique staging candidate: %w", os.ErrExist)
}

func checkDirectory(path string, directory *os.File) error {
	opened, err := directory.Stat()
	if err != nil {
		return err
	}
	current, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(opened, current) {
		return fmt.Errorf("staging directory changed: %s", path)
	}
	return nil
}

func verifyExisting(dir string, expected Blob) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return verifyExistingInDirectory(dir, directory, expected)
}

func verifyExistingInDirectory(dir string, directory *os.File, expected Blob) error {
	if err := verifyExistingAt(int(directory.Fd()), expected); err != nil {
		return err
	}
	return checkDirectory(dir, directory)
}

func verifyExistingAt(dirFD int, expected Blob) error {
	verified, err := openVerifiedBlobAt(dirFD, expected)
	if err != nil {
		return err
	}
	defer verified.file.Close()
	return verified.verifyName(dirFD, expected.SHA256)
}

type verifiedBlob struct {
	file *os.File
	info unix.Stat_t
}

func openVerifiedBlobAt(dirFD int, expected Blob) (*verifiedBlob, error) {
	fd, err := unix.Openat(dirFD, expected.SHA256, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open existing staging blob %s: %w", expected.SHA256, err)
	}
	file := os.NewFile(uintptr(fd), expected.SHA256)
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		file.Close()
		return nil, err
	}
	if info.Mode&unix.S_IFMT != unix.S_IFREG || info.Size != expected.Size {
		file.Close()
		return nil, fmt.Errorf("invalid existing staging blob %s", expected.SHA256)
	}
	digest := sha256.New()
	n, err := io.Copy(digest, file)
	if err != nil {
		file.Close()
		return nil, err
	}
	if n != expected.Size || hex.EncodeToString(digest.Sum(nil)) != expected.SHA256 {
		file.Close()
		return nil, fmt.Errorf("corrupt existing staging blob %s", expected.SHA256)
	}
	return &verifiedBlob{file: file, info: info}, nil
}

// Verify the digest name still refers to the inode that supplied the verified
// bytes. Adding or removing a temporary link can change ctime without
// changing the content.
func (v *verifiedBlob) verifyName(dirFD int, name string) error {
	var current unix.Stat_t
	if err := unix.Fstatat(dirFD, name, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("check existing staging blob %s: %w", name, err)
	}
	if initial := v.info; current.Dev != initial.Dev || current.Ino != initial.Ino ||
		current.Size != initial.Size || current.Mode != initial.Mode || current.Mtim != initial.Mtim {
		return fmt.Errorf("existing staging blob %s changed during verification", name)
	}
	return nil
}
