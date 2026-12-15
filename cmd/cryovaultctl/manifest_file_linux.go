//go:build linux

package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	"cryovault/format/manifest"
	"golang.org/x/sys/unix"
)

func openManifestPage(path string) (io.ReadCloser, error) {
	file, _, err := openRegularFile(unix.AT_FDCWD, path, "page file", manifest.MaxEncodedPageBytes)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func openDetachedEvidenceFile(path string) (io.ReadCloser, error) {
	file, _, err := openRegularFile(unix.AT_FDCWD, path, "evidence file", maxManifestEvidenceBytes)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func openVolumePage(directory *os.File, path string) (io.ReadCloser, error) {
	file, _, err := openRegularFile(int(directory.Fd()), path, "page file", manifest.MaxEncodedPageBytes)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func openManifestDirectory(path string) (*os.File, error) {
	return openManifestDirectoryAt(unix.AT_FDCWD, path)
}

func openManifestDirectoryAt(parent int, path string) (*os.File, error) {
	fd, err := unix.Openat(parent, path, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("locate manifest directory %q: %w", path, err)
	}
	return os.NewFile(uintptr(fd), path), nil
}

func openManifestSpool(path string) (pages, segments *os.File, err error) {
	root, err := openManifestDirectory(filepath.Clean(path))
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	pages, err = openManifestDirectoryAt(int(root.Fd()), "pages")
	if err != nil {
		return nil, nil, fmt.Errorf("spool %q: %w", path, err)
	}
	segments, err = openManifestDirectoryAt(int(root.Fd()), "segments")
	if err != nil {
		return nil, nil, fmt.Errorf("spool %q: %w", path, errors.Join(err, pages.Close()))
	}
	return pages, segments, nil
}

func writeManifestOutput(path string, verify func(io.Writer) error) (result error) {
	parent, name := filepath.Split(path)
	if name == "" || name == "." || name == ".." {
		return fmt.Errorf("invalid manifest output file name %q", path)
	}
	fd, err := unix.Open(filepath.Clean(parent), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open manifest output directory: %w", err)
	}
	defer unix.Close(fd)
	var existing unix.Stat_t
	if err := unix.Fstatat(fd, name, &existing, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.ENOENT) {
		if err == nil {
			err = os.ErrExist
		}
		return fmt.Errorf("manifest output %q: %w", path, err)
	}
	staging, err := os.MkdirTemp("/proc/self/fd/"+strconv.Itoa(fd), ".cryovault-rescue-")
	if err != nil {
		return fmt.Errorf("stage manifest output: %w", err)
	}
	defer func() { result = errors.Join(result, os.Remove(staging)) }()
	candidate, err := os.OpenFile(filepath.Join(staging, "object"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create provisional manifest output: %w", err)
	}
	defer func() { result = errors.Join(result, os.Remove(candidate.Name())) }()
	verifyErr := verify(candidate)
	if verifyErr == nil {
		verifyErr = candidate.Sync()
	}
	if err := errors.Join(verifyErr, candidate.Close()); err != nil {
		return err
	}
	if err := unix.Linkat(unix.AT_FDCWD, candidate.Name(), fd, name, 0); err != nil {
		return fmt.Errorf("publish verified manifest output %q: %w", path, err)
	}
	if err := unix.Fsync(fd); err != nil {
		return fmt.Errorf("verified output %q was linked but directory sync failed: %w", path, err)
	}
	return nil
}

func openManifestSegment(directory *os.File, id string) (manifest.Segment, int64, error) {
	file, info, err := openRegularFile(int(directory.Fd()), id, "segment file", 0)
	if err != nil {
		return nil, 0, err
	}
	return &manifestSegment{File: file, initial: info}, info.Size(), nil
}

type manifestSegment struct {
	*os.File
	initial os.FileInfo
}

func (segment *manifestSegment) Close() error {
	after, err := segment.Stat()
	if err == nil && (after.Size() != segment.initial.Size() ||
		after.Sys().(*syscall.Stat_t).Ctim != segment.initial.Sys().(*syscall.Stat_t).Ctim) {
		err = errors.New("segment changed while verifying extent")
	}
	return errors.Join(err, segment.File.Close())
}

func openRegularFile(directory int, path, kind string, maxSize int64) (*os.File, os.FileInfo, error) {
	// O_PATH pins the selected inode without opening it for I/O. A normal
	// open before checking the type can hang on a FIFO or open a tape device.
	fd, err := unix.Openat(directory, path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("locate %s %q: %w", kind, path, err)
	}
	inode := os.NewFile(uintptr(fd), path)
	defer inode.Close()
	info, err := inode.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("inspect %s %q: %w", kind, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s %q must be a regular file, got %s", kind, path, info.Mode().Type())
	}
	if maxSize > 0 && (info.Size() <= 0 || info.Size() > maxSize) {
		return nil, nil, fmt.Errorf("%s %q has invalid size %d", kind, path, info.Size())
	}
	file, err := os.Open("/proc/self/fd/" + strconv.Itoa(fd))
	if err != nil {
		return nil, nil, fmt.Errorf("open pinned %s %q: %w", kind, path, err)
	}
	opened, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, nil, fmt.Errorf("inspect pinned %s %q: %w", kind, path, err)
	}
	if !os.SameFile(info, opened) {
		file.Close()
		return nil, nil, fmt.Errorf("pinned %s %q failed the inode check", kind, path)
	}
	return file, opened, nil
}
