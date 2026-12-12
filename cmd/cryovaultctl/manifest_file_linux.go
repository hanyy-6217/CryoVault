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
