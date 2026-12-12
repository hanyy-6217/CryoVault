//go:build linux

package main

import (
	"fmt"
	"io"
	"os"
	"strconv"

	"cryovault/format/manifest"
	"golang.org/x/sys/unix"
)

func openManifestPage(path string) (io.ReadCloser, error) {
	// O_PATH pins the selected inode without opening it for I/O. A normal
	// open before checking the type can hang on a FIFO or open a tape device.
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("locate page file %q: %w", path, err)
	}
	inode := os.NewFile(uintptr(fd), path)
	defer inode.Close()
	info, err := inode.Stat()
	if err != nil {
		return nil, fmt.Errorf("inspect page file %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("page file %q must be a regular file, got %s", path, info.Mode().Type())
	}
	if info.Size() <= 0 || info.Size() > manifest.MaxEncodedPageBytes {
		return nil, fmt.Errorf("page file %q has invalid size %d", path, info.Size())
	}
	file, err := os.Open("/proc/self/fd/" + strconv.Itoa(fd))
	if err != nil {
		return nil, fmt.Errorf("open pinned page file %q: %w", path, err)
	}
	opened, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("inspect pinned page file %q: %w", path, err)
	}
	if !os.SameFile(info, opened) {
		file.Close()
		return nil, fmt.Errorf("pinned page file %q failed the inode check", path)
	}
	return file, nil
}
