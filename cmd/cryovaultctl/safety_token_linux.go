//go:build linux

package main

import (
	"errors"
	"io"

	"golang.org/x/sys/unix"
)

func openSafetyToken(path string) (io.ReadCloser, error) {
	file, info, err := openRegularFile(unix.AT_FDCWD, path, "etcd token file", maxSafetyTokenBytes)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		file.Close()
		return nil, errors.New("etcd token file must be private to its owner")
	}
	return file, nil
}
