//go:build !linux

package main

import (
	"errors"
	"io"
)

func openManifestPage(string) (io.ReadCloser, error) {
	return nil, errors.New("manifest file verification requires Linux descriptor-pinned opens")
}
