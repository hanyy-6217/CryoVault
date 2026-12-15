//go:build !linux

package main

import (
	"errors"
	"io"
	"os"

	"cryovault/format/manifest"
)

var errManifestOpen = errors.New("manifest file verification requires Linux descriptor-pinned opens")

func openManifestPage(string) (io.ReadCloser, error) {
	return nil, errManifestOpen
}

func openDetachedEvidenceFile(string) (io.ReadCloser, error) {
	return nil, errManifestOpen
}

func openVolumePage(*os.File, string) (io.ReadCloser, error) {
	return nil, errManifestOpen
}

func openManifestDirectory(string) (*os.File, error) {
	return nil, errManifestOpen
}

func openManifestSpool(string) (*os.File, *os.File, error) {
	return nil, nil, errManifestOpen
}

func writeManifestOutput(string, func(io.Writer) error) error { return errManifestOpen }

func openManifestSegment(*os.File, string) (manifest.Segment, int64, error) {
	return nil, 0, errManifestOpen
}
