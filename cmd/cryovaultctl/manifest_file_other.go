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

func openObjectEvidence(string) (io.ReadCloser, error) {
	return nil, errManifestOpen
}

func openManifestSegments(string) (*os.File, error) {
	return nil, errManifestOpen
}

func openManifestSegment(*os.File, string) (manifest.Segment, int64, error) {
	return nil, 0, errManifestOpen
}
