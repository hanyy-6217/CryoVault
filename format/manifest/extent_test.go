package manifest_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
	"testing"

	"cryovault/format/manifest"
)

func TestExtractExtentDoesNotReturnBytesIfSegmentCloseFails(t *testing.T) {
	expect, pages := trustedSequence(t)
	closeError := errors.New("segment changed")
	payload, err := manifest.ExtractExtent(expect, 12, func(number uint32) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(pages[number-expect.FirstPage])), nil
	}, func(segment string) (manifest.Segment, int64, error) {
		if segment != "segment-F" {
			t.Fatalf("selected the wrong segment: %q", segment)
		}
		data := make([]byte, (1<<20)+3)
		copy(data[1<<20:], "abc")
		return trackedPage{bytes.NewReader(data), func() error { return closeError }}, int64(len(data)), nil
	})
	if payload != nil || !errors.Is(err, closeError) {
		t.Fatalf("failed close exposed payload %q, error %v", payload, err)
	}
}

func TestExtractExtentRejectsOversizedExtentBeforeOpeningSegment(t *testing.T) {
	expect, pages := trustedSequence(t)
	pages[0] = bytes.Replace(pages[0], []byte(`"length":3`), []byte(`"length":33554433`), 1)
	expect.PageSHA256[0] = sha256.Sum256(pages[0])
	payload, err := manifest.ExtractExtent(expect, 12, func(number uint32) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(pages[number-expect.FirstPage])), nil
	}, func(string) (manifest.Segment, int64, error) {
		t.Fatal("opened an oversized extent")
		return nil, 0, nil
	})
	if payload != nil || err == nil || !strings.Contains(err.Error(), "extent exceeds extraction limit") {
		t.Fatalf("wanted extraction limit error, got %q, %v", payload, err)
	}
}
