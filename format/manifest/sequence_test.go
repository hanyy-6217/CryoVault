package manifest_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"cryovault/format/manifest"
)

func trustedSequence(t *testing.T) (manifest.SequenceExpectation, [][]byte) {
	t.Helper()
	next, err := os.ReadFile("testdata/v1-page-next.json")
	if err != nil {
		t.Fatal(err)
	}
	expect := manifest.SequenceExpectation{
		BundleID: "bundle-A", AttemptID: "attempt-B", VolumeUUID: "volume-C", VolumeGeneration: 7,
		FirstPage: 9, FirstMember: 12, MemberCount: 3, PageSHA256: make([][sha256.Size]byte, 2),
	}
	for i, text := range []string{
		"25ed8226dc4049e4be0f560e3c22e1ed02b1f72aadbef151124a08aa79056c24",
		"580e87a4d5bcc3552f7506827ecd79152e098093cdadeeb5c696e756b3af6b94",
	} {
		if _, err := hex.Decode(expect.PageSHA256[i][:], []byte(text)); err != nil {
			t.Fatal(err)
		}
	}
	return expect, [][]byte{goldenPage(t), next}
}

type trackedPage struct {
	*bytes.Reader
	close func() error
}

func (p trackedPage) Close() error { return p.close() }

func TestVerifySequenceGoldenAndClosesBeforeNextPage(t *testing.T) {
	expect, pages := trustedSequence(t)
	var opened []uint32
	var active bool
	err := manifest.VerifySequence(expect, func(number uint32) (io.ReadCloser, error) {
		if active {
			t.Fatal("opened the next page before closing the previous one")
		}
		opened = append(opened, number)
		active = true
		return trackedPage{bytes.NewReader(pages[number-expect.FirstPage]), func() error {
			active = false
			return nil
		}}, nil
	})
	if err != nil || active || !slices.Equal(opened, []uint32{9, 10}) {
		t.Fatalf("sequence verification: opened=%v active=%v err=%v", opened, active, err)
	}
}

func TestVerifySequenceRejectsGapsAndWrongDetachedEvidence(t *testing.T) {
	expect, pages := trustedSequence(t)
	for _, tc := range []struct {
		name, diagnostic string
		edit             func(*manifest.SequenceExpectation, [][]byte) [][]byte
	}{
		{"missing page", "open manifest page 10", func(_ *manifest.SequenceExpectation, originals [][]byte) [][]byte {
			return originals[:1]
		}},
		{"reordered pages", "wrong page number", func(_ *manifest.SequenceExpectation, originals [][]byte) [][]byte {
			return [][]byte{originals[1], originals[0]}
		}},
		{"repeat page", "wrong page number", func(_ *manifest.SequenceExpectation, originals [][]byte) [][]byte {
			originals[1] = originals[0]
			return originals
		}},
		{"wrong attempt with matching digest", "mismatched bundle", func(want *manifest.SequenceExpectation, pages [][]byte) [][]byte {
			pages[1] = bytes.Replace(pages[1], []byte("attempt-B"), []byte("attempt-X"), 1)
			want.PageSHA256[1] = sha256.Sum256(pages[1])
			return pages
		}},
		{"wrong volume generation with matching digest", "mismatched bundle", func(want *manifest.SequenceExpectation, pages [][]byte) [][]byte {
			pages[1] = bytes.Replace(pages[1], []byte(`"volume_generation":7`), []byte(`"volume_generation":8`), 1)
			want.PageSHA256[1] = sha256.Sum256(pages[1])
			return pages
		}},
		{"member gap with matching digest", "nonconsecutive member", func(want *manifest.SequenceExpectation, pages [][]byte) [][]byte {
			pages[1] = bytes.ReplaceAll(pages[1], []byte(":14"), []byte(":15"))
			want.PageSHA256[1] = sha256.Sum256(pages[1])
			return pages
		}},
		{"changed valid page", "SHA-256 mismatch", func(_ *manifest.SequenceExpectation, pages [][]byte) [][]byte {
			pages[1] = bytes.Replace(pages[1], []byte("segment-G"), []byte("segment-X"), 1)
			return pages
		}},
		{"short member coverage", "does not cover expected member count", func(want *manifest.SequenceExpectation, pages [][]byte) [][]byte {
			want.MemberCount++
			return pages
		}},
		{"excess member coverage", "exceeds expected member count", func(want *manifest.SequenceExpectation, pages [][]byte) [][]byte {
			want.MemberCount--
			return pages
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wanted := expect
			wanted.PageSHA256 = slices.Clone(expect.PageSHA256)
			input := tc.edit(&wanted, slices.Clone(pages))
			err := manifest.VerifySequence(wanted, func(number uint32) (io.ReadCloser, error) {
				index := int(number - wanted.FirstPage)
				if index >= len(input) {
					return nil, os.ErrNotExist
				}
				return io.NopCloser(bytes.NewReader(input[index])), nil
			})
			if err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("wanted %q, got %v", tc.diagnostic, err)
			}
		})
	}
}

func TestVerifySequenceBoundsAndReadFailures(t *testing.T) {
	expect, pages := trustedSequence(t)
	overflowingPage := expect
	overflowingPage.FirstPage = math.MaxUint32
	overflowingMember := expect
	overflowingMember.FirstMember = math.MaxUint32 - 1
	if err := manifest.VerifySequence(overflowingPage, func(uint32) (io.ReadCloser, error) {
		t.Fatal("opened a page while the page numbers would wrap")
		return nil, nil
	}); err == nil {
		t.Fatal("accepted overflowing page numbers")
	}
	if err := manifest.VerifySequence(overflowingMember, func(uint32) (io.ReadCloser, error) {
		t.Fatal("opened a page while the member ordinals would wrap")
		return nil, nil
	}); err == nil {
		t.Fatal("accepted overflowing member ordinals")
	}

	closed := false
	failure := errors.New("forensic input close failure")
	err := manifest.VerifySequence(expect, func(number uint32) (io.ReadCloser, error) {
		if number != 9 {
			t.Fatal("continued after a reader close failure")
		}
		return trackedPage{bytes.NewReader(pages[0]), func() error {
			closed = true
			return failure
		}}, nil
	})
	if !errors.Is(err, failure) || !closed {
		t.Fatalf("reader failure not preserved or page not closed: %v", err)
	}
}

func TestVerifySequenceAcceptsLastRepresentablePageAndMember(t *testing.T) {
	expect, pages := trustedSequence(t)
	page := bytes.Replace(pages[1], []byte(`"page_number":10`), []byte(`"page_number":4294967295`), 1)
	page = bytes.ReplaceAll(page, []byte(":14"), []byte(":4294967295"))
	expect.FirstPage = math.MaxUint32
	expect.FirstMember = math.MaxUint32
	expect.MemberCount = 1
	expect.PageSHA256 = [][sha256.Size]byte{sha256.Sum256(page)}
	if err := manifest.VerifySequence(expect, func(number uint32) (io.ReadCloser, error) {
		if number != math.MaxUint32 {
			t.Fatalf("incorrect page %d", number)
		}
		return io.NopCloser(bytes.NewReader(page)), nil
	}); err != nil {
		t.Fatalf("inclusive sequence boundary should be valid: %v", err)
	}
}
