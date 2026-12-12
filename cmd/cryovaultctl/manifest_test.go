//go:build linux

package main

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"cryovault/format/manifest"
)

func goldenManifestEvidence(t *testing.T) (string, []string) {
	t.Helper()
	testdata := filepath.Join("..", "..", "format", "manifest", "testdata")
	evidence, err := os.ReadFile(filepath.Join(testdata, "v1-sequence-evidence.json"))
	if err != nil {
		t.Fatal(err)
	}
	return string(evidence), []string{filepath.Join(testdata, "v1-page.json"), filepath.Join(testdata, "v1-page-next.json")}
}

func TestVerifyManifestUsesOrderedDetachedEvidence(t *testing.T) {
	input, paths := goldenManifestEvidence(t)
	result, err := verifyManifest(strings.NewReader(input), paths)
	if err != nil || result != (manifestVerification{
		Status: "candidate_manifest_pages_verified", BundleID: "bundle-A", AttemptID: "attempt-B",
		VolumeUUID: "volume-C", VolumeGeneration: 7, FirstPage: 9, PageCount: 2, FirstMember: 12, MemberCount: 3,
	}) {
		t.Fatalf("unexpected verification %+v, %v", result, err)
	}
	changedDigest := strings.Replace(input, "580e87a4", "680e87a4", 1)
	for _, tc := range []struct {
		name, evidence, diagnostic string
		files                      []string
	}{
		{"swapped paths", input, "wrong page number", []string{paths[1], paths[0]}},
		{"wrong digest", changedDigest, "manifest page 10: SHA-256 mismatch", paths},
		{"missing path argument", input, "expects 2 pages, got 1 page paths", paths[:1]},
		{"extra path argument", input, "expects 2 pages, got 3 page paths", append(paths, paths[0])},
		{"missing file", input, "open manifest page 10", []string{paths[0], filepath.Join(t.TempDir(), "absent")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := verifyManifest(strings.NewReader(tc.evidence), tc.files)
			if result != (manifestVerification{}) || err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("expected verification failure %q, got %+v, %v", tc.diagnostic, result, err)
			}
		})
	}
}

func TestManifestEvidenceRejectsAmbiguousOrUnboundedInput(t *testing.T) {
	input, _ := goldenManifestEvidence(t)
	for _, tc := range []struct {
		name, evidence, diagnostic string
	}{
		{"omitted ordinal", strings.Replace(input, `"first_member": 12,`, "", 1), "missing manifest evidence fields: first_member"},
		{"null ordinal", strings.Replace(input, `"first_member": 12`, `"first_member": null`, 1), "must not be null"},
		{"duplicate page", strings.Replace(input, "{", "{\"first_page\":9,", 1), "duplicate manifest evidence field"},
		{"unknown field", strings.Replace(input, "{", "{\"Unexpected\":1,", 1), "unknown or duplicate"},
		{"mixed-case digest", strings.Replace(input, "580e87a4", "580E87a4", 1), "not a lowercase SHA-256"},
		{"encoding tail", input + "{}", "expected a single manifest evidence document"},
		{"oversized evidence", input + strings.Repeat(" ", maxManifestEvidenceBytes), "evidence exceeds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := readManifestEvidence(strings.NewReader(tc.evidence)); err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("expected evidence failure %q, got %v", tc.diagnostic, err)
			}
		})
	}
}

func TestManifestPageRefusesNonRegularFilesBeforeRead(t *testing.T) {
	root := t.TempDir()
	input, paths := goldenManifestEvidence(t)
	link := filepath.Join(root, "symlink")
	target, err := filepath.Abs(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	pipe := filepath.Join(root, "fifo")
	if err := syscall.Mkfifo(pipe, 0o600); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(root, "directory")
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{link, pipe, directory, "/dev/null"} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			result := make(chan error, 1)
			go func() {
				_, err := verifyManifest(strings.NewReader(input), []string{path, paths[1]})
				result <- err
			}()
			select {
			case err := <-result:
				if err == nil || !strings.Contains(err.Error(), "must be a regular file") {
					t.Fatalf("accepted a nonregular page file: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("nonregular file blocked candidate verification")
			}
		})
	}
}

func TestManifestPageRefusesOversizedRegularFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "large")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, manifest.MaxEncodedPageBytes+1); err != nil {
		t.Fatal(err)
	}
	page, err := openManifestPage(path)
	if page != nil {
		page.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "invalid size") {
		t.Fatalf("accepted oversized page: %v", err)
	}
}

func TestManifestExtentsVerifyGoldenOffsetsAndRejectBadSegments(t *testing.T) {
	input, paths := goldenManifestEvidence(t)
	for _, tc := range []struct {
		name, data, diagnostic string
		prepare                func(string) error
	}{
		{name: "exact extent and empty extent at end", data: "abc"},
		{name: "bytes outside extent are ignored", data: "abctail"},
		{name: "wrong bytes", data: "abd", diagnostic: "member 12, segment \"segment-F\": extent SHA-256 mismatch"},
		{name: "truncated extent", data: "ab", diagnostic: "exceeds segment size"},
		{name: "missing segment", prepare: func(string) error { return nil }, diagnostic: "locate segment file"},
		{name: "symbolic link", prepare: func(path string) error { return os.Symlink("/dev/null", path) }, diagnostic: "must be a regular file"},
		{name: "FIFO", prepare: func(path string) error { return syscall.Mkfifo(path, 0o600) }, diagnostic: "must be a regular file"},
		{name: "cumulative limit", data: "abc", diagnostic: "member 14: verification exceeds byte limit 14"},
		{name: "untrusted page digest is rejected before using segment", prepare: func(string) error { return nil }, diagnostic: "manifest page 9: SHA-256 mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			segment := filepath.Join(root, "segment-F")
			if tc.prepare != nil {
				if err := tc.prepare(segment); err != nil {
					t.Fatal(err)
				}
			} else {
				writeSegmentFixture(t, segment, 1<<20, tc.data)
			}
			writeSegmentFixture(t, filepath.Join(root, "segment-G"), (1<<20)+3, "continuation")
			detached := input
			if tc.name == "untrusted page digest is rejected before using segment" {
				detached = strings.Replace(detached, "25ed8226", "35ed8226", 1)
			}
			limit := "15"
			if tc.name == "cumulative limit" {
				limit = "14"
			}
			got, err := verifyManifestExtents(strings.NewReader(detached),
				append([]string{"--segment-dir", root, "--max-bytes", limit}, paths...))
			if tc.diagnostic != "" {
				if got != (extentVerification{}) || err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
					t.Fatalf("expected %q, got %+v, %v", tc.diagnostic, got, err)
				}
				return
			}
			if err != nil || got.Status != "candidate_manifest_extents_verified" || got.PageCount != 2 ||
				got.MemberCount != 3 || got.ExtentBytes != 15 {
				t.Fatalf("unexpected verification %+v, %v", got, err)
			}
		})
	}
}

func writeSegmentFixture(t *testing.T, path string, offset int64, data string) {
	t.Helper()
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.WriteAt([]byte(data), offset)
	if closeErr := file.Close(); writeErr != nil || closeErr != nil {
		t.Fatalf("create raw fixture: %v, %v", writeErr, closeErr)
	}
}

func TestExtractManifestExtentRequiresCompleteEvidenceAndExactBytes(t *testing.T) {
	input, paths := goldenManifestEvidence(t)
	root := t.TempDir()
	segment := filepath.Join(root, "segment-F")
	writeSegmentFixture(t, segment, 1<<20, "abc")
	writeSegmentFixture(t, filepath.Join(root, "segment-G"), (1<<20)+3, "continuation")
	for _, tc := range []struct {
		ordinal, contents string
	}{
		{"12", "abc"},
		{"13", ""},
		{"14", "continuation"},
	} {
		payload, err := extractManifestExtent(strings.NewReader(input),
			append([]string{"--segment-dir", root, "--ordinal", tc.ordinal}, paths...))
		if err != nil || string(payload) != tc.contents {
			t.Fatalf("ordinal %s: wanted %q, got %q, %v", tc.ordinal, tc.contents, payload, err)
		}
	}
	writeSegmentFixture(t, segment, 1<<20, "xyz")
	for _, tc := range []struct {
		ordinal, evidence, diagnostic string
	}{
		{"12", input, "extent SHA-256 mismatch"},
		{"12", strings.Replace(input, "580e87a4", "680e87a4", 1), "manifest page 10: SHA-256 mismatch"},
		{"15", input, "outside the verified manifest sequence"},
		{"4294967296", input, "32-bit member ordinal"},
	} {
		payload, err := extractManifestExtent(strings.NewReader(tc.evidence),
			append([]string{"--segment-dir", root, "--ordinal", tc.ordinal}, paths...))
		if payload != nil || err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
			t.Fatalf("wanted no output and %q, got %q, %v", tc.diagnostic, payload, err)
		}
	}
}
