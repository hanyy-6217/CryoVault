//go:build linux

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cryovault/format/manifest"
)

func volumeObjectFixture(t *testing.T, sameVolume bool) (root string, options []string, evidence string) {
	t.Helper()
	root = t.TempDir()
	encode := func(value any) []byte {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	for _, copy := range []struct {
		suffix, content string
		chunk           uint32
	}{{"B", "world", 1}, {"A", "hello", 0}} {
		spool := filepath.Join(root, copy.suffix)
		for _, subdir := range []string{"pages", "segments"} {
			if err := os.MkdirAll(filepath.Join(spool, subdir), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		page := manifest.Page{
			Format: "CRYOVAULT-BUNDLE", Version: 1, BundleID: "bundle-" + copy.suffix, AttemptID: "attempt-" + copy.suffix,
			VolumeUUID: "volume-" + copy.suffix, VolumeGeneration: 7, PageNumber: 0, FirstMember: 0,
			Members: []manifest.Member{{
				Ordinal: 0, BucketID: "bucket-D", ObjectKey: []byte{'k', 0xff}, VersionID: "version-O",
				CopySlot: 1, ChunkIndex: copy.chunk, SegmentID: "segment-collision", Offset: 1,
				Length: 5, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(copy.content))),
			}},
		}
		if sameVolume {
			page.VolumeUUID = "volume-A"
		}
		pageData, err := manifest.Encode(page)
		if err != nil {
			t.Fatal(err)
		}
		writeVolumeFixtureFile(t, filepath.Join(spool, "pages", "page-0.json"), pageData)
		writeVolumeFixtureFile(t, filepath.Join(spool, "segments", "segment-collision"), []byte("_"+copy.content+"_"))
		evidencePath := filepath.Join(root, "vol-"+copy.suffix+"-evidence.json")
		writeVolumeFixtureFile(t, evidencePath, encode(map[string]any{
			"bundle_id": page.BundleID, "attempt_id": page.AttemptID, "volume_uuid": page.VolumeUUID,
			"volume_generation": page.VolumeGeneration, "first_page": 0, "first_member": 0, "member_count": 1,
			"page_sha256": []string{fmt.Sprintf("%x", sha256.Sum256(pageData))},
		}))
		options = append(options, "--volume-evidence", evidencePath, "--volume-dir", spool)
	}
	evidence = `{"bucket_id":"bucket-D","object_key":"a/8=","version_id":"version-O","copy_slot":1,` +
		`"length":10,"sha256":"936a185caaa266bb9cbe981e9e05cb78cd732b0b3280eb944412bb6f8f8f07af","chunks":[` +
		`{"bundle_id":"bundle-A","attempt_id":"attempt-A","volume_uuid":"volume-A","volume_generation":7,"ordinal":0},` +
		`{"bundle_id":"bundle-B","attempt_id":"attempt-B","volume_uuid":"volume-B","volume_generation":7,"ordinal":0}]}`
	if sameVolume {
		evidence = strings.ReplaceAll(evidence, "volume-B", "volume-A")
	}
	return root, options, evidence
}

func writeVolumeFixtureFile(t *testing.T, path string, value []byte) {
	t.Helper()
	if err := os.WriteFile(path, value, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestExtractManifestObjectVolumesFilePublishesOnlyVerifiedBytes(t *testing.T) {
	root, options, evidence := volumeObjectFixture(t, false)
	path := filepath.Join(root, "rescued-object")
	options = append(options, "--output", path, "--max-bytes", "10")
	badDigest := strings.Replace(evidence, "936a", "836a", 1)
	if _, err := extractManifestObjectVolumes(strings.NewReader(badDigest), options); err == nil || !strings.Contains(err.Error(), "whole object SHA-256 mismatch") {
		t.Fatalf("bad whole digest returned %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid object exposed output: %v", err)
	}
	options[len(options)-1] = "9"
	if _, err := extractManifestObjectVolumes(strings.NewReader(evidence), options); err == nil || !strings.Contains(err.Error(), "exceeds extraction limit") {
		t.Fatalf("byte limit returned %v", err)
	}
	options[len(options)-1] = "10"
	if payload, err := extractManifestObjectVolumes(strings.NewReader(evidence), options); err != nil || len(payload) != 0 {
		t.Fatalf("file output returned stdout bytes or an error: %q %v", payload, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "helloworld" {
		t.Fatalf("verified file contents %q, %v", data, err)
	}
	if _, err := extractManifestObjectVolumes(strings.NewReader(evidence), options); !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing output returned %v", err)
	}
	if matches, err := filepath.Glob(filepath.Join(root, ".cryovault-rescue-*")); err != nil || len(matches) != 0 {
		t.Fatalf("provisional file was not removed: %v %v", matches, err)
	}
}

func TestManifestOutputPreservesConcurrentDestination(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "rescued-object")
	err := writeManifestOutput(path, func(writer io.Writer) error {
		if _, err := io.WriteString(writer, "verified"); err != nil {
			return err
		}
		return os.WriteFile(path, []byte("other writer"), 0o600)
	})
	if !errors.Is(err, os.ErrExist) {
		t.Fatalf("concurrent arrival returned %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "other writer" {
		t.Fatalf("concurrent output overwritten: %q, %v", data, err)
	}
	if matches, err := filepath.Glob(filepath.Join(root, ".cryovault-rescue-*")); err != nil || len(matches) != 0 {
		t.Fatalf("provisional file was not removed: %v %v", matches, err)
	}
}

func TestExtractManifestObjectVolumesReversedAndRejectsWrongEvidence(t *testing.T) {
	root, options, evidence := volumeObjectFixture(t, false)
	payload, err := extractManifestObjectVolumes(strings.NewReader(evidence), options)
	if err != nil || string(payload) != "helloworld" {
		t.Fatalf("reverse volume presentation did not assemble logical order: %q, %v", payload, err)
	}
	for _, tc := range []struct{ before, after, diagnostic string }{
		{`"volume_generation":7`, `"volume_generation":8`, "no matching Bundle, Attempt and volume generation"},
		{`"attempt_id":"attempt-A"`, `"attempt_id":"attempt-B"`, "no matching Bundle, Attempt and volume generation"},
		{`"ordinal":0`, `"ordinal":null`, "chunk evidence field \"ordinal\" must not be null"},
		{`"ordinal":0`, `"ordinal":0,"ordinal":1`, "duplicate chunk evidence field"},
		{`936a`, `836a`, "whole object SHA-256 mismatch"},
	} {
		input := strings.Replace(evidence, tc.before, tc.after, 1)
		payload, err := extractManifestObjectVolumes(strings.NewReader(input), options)
		if payload != nil || err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
			t.Fatalf("expected no bytes and %q, got %q, %v", tc.diagnostic, payload, err)
		}
	}
	// A swapped spool must fail detached page verification before segment use.
	swappedOptions := append([]string(nil), options...)
	swappedOptions[3], swappedOptions[7] = swappedOptions[7], swappedOptions[3]
	if payload, err := extractManifestObjectVolumes(strings.NewReader(evidence), swappedOptions); payload != nil ||
		err == nil || !strings.Contains(err.Error(), "mismatched bundle, attempt, or volume") {
		t.Fatalf("swapped spools yielded %q, %v", payload, err)
	}
	// Pin a wrong-generation page digest in independent volume evidence. The
	// header generation must still match the expected tuple before any read.
	rewriteVolumeFixturePage(t, root, "A", `"volume_generation":7`, `"volume_generation":8`)
	if payload, err := extractManifestObjectVolumes(strings.NewReader(evidence), options); payload != nil ||
		err == nil || !strings.Contains(err.Error(), "mismatched bundle, attempt, or volume") {
		t.Fatalf("wrong generation yielded %q, %v", payload, err)
	}
}

func rewriteVolumeFixturePage(t *testing.T, root, tag, before, after string) {
	t.Helper()
	pagePath := filepath.Join(root, tag, "pages", "page-0.json")
	pageBytes, err := os.ReadFile(pagePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(pageBytes, []byte(before)) {
		t.Fatalf("fixture page missing %s", before)
	}
	oldHash := fmt.Sprintf("%x", sha256.Sum256(pageBytes))
	pageBytes = bytes.Replace(pageBytes, []byte(before), []byte(after), 1)
	writeVolumeFixtureFile(t, pagePath, pageBytes)
	evidencePath := filepath.Join(root, "vol-"+tag+"-evidence.json")
	pageEvidence, err := os.ReadFile(evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	writeVolumeFixtureFile(t, evidencePath,
		bytes.Replace(pageEvidence, []byte(oldHash), []byte(fmt.Sprintf("%x", sha256.Sum256(pageBytes))), 1))
}

func TestExtractManifestObjectSequencesOnOneVolume(t *testing.T) {
	_, options, evidence := volumeObjectFixture(t, true)
	payload, err := extractManifestObjectVolumes(strings.NewReader(evidence), options)
	if err != nil || string(payload) != "helloworld" {
		t.Fatalf("same-volume sequences did not follow their own member, page and segment namespaces: %q, %v", payload, err)
	}
	for _, tc := range []struct {
		name, diagnostic string
		alter            func(*testing.T, string, []string, string) string
	}{
		{"duplicate sequence", "duplicate source sequence", func(_ *testing.T, _ string, options []string, evidence string) string {
			options[1] = options[5]
			return evidence
		}},
		{"wrong copy with matching page digest", "does not match expected object copy", func(t *testing.T, root string, _ []string, evidence string) string {
			rewriteVolumeFixturePage(t, root, "B", `"copy_slot":1`, `"copy_slot":2`)
			return evidence
		}},
		{"two generations with internally matching evidence", "conflicting generations", func(t *testing.T, root string, _ []string, evidence string) string {
			rewriteVolumeFixturePage(t, root, "A", `"volume_generation":7`, `"volume_generation":8`)
			path := filepath.Join(root, "vol-A-evidence.json")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			writeVolumeFixtureFile(t, path, bytes.Replace(raw, []byte(`"volume_generation":7`), []byte(`"volume_generation":8`), 1))
			return strings.Replace(evidence, `"volume_generation":7`, `"volume_generation":8`, 1)
		}},
		{"segment escape with matching page digest", "invalid object or segment identity", func(t *testing.T, root string, _ []string, evidence string) string {
			writeVolumeFixtureFile(t, filepath.Join(root, "A", "outside"), []byte("_hello_"))
			rewriteVolumeFixturePage(t, root, "A", `"segment_id":"segment-collision"`, `"segment_id":"../outside"`)
			return evidence
		}},
		{"spool root symlink", "locate manifest directory", func(t *testing.T, root string, options []string, evidence string) string {
			alias := filepath.Join(root, "alias")
			if err := os.Symlink(options[7], alias); err != nil {
				t.Fatal(err)
			}
			options[7] = alias + string(filepath.Separator)
			return evidence
		}},
		{"spool child symlink", "locate manifest directory", func(t *testing.T, root string, _ []string, evidence string) string {
			segments := filepath.Join(root, "A", "segments")
			if err := os.Rename(segments, segments+"-alias"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(segments+"-alias", segments); err != nil {
				t.Fatal(err)
			}
			return evidence
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, options, evidence := volumeObjectFixture(t, true)
			evidence = tc.alter(t, root, options, evidence)
			payload, err := extractManifestObjectVolumes(strings.NewReader(evidence), options)
			if payload != nil || err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("wanted no bytes and %q, got %q, %v", tc.diagnostic, payload, err)
			}
		})
	}
}
