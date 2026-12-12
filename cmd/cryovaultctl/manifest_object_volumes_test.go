//go:build linux

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cryovault/format/manifest"
)

func TestExtractManifestObjectVolumesReversedAndRejectsWrongEvidence(t *testing.T) {
	root := t.TempDir()
	writeFile := func(path string, value []byte) {
		t.Helper()
		if err := os.WriteFile(path, value, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	encode := func(value any) []byte {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	var options []string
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
		pageData, err := manifest.Encode(page)
		if err != nil {
			t.Fatal(err)
		}
		writeFile(filepath.Join(spool, "pages", "page-0.json"), pageData)
		writeFile(filepath.Join(spool, "segments", "segment-collision"), []byte("_"+copy.content+"_"))
		evidencePath := filepath.Join(root, "vol-"+copy.suffix+"-evidence.json")
		writeFile(evidencePath, encode(map[string]any{
			"bundle_id": page.BundleID, "attempt_id": page.AttemptID, "volume_uuid": page.VolumeUUID,
			"volume_generation": page.VolumeGeneration, "first_page": 0, "first_member": 0, "member_count": 1,
			"page_sha256": []string{fmt.Sprintf("%x", sha256.Sum256(pageData))},
		}))
		options = append(options, "--volume-evidence", evidencePath, "--volume-dir", spool)
	}
	const evidence = `{"bucket_id":"bucket-D","object_key":"a/8=","version_id":"version-O","copy_slot":1,` +
		`"length":10,"sha256":"936a185caaa266bb9cbe981e9e05cb78cd732b0b3280eb944412bb6f8f8f07af","chunks":[` +
		`{"bundle_id":"bundle-A","attempt_id":"attempt-A","volume_uuid":"volume-A","volume_generation":7,"ordinal":0},` +
		`{"bundle_id":"bundle-B","attempt_id":"attempt-B","volume_uuid":"volume-B","volume_generation":7,"ordinal":0}]}`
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
	pagePath := filepath.Join(root, "A", "pages", "page-0.json")
	pageBytes, err := os.ReadFile(pagePath)
	if err != nil {
		t.Fatal(err)
	}
	oldHash := fmt.Sprintf("%x", sha256.Sum256(pageBytes))
	pageBytes = bytes.Replace(pageBytes, []byte(`"volume_generation":7`), []byte(`"volume_generation":8`), 1)
	writeFile(pagePath, pageBytes)
	evidencePath := filepath.Join(root, "vol-A-evidence.json")
	pageEvidence, err := os.ReadFile(evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(evidencePath, bytes.Replace(pageEvidence, []byte(oldHash), []byte(fmt.Sprintf("%x", sha256.Sum256(pageBytes))), 1))
	if payload, err := extractManifestObjectVolumes(strings.NewReader(evidence), options); payload != nil ||
		err == nil || !strings.Contains(err.Error(), "mismatched bundle, attempt, or volume") {
		t.Fatalf("wrong generation yielded %q, %v", payload, err)
	}
}
