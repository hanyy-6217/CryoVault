package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"cryovault/format/manifest"
)

const maxManifestEvidenceBytes = 1 << 20

type manifestVerification struct {
	Status           string `json:"status"`
	BundleID         string `json:"bundle_id"`
	AttemptID        string `json:"attempt_id"`
	VolumeUUID       string `json:"volume_uuid"`
	VolumeGeneration uint32 `json:"volume_generation"`
	FirstPage        uint32 `json:"first_page"`
	PageCount        int    `json:"pages_verified"`
	FirstMember      uint32 `json:"first_member"`
	MemberCount      uint64 `json:"members_verified"`
}

func verifyManifest(evidence io.Reader, paths []string) (manifestVerification, error) {
	want, err := readManifestEvidence(evidence)
	if err != nil {
		return manifestVerification{}, err
	}
	if len(paths) != len(want.PageSHA256) {
		return manifestVerification{}, fmt.Errorf("manifest evidence expects %d pages, got %d page paths",
			len(want.PageSHA256), len(paths))
	}
	if err := manifest.VerifySequence(want, func(number uint32) (io.ReadCloser, error) {
		return openManifestPage(paths[number-want.FirstPage])
	}); err != nil {
		return manifestVerification{}, err
	}
	return manifestVerification{
		Status: "candidate_manifest_pages_verified", BundleID: want.BundleID, AttemptID: want.AttemptID,
		VolumeUUID: want.VolumeUUID, VolumeGeneration: want.VolumeGeneration, FirstPage: want.FirstPage,
		PageCount: len(paths), FirstMember: want.FirstMember, MemberCount: want.MemberCount,
	}, nil
}

func readManifestEvidence(reader io.Reader) (manifest.SequenceExpectation, error) {
	var want manifest.SequenceExpectation
	var digests []string
	raw, err := io.ReadAll(io.LimitReader(reader, maxManifestEvidenceBytes+1))
	if err != nil {
		return want, fmt.Errorf("read manifest evidence: %w", err)
	}
	if len(raw) > maxManifestEvidenceBytes {
		return want, fmt.Errorf("manifest evidence exceeds %d bytes", maxManifestEvidenceBytes)
	}
	fields := map[string]any{
		"bundle_id": &want.BundleID, "attempt_id": &want.AttemptID, "volume_uuid": &want.VolumeUUID,
		"volume_generation": &want.VolumeGeneration, "first_page": &want.FirstPage,
		"first_member": &want.FirstMember, "member_count": &want.MemberCount, "page_sha256": &digests,
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return want, fmt.Errorf("expected a JSON object containing independent manifest evidence")
	}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return want, fmt.Errorf("read manifest evidence key: %w", err)
		}
		key, ok := token.(string)
		field, found := fields[key]
		if !ok || !found {
			return want, fmt.Errorf("unknown or duplicate manifest evidence field %q", key)
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return want, fmt.Errorf("read manifest evidence field %q: %w", key, err)
		}
		if bytes.Equal(value, []byte("null")) {
			return want, fmt.Errorf("manifest evidence field %q must not be null", key)
		}
		if err := json.Unmarshal(value, field); err != nil {
			return want, fmt.Errorf("invalid manifest evidence field %q: %w", key, err)
		}
		delete(fields, key)
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return want, fmt.Errorf("invalid end of manifest evidence object")
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return want, fmt.Errorf("expected a single manifest evidence document")
	}
	if len(fields) > 0 {
		missing := make([]string, 0, len(fields))
		for key := range fields {
			missing = append(missing, key)
		}
		sort.Strings(missing)
		return want, fmt.Errorf("missing manifest evidence fields: %s", strings.Join(missing, ", "))
	}
	if len(digests) == 0 {
		return want, fmt.Errorf("manifest evidence must include at least one page digest")
	}
	want.PageSHA256 = make([][sha256.Size]byte, len(digests))
	for index, digest := range digests {
		value := &want.PageSHA256[index]
		if len(digest) != sha256.Size*2 {
			return want, fmt.Errorf("manifest evidence digest %d is not a lowercase SHA-256", index+1)
		}
		if _, err := hex.Decode(value[:], []byte(digest)); err != nil || hex.EncodeToString(value[:]) != digest {
			return want, fmt.Errorf("manifest evidence digest %d is not a lowercase SHA-256", index+1)
		}
	}
	return want, nil
}
