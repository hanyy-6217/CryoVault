package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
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
	want, openPage, err := prepareManifestVerification(evidence, paths)
	if err != nil {
		return manifestVerification{}, err
	}
	if err := manifest.VerifySequence(want, openPage); err != nil {
		return manifestVerification{}, err
	}
	return candidateManifestResult(want, "candidate_manifest_pages_verified"), nil
}

type extentVerification struct {
	manifestVerification
	ExtentBytes uint64 `json:"extent_bytes_verified"`
}

func verifyManifestExtents(evidence io.Reader, args []string) (extentVerification, error) {
	flags := flag.NewFlagSet("manifest verify-extents", flag.ContinueOnError)
	dir := flags.String("segment-dir", "", "directory with local raw files named by segment ID")
	maxBytes := flags.Uint64("max-bytes", 1<<30, "maximum cumulative bytes to hash")
	if err := flags.Parse(args); err != nil {
		return extentVerification{}, err
	}
	if *dir == "" || *maxBytes == 0 || flags.NArg() == 0 {
		return extentVerification{}, fmt.Errorf("extent verification requires a segment directory, positive byte limit and page paths")
	}
	want, openPage, err := prepareManifestVerification(evidence, flags.Args())
	if err != nil {
		return extentVerification{}, err
	}
	segments, err := openManifestDirectory(*dir)
	if err != nil {
		return extentVerification{}, err
	}
	defer segments.Close()
	count, err := manifest.VerifyExtents(want, openPage, func(id string) (manifest.Segment, int64, error) {
		return openManifestSegment(segments, id)
	}, *maxBytes)
	if err != nil {
		return extentVerification{}, err
	}
	return extentVerification{candidateManifestResult(want, "candidate_manifest_extents_verified"), count}, nil
}

func extractManifestExtent(evidence io.Reader, args []string) ([]byte, error) {
	flags := flag.NewFlagSet("manifest extract-extent", flag.ContinueOnError)
	dir := flags.String("segment-dir", "", "directory with local raw files named by segment ID")
	ordinal := flags.Uint64("ordinal", math.MaxUint64, "manifest member ordinal to extract")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if *dir == "" || *ordinal > math.MaxUint32 || flags.NArg() == 0 {
		return nil, fmt.Errorf("extent extraction requires a segment directory, 32-bit member ordinal and page paths")
	}
	want, openPage, err := prepareManifestVerification(evidence, flags.Args())
	if err != nil {
		return nil, err
	}
	segments, err := openManifestDirectory(*dir)
	if err != nil {
		return nil, err
	}
	defer segments.Close()
	return manifest.ExtractExtent(want, uint32(*ordinal), openPage, func(id string) (manifest.Segment, int64, error) {
		return openManifestSegment(segments, id)
	})
}

func prepareManifestVerification(evidence io.Reader, paths []string) (manifest.SequenceExpectation, func(uint32) (io.ReadCloser, error), error) {
	want, err := readManifestEvidence(evidence)
	if err != nil {
		return want, nil, err
	}
	if len(paths) != len(want.PageSHA256) {
		return want, nil, fmt.Errorf("manifest evidence expects %d pages, got %d page paths",
			len(want.PageSHA256), len(paths))
	}
	return want, func(number uint32) (io.ReadCloser, error) {
		return openManifestPage(paths[number-want.FirstPage])
	}, nil
}

func candidateManifestResult(want manifest.SequenceExpectation, status string) manifestVerification {
	return manifestVerification{
		Status: status, BundleID: want.BundleID, AttemptID: want.AttemptID,
		VolumeUUID: want.VolumeUUID, VolumeGeneration: want.VolumeGeneration, FirstPage: want.FirstPage,
		PageCount: len(want.PageSHA256), FirstMember: want.FirstMember, MemberCount: want.MemberCount,
	}
}

func readManifestEvidence(reader io.Reader) (manifest.SequenceExpectation, error) {
	var want manifest.SequenceExpectation
	var digests []string
	fields := map[string]any{
		"bundle_id": &want.BundleID, "attempt_id": &want.AttemptID, "volume_uuid": &want.VolumeUUID,
		"volume_generation": &want.VolumeGeneration, "first_page": &want.FirstPage,
		"first_member": &want.FirstMember, "member_count": &want.MemberCount, "page_sha256": &digests,
	}
	if err := readDetachedEvidence(reader, "manifest", fields); err != nil {
		return want, err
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

func readDetachedEvidence(reader io.Reader, kind string, fields map[string]any) error {
	raw, err := io.ReadAll(io.LimitReader(reader, maxManifestEvidenceBytes+1))
	if err != nil {
		return fmt.Errorf("read %s evidence: %w", kind, err)
	}
	if len(raw) > maxManifestEvidenceBytes {
		return fmt.Errorf("%s evidence exceeds %d bytes", kind, maxManifestEvidenceBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return fmt.Errorf("expected a JSON object containing independent %s evidence", kind)
	}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("read %s evidence key: %w", kind, err)
		}
		key, ok := token.(string)
		field, found := fields[key]
		if !ok || !found {
			return fmt.Errorf("unknown or duplicate %s evidence field %q", kind, key)
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return fmt.Errorf("read %s evidence field %q: %w", kind, key, err)
		}
		if bytes.Equal(value, []byte("null")) {
			return fmt.Errorf("%s evidence field %q must not be null", kind, key)
		}
		if err := json.Unmarshal(value, field); err != nil {
			return fmt.Errorf("invalid %s evidence field %q: %w", kind, key, err)
		}
		delete(fields, key)
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return fmt.Errorf("invalid end of %s evidence object", kind)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("expected a single %s evidence document", kind)
	}
	if len(fields) > 0 {
		missing := make([]string, 0, len(fields))
		for key := range fields {
			missing = append(missing, key)
		}
		sort.Strings(missing)
		return fmt.Errorf("missing %s evidence fields: %s", kind, strings.Join(missing, ", "))
	}
	return nil
}
