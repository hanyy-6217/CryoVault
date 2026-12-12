// Package manifest implements a candidate on-media manifest page for CV-007.
// Its encoding is subject to ADR-005 before any production tape is published.
package manifest

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

const (
	// MaxEncodedPageBytes bounds a canonical candidate manifest page.
	MaxEncodedPageBytes = 64 << 20
	maxMembers          = 50_000
	maxObjectKey        = 1024
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

type Page struct {
	Format           string   `json:"format"`
	Version          int      `json:"version"`
	BundleID         string   `json:"bundle_id"`
	AttemptID        string   `json:"attempt_id"`
	VolumeUUID       string   `json:"volume_uuid"`
	VolumeGeneration uint32   `json:"volume_generation"`
	PageNumber       uint32   `json:"page_number"`
	FirstMember      uint32   `json:"first_member"`
	Members          []Member `json:"members"`
}

type Member struct {
	Ordinal    uint32 `json:"ordinal"`
	BucketID   string `json:"bucket_id"`
	ObjectKey  []byte `json:"object_key"`
	VersionID  string `json:"version_id"`
	CopySlot   uint32 `json:"copy_slot"`
	ChunkIndex uint32 `json:"chunk_index"`
	SegmentID  string `json:"segment_id"`
	Offset     uint64 `json:"offset"`
	Length     uint64 `json:"length"`
	SHA256     string `json:"sha256"`
}

// Encode returns the canonical bytes used to hash and compare a page.
func Encode(page Page) ([]byte, error) {
	if err := validate(page); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(page)
	if err != nil {
		return nil, err
	}
	if len(encoded) > MaxEncodedPageBytes {
		return nil, errors.New("manifest page exceeds encoded size limit")
	}
	return encoded, nil
}

// Decode accepts exactly one canonical page, with a bound on encoded input.
func Decode(reader io.Reader) (Page, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, MaxEncodedPageBytes+1))
	if err != nil {
		return Page{}, err
	}
	if len(raw) > MaxEncodedPageBytes {
		return Page{}, errors.New("manifest page exceeds encoded size limit")
	}
	var page Page
	if err := json.Unmarshal(raw, &page); err != nil {
		return Page{}, fmt.Errorf("decode manifest page: %w", err)
	}
	canonical, err := Encode(page)
	if err != nil {
		return Page{}, err
	}
	if !bytes.Equal(raw, canonical) {
		return Page{}, errors.New("manifest page is not canonical")
	}
	return page, nil
}

func validate(page Page) error {
	if page.Format != "CRYOVAULT-BUNDLE" || page.Version != 1 {
		return errors.New("unknown manifest format or version")
	}
	if !identifier.MatchString(page.BundleID) || !identifier.MatchString(page.AttemptID) ||
		!identifier.MatchString(page.VolumeUUID) || page.VolumeGeneration == 0 {
		return errors.New("invalid bundle, attempt or volume identity")
	}
	if len(page.Members) == 0 || len(page.Members) > maxMembers {
		return errors.New("invalid member count")
	}
	for i, member := range page.Members {
		if uint64(member.Ordinal) != uint64(page.FirstMember)+uint64(i) {
			return fmt.Errorf("member %d: unexpected ordinal", i)
		}
		if err := validateMember(member); err != nil {
			return fmt.Errorf("member %d: %w", i, err)
		}
	}
	return nil
}

func validateMember(member Member) error {
	if !identifier.MatchString(member.BucketID) || !identifier.MatchString(member.VersionID) ||
		!identifier.MatchString(member.SegmentID) || len(member.ObjectKey) == 0 ||
		len(member.ObjectKey) > maxObjectKey {
		return errors.New("invalid object or segment identity")
	}
	if member.Offset+member.Length < member.Offset {
		return errors.New("extent overflows")
	}
	digest, err := hex.DecodeString(member.SHA256)
	if err != nil || len(digest) != 32 || member.SHA256 != strings.ToLower(member.SHA256) {
		return errors.New("invalid SHA-256")
	}
	return nil
}
