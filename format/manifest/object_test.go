package manifest_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"cryovault/format/manifest"
)

// Physical ordinals are reversed relative to logical chunk order.
func objectFixture(t *testing.T) (manifest.SequenceExpectation, manifest.ObjectExpectation, [][]byte) {
	t.Helper()
	object := manifest.ObjectExpectation{
		BucketID: "bucket-D", ObjectKey: []byte{'k', 0xff}, VersionID: "version-O", CopySlot: 1,
		Length: 10, SHA256: sha256.Sum256([]byte("helloworld")), ChunkOrdinals: []uint32{13, 12},
	}
	sequence := manifest.SequenceExpectation{
		BundleID: "bundle-A", AttemptID: "attempt-B", VolumeUUID: "volume-C", VolumeGeneration: 7,
		FirstPage: 9, FirstMember: 12, MemberCount: 2, PageSHA256: make([][sha256.Size]byte, 2),
	}
	pages := make([][]byte, 2)
	for index, chunk := range []struct{ body, segment string }{{"world", "segment-G"}, {"hello", "segment-F"}} {
		page := manifest.Page{
			Format: "CRYOVAULT-BUNDLE", Version: 1, BundleID: sequence.BundleID, AttemptID: sequence.AttemptID,
			VolumeUUID: sequence.VolumeUUID, VolumeGeneration: sequence.VolumeGeneration,
			PageNumber: uint32(index) + sequence.FirstPage, FirstMember: uint32(index) + sequence.FirstMember,
			Members: []manifest.Member{{
				Ordinal: uint32(index) + sequence.FirstMember, BucketID: object.BucketID, ObjectKey: object.ObjectKey,
				VersionID: object.VersionID, CopySlot: object.CopySlot, ChunkIndex: 1 - uint32(index),
				SegmentID: chunk.segment, Offset: 1, Length: 5, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(chunk.body))),
			}},
		}
		var err error
		pages[index], err = manifest.Encode(page)
		if err != nil {
			t.Fatal(err)
		}
		sequence.PageSHA256[index] = sha256.Sum256(pages[index])
	}
	return sequence, object, pages
}

func TestExtractObjectVerifiesLogicalOrderAndWholeDigest(t *testing.T) {
	for _, tc := range []struct {
		name, diagnostic string
		alter            func(*manifest.SequenceExpectation, *manifest.ObjectExpectation)
	}{
		{"valid", "", nil},
		{"duplicate", "duplicate object member", func(_ *manifest.SequenceExpectation, object *manifest.ObjectExpectation) {
			object.ChunkOrdinals = []uint32{13, 13}
		}},
		{"missing chunk", "missing expected object chunks", func(_ *manifest.SequenceExpectation, object *manifest.ObjectExpectation) {
			object.ChunkOrdinals = append(object.ChunkOrdinals, 14)
		}},
		{"unlisted chunk", "unexpected member", func(_ *manifest.SequenceExpectation, object *manifest.ObjectExpectation) {
			object.ChunkOrdinals = object.ChunkOrdinals[:1]
		}},
		{"wrong chunk order", "chunk index", func(_ *manifest.SequenceExpectation, object *manifest.ObjectExpectation) {
			slices.Reverse(object.ChunkOrdinals)
		}},
		{"wrong object version", "object copy", func(_ *manifest.SequenceExpectation, object *manifest.ObjectExpectation) {
			object.VersionID = "unverified-version"
		}},
		{"wrong copy slot", "object copy", func(_ *manifest.SequenceExpectation, object *manifest.ObjectExpectation) {
			object.CopySlot++
		}},
		{"bad last page", "manifest page 10: SHA-256 mismatch", func(sequence *manifest.SequenceExpectation, _ *manifest.ObjectExpectation) {
			sequence.PageSHA256[1][0] ^= 1
		}},
		{"wrong whole digest", "whole object SHA-256 mismatch", func(_ *manifest.SequenceExpectation, object *manifest.ObjectExpectation) {
			object.SHA256[0] ^= 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sequence, object, pages := objectFixture(t)
			if tc.alter != nil {
				tc.alter(&sequence, &object)
			}
			var opened []string
			payload, err := manifest.ExtractObject(sequence, object, func(number uint32) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(pages[number-sequence.FirstPage])), nil
			}, func(segment string) (manifest.Segment, int64, error) {
				opened = append(opened, segment)
				body := "_hello_"
				if segment == "segment-G" {
					body = "_world_"
				}
				return trackedPage{bytes.NewReader([]byte(body)), func() error { return nil }}, int64(len(body)), nil
			})
			if tc.diagnostic == "" {
				if err != nil || string(payload) != "helloworld" || !slices.Equal(opened, []string{"segment-F", "segment-G"}) {
					t.Fatalf("unexpected payload %q, open order %v, error %v", payload, opened, err)
				}
				return
			}
			if payload != nil || err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("expected no bytes and %q, got %q, %v", tc.diagnostic, payload, err)
			}
			if tc.name != "wrong whole digest" && len(opened) != 0 {
				t.Fatalf("invalid metadata opened physical segments %v", opened)
			}
		})
	}
}
