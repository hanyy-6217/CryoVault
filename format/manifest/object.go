package manifest

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
)

const (
	maxObjectChunks         = 4096
	maxExtractedObjectBytes = 32 << 20
)

// ObjectExpectation names one immutable version and copy, with the expected
// length, SHA-256 and full list of member ordinals in logical ChunkIndex order.
// The evidence must come from an independent source. It conveys no authority
// to restore visibility or publish a namespace entry.
type ObjectExpectation struct {
	BucketID      string
	ObjectKey     []byte
	VersionID     string
	CopySlot      uint32
	Length        uint64
	SHA256        [sha256.Size]byte
	ChunkOrdinals []uint32
}

// ExtractObject reconstructs a small candidate object from one verified page
// sequence and copy. It returns only after all pages, exact extents and the
// entire object have been verified, including sources' close results.
func ExtractObject(sequence SequenceExpectation, object ObjectExpectation,
	openPage func(uint32) (io.ReadCloser, error), openSegment func(string) (Segment, int64, error),
) ([]byte, error) {
	if openSegment == nil || !identifier.MatchString(object.BucketID) ||
		!identifier.MatchString(object.VersionID) || len(object.ObjectKey) == 0 || len(object.ObjectKey) > maxObjectKey ||
		len(object.ChunkOrdinals) == 0 || len(object.ChunkOrdinals) > maxObjectChunks || object.SHA256 == ([sha256.Size]byte{}) {
		return nil, errors.New("invalid object extraction expectation")
	}
	if object.Length > maxExtractedObjectBytes {
		return nil, fmt.Errorf("object exceeds extraction limit %d bytes", maxExtractedObjectBytes)
	}
	chunks := make([]Member, len(object.ChunkOrdinals))
	byOrdinal := make(map[uint32]int, len(chunks))
	for index, ordinal := range object.ChunkOrdinals {
		if _, duplicate := byOrdinal[ordinal]; duplicate {
			return nil, fmt.Errorf("duplicate object member ordinal %d", ordinal)
		}
		byOrdinal[ordinal] = index
	}
	var matched int
	var length uint64
	err := verifySequence(sequence, openPage, func(page Page) error {
		for _, member := range page.Members {
			index, listed := byOrdinal[member.Ordinal]
			sameCopy := member.BucketID == object.BucketID && bytes.Equal(member.ObjectKey, object.ObjectKey) &&
				member.VersionID == object.VersionID && member.CopySlot == object.CopySlot
			if !listed && sameCopy {
				return fmt.Errorf("unexpected member %d for expected object copy", member.Ordinal)
			}
			if !listed {
				continue
			}
			if !sameCopy || member.ChunkIndex != uint32(index) {
				return fmt.Errorf("member %d does not match expected object copy or chunk index %d", member.Ordinal, index)
			}
			if member.Length > object.Length-length {
				return fmt.Errorf("object exceeds expected length %d at member %d", object.Length, member.Ordinal)
			}
			chunks[index] = member
			matched++
			length += member.Length
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if matched != len(chunks) {
		return nil, errors.New("verified Manifest is missing expected object chunks")
	}
	if length != object.Length {
		return nil, fmt.Errorf("object length %d does not match expected %d", length, object.Length)
	}
	var payload bytes.Buffer
	payload.Grow(int(length))
	wholeDigest := sha256.New()
	destination := io.MultiWriter(&payload, wholeDigest)
	buffer := make([]byte, 128<<10)
	for _, member := range chunks {
		if err := verifyExtent(member, openSegment, buffer, destination); err != nil {
			return nil, fmt.Errorf("member %d, segment %q: %w", member.Ordinal, member.SegmentID, err)
		}
	}
	if !bytes.Equal(wholeDigest.Sum(nil), object.SHA256[:]) {
		return nil, errors.New("whole object SHA-256 mismatch")
	}
	return payload.Bytes(), nil
}
