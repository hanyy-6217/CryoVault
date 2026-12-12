package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// Segment is a read-only byte view with a known size.
type Segment interface {
	io.ReaderAt
	io.Closer
}

// VerifyExtents checks each exact candidate extent against the digest of its
// member. Page identity and independent SHA-256 are checked before each page
// can name any segments. Segment identity and stability are the caller's
// responsibility. The byte ceiling counts bytes hashed across all members.
// The result conveys candidate physical evidence only.
func VerifyExtents(expected SequenceExpectation, openPage func(uint32) (io.ReadCloser, error),
	openSegment func(string) (Segment, int64, error), maxBytes uint64,
) (uint64, error) {
	if openSegment == nil || maxBytes == 0 {
		return 0, errors.New("extent verification requires a segment opener and positive byte limit")
	}
	var verified uint64
	buffer := make([]byte, 128<<10)
	if err := verifySequence(expected, openPage, func(page Page) error {
		for _, member := range page.Members {
			if member.Length > maxBytes-verified {
				return fmt.Errorf("member %d: verification exceeds byte limit %d", member.Ordinal, maxBytes)
			}
			if err := verifyExtent(member, openSegment, buffer, nil); err != nil {
				return fmt.Errorf("member %d, segment %q: %w", member.Ordinal, member.SegmentID, err)
			}
			verified += member.Length
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return verified, nil
}

// MaxExtractedExtentBytes bounds the in-memory copy used by offline extraction.
const MaxExtractedExtentBytes = 32 << 20

// ExtractExtent returns one verified physical member from an independently
// evidenced candidate sequence. It verifies every supplied page before opening
// the selected segment. No bytes are returned until the exact extent and its
// source close have been verified. An extent is only one candidate chunk.
func ExtractExtent(expected SequenceExpectation, ordinal uint32, openPage func(uint32) (io.ReadCloser, error),
	openSegment func(string) (Segment, int64, error),
) ([]byte, error) {
	if openSegment == nil {
		return nil, errors.New("extent extraction requires a segment opener")
	}
	var selected *Member
	if err := verifySequence(expected, openPage, func(page Page) error {
		if ordinal >= page.FirstMember && uint64(ordinal-page.FirstMember) < uint64(len(page.Members)) {
			member := page.Members[ordinal-page.FirstMember]
			selected = &member
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if selected == nil {
		return nil, fmt.Errorf("member %d is outside the verified manifest sequence", ordinal)
	}
	if selected.Length > MaxExtractedExtentBytes {
		return nil, fmt.Errorf("member %d extent exceeds extraction limit %d bytes", ordinal, MaxExtractedExtentBytes)
	}
	var payload bytes.Buffer
	payload.Grow(int(selected.Length))
	if err := verifyExtent(*selected, openSegment, make([]byte, 128<<10), &payload); err != nil {
		return nil, fmt.Errorf("member %d, segment %q: %w", ordinal, selected.SegmentID, err)
	}
	return payload.Bytes(), nil
}

func verifyExtent(member Member, openSegment func(string) (Segment, int64, error), buffer []byte, payload io.Writer) (result error) {
	segment, size, err := openSegment(member.SegmentID)
	if segment != nil {
		defer func() { result = errors.Join(result, segment.Close()) }()
	}
	if err != nil {
		return fmt.Errorf("open extent: %w", err)
	}
	if segment == nil || size < 0 {
		return errors.New("missing segment or invalid size")
	}
	if member.Offset > uint64(size) || member.Length > uint64(size)-member.Offset {
		return fmt.Errorf("extent offset %d length %d exceeds segment size %d", member.Offset, member.Length, size)
	}
	hash := sha256.New()
	extent := io.NewSectionReader(segment, int64(member.Offset), int64(member.Length))
	destination := io.Writer(hash)
	if payload != nil {
		destination = io.MultiWriter(hash, payload)
	}
	count, err := io.CopyBuffer(destination, extent, buffer)
	if err != nil {
		return fmt.Errorf("read extent: %w", err)
	}
	if count != int64(member.Length) {
		return fmt.Errorf("read extent: got %d of %d bytes: %w", count, member.Length, io.ErrUnexpectedEOF)
	}
	if hex.EncodeToString(hash.Sum(nil)) != member.SHA256 {
		return errors.New("extent SHA-256 mismatch")
	}
	return nil
}
