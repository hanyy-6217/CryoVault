package manifest

import (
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
			if err := verifyExtent(member, openSegment, buffer); err != nil {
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

func verifyExtent(member Member, openSegment func(string) (Segment, int64, error), buffer []byte) (result error) {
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
	count, err := io.CopyBuffer(hash, extent, buffer)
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
