package manifest

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
)

// SequenceExpectation describes one consecutive run of candidate V1 pages
// belonging to one Bundle, Attempt, and volume. The caller must obtain these
// values, including the ordered page digests, independently of the candidate
// pages being checked. This contract does not specify an on-media index.
type SequenceExpectation struct {
	BundleID         string
	AttemptID        string
	VolumeUUID       string
	VolumeGeneration uint32
	FirstPage        uint32
	FirstMember      uint32
	MemberCount      uint64
	PageSHA256       [][sha256.Size]byte
}

// VerifySequence opens pages by their expected page number. It closes each
// reader before opening the next and checks membership, coverage, and SHA-256
// of the canonical page bytes. It sees only the pages named by the expectation.
// Success does not establish publication, logical liveness, or physical extent
// integrity.
func VerifySequence(expected SequenceExpectation, openPage func(uint32) (io.ReadCloser, error)) error {
	return verifySequence(expected, openPage, nil)
}

func verifySequence(expected SequenceExpectation, openPage func(uint32) (io.ReadCloser, error), visit func(Page) error) error {
	if openPage == nil || !expected.valid() {
		return errors.New("invalid manifest sequence expectation")
	}
	nextMember := uint64(expected.FirstMember)
	lastMemberExclusive := nextMember + expected.MemberCount
	for index, digest := range expected.PageSHA256 {
		number := expected.FirstPage + uint32(index)
		if digest == ([sha256.Size]byte{}) {
			return fmt.Errorf("manifest page %d: missing expected digest", number)
		}
		source, err := openPage(number)
		if err != nil {
			if source != nil {
				err = errors.Join(err, source.Close())
			}
			return fmt.Errorf("open manifest page %d: %w", number, err)
		}
		if source == nil {
			return fmt.Errorf("open manifest page %d: missing reader", number)
		}
		hash := sha256.New()
		page, readErr := Decode(io.TeeReader(source, hash))
		if err := errors.Join(readErr, source.Close()); err != nil {
			return fmt.Errorf("read manifest page %d: %w", number, err)
		}
		if page.BundleID != expected.BundleID || page.AttemptID != expected.AttemptID ||
			page.VolumeUUID != expected.VolumeUUID || page.VolumeGeneration != expected.VolumeGeneration {
			return fmt.Errorf("manifest page %d: mismatched bundle, attempt, or volume", number)
		}
		if page.PageNumber != number || uint64(page.FirstMember) != nextMember {
			return fmt.Errorf("manifest page %d: wrong page number or nonconsecutive member ordinals", number)
		}
		if !bytes.Equal(hash.Sum(nil), digest[:]) {
			return fmt.Errorf("manifest page %d: SHA-256 mismatch", number)
		}
		nextMember += uint64(len(page.Members))
		if nextMember > lastMemberExclusive {
			return errors.New("manifest sequence exceeds expected member count")
		}
		if visit != nil {
			if err := visit(page); err != nil {
				return fmt.Errorf("manifest page %d: %w", number, err)
			}
		}
	}
	if nextMember != lastMemberExclusive {
		return errors.New("manifest sequence does not cover expected member count")
	}
	return nil
}

func (expected SequenceExpectation) valid() bool {
	pages := uint64(len(expected.PageSHA256))
	return identifier.MatchString(expected.BundleID) && identifier.MatchString(expected.AttemptID) &&
		identifier.MatchString(expected.VolumeUUID) && expected.VolumeGeneration != 0 && pages != 0 &&
		uint64(expected.FirstPage)+pages <= uint64(math.MaxUint32)+1 &&
		pages <= expected.MemberCount && expected.MemberCount <= pages*maxMembers &&
		expected.MemberCount <= uint64(math.MaxUint32)+1-uint64(expected.FirstMember)
}
