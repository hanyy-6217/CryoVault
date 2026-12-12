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
	if err := validateObject(object, len(object.ChunkOrdinals)); err != nil {
		return nil, err
	}
	routes := make([]chunkRoute, len(object.ChunkOrdinals))
	for index, ordinal := range object.ChunkOrdinals {
		routes[index] = chunkRoute{ordinal: ordinal}
	}
	return extractObject([]ObjectSource{{Sequence: sequence, OpenPage: openPage, OpenSegment: openSegment}}, object, routes)
}

// MaxObjectSources bounds the number of detached sequence and spool pairs.
const MaxObjectSources = 16

// ObjectSource supplies one independently verified Manifest sequence and its
// local segments. Segment IDs have meaning only within the supplied source.
type ObjectSource struct {
	Sequence    SequenceExpectation
	OpenPage    func(uint32) (io.ReadCloser, error)
	OpenSegment func(string) (Segment, int64, error)
}

// ObjectSourceID distinguishes a specific Bundle and Attempt on one volume generation.
type ObjectSourceID struct {
	BundleID         string
	AttemptID        string
	VolumeUUID       string
	VolumeGeneration uint32
}

// ObjectChunkLocation is an independently supplied member position. Locations
// are supplied in logical ChunkIndex order and can repeat ordinals across volumes.
type ObjectChunkLocation struct {
	Source  ObjectSourceID
	Ordinal uint32
}

type chunkRoute struct {
	source  int
	ordinal uint32
}

// ExtractSpanningObject verifies every supplied Manifest sequence and reassembles
// a candidate object from exactly the listed locations. The caller supplies
// independent page and object evidence. This does not establish that a physical
// drive holds the claimed medium and conveys no publication authority. Sources
// may share a volume generation when their Bundle or Attempt differs.
func ExtractSpanningObject(sources []ObjectSource, object ObjectExpectation, locations []ObjectChunkLocation) ([]byte, error) {
	if len(object.ChunkOrdinals) != 0 || len(sources) < 2 || len(sources) > MaxObjectSources {
		return nil, errors.New("invalid cross-volume object sources or chunk evidence")
	}
	if err := validateObject(object, len(locations)); err != nil {
		return nil, err
	}
	bySource := make(map[ObjectSourceID]int, len(sources))
	generationByVolume := make(map[string]uint32, len(sources))
	for index, source := range sources {
		sequence := source.Sequence
		if generation, found := generationByVolume[sequence.VolumeUUID]; found && generation != sequence.VolumeGeneration {
			return nil, fmt.Errorf("conflicting generations for source volume %q", sequence.VolumeUUID)
		}
		generationByVolume[sequence.VolumeUUID] = sequence.VolumeGeneration
		id := ObjectSourceID{BundleID: sequence.BundleID, AttemptID: sequence.AttemptID,
			VolumeUUID: sequence.VolumeUUID, VolumeGeneration: sequence.VolumeGeneration}
		if _, found := bySource[id]; found {
			return nil, fmt.Errorf("duplicate source sequence for Bundle %q, Attempt %q, volume %q", id.BundleID, id.AttemptID, id.VolumeUUID)
		}
		bySource[id] = index
	}
	routes := make([]chunkRoute, len(locations))
	used := make(map[int]bool, len(sources))
	for index, location := range locations {
		source, found := bySource[location.Source]
		if !found {
			return nil, fmt.Errorf("chunk %d: no matching Bundle, Attempt and volume generation evidence", index)
		}
		routes[index] = chunkRoute{source: source, ordinal: location.Ordinal}
		used[source] = true
	}
	if len(used) != len(sources) {
		return nil, errors.New("unused source in cross-volume object evidence")
	}
	return extractObject(sources, object, routes)
}

func validateObject(object ObjectExpectation, chunkCount int) error {
	if !identifier.MatchString(object.BucketID) || !identifier.MatchString(object.VersionID) ||
		len(object.ObjectKey) == 0 || len(object.ObjectKey) > maxObjectKey || chunkCount == 0 ||
		chunkCount > maxObjectChunks || object.SHA256 == ([sha256.Size]byte{}) {
		return errors.New("invalid object extraction expectation")
	}
	if object.Length > maxExtractedObjectBytes {
		return fmt.Errorf("object exceeds extraction limit %d bytes", maxExtractedObjectBytes)
	}
	return nil
}

func extractObject(sources []ObjectSource, object ObjectExpectation, routes []chunkRoute) ([]byte, error) {
	for _, source := range sources {
		if source.OpenSegment == nil {
			return nil, errors.New("object extraction requires a segment opener for each source")
		}
	}
	chunks := make([]Member, len(routes))
	byRoute := make(map[chunkRoute]int, len(chunks))
	for index, route := range routes {
		if _, duplicate := byRoute[route]; duplicate {
			return nil, fmt.Errorf("duplicate object member ordinal %d on volume %q", route.ordinal,
				sources[route.source].Sequence.VolumeUUID)
		}
		byRoute[route] = index
	}
	var matched int
	var length uint64
	for sourceIndex, source := range sources {
		err := verifySequence(source.Sequence, source.OpenPage, func(page Page) error {
			for _, member := range page.Members {
				index, listed := byRoute[chunkRoute{source: sourceIndex, ordinal: member.Ordinal}]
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
			return nil, fmt.Errorf("volume %q: %w", source.Sequence.VolumeUUID, err)
		}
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
	for index, member := range chunks {
		source := sources[routes[index].source]
		if err := verifyExtent(member, source.OpenSegment, buffer, destination); err != nil {
			return nil, fmt.Errorf("volume %q, member %d, segment %q: %w", source.Sequence.VolumeUUID, member.Ordinal, member.SegmentID, err)
		}
	}
	if !bytes.Equal(wholeDigest.Sum(nil), object.SHA256[:]) {
		return nil, errors.New("whole object SHA-256 mismatch")
	}
	return payload.Bytes(), nil
}
