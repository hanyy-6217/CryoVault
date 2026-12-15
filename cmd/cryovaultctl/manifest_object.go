package main

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"

	"cryovault/format/manifest"
)

func extractManifestObject(evidence io.Reader, args []string) ([]byte, error) {
	flags := flag.NewFlagSet("manifest extract-object", flag.ContinueOnError)
	dir := flags.String("segment-dir", "", "directory with local raw files named by segment ID")
	objectFile := flags.String("object-evidence", "", "independent object version and complete chunk evidence file")
	output := flags.String("output", "", "publish the verified object to a new local file")
	maxBytes := flags.Uint64("max-bytes", 1<<30, "maximum bytes for file output")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if *dir == "" || *objectFile == "" || flags.NArg() == 0 {
		return nil, fmt.Errorf("object extraction requires a segment directory, object evidence file and page paths")
	}
	want, openPage, err := prepareManifestVerification(evidence, flags.Args())
	if err != nil {
		return nil, err
	}
	source, err := openDetachedEvidenceFile(*objectFile)
	if err != nil {
		return nil, err
	}
	object, readErr := readManifestObjectEvidence(source)
	if err := errors.Join(readErr, source.Close()); err != nil {
		return nil, err
	}
	segments, err := openManifestDirectory(*dir)
	if err != nil {
		return nil, err
	}
	defer segments.Close()
	openSegment := func(id string) (manifest.Segment, int64, error) {
		return openManifestSegment(segments, id)
	}
	if *output != "" {
		return nil, writeManifestOutput(*output, func(writer io.Writer) error {
			return manifest.WriteObject(writer, *maxBytes, want, object, openPage, openSegment)
		})
	}
	return manifest.ExtractObject(want, object, openPage, openSegment)
}

func readManifestObjectEvidence(reader io.Reader) (manifest.ObjectExpectation, error) {
	var ordinals []*uint32
	object, err := readObjectEvidenceFields(reader, "chunk_ordinals", &ordinals)
	if err != nil {
		return object, err
	}
	object.ChunkOrdinals = make([]uint32, len(ordinals))
	for index, ordinal := range ordinals {
		if ordinal == nil {
			return object, fmt.Errorf("object evidence chunk ordinal %d must not be null", index)
		}
		object.ChunkOrdinals[index] = *ordinal
	}
	return object, nil
}

func readObjectEvidenceFields(reader io.Reader, chunkField string, chunkValue any) (manifest.ObjectExpectation, error) {
	var object manifest.ObjectExpectation
	var key, digest string
	fields := map[string]any{
		"bucket_id": &object.BucketID, "object_key": &key, "version_id": &object.VersionID, "copy_slot": &object.CopySlot,
		"length": &object.Length, "sha256": &digest, chunkField: chunkValue,
	}
	if err := readDetachedEvidence(reader, "object", fields); err != nil {
		return object, err
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(key)
	if err != nil || base64.StdEncoding.EncodeToString(decoded) != key || len(decoded) == 0 {
		return object, fmt.Errorf("object evidence key must be nonempty canonical Base64")
	}
	object.ObjectKey = decoded
	if len(digest) != sha256.Size*2 {
		return object, fmt.Errorf("object evidence hash must be a lowercase SHA-256")
	}
	if _, err := hex.Decode(object.SHA256[:], []byte(digest)); err != nil || hex.EncodeToString(object.SHA256[:]) != digest {
		return object, fmt.Errorf("object evidence hash must be a lowercase SHA-256")
	}
	return object, nil
}
