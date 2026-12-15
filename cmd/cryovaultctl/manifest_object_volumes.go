package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"cryovault/format/manifest"
)

func extractManifestObjectVolumes(evidence io.Reader, args []string) ([]byte, error) {
	flags := flag.NewFlagSet("manifest extract-object-volumes", flag.ContinueOnError)
	output := flags.String("output", "", "publish the verified object to a new local file")
	maxBytes := flags.Uint64("max-bytes", 1<<30, "maximum bytes for file output")
	var directories, evidenceFiles []string
	flags.Func("volume-dir", "local spool with pages and segments subdirectories (repeat in evidence order)", func(path string) error {
		directories = append(directories, path)
		return nil
	})
	flags.Func("volume-evidence", "independent page sequence evidence file (repeat for each sequence)", func(path string) error {
		evidenceFiles = append(evidenceFiles, path)
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() != 0 || len(directories) != len(evidenceFiles) || len(directories) < 2 || len(directories) > manifest.MaxObjectSources {
		return nil, fmt.Errorf("object extraction requires 2 to %d paired sequence directories and evidence files", manifest.MaxObjectSources)
	}
	object, chunks, err := readSpanningObjectEvidence(evidence)
	if err != nil {
		return nil, err
	}
	sources := make([]manifest.ObjectSource, 0, len(directories))
	for index, root := range directories {
		if root == "" || evidenceFiles[index] == "" {
			return nil, fmt.Errorf("volume source %d requires a directory and evidence path", index+1)
		}
		evidenceFile, err := openDetachedEvidenceFile(evidenceFiles[index])
		if err != nil {
			return nil, err
		}
		sequence, readErr := readManifestEvidence(evidenceFile)
		if err := errors.Join(readErr, evidenceFile.Close()); err != nil {
			return nil, fmt.Errorf("read volume evidence %q: %w", evidenceFiles[index], err)
		}
		pages, segments, err := openManifestSpool(root)
		if err != nil {
			return nil, err
		}
		defer pages.Close()
		defer segments.Close()
		sources = append(sources, manifest.ObjectSource{
			Sequence: sequence,
			OpenPage: func(number uint32) (io.ReadCloser, error) {
				return openVolumePage(pages, fmt.Sprintf("page-%d.json", number))
			},
			OpenSegment: func(id string) (manifest.Segment, int64, error) {
				return openManifestSegment(segments, id)
			},
		})
	}
	if *output != "" {
		return nil, writeManifestOutput(*output, func(writer io.Writer) error {
			return manifest.WriteSpanningObject(writer, *maxBytes, sources, object, chunks)
		})
	}
	return manifest.ExtractSpanningObject(sources, object, chunks)
}

func readSpanningObjectEvidence(reader io.Reader) (manifest.ObjectExpectation, []manifest.ObjectChunkLocation, error) {
	var entries []json.RawMessage
	object, err := readObjectEvidenceFields(reader, "chunks", &entries)
	if err != nil {
		return object, nil, err
	}
	chunks := make([]manifest.ObjectChunkLocation, len(entries))
	for index, entry := range entries {
		chunk := &chunks[index]
		fields := map[string]any{
			"bundle_id": &chunk.Source.BundleID, "attempt_id": &chunk.Source.AttemptID,
			"volume_uuid": &chunk.Source.VolumeUUID, "volume_generation": &chunk.Source.VolumeGeneration,
			"ordinal": &chunk.Ordinal,
		}
		if err := readDetachedEvidence(bytes.NewReader(entry), "chunk", fields); err != nil {
			return object, nil, fmt.Errorf("object evidence chunk %d: %w", index, err)
		}
	}
	return object, chunks, nil
}
