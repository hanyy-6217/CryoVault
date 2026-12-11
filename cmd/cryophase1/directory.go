package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"strings"

	"cryovault/internal/archive"
	"cryovault/internal/upstream"
)

func runDirectory(ctx context.Context, svc *archive.Service, command string, args []string) error {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	id := flags.String("id", "", "batch UUID")
	principal := flags.String("receipt-principal", "", "trusted upstream principal")
	switch command {
	case "batch-create":
		var snapshot upstream.DXNSnapshot
		flags.StringVar(&snapshot.Instance, "source-instance", "", "verified DXN instance")
		flags.StringVar(&snapshot.Root, "nfs-root", "", "read-only NFS mount root")
		flags.StringVar(&snapshot.Export, "nfs-export", "", "bound NFS export host:/path")
		flags.StringVar(&snapshot.LiveDir, "source-dir", "", "live directory relative to the export")
		flags.StringVar(&snapshot.Name, "snapshot-name", "", "upstream-created DXN snapshot name")
		flags.Uint64Var(&snapshot.Inode, "snapshot-inode", 0, "directory inode reported by DXN")
		flags.Uint64Var(&snapshot.ID, "snapshot-id", 0, "snapshot ID reported by DXN")
		policy := flags.String("policy", archive.DefaultPolicy, "immutable policy version")
		key := flags.String("idempotency-key", "", "optional upstream batch idempotency key")
		bucket := flags.String("archive-bucket", "", "target archive bucket")
		prefix := flags.String("archive-prefix", "", "literal target key prefix, if supplied ends in /")
		overhead := flags.Int64("overhead", 1048576, "per-object overhead bytes per copy")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if *id == "" || *principal == "" || *bucket == "" || (*prefix != "" && !strings.HasSuffix(*prefix, "/")) {
			return errors.New("batch ID, principal and archive bucket are required and an archive prefix must end in /")
		}
		files, err := snapshot.Inventory(ctx)
		if err != nil {
			return err
		}
		manifest := archive.DirectoryManifest{Principal: *principal, IdempotencyKey: *key, SourceInstance: snapshot.Instance,
			Snapshot: snapshot.Version(), Policy: *policy, Overhead: *overhead}
		for _, f := range files {
			manifest.Entries = append(manifest.Entries, archive.DirectoryEntry{SourceKey: f.Source, Bucket: *bucket,
				ArchiveKey: *prefix + f.Relative, SourceRef: f.Ref, Bytes: f.Bytes, SHA256: f.SHA256})
		}
		actual, err := svc.FreezeDirectory(ctx, *id, manifest)
		if err != nil {
			return err
		}
		batch, err := svc.DirectoryStatus(ctx, actual, *principal)
		return printDirectory(batch, err)
	case "batch-resume":
		mount := flags.String("mount", "", "first verified volume mount")
		tape := flags.String("tape", "", "first barcode")
		secondMount := flags.String("second-mount", "", "second verified volume mount")
		secondTape := flags.String("second-tape", "", "second barcode")
		test := flags.Bool("directory-test", false, "explicit opt-in to directory simulation")
		if err := flags.Parse(args); err != nil {
			return err
		}
		first, err := archive.OpenMountedVolume(*mount, *tape, *test)
		if err != nil {
			return err
		}
		defer first.Close()
		pair := [2]archive.Placement{{VolumeID: first.ID(), Barcode: first.Barcode()}}
		if *secondMount != "" || *secondTape != "" {
			second, err := archive.OpenMountedVolume(*secondMount, *secondTape, *test)
			if err != nil {
				return err
			}
			defer second.Close()
			pair[1] = archive.Placement{VolumeID: second.ID(), Barcode: second.Barcode()}
		}
		batch, err := svc.ResumeDirectory(ctx, *id, *principal, pair, openLocalSource)
		return printDirectory(batch, err)
	case "batch-transfer":
		successor := flags.String("new-id", "", "new batch UUID")
		policy := flags.String("policy", "", "new immutable policy version")
		if err := flags.Parse(args); err != nil {
			return err
		}
		batch, err := svc.TransferDirectory(ctx, *id, *successor, *principal, *policy)
		return printDirectory(batch, err)
	case "batch-close", "batch-release":
		if err := flags.Parse(args); err != nil {
			return err
		}
		batch, err := svc.ChangeDirectoryReference(ctx, *id, *principal, command == "batch-release")
		return printDirectory(batch, err)
	default:
		if err := flags.Parse(args); err != nil {
			return err
		}
		batch, err := svc.DirectoryStatus(ctx, *id, *principal)
		return printDirectory(batch, err)
	}
}

func printDirectory(batch archive.DirectoryBatch, err error) error {
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(batch)
}
