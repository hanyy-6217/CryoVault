package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"cryovault/internal/archive"
	"cryovault/internal/upstream"
)

func runJob(ctx context.Context, svc *archive.Service, command string, args []string) error {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	var id, src, digest, mount, barcode, nextMount, nextBarcode, object, output string
	var capacity, maintenance, budget int64
	var copy int
	var test bool
	var binding archive.ReceiptBinding
	var nfs upstream.NFSVersion
	fs.StringVar(&nfs.Root, "nfs-root", "", "absolute read-only NFS mountpoint")
	fs.StringVar(&nfs.Export, "nfs-export", "", "exact NFS mount source host:/export")
	fs.StringVar(&nfs.VersionPath, "nfs-version-path", "", "relative path to the upstream's immutable version")

	fs.StringVar(&binding.Principal, "receipt-principal", "", "authenticated principal allowed to query the receipt")
	fs.StringVar(&binding.SourceInstance, "source-instance", "", "stable identity of the upstream instance")
	fs.StringVar(&binding.SourceKey, "source-key", "", "upstream object key")
	fs.StringVar(&binding.SourceVersion, "source-version", "", "immutable upstream version or stable identifier")
	fs.StringVar(&binding.Bucket, "archive-bucket", "", "destination archive bucket")
	fs.StringVar(&binding.ObjectKey, "archive-key", "", "destination archive object key")

	pool := fs.String("pool", archive.DefaultPool, "media storage pool")
	mediaType := fs.String("media-type", "ltfs", "operator-verified media type")
	policy := fs.String("policy", archive.DefaultPolicy, "immutable policy version")
	fs.StringVar(&id, "id", "", "job UUID")
	fs.StringVar(&object, "object", "", "object UUID bound to the recall")
	fs.StringVar(&output, "out", "", "new local output path")
	fs.StringVar(&src, "source", "", "source file")
	fs.StringVar(&digest, "sha256", "", "expected SHA-256")
	fs.StringVar(&mount, "mount", "", "verified volume mount")
	fs.StringVar(&barcode, "tape", "", "volume barcode")
	fs.StringVar(&nextMount, "second-mount", "", "second verified volume mount")
	fs.StringVar(&nextBarcode, "second-tape", "", "second volume barcode")
	fs.Int64Var(&capacity, "capacity", 0, "initial allocatable bytes")
	fs.Int64Var(&maintenance, "maintenance", 0, "maintenance bytes held back")
	fs.Int64Var(&budget, "budget", 0, "per-copy conservative byte budget")
	fs.IntVar(&copy, "copy", 1, "copy number")
	fs.BoolVar(&test, "directory-test", false, "explicit opt-in to directory simulation")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if command == "recall-enqueue" {
		if output == "" {
			return errors.New("-out is required")
		}
		path, err := filepath.Abs(output)
		if err != nil {
			return err
		}
		return svc.RequestRecall(ctx, id, object, path)
	}
	if command == "recall-job" {
		job, err := svc.RecallJob(ctx, id)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(job)
	}
	if command == "job" {
		job, err := svc.Job(ctx, id)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(job)
	}
	if mount == "" || barcode == "" {
		return errors.New("-mount and -tape are required")
	}
	v, err := archive.OpenMountedVolume(mount, barcode, test)
	if err != nil {
		return err
	}
	defer v.Close()
	if command == "media" {
		return svc.RegisterMedia(ctx, v, capacity, maintenance, *pool, *mediaType)
	}
	if command == "work" {
		return svc.WorkCopy(ctx, archive.Replica{ObjectID: id, Copy: copy}, v, openLocalSource)
	}
	if command == "recall-work" {
		_, err := svc.WorkRecallNext(ctx, []archive.Volume{v})
		return err
	}
	volumes := []archive.Volume{v}
	pair := [2]archive.Placement{{VolumeID: v.ID(), Barcode: v.Barcode(), BudgetBytes: budget}}
	if nextMount != "" || nextBarcode != "" {
		second, err := archive.OpenMountedVolume(nextMount, nextBarcode, test)
		if err != nil {
			return err
		}
		defer second.Close()
		volumes = append(volumes, second)
		pair[1] = archive.Placement{VolumeID: second.ID(), Barcode: second.Barcode(), BudgetBytes: budget}
	}
	if command == "worker" {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			worked, err := svc.WorkRecallNext(ctx, volumes)
			if !worked && (err == nil || errors.Is(err, archive.ErrBusy)) {
				worked, err = svc.WorkNext(ctx, volumes, openLocalSource)
			}
			if err != nil && ctx.Err() == nil {
				fmt.Fprintln(os.Stderr, err)
			}
			if worked && err == nil {
				continue
			}
			select {
			case <-ctx.Done():
				return nil
			case <-tick.C:
			}
		}
	}
	var ref string
	var file *os.File
	if command == "enqueue-nfs" {
		if src != "" {
			return errors.New("use -nfs-version-path for NFS admission")
		}
		nfs.Instance, nfs.SourceKey, nfs.Version = binding.SourceInstance, binding.SourceKey, binding.SourceVersion
		ref, err = nfs.Reference()
		if err != nil {
			return err
		}
		file, err = nfs.Open(ctx)
	} else {
		ref, err = filepath.Abs(src)
		if err != nil {
			return err
		}
		file, err = os.Open(ref)
	}
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("source must be a regular file")
	}
	return svc.Admit(ctx, archive.JobRequest{
		ID: id, Policy: *policy, SourceRef: ref, Bytes: info.Size(), SHA256: digest, Receipt: binding, Copies: pair,
	})
}

func openLocalSource(ctx context.Context, ref string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.HasPrefix(ref, upstream.DXNSnapshotPrefix) {
		return upstream.OpenDXNSnapshotReference(ctx, ref)
	}
	if strings.HasPrefix(ref, upstream.NFSPrefix) {
		return upstream.OpenNFSReference(ctx, ref)
	}
	if path, ok := strings.CutPrefix(ref, archive.MultipartSourcePrefix); ok {
		return archive.OpenMultipartSource(path)
	}
	f, err := os.Open(ref)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, errors.New("source must be a regular file")
	}
	return f, nil
}
