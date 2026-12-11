package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"cryovault/internal/archive"
)

type options struct {
	id, source, output, mount, tape, digest string
	copy                                    int
	directoryTest                           bool
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: cryophase1 <init|copy|catalog|protect|status|recall|media|enqueue|enqueue-nfs|job|work|worker|recall-enqueue|recall-job|recall-work|batch-create|batch-status|batch-resume|batch-close|batch-release|batch-transfer|pool-create|pool-show|pool-update|pool-delete|policy-create|policy-show|policy-retire|policy-delete> [flags]")
	}
	command := args[0]
	svc := archive.New(archive.Config{
		PrimaryDSN: os.Getenv("CRYO_PRIMARY_DSN"),
	})
	switch command {
	case "pool-create", "pool-show", "pool-update", "pool-delete", "policy-create", "policy-show", "policy-retire", "policy-delete":
		return runPlacement(ctx, svc, command, args[1:])
	case "batch-create", "batch-status", "batch-resume", "batch-close", "batch-release", "batch-transfer":
		return runDirectory(ctx, svc, command, args[1:])
	case "s3":
		return runGateway(ctx, svc, args[1:])
	case "media", "enqueue", "enqueue-nfs", "job", "work", "worker", "recall-enqueue", "recall-job", "recall-work":
		return runJob(ctx, svc, command, args[1:])
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	var opts options
	flags.StringVar(&opts.id, "id", "", "object UUID")
	flags.StringVar(&opts.source, "source", "", "stable local test source")
	flags.StringVar(&opts.output, "out", "", "new local result file")
	flags.StringVar(&opts.mount, "mount", "", "dedicated LTFS mount")
	flags.StringVar(&opts.tape, "tape", "", "expected tape barcode")
	flags.StringVar(&opts.digest, "sha256", "", "expected source SHA-256")
	flags.IntVar(&opts.copy, "copy", 1, "physical copy number (1 or 2)")
	flags.BoolVar(&opts.directoryTest, "directory-test", false, "explicit opt-in to directory simulation")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	switch command {
	case "init", "copy", "catalog", "protect", "status", "recall":
	default:
		return fmt.Errorf("unknown command %q", command)
	}

	switch command {
	case "init":
		return svc.Init(ctx)
	case "protect":
		return svc.Protect(ctx, opts.id)
	case "status":
		st, err := svc.Status(ctx, opts.id)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(st)
	}
	if opts.mount == "" || opts.tape == "" {
		return errors.New("-mount and -tape are required")
	}
	v, err := archive.OpenMountedVolume(opts.mount, opts.tape, opts.directoryTest)
	if err != nil {
		return err
	}
	defer v.Close()
	replica := archive.Replica{ObjectID: opts.id, Copy: opts.copy}
	switch command {
	case "copy":
		if opts.source == "" {
			return errors.New("-source and expected -sha256 are required")
		}
		source, err := os.Open(opts.source)
		if err != nil {
			return err
		}
		defer source.Close()
		info, err := source.Stat()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("source must be a regular file")
		}
		return svc.ArchiveCopy(ctx, replica, v, source, info.Size(), opts.digest)
	case "catalog":
		return svc.PersistCatalog(ctx, replica, v)
	default:
		return svc.Recall(ctx, replica, v, opts.output)
	}
}
