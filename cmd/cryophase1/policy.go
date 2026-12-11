package main

import (
	"context"
	"encoding/json"
	"flag"
	"os"

	"cryovault/internal/archive"
)

func runPlacement(ctx context.Context, svc *archive.Service, command string, args []string) error {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	id := flags.String("id", "", "storage pool or policy version ID")
	switch command {
	case "pool-create":
		media := flags.String("media-type", "", "verified media type")
		limit := flags.Int64("max-copy-bytes", 0, "maximum per-volume budget including overhead")
		reserve := flags.Int64("maintenance", 0, "minimum maintenance reserve per tape")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return svc.CreatePool(ctx, archive.StoragePool{ID: *id, MediaType: *media, MaxCopyBytes: *limit, MaintenanceBytes: *reserve})
	case "pool-update":
		reserve := flags.Int64("maintenance", 0, "minimum maintenance reserve per tape")
		accepts := flags.Bool("accept-new-policies", true, "can new policies target this pool")
		if err := flags.Parse(args); err != nil {
			return err
		}
		var maintenance *int64
		var acceptsNew *bool
		flags.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "maintenance":
				maintenance = reserve
			case "accept-new-policies":
				acceptsNew = accepts
			}
		})
		return svc.UpdatePool(ctx, *id, maintenance, acceptsNew)
	case "policy-create":
		first := flags.String("first-pool", "", "pool for copy one")
		second := flags.String("second-pool", "", "pool for copy two, omitted for a single copy")
		mode := flags.String("mode", "ASYNC", "copy mode")
		if err := flags.Parse(args); err != nil {
			return err
		}
		return svc.CreatePolicy(ctx, archive.PolicyVersion{ID: *id, FirstPool: *first, SecondPool: *second}, *mode)
	default:
		if err := flags.Parse(args); err != nil {
			return err
		}
		switch command {
		case "pool-delete":
			return svc.DeletePool(ctx, *id)
		case "policy-retire":
			return svc.RetirePolicy(ctx, *id)
		case "policy-delete":
			return svc.DeletePolicy(ctx, *id)
		case "pool-show":
			pool, err := svc.Pool(ctx, *id)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(pool)
		default:
			policy, err := svc.Policy(ctx, *id)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(policy)
		}
	}
}
