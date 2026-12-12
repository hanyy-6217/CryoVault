package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"time"

	"cryovault/internal/safety"
)

func safetyStatus(args []string) (safety.Inspection, error) {
	flags := flag.NewFlagSet("safety status", flag.ContinueOnError)
	endpoint := flags.String("endpoint", "", "etcd endpoint (HTTPS or local loopback)")
	cluster := flags.String("cluster", "", "CryoVault cluster ID")
	stopID := flags.String("stop-id", "", "active scoped stop ID for per-session acknowledgments")
	if err := flags.Parse(args); err != nil {
		return safety.Inspection{}, err
	}
	if flags.NArg() != 0 || *endpoint == "" || *cluster == "" {
		return safety.Inspection{}, fmt.Errorf("safety status requires --endpoint and --cluster")
	}
	authority, err := safety.NewEtcdStops(*endpoint, *cluster, &http.Client{Timeout: 2 * time.Second})
	if err != nil {
		return safety.Inspection{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return authority.Inspect(ctx, *stopID)
}
