package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"cryovault/internal/resource"
	"cryovault/internal/workerclient"
)

const usage = "Usage: cryovaultctl drive list | cryovaultctl inventory [--tape-socket PATH --changer-socket PATH] | cryovaultctl topology reconcile < topology.json"

func main() {
	args := os.Args[1:]
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Println(usage)
		return
	}
	var result any
	var err error
	switch {
	case len(args) == 2 && args[0] == "drive" && args[1] == "list":
		result, err = resource.DiscoverTapeDrives("/sys")
	case len(args) == 2 && args[0] == "topology" && args[1] == "reconcile":
		result, err = reconcileTopology(os.Stdin)
	case len(args) >= 1 && args[0] == "inventory":
		result, err = inventory(args[1:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "cryovaultctl: %v\n", err)
		os.Exit(1)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		fmt.Fprintf(os.Stderr, "cryovaultctl: write output: %v\n", err)
		os.Exit(1)
	}
}

func inventory(args []string) (resource.Inventory, error) {
	if len(args) == 0 {
		return resource.DiscoverInventory("/sys")
	}
	flags := flag.NewFlagSet("inventory", flag.ContinueOnError)
	tape := flags.String("tape-socket", "", "local Tape Worker socket")
	changer := flags.String("changer-socket", "", "local Changer Worker socket")
	if err := flags.Parse(args); err != nil {
		return resource.Inventory{}, err
	}
	if flags.NArg() != 0 || *tape == "" || *changer == "" {
		return resource.Inventory{}, fmt.Errorf("worker inventory requires both socket paths")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return workerclient.Discover(ctx, *tape, *changer)
}

func reconcileTopology(reader io.Reader) ([]resource.TopologyChange, error) {
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	var input *resource.TopologyInput
	if err := decoder.Decode(&input); err != nil {
		return nil, fmt.Errorf("read topology: %w", err)
	}
	if input == nil {
		return nil, fmt.Errorf("expected an object containing topology evidence")
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("expected a single topology document")
	}
	return resource.ReconcileTopology(*input)
}
