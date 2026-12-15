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

const usage = `Usage:
  cryovaultctl drive list
  cryovaultctl inventory [--tape-socket PATH --changer-socket PATH]
  cryovaultctl device compare < binding.json
  cryovaultctl topology reconcile < topology.json
  cryovaultctl tape simulate-init --simulator NEW_DIR < fixture.json
  cryovaultctl tape import|export --simulator DIR [--check | --simulate-interruption before-move|after-move] < request.json
  cryovaultctl tape status|reconcile --simulator DIR --id ID
  cryovaultctl tape format-preflight --simulator DIR < format.json
  cryovaultctl tape format-status --simulator DIR --id ID
  cryovaultctl staging status --directory DIR [--format json|prometheus]
  cryovaultctl manifest verify PAGE... < evidence.json
  cryovaultctl manifest verify-extents --segment-dir DIR [--max-bytes N] PAGE... < evidence.json
  cryovaultctl manifest extract-extent --segment-dir DIR --ordinal N PAGE... < evidence.json
  cryovaultctl manifest extract-object [--output FILE --max-bytes BYTES] --segment-dir DIR --object-evidence FILE PAGE... < evidence.json
  cryovaultctl manifest extract-object-volumes [--output FILE --max-bytes BYTES] --volume-evidence FILE --volume-dir DIR ... < object.json
  cryovaultctl safety status --endpoint URL --cluster ID [--stop-id ID | --recovery-id ID] [--format json|prometheus] [TLS options]
  cryovaultctl safety drain --endpoint URL --cluster ID --id ID --actor NAME --reason TEXT --incarnation ID --epoch N [TLS options]
  cryovaultctl safety halt --endpoint URL --cluster ID --id ID --actor NAME --reason TEXT --incarnation ID --epoch N [TLS options]
  cryovaultctl safety recovery-vote-payload --principal NAME < request.json
  cryovaultctl safety fdb-client-version
  cryovaultctl safety authorize-recovery --endpoint URL --cluster ID --fdb-cluster-file PATH [TLS options] < signed.json
  cryovaultctl safety apply-recovery --endpoint URL --cluster ID --fdb-cluster-file PATH [TLS options] < signed.json
  cryovaultctl safety reconcile-recovery --endpoint URL --cluster ID --fdb-cluster-file PATH --recovery-id ID [TLS options]
  TLS options: --token-file PATH --ca PATH --cert PATH --key PATH`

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
	case len(args) >= 2 && args[0] == "tape":
		result, err = tapeSimulationCommand(args[1], args[2:], os.Stdin)
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) == 2 && args[0] == "device" && args[1] == "compare":
		result, err = compareDevice(os.Stdin, resource.DiscoverInventory)
	case len(args) >= 2 && args[0] == "staging" && args[1] == "status":
		result, err = stagingStatus(args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 3 && args[0] == "manifest" && args[1] == "verify":
		result, err = verifyManifest(os.Stdin, args[2:])
	case len(args) >= 2 && args[0] == "manifest" && args[1] == "verify-extents":
		result, err = verifyManifestExtents(os.Stdin, args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 2 && args[0] == "safety" && args[1] == "status":
		result, err = safetyStatus(args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 2 && args[0] == "safety" && args[1] == "drain":
		result, err = safetyDrain(args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 2 && args[0] == "safety" && args[1] == "halt":
		result, err = safetyHalt(args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 2 && args[0] == "safety" && args[1] == "recovery-vote-payload":
		result, err = safetyRecoveryVotePayload(args[2:], os.Stdin)
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) == 2 && args[0] == "safety" && args[1] == "fdb-client-version":
		result, err = safetyFDBClientVersion()
	case len(args) >= 2 && args[0] == "safety" &&
		(args[1] == "authorize-recovery" || args[1] == "apply-recovery" || args[1] == "reconcile-recovery"):
		result, err = safetyRecovery(args[2:], args[1], os.Stdin)
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 2 && args[0] == "manifest" && args[1] == "extract-extent":
		result, err = extractManifestExtent(os.Stdin, args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 2 && args[0] == "manifest" && args[1] == "extract-object":
		result, err = extractManifestObject(os.Stdin, args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
	case len(args) >= 2 && args[0] == "manifest" && args[1] == "extract-object-volumes":
		result, err = extractManifestObjectVolumes(os.Stdin, args[2:])
		if errors.Is(err, flag.ErrHelp) {
			return
		}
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
	if payload, ok := result.([]byte); ok {
		if _, err := os.Stdout.Write(payload); err != nil {
			fmt.Fprintf(os.Stderr, "cryovaultctl: write output: %v\n", err)
			os.Exit(1)
		}
		return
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
	input, err := readEvidence[resource.TopologyInput](reader, "topology")
	if err != nil {
		return nil, err
	}
	return resource.ReconcileTopology(input)
}

func compareDevice(reader io.Reader, discover func(string) (resource.Inventory, error)) (resource.BindingReport, error) {
	binding, err := readEvidence[resource.DeviceBinding](reader, "binding")
	if err != nil {
		return resource.BindingReport{}, err
	}
	observed, err := discover("/sys")
	if err != nil {
		return resource.BindingReport{}, err
	}
	return resource.CompareDeviceBinding(binding, observed)
}

func readEvidence[T any](reader io.Reader, kind string) (T, error) {
	var empty T
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	var input *T
	if err := decoder.Decode(&input); err != nil {
		return empty, fmt.Errorf("read %s: %w", kind, err)
	}
	if input == nil {
		return empty, fmt.Errorf("expected an object containing %s evidence", kind)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return empty, fmt.Errorf("expected a single %s document", kind)
	}
	return *input, nil
}
