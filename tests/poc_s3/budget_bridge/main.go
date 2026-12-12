// The AT-054 fixture exposes the local staging ledger to acceptance probes.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"cryovault/internal/staging"
)

type command struct {
	Op       string
	Request  staging.Request
	Payload  []byte
	Expected staging.Blob
}

type result struct {
	Code   string
	Report staging.BudgetObservation `json:",omitzero"`
}

func main() {
	reopen := flag.Bool("reopen", false, "reopen the fixture ledger")
	flag.Parse()
	if flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "expected a dedicated fixture directory")
		os.Exit(2)
	}
	if err := run(flag.Arg(0), *reopen); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(dir string, reopen bool) error {
	open := staging.CreateDurableBudget
	if reopen {
		open = staging.OpenDurableBudget
	}
	budget, err := open(dir, staging.BudgetConfig{
		Capacity: 120, HighWater: 100, LowWater: 60, RecoveryReserve: 20,
		Classes: map[staging.Class]staging.ClassLimit{
			staging.Upload:  {Guaranteed: 30, Hard: 75},
			staging.Recall:  {Guaranteed: 20, Hard: 75},
			staging.Replica: {Guaranteed: 10, Hard: 75},
		},
		DefaultTenant: staging.TenantLimit{Bytes: 100, Concurrent: 8},
	})
	if err != nil {
		return err
	}
	defer budget.Close()
	decoder := json.NewDecoder(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	for {
		var request command
		if err := decoder.Decode(&request); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
		if err := encoder.Encode(handle(dir, budget, request)); err != nil {
			return err
		}
	}
}

func handle(dir string, budget *staging.Budget, request command) result {
	var report staging.BudgetObservation
	var err error
	switch request.Op {
	case "reserve":
		err = budget.Reserve(request.Request)
	case "cancel":
		err = budget.Cancel(request.Request.ID)
	case "stage":
		digest := sha256.Sum256(request.Payload)
		_, err = budget.StageVerified(request.Request.ID, bytes.NewReader(request.Payload), staging.Blob{
			SHA256: hex.EncodeToString(digest[:]), Size: int64(len(request.Payload)),
		})
	case "verify":
		_, err = budget.StageVerified(request.Request.ID, nil, request.Expected)
	case "observe":
		report, err = staging.ObserveBudget(dir)
	default:
		err = errors.New("unsupported fixture command")
	}
	switch {
	case err == nil:
		return result{Code: "ok", Report: report}
	case errors.Is(err, staging.ErrQuota), errors.Is(err, staging.ErrBackpressure):
		return result{Code: "pressure"}
	case errors.Is(err, staging.ErrReservationNotStaged):
		return result{Code: "not_staged"}
	default:
		return result{Code: "ledger_error"}
	}
}
