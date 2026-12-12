package faulttest_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"cryovault/internal/faulttest"
	"cryovault/internal/staging"
)

func arm(t *testing.T, h *faulttest.Harness, point faulttest.Point) *faulttest.Gate {
	t.Helper()
	gate, err := h.Arm(point)
	if err != nil {
		t.Fatal(err)
	}
	return gate
}

func await(t *testing.T, ctx context.Context, gate *faulttest.Gate) {
	t.Helper()
	if err := gate.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func receive(t *testing.T, ctx context.Context, worker <-chan error) error {
	t.Helper()
	select {
	case result := <-worker:
		return result
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return nil
	}
}

func TestGateRejectsMisorderedActions(t *testing.T) {
	var harness faulttest.Harness
	point := faulttest.Point{Operation: "archive", Attempt: 1, Step: "precommit"}
	if _, err := harness.Arm(faulttest.Point{}); !errors.Is(err, faulttest.ErrInvalidPoint) {
		t.Fatalf("arm invalid point: %v", err)
	}
	gate := arm(t, &harness, point)
	if _, err := harness.Arm(point); !errors.Is(err, faulttest.ErrAlreadyArmed) {
		t.Fatalf("arm same point twice: %v", err)
	}
	if err := gate.Release(nil); !errors.Is(err, faulttest.ErrNotReached) {
		t.Fatalf("release before arrival: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	worker := make(chan error, 1)
	go func() { worker <- harness.Reach(ctx, point) }()
	await(t, ctx, gate)
	if err := harness.Reach(ctx, point); !errors.Is(err, faulttest.ErrAlreadyReached) {
		t.Fatalf("reach armed point twice: %v", err)
	}
	if err := gate.Release(nil); err != nil {
		t.Fatal(err)
	}
	if err := gate.Release(nil); !errors.Is(err, faulttest.ErrAlreadyReleased) {
		t.Fatalf("release same gate twice: %v", err)
	}
	if err := receive(t, ctx, worker); err != nil {
		t.Fatal(err)
	}
	if got := harness.Trace(); !slices.Equal(got, []faulttest.Point{point}) {
		t.Fatalf("trace = %v", got)
	}
}

func TestContextBoundsUnreleasedGate(t *testing.T) {
	var harness faulttest.Harness
	point := faulttest.Point{Operation: "archive", Attempt: 1, Step: "postcommit"}
	gate := arm(t, &harness, point)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	check, abandon := context.WithCancel(context.Background())
	abandon()
	if err := gate.Wait(check); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait with expired context: %v", err)
	}

	worker := make(chan error, 1)
	operation, stop := context.WithCancel(ctx)
	defer stop()
	go func() { worker <- harness.Reach(operation, point) }()
	await(t, ctx, gate)
	stop()
	if err := receive(t, ctx, worker); !errors.Is(err, context.Canceled) {
		t.Fatalf("reach stopped worker: %v", err)
	}
}

func TestStagingRetryAtDurabilityBoundaries(t *testing.T) {
	const content = "the same immutable upload"
	before := faulttest.Point{Operation: "put-1", Attempt: 1, Step: "before-store"}
	after := faulttest.Point{Operation: "put-1", Attempt: 1, Step: "after-store"}
	retry := faulttest.Point{Operation: "put-1", Attempt: 2, Step: "before-store"}

	for _, point := range []faulttest.Point{before, after} {
		t.Run(point.Step, func(t *testing.T) {
			var harness faulttest.Harness
			gate := arm(t, &harness, point)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			dir := t.TempDir()
			worker := make(chan error, 1)
			go func() {
				if err := harness.Reach(ctx, before); err != nil {
					worker <- err
					return
				}
				if _, err := staging.Store(dir, strings.NewReader(content)); err != nil {
					worker <- err
					return
				}
				worker <- harness.Reach(ctx, after)
			}()

			await(t, ctx, gate)
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			if point == after {
				want = 1
			}
			if len(entries) != want {
				t.Fatalf("at %s got %d staging entries; want %d", point, len(entries), want)
			}

			// The test controls when the retry may occur while the first caller
			// is still waiting for its result. Only completed bytes are shared.
			if err := harness.Reach(ctx, retry); err != nil {
				t.Fatal(err)
			}
			receipt, err := staging.Store(dir, strings.NewReader(content))
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("lost upload response")
			if err := gate.Release(injected); err != nil {
				t.Fatal(err)
			}
			if err := receive(t, ctx, worker); !errors.Is(err, injected) {
				t.Fatalf("original caller: %v", err)
			}
			payload, err := os.ReadFile(filepath.Join(dir, receipt.SHA256))
			if err != nil {
				t.Fatal(err)
			}
			if receipt.Size != int64(len(content)) || string(payload) != content {
				t.Fatalf("invalid staged content: receipt=%+v payload=%q", receipt, payload)
			}
			entries, err = os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != receipt.SHA256 {
				t.Fatalf("unexpected staging entries: %v", entries)
			}
			wantTrace := []faulttest.Point{before, retry}
			if point == after {
				wantTrace = []faulttest.Point{before, after, retry}
			}
			if got := harness.Trace(); !slices.Equal(got, wantTrace) {
				t.Fatalf("trace = %v, want %v", got, wantTrace)
			}
		})
	}
}
