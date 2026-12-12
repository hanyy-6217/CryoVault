package staging_test

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"cryovault/internal/staging"
)

func TestDurableBudgetHoldsUnwoundInputWithoutBlockingOwner(t *testing.T) {
	aborted := errors.New("source panicked")
	for _, fault := range []struct {
		name string
		stop func()
		want error
	}{
		{"recovered panic", func() { panic(aborted) }, aborted},
		{"goroutine exit", runtime.Goexit, nil},
	} {
		t.Run(fault.name, func(t *testing.T) {
			dir, cfg := t.TempDir(), durableConfig()
			b, err := staging.CreateDurableBudget(dir, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			reserve(t, b, "aborted", "pending", staging.Recall, 30, nil)
			expected := receiptFor("partial rest")
			var copiedPrefix bool
			source := io.MultiReader(strings.NewReader("partial"), &onRead{beforeRead: func() {
				candidates, err := filepath.Glob(filepath.Join(dir, ".incoming-*"))
				if err == nil && len(candidates) == 1 {
					data, err := os.ReadFile(candidates[0])
					copiedPrefix = err == nil && string(data) == "partial"
				}
				fault.stop()
			}})

			type exit struct {
				returned bool
				panic    any
			}
			done := make(chan exit, 1)
			go func() {
				returned := false
				defer func() { done <- exit{returned: returned, panic: recover()} }()
				_, _ = b.StageVerified("aborted", source, expected)
				returned = true
			}()
			if actual := <-done; actual.returned || actual.panic != fault.want || !copiedPrefix {
				t.Fatalf("source exit was changed or did not occur after partial input: %+v, copied=%t", actual, copiedPrefix)
			}

			checkUnwoundReservation(t, b, expected)
			// Unrelated admitted requests can still publish while the failed
			// request holds its original bytes and concurrent slot.
			reserve(t, b, "independent", "other", staging.Recall, 3, nil)
			if got, err := b.StageVerified("independent", strings.NewReader("abc"), receiptFor("abc")); got != receiptFor("abc") || err != nil {
				t.Fatalf("aborted input affected unrelated publication: %+v, %v", got, err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("aborted input kept the owner locked: %v", err)
			}

			reopened, err := staging.OpenDurableBudget(dir, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			checkUnwoundReservation(t, reopened, expected)
			if got := reopened.Usage().OrdinaryBytes; got != 33 {
				t.Fatalf("restart lost the abandoned charge or completed write: %d", got)
			}
		})
	}
}

func checkUnwoundReservation(t *testing.T, b *staging.Budget, expected staging.Blob) {
	t.Helper()
	if got, err := b.StageVerified("aborted", nil, expected); got != (staging.Blob{}) ||
		!errors.Is(err, staging.ErrReservationUncertain) {
		t.Fatalf("abandoned write did not retain its uncertain state: %+v, %v", got, err)
	}
	if err := b.Cancel("aborted"); !errors.Is(err, staging.ErrReleaseEvidence) {
		t.Fatalf("abandoned writer allowed cancellation without evidence: %v", err)
	}
	reserve(t, b, "same-tenant", "pending", staging.Recall, 0, staging.ErrQuota)
	report, err := b.InspectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Reservations) == 0 {
		t.Fatal("abandoned reservation disappeared from inspection")
	}
	first := report.Reservations[0]
	if first.Request.ID != "aborted" || first.Status != staging.ReservationUncertain ||
		first.ChargedBytes != 30 || first.Receipt != expected || first.Published != staging.PublishedMissing {
		t.Fatalf("unexpected abandoned write state: %+v", first)
	}
	for _, file := range report.Files {
		if file.Status == staging.FilePayloadCandidate || file.Name == expected.SHA256 {
			t.Fatalf("abandoned input leaked a candidate or published blob: %+v", file)
		}
	}
}
