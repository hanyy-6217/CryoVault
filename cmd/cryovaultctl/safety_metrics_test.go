package main

import (
	"strings"
	"testing"
	"time"

	"cryovault/internal/safety"
)

func TestSafetyMetricsScopedReceiptsAreExclusive(t *testing.T) {
	report := safety.Inspection{
		State: safety.State{
			Mode:  safety.HaltImmediate,
			Fence: safety.Fence{Incarnation: "private-incarnation", Epoch: 17},
		},
		StopID: "private-stop", SessionsSource: "frozen_stop",
		Sessions: []safety.InspectedSession{
			{Worker: safety.WorkerIdentity{Node: "private-node", Session: "private-session"}},
			{Acknowledgment: &safety.Confirmation{QueueDrained: true}},
			{Acknowledgment: &safety.Confirmation{PhysicallyFenced: true}},
			{Acknowledgment: &safety.Confirmation{QueueDrained: true, PhysicallyFenced: true}},
		},
	}
	output := string(safetyMetrics(report, time.Unix(42, 0)))
	for _, line := range []string{
		"cryovault_safety_observed_timestamp_seconds 42",
		`cryovault_safety_mode{mode="HALT_IMMEDIATE"} 1`,
		`cryovault_safety_mode{mode="HALTED"} 0`,
		`cryovault_safety_session_scope{source="frozen_stop"} 1`,
		`cryovault_safety_sessions 4`,
		`cryovault_safety_stop_sessions{evidence="pending"} 1`,
		`cryovault_safety_stop_sessions{evidence="queue_drained"} 1`,
		`cryovault_safety_stop_sessions{evidence="physically_fenced"} 1`,
		`cryovault_safety_stop_sessions{evidence="drained_and_fenced"} 1`,
	} {
		if !strings.Contains(output, "\n"+line+"\n") {
			t.Errorf("missing %q in:\n%s", line, output)
		}
	}
	if strings.Contains(output, "private-") {
		t.Fatalf("high-cardinality identity leaked into metrics:\n%s", output)
	}
}

func TestSafetyMetricsUnscopedOmitReceiptCounts(t *testing.T) {
	for _, source := range []string{"registry", "uninitialized_registry"} {
		report := safety.Inspection{State: safety.State{Mode: safety.HaltImmediate}, SessionsSource: source}
		output := string(safetyMetrics(report, time.Unix(42, 0)))
		if strings.Contains(output, "cryovault_safety_stop_sessions") ||
			!strings.Contains(output, `cryovault_safety_session_scope{source="`+source+`"} 1`) {
			t.Errorf("scope %s has incorrect evidence:\n%s", source, output)
		}
	}
}
