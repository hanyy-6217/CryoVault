package main

import (
	"bytes"
	"fmt"
	"time"

	"cryovault/internal/safety"
)

func safetyMetrics(report safety.Inspection, observed time.Time) []byte {
	var metrics bytes.Buffer
	fmt.Fprintln(&metrics, "# HELP cryovault_safety_observed_timestamp_seconds Unix time of the successful authority read.")
	fmt.Fprintln(&metrics, "# TYPE cryovault_safety_observed_timestamp_seconds gauge")
	fmt.Fprintf(&metrics, "cryovault_safety_observed_timestamp_seconds %d\n", observed.Unix())
	fmt.Fprintln(&metrics, "# HELP cryovault_safety_mode Current authoritative mode, with one active value.")
	fmt.Fprintln(&metrics, "# TYPE cryovault_safety_mode gauge")
	for _, mode := range []safety.Mode{safety.Running, safety.DrainScheduling, safety.HaltImmediate, safety.Halted, safety.Maintenance, safety.RecoveryReadonly} {
		value := 0
		if mode == report.State.Mode {
			value = 1
		}
		fmt.Fprintf(&metrics, "cryovault_safety_mode{mode=%q} %d\n", mode, value)
	}

	fmt.Fprintln(&metrics, "# HELP cryovault_safety_session_scope Session source of the authority snapshot.")
	fmt.Fprintln(&metrics, "# TYPE cryovault_safety_session_scope gauge")
	fmt.Fprintf(&metrics, "cryovault_safety_session_scope{source=%q} 1\n", report.SessionsSource)
	fmt.Fprintln(&metrics, "# HELP cryovault_safety_sessions Sessions present in the reported source.")
	fmt.Fprintln(&metrics, "# TYPE cryovault_safety_sessions gauge")
	fmt.Fprintf(&metrics, "cryovault_safety_sessions %d\n", len(report.Sessions))

	if report.SessionsSource != "frozen_stop" {
		return metrics.Bytes()
	}
	var pending, drained, fenced, both int
	for _, session := range report.Sessions {
		ack := session.Acknowledgment
		switch {
		case ack == nil:
			pending++
		case ack.QueueDrained && ack.PhysicallyFenced:
			both++
		case ack.QueueDrained:
			drained++
		case ack.PhysicallyFenced:
			fenced++
		}
	}
	fmt.Fprintln(&metrics, "# HELP cryovault_safety_stop_sessions Frozen worker sessions by durable stop evidence.")
	fmt.Fprintln(&metrics, "# TYPE cryovault_safety_stop_sessions gauge")
	fmt.Fprintf(&metrics, "cryovault_safety_stop_sessions{evidence=\"pending\"} %d\n", pending)
	fmt.Fprintf(&metrics, "cryovault_safety_stop_sessions{evidence=\"queue_drained\"} %d\n", drained)
	fmt.Fprintf(&metrics, "cryovault_safety_stop_sessions{evidence=\"physically_fenced\"} %d\n", fenced)
	fmt.Fprintf(&metrics, "cryovault_safety_stop_sessions{evidence=\"drained_and_fenced\"} %d\n", both)
	return metrics.Bytes()
}
