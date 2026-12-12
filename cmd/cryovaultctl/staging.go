package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"time"

	"cryovault/internal/staging"
)

func stagingStatus(args []string) (any, error) {
	flags := flag.NewFlagSet("staging status", flag.ContinueOnError)
	directory := flags.String("directory", "", "directory of a local staging budget ledger")
	format := flags.String("format", "json", "output format (json or prometheus)")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if *directory == "" || flags.NArg() != 0 || (*format != "json" && *format != "prometheus") {
		return nil, errors.New("expected --directory DIR and optional --format json|prometheus")
	}
	report, err := staging.ObserveBudget(*directory)
	if err != nil {
		return nil, err
	}
	if *format == "prometheus" {
		return stagingMetrics(report, time.Now()), nil
	}
	return report, nil
}

func stagingMetrics(report staging.BudgetObservation, observed time.Time) []byte {
	var metrics bytes.Buffer
	for _, gauge := range []struct {
		name, help string
		value      int64
	}{
		{"observed_timestamp_seconds", "Unix time of the successful local ledger read.", observed.Unix()},
		{"capacity_bytes", "Configured local capacity budget in bytes.", report.CapacityBytes},
		{"low_water_bytes", "Ordinary charged bytes at or below which throttling clears.", report.LowWaterBytes},
		{"high_water_bytes", "Ordinary charge limit in bytes.", report.HighWaterBytes},
		{"ordinary_charged_bytes", "Total charged bytes across ordinary staging classes.", report.OrdinaryBytes},
	} {
		name := "cryovault_staging_" + gauge.name
		fmt.Fprintf(&metrics, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, gauge.help, name, name, gauge.value)
	}
	fmt.Fprintln(&metrics, "# HELP cryovault_staging_throttled Whether ordinary admission is throttled by the ledger watermark.")
	fmt.Fprintln(&metrics, "# TYPE cryovault_staging_throttled gauge")
	throttled := 0
	if report.Throttled {
		throttled = 1
	}
	fmt.Fprintf(&metrics, "cryovault_staging_throttled %d\n", throttled)
	for _, gauge := range []struct {
		name, help string
		value      func(staging.ClassObservation) int64
	}{
		{"charged_bytes", "Held reservation and staged charges in bytes, by staging class.", func(c staging.ClassObservation) int64 { return c.ChargedBytes }},
		{"guaranteed_bytes", "Protected allotment in bytes, by staging class.", func(c staging.ClassObservation) int64 { return c.GuaranteedBytes }},
		{"hard_limit_bytes", "Configured ceiling in bytes, by staging class.", func(c staging.ClassObservation) int64 { return c.HardLimitBytes }},
		{"borrowed_bytes", "Charged bytes above the class guarantee.", func(c staging.ClassObservation) int64 { return c.BorrowedBytes }},
	} {
		name := "cryovault_staging_" + gauge.name
		fmt.Fprintf(&metrics, "# HELP %s %s\n# TYPE %s gauge\n", name, gauge.help, name)
		for _, class := range report.Classes {
			fmt.Fprintf(&metrics, "%s{class=%q} %d\n", name, class.Class, gauge.value(class))
		}
	}
	return metrics.Bytes()
}
