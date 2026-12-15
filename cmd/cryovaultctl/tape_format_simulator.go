package main

import (
	"fmt"
	"math"

	"cryovault/internal/resource"
)

type tapeFormatRequest struct {
	ID         string `json:"id"`
	Actor      string `json:"actor"`
	Barcode    string `json:"barcode"`
	Volume     string `json:"volume_uuid"`
	Generation uint64 `json:"generation"`
}

type tapeFormatEvidence struct {
	Volume            string             `json:"volume_uuid"`
	Generation        uint64             `json:"generation"`
	DedicatedOwner    bool               `json:"dedicated_owner"`
	AdmissionClosed   bool               `json:"admission_closed"`
	WorkerDrained     bool               `json:"worker_drained"`
	LiveReferences    *uint64            `json:"live_references"`
	UnknownOperations *uint64            `json:"unknown_operations"`
	RetentionClear    bool               `json:"retention_clear"`
	RecoveryPathsSafe bool               `json:"recovery_paths_safe"`
	Authorization     *tapeFormatRequest `json:"simulated_authorization,omitempty"`
}

type tapeFormatObservation struct {
	Request             tapeFormatRequest `json:"request"`
	ObservedVolume      string            `json:"observed_volume_uuid"`
	ObservedGeneration  uint64            `json:"observed_generation"`
	ObservedOperation   string            `json:"observed_format_id"`
	RemountVerified     bool              `json:"remount_verified"`
	OriginalIntact      bool              `json:"original_intact"`
	VerifiedNoExecution bool              `json:"verified_no_execution"`
}

type tapeFormatReport struct {
	Simulated bool              `json:"simulated"`
	Request   tapeFormatRequest `json:"request"`
	State     string            `json:"state"`
	Blockers  []string          `json:"blockers,omitempty"`
}

func (store *tapeSimulationStore) formatPreflight(request tapeFormatRequest) tapeFormatReport {
	report := tapeFormatReport{Simulated: true, Request: request, State: "BLOCKED"}
	evidence, found := store.data.Fixture.Format[request.Barcode]
	if !found || request.Volume != evidence.Volume || request.Generation != evidence.Generation ||
		!tapeOperationID.MatchString(request.ID) || !tapeOperationID.MatchString(request.Actor) ||
		!tapeOperationID.MatchString(request.Barcode) || !tapeOperationID.MatchString(request.Volume) ||
		request.Generation == 0 || request.Generation == math.MaxUint64 {
		report.Blockers = append(report.Blockers, "volume identity, generation or request is unverified")
		return report
	}
	topology := store.data.Fixture.Topology
	projection, err := resource.ReconcileTopology(topology)
	knownPosition := false
	for _, row := range projection {
		if row.Barcode == request.Barcode && row.State == "matched" && row.Observed != nil && row.Observed.Kind == resource.StorageElement {
			knownPosition = true
		}
	}
	if err != nil || !knownPosition {
		report.Blockers = append(report.Blockers, "volume is not matched to its registered storage element")
	}
	if store.data.PendingID != "" || !evidence.DedicatedOwner || !evidence.AdmissionClosed || !evidence.WorkerDrained {
		report.Blockers = append(report.Blockers, "exclusive ownership or queue drain is unverified")
	}
	if evidence.LiveReferences == nil || *evidence.LiveReferences != 0 ||
		evidence.UnknownOperations == nil || *evidence.UnknownOperations != 0 {
		report.Blockers = append(report.Blockers, "live references or unresolved operations remain or are unknown")
	}
	if !evidence.RetentionClear || !evidence.RecoveryPathsSafe {
		report.Blockers = append(report.Blockers, "retention or disaster recovery evidence is incomplete")
	}
	if evidence.Authorization == nil || *evidence.Authorization != request {
		report.Blockers = append(report.Blockers, "simulated authorization does not match this exact operation")
	}
	if len(report.Blockers) == 0 {
		report.State = "SIMULATION_PREFLIGHT_PASSED"
	}
	return report
}

func (store *tapeSimulationStore) formatStatus(id string) (tapeFormatReport, error) {
	observation, found := store.data.Fixture.FormatOps[id]
	request := observation.Request
	if !found || request.ID != id || request.Volume == "" || request.Generation == 0 || request.Generation == math.MaxUint64 {
		return tapeFormatReport{}, fmt.Errorf("no consistent simulated format observation for %q", id)
	}
	report := tapeFormatReport{Simulated: true, Request: request, State: "UNKNOWN"}
	if observation.ObservedVolume == request.Volume && observation.RemountVerified {
		switch {
		case observation.ObservedGeneration == request.Generation+1 &&
			observation.ObservedOperation == id && !observation.VerifiedNoExecution && !observation.OriginalIntact:
			report.State = "COMPLETION_CANDIDATE"
		case observation.ObservedGeneration == request.Generation &&
			observation.VerifiedNoExecution && observation.OriginalIntact && observation.ObservedOperation != id:
			report.State = "VERIFIED_NO_EFFECT"
		}
	}
	if report.State == "UNKNOWN" {
		report.Blockers = []string{"format outcome requires matching independent evidence"}
	}
	return report, nil
}
