// Package scheduler selects and reserves eligible work for one local scheduler.
// Device ownership, durable queue claims and deployment fencing remain with
// the authoritative control plane and HAL.
package scheduler

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

type Priority uint8

const (
	Emergency Priority = iota
	Recall
	Protection
	Archive
	Reclaim
	Maintenance
)

type Kind uint8

const (
	Drive Kind = iota
	Changer
	Volume
	Buffer
	Bandwidth
)

type Resource struct {
	Kind Kind
	ID   string
}

type ResourceState struct {
	// An available drive has an independently observed ResidentVolume.
	// An empty string on an available drive means it was observed empty.
	Available      bool
	ResidentVolume string
	ResidentSince  time.Time
	TapeHealth     TapeHealth

	// The inventory source must independently verify type and remaining uses.
	// Zero uses includes exhausted, unknown, and quarantined cartridges.
	CleaningCartridge     bool
	CleaningUsesRemaining uint32
}

type Policy struct {
	AgingInterval time.Duration
	MaxWait       time.Duration
	MaxResidence  time.Duration
}

// Plan is an alternative complete claim. Authorized is set after the caller
// checks the fault domain, compatibility, quota and operation-level guards
// against InventoryRevision. The caller authorizes OutgoingVolume explicitly
// for a switch from an occupied drive and leaves it empty otherwise.
// A nonresident volume needs an available changer. Buffer IDs refer to
// reservations already available to this allocator.
type Plan struct {
	ID                string
	Drive             string
	Changer           string
	Volume            string
	OutgoingVolume    string
	Buffers           []string
	InventoryRevision uint64
	// CatalogRevision is required for allocators backed by an authoritative catalog.
	CatalogRevision uint64
	Authorized      bool
	// CopySource adds a resident source and a bandwidth reservation to a
	// resident target plan. Authorization must cover the source read pin,
	// target write permit, and data path at the same inventory revision.
	CopySource *CopySource
	// Cleaning reserves an empty drive, a verified cleaner, and its changer.
	Cleaning bool
}

// CopySource describes the source side of a two-drive copy. Bandwidth names
// an available reservation supplied by the caller's bandwidth manager.
type CopySource struct {
	Drive     string
	Volume    string
	Bandwidth string
}

type Request struct {
	ID         string
	Priority   Priority
	EnqueuedAt time.Time
	ReadyAt    time.Time
	Plans      []Plan
}

type Claim struct {
	requestID    string
	planID       string
	resources    []Resource
	cleaningUses uint32
	completedAt  uint64
	mediaDrive   Resource
	otherDrives  map[Resource]struct{}
}

func (c *Claim) RequestID() string { return c.requestID }
func (c *Claim) PlanID() string    { return c.planID }

type Allocator struct {
	mu              sync.Mutex
	policy          Policy
	revision        uint64
	inventory       map[Resource]ResourceState
	claimed         map[Resource]*Claim
	active          map[string]*Claim
	reobserve       map[Resource]*Claim
	managedTape     map[Resource]bool
	cleaning        map[Resource]bool
	catalog         map[Resource]bool
	catalogRevision uint64
	observation     uint64
	applied         uint64
}

func New(policy Policy) (*Allocator, error) {
	if policy.AgingInterval <= 0 || policy.MaxWait <= 0 || policy.MaxResidence <= 0 {
		return nil, errors.New("scheduler timing limits must be positive")
	}
	return &Allocator{policy: policy, claimed: make(map[Resource]*Claim),
		active: make(map[string]*Claim), reobserve: make(map[Resource]*Claim),
		managedTape: make(map[Resource]bool), cleaning: make(map[Resource]bool)}, nil
}

type CartridgeType string

const (
	DataCartridge     CartridgeType = "data"
	CleaningCartridge CartridgeType = "cleaning"
)

// NewWithCartridgeCatalog bootstraps an allocator with the authoritative
// cartridge types keyed by verified volume identity. A nil catalog means
// authority is unavailable. Unlisted identities cannot be admitted from
// inventory alone. Every drive also requires an explicit health observation
// before it can dispatch. The allocator owns a copy of the supplied bindings.
func NewWithCartridgeCatalog(policy Policy, revision uint64, catalog map[string]CartridgeType) (*Allocator, error) {
	a, err := New(policy)
	if err != nil {
		return nil, err
	}
	if err := a.ActivateCartridgeCatalog(revision, catalog); err != nil {
		return nil, err
	}
	return a, nil
}

// ActivateCartridgeCatalog installs a complete, already-authorized snapshot.
// Changing revisions invalidates observations and plans without releasing
// in-flight claims or their post-completion reconciliation barriers.
func (a *Allocator) ActivateCartridgeCatalog(revision uint64, catalog map[string]CartridgeType) error {
	if revision == 0 || catalog == nil {
		return errors.New("authoritative cartridge catalog or revision is unavailable")
	}
	bindings := make(map[Resource]bool, len(catalog))
	for id, mediaType := range catalog {
		if id == "" || strings.TrimSpace(id) != id ||
			(mediaType != DataCartridge && mediaType != CleaningCartridge) {
			return errors.New("invalid authoritative cartridge binding")
		}
		bindings[Resource{Kind: Volume, ID: id}] = mediaType == CleaningCartridge
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if revision == a.catalogRevision && maps.Equal(bindings, a.catalog) {
		return nil
	}
	if revision <= a.catalogRevision {
		return errors.New("stale or conflicting cartridge catalog revision")
	}
	if a.catalogRevision == 0 && a.revision != 0 {
		return errors.New("cartridge catalog must be initialized before observing inventory")
	}
	for volume, cleaning := range bindings {
		if prior, known := a.cleaning[volume]; known && prior != cleaning {
			return errors.New("authoritative catalog changed a known cartridge type")
		}
	}
	maps.Copy(a.cleaning, bindings)
	a.catalog = bindings
	a.catalogRevision = revision
	a.inventory = nil
	return nil
}

// InventoryObservation marks the beginning of one local inventory collection.
// The collector must obtain it before reading any device in the snapshot.
type InventoryObservation struct {
	allocator       *Allocator
	sequence        uint64
	catalogRevision uint64
}

func (a *Allocator) BeginInventoryObservation() InventoryObservation {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.observation == ^uint64(0) {
		return InventoryObservation{}
	}
	a.observation++
	return InventoryObservation{allocator: a, sequence: a.observation, catalogRevision: a.catalogRevision}
}

// UpdateInventory accepts snapshots in both capture and inventory revision
// order. A claimed resource stays claimed until completion. A completed
// media operation also needs consistent evidence from a collection started
// after that completion.
func (a *Allocator) UpdateInventory(observation InventoryObservation, revision uint64, inventory map[Resource]ResourceState) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if observation.allocator != a || observation.catalogRevision != a.catalogRevision ||
		observation.sequence <= a.applied || revision <= a.revision {
		return false
	}
	a.applied = observation.sequence
	a.revision = revision
	a.inventory = make(map[Resource]ResourceState, len(inventory))
	for resource, state := range inventory {
		switch resource.Kind {
		case Drive:
			if state.TapeHealth != TapeHealthUnmanaged {
				a.managedTape[resource] = true
			} else if a.catalogRevision != 0 || a.managedTape[resource] {
				state.TapeHealth = TapeHealthIsolated
			}
		case Volume:
			prior, known := a.cleaning[resource]
			if a.catalogRevision != 0 {
				prior, known = a.catalog[resource]
			}
			if !known && a.catalogRevision != 0 {
				state.Available = false
			} else if !known && state.Available {
				a.cleaning[resource] = state.CleaningCartridge
			} else if known && prior != state.CleaningCartridge {
				// A later snapshot cannot reclassify this media identity.
				state.Available = false
				state.CleaningCartridge = prior
				state.CleaningUsesRemaining = 0
			}
		}
		a.inventory[resource] = state
		if resource.Kind != Drive || state.ResidentVolume == "" {
			continue
		}
		volume := Resource{Kind: Volume, ID: state.ResidentVolume}
		claim := a.claimed[volume]
		if claim == nil {
			claim = a.reobserve[volume]
		}
		if claim != nil && claim.mediaDrive.ID != "" && resource != claim.mediaDrive {
			if claim.otherDrives == nil {
				claim.otherDrives = make(map[Resource]struct{})
			}
			claim.otherDrives[resource] = struct{}{}
		}
	}
	for resource, claim := range a.reobserve {
		if resource != claim.mediaDrive {
			continue
		}
		if observation.sequence > claim.completedAt && observedSwitch(resource, claim, a.inventory) {
			for _, released := range claim.resources {
				delete(a.reobserve, released)
			}
		}
	}
	return true
}

// An available observation is required for each affected resource because an
// unavailable or absent drive cannot distinguish empty from unknown residency.
func observedSwitch(drive Resource, claim *Claim, inventory map[Resource]ResourceState) bool {
	resident := inventory[drive].ResidentVolume
	if claim.cleaningUses != 0 && resident != "" {
		return false
	}
	for drive := range claim.otherDrives {
		state := inventory[drive]
		if !state.Available || slices.Contains(claim.resources, Resource{Kind: Volume, ID: state.ResidentVolume}) {
			return false
		}
	}
	knownOutcome := resident == ""
	for _, resource := range claim.resources {
		if resource.Kind == Buffer {
			continue
		}
		if !inventory[resource].Available {
			return false
		}
		if resource.Kind != Volume {
			continue
		}

		if claim.cleaningUses != 0 {
			cartridge := inventory[resource]
			if !cartridge.CleaningCartridge || cartridge.CleaningUsesRemaining >= claim.cleaningUses {
				return false
			}
		}
		knownOutcome = knownOutcome || resident == resource.ID
	}
	return knownOutcome
}

type candidate struct {
	request   Request
	plan      Plan
	resources []Resource
	overdue   bool
	urgency   int64
	affinity  bool
}

func (a *Allocator) assess(now time.Time, request Request, plan Plan) *candidate {
	if !plan.Authorized || plan.ID == "" || plan.Drive == "" || plan.Volume == "" ||
		plan.InventoryRevision != a.revision || plan.CatalogRevision != a.catalogRevision {
		return nil
	}
	drive := Resource{Kind: Drive, ID: plan.Drive}
	state := a.inventory[drive]
	volume := a.inventory[Resource{Kind: Volume, ID: plan.Volume}]
	if plan.Cleaning {
		if !state.permitsCleaning(request.Priority, volume) || len(plan.Buffers) != 0 {
			return nil
		}
	} else if !state.permitsData() || volume.CleaningCartridge || request.Priority == Maintenance {
		return nil
	}
	resident := state.ResidentVolume == plan.Volume
	outgoing := ""
	if !resident {
		outgoing = state.ResidentVolume
		if outgoing != "" && a.inventory[Resource{Kind: Volume, ID: outgoing}].CleaningCartridge {
			return nil
		}
	}
	if plan.OutgoingVolume != outgoing || (!resident && plan.Changer == "") {
		return nil
	}
	resources := []Resource{drive, {Kind: Volume, ID: plan.Volume}}
	var sourceDrive Resource
	var sourceVolume string
	if source := plan.CopySource; source != nil {
		sourceDrive = Resource{Kind: Drive, ID: source.Drive}
		sourceVolume = source.Volume
		sourceState := a.inventory[sourceDrive]
		if plan.Cleaning || !resident || plan.Changer != "" || len(plan.Buffers) == 0 ||
			!sourceState.permitsData() || sourceState.ResidentVolume != sourceVolume ||
			a.inventory[Resource{Kind: Volume, ID: sourceVolume}].CleaningCartridge {
			return nil
		}
		resources = append(resources, sourceDrive, Resource{Kind: Volume, ID: sourceVolume},
			Resource{Kind: Bandwidth, ID: source.Bandwidth})
	}
	for resource, other := range a.inventory {
		if resource.Kind == Drive && resource != drive &&
			(other.ResidentVolume == plan.Volume || (outgoing != "" && other.ResidentVolume == outgoing)) {
			return nil
		}
		if resource.Kind == Drive && resource != sourceDrive && sourceVolume != "" && other.ResidentVolume == sourceVolume {
			return nil
		}
	}
	if outgoing != "" {
		resources = append(resources, Resource{Kind: Volume, ID: outgoing})
	}
	if plan.Changer != "" {
		resources = append(resources, Resource{Kind: Changer, ID: plan.Changer})
	}
	for _, buffer := range plan.Buffers {
		resources = append(resources, Resource{Kind: Buffer, ID: buffer})
	}
	seen := make(map[Resource]struct{}, len(resources))
	for _, resource := range resources {
		if resource.ID == "" || !a.inventory[resource].Available || a.claimed[resource] != nil {
			return nil
		}
		if _, stale := a.reobserve[resource]; stale {
			return nil
		}
		if _, duplicate := seen[resource]; duplicate {
			return nil
		}
		seen[resource] = struct{}{}
	}

	wait := now.Sub(request.EnqueuedAt)
	urgency := max(0, int64(request.Priority)-int64(wait/a.policy.AgingInterval))
	affinity := resident && !state.ResidentSince.IsZero() && !state.ResidentSince.After(now) &&
		now.Sub(state.ResidentSince) < a.policy.MaxResidence
	return &candidate{request: request, plan: plan, resources: resources,
		overdue: wait >= a.policy.MaxWait, urgency: urgency, affinity: affinity}
}

func (c *candidate) preferredOver(other *candidate) bool {
	switch {
	case other == nil:
		return true
	case c.overdue != other.overdue:
		return c.overdue
	case c.overdue && !c.request.EnqueuedAt.Equal(other.request.EnqueuedAt):
		return c.request.EnqueuedAt.Before(other.request.EnqueuedAt)
	case c.urgency != other.urgency:
		return c.urgency < other.urgency
	case c.affinity != other.affinity:
		return c.affinity
	case !c.request.EnqueuedAt.Equal(other.request.EnqueuedAt):
		return c.request.EnqueuedAt.Before(other.request.EnqueuedAt)
	case c.request.ID != other.request.ID:
		return c.request.ID < other.request.ID
	default:
		return c.plan.ID < other.plan.ID
	}
}

// Dispatch evaluates hard constraints before ranking and atomically claims all
// resources for one selected plan. Requests that are ineligible never retain
// a partial claim. MaxWait takes effect at a dispatch opportunity with a
// complete eligible plan; it neither interrupts a running command nor makes
// unavailable resources usable.
func (a *Allocator) Dispatch(now time.Time, requests []Request) *Claim {
	a.mu.Lock()
	defer a.mu.Unlock()

	var best *candidate
	for _, request := range requests {
		if request.ID == "" || a.active[request.ID] != nil || request.Priority > Maintenance ||
			request.EnqueuedAt.IsZero() || request.EnqueuedAt.After(now) || request.ReadyAt.After(now) {
			continue
		}
		for _, plan := range request.Plans {
			if choice := a.assess(now, request, plan); choice != nil && choice.preferredOver(best) {
				best = choice
			}
		}
	}
	if best == nil {
		return nil
	}
	claim := &Claim{requestID: best.request.ID, planID: best.plan.ID,
		resources: best.resources}
	if best.plan.Changer != "" {
		claim.mediaDrive = Resource{Kind: Drive, ID: best.plan.Drive}
	}
	if best.plan.Cleaning {
		claim.cleaningUses = a.inventory[Resource{Kind: Volume, ID: best.plan.Volume}].CleaningUsesRemaining
	}
	for _, resource := range claim.resources {
		a.claimed[resource] = claim
	}
	a.active[claim.requestID] = claim
	return claim
}

// Complete releases a claim after completion or reliable isolation has been
// established. A changer claim requires fresh device and volume observations
// before redispatch. A stale claim cannot release a newer assignment of the
// same business request.
func (a *Allocator) Complete(claim *Claim) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if claim == nil || a.active[claim.requestID] != claim {
		return false
	}
	claim.completedAt = a.observation
	for _, resource := range claim.resources {
		delete(a.claimed, resource)
		if claim.mediaDrive.ID != "" && resource.Kind != Buffer {
			a.reobserve[resource] = claim
		}
	}
	delete(a.active, claim.requestID)
	return true
}
