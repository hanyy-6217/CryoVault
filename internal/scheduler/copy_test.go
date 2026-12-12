package scheduler_test

import (
	"testing"

	"cryovault/internal/scheduler"
)

func copyPlan(id, sourceDrive, sourceVolume, targetDrive, targetVolume, buffer, bandwidth string) scheduler.Plan {
	choice := plan(id, targetDrive, targetVolume, "")
	choice.InventoryRevision = 2
	choice.CopySource = &scheduler.CopySource{Drive: sourceDrive, Volume: sourceVolume, Bandwidth: bandwidth}
	choice.Buffers = []string{buffer}
	return choice
}

func TestReverseTwoDriveCopiesReserveAllOrNone(t *testing.T) {
	a, inventory := rig(t)
	inventory[resource(scheduler.Bandwidth, "forward")] = scheduler.ResourceState{Available: true}
	inventory[resource(scheduler.Bandwidth, "reverse")] = scheduler.ResourceState{Available: true}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
		t.Fatal("copy inventory was not installed")
	}
	forward := request("forward", scheduler.Protection, base, copyPlan("ab", "d1", "v1", "d2", "v2", "b1", "forward"))
	reverse := request("reverse", scheduler.Protection, base, copyPlan("ba", "d2", "v2", "d1", "v1", "b2", "reverse"))
	readSource := plan("read-source", "d1", "v1", "")
	readTarget := plan("read-target", "d2", "v2", "")
	readSource.InventoryRevision = 2
	readTarget.InventoryRevision = 2
	source := request("source", scheduler.Recall, base, readSource)
	target := request("target", scheduler.Recall, base, readTarget)
	holder := a.Dispatch(base, []scheduler.Request{target})
	if holder == nil || a.Dispatch(base, []scheduler.Request{forward, reverse}) != nil {
		t.Fatal("a copy was dispatched without both drives available")
	}
	if read := a.Dispatch(base, []scheduler.Request{source}); read == nil || !a.Complete(read) || !a.Complete(holder) {
		t.Fatal("blocked copies left a partial reservation on the free drive")
	}

	start := make(chan struct{})
	results := make(chan *scheduler.Claim, 2)
	for _, copy := range []scheduler.Request{forward, reverse} {
		go func() {
			<-start
			results <- a.Dispatch(base, []scheduler.Request{copy})
		}()
	}
	close(start)
	first, second := <-results, <-results
	if (first == nil) == (second == nil) {
		t.Fatal("expected exactly one full reverse-order reservation")
	}
	if first == nil {
		first = second
	}
	if a.Dispatch(base, []scheduler.Request{source, target}) != nil || !a.Complete(first) {
		t.Fatal("a drive escaped the winning reservation")
	}
	pending := reverse
	if first.RequestID() == reverse.ID {
		pending = forward
	}
	retry := a.Dispatch(base, []scheduler.Request{pending})
	if retry == nil || a.Complete(first) || !a.Complete(retry) {
		t.Fatal("the other copy could not proceed safely after completion")
	}
}

func TestTwoDriveCopyRequiresCompleteCurrentAuthorizationAndInventory(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*scheduler.Plan, map[scheduler.Resource]scheduler.ResourceState)
	}{
		{"unauthorized", func(p *scheduler.Plan, _ map[scheduler.Resource]scheduler.ResourceState) { p.Authorized = false }},
		{"stale", func(p *scheduler.Plan, _ map[scheduler.Resource]scheduler.ResourceState) { p.InventoryRevision-- }},
		{"no bandwidth", func(_ *scheduler.Plan, i map[scheduler.Resource]scheduler.ResourceState) {
			delete(i, resource(scheduler.Bandwidth, "link"))
		}},
		{"no buffer", func(p *scheduler.Plan, _ map[scheduler.Resource]scheduler.ResourceState) { p.Buffers = nil }},
		{"same device", func(p *scheduler.Plan, _ map[scheduler.Resource]scheduler.ResourceState) {
			p.CopySource.Drive, p.CopySource.Volume = p.Drive, p.Volume
		}},
		{"source health", func(_ *scheduler.Plan, i map[scheduler.Resource]scheduler.ResourceState) {
			i[resource(scheduler.Drive, "d1")] = scheduler.ResourceState{Available: true, ResidentVolume: "v1", TapeHealth: scheduler.TapeHealthIsolated}
		}},
		{"source volume ambiguity", func(_ *scheduler.Plan, i map[scheduler.Resource]scheduler.ResourceState) {
			i[resource(scheduler.Drive, "other")] = scheduler.ResourceState{ResidentVolume: "v1"}
		}},
		{"target not mounted", func(p *scheduler.Plan, _ map[scheduler.Resource]scheduler.ResourceState) {
			p.Volume, p.OutgoingVolume, p.Changer = "v3", "v2", "c1"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, inventory := rig(t)
			inventory[resource(scheduler.Bandwidth, "link")] = scheduler.ResourceState{Available: true}
			choice := copyPlan("copy", "d1", "v1", "d2", "v2", "b1", "link")
			tc.mutate(&choice, inventory)
			if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
				t.Fatal("copy inventory was not installed")
			}
			if a.Dispatch(base, []scheduler.Request{request("copy", scheduler.Protection, base, choice)}) != nil {
				t.Fatal("unsafe copy was dispatched")
			}
		})
	}
}

func TestTwoDriveCopiesShareBandwidthAcrossDisjointDrives(t *testing.T) {
	a, inventory := rig(t)
	inventory[resource(scheduler.Drive, "d3")] = scheduler.ResourceState{Available: true, ResidentVolume: "v3"}
	inventory[resource(scheduler.Drive, "d4")] = scheduler.ResourceState{Available: true, ResidentVolume: "v4"}
	inventory[resource(scheduler.Bandwidth, "link")] = scheduler.ResourceState{Available: true}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
		t.Fatal("copy inventory was not installed")
	}
	left := request("left", scheduler.Protection, base, copyPlan("ab", "d1", "v1", "d2", "v2", "b1", "link"))
	right := request("right", scheduler.Protection, base, copyPlan("cd", "d3", "v3", "d4", "v4", "b2", "link"))
	claim := a.Dispatch(base, []scheduler.Request{left})
	if claim == nil || a.Dispatch(base, []scheduler.Request{right}) != nil || !a.Complete(claim) {
		t.Fatal("active copy did not claim its shared bandwidth")
	}
	retry := a.Dispatch(base, []scheduler.Request{right})
	if retry == nil || !a.Complete(retry) {
		t.Fatal("bandwidth did not become available after completion")
	}
}
