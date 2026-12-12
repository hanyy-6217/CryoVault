package scheduler_test

import (
	"maps"
	"sync"
	"testing"
	"time"

	"cryovault/internal/scheduler"
)

var base = time.Unix(1000, 0)

func resource(kind scheduler.Kind, id string) scheduler.Resource {
	return scheduler.Resource{Kind: kind, ID: id}
}

func rig(t *testing.T) (*scheduler.Allocator, map[scheduler.Resource]scheduler.ResourceState) {
	t.Helper()
	a, err := scheduler.New(scheduler.Policy{
		AgingInterval: 5 * time.Second,
		MaxWait:       30 * time.Second,
		MaxResidence:  20 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	available := scheduler.ResourceState{Available: true}
	inventory := map[scheduler.Resource]scheduler.ResourceState{
		resource(scheduler.Drive, "d1"):   {Available: true, ResidentVolume: "v1", ResidentSince: base},
		resource(scheduler.Drive, "d2"):   {Available: true, ResidentVolume: "v2", ResidentSince: base},
		resource(scheduler.Changer, "c1"): available,
		resource(scheduler.Volume, "v1"):  available,
		resource(scheduler.Volume, "v2"):  available,
		resource(scheduler.Volume, "v3"):  available,
		resource(scheduler.Volume, "v4"):  available,
		resource(scheduler.Buffer, "b1"):  available,
		resource(scheduler.Buffer, "b2"):  available,
	}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 1, inventory) {
		t.Fatal("failed to initialize inventory")
	}
	return a, inventory
}

func plan(id, drive, volume, changer string) scheduler.Plan {
	return scheduler.Plan{ID: id, Drive: drive, Volume: volume, Changer: changer,
		Authorized: true, InventoryRevision: 1}
}

func switchPlan(id, drive, incoming, outgoing, changer string) scheduler.Plan {
	choice := plan(id, drive, incoming, changer)
	choice.OutgoingVolume = outgoing
	return choice
}

func request(id string, priority scheduler.Priority, queued time.Time, plans ...scheduler.Plan) scheduler.Request {
	return scheduler.Request{ID: id, Priority: priority, EnqueuedAt: queued, Plans: plans}
}

func TestTwoDriveFourVolumeClaimsExcludeChangerButPermitResidentRecall(t *testing.T) {
	a, inventory := rig(t)
	mount3 := request("job03", scheduler.Archive, base, switchPlan("p3", "d1", "v3", "v1", "c1"))
	mount4 := request("job04", scheduler.Archive, base, switchPlan("p4", "d2", "v4", "v2", "c1"))
	recall := request("read02", scheduler.Recall, base, plan("r2", "d2", "v2", ""))
	rejected := request("read01", scheduler.Emergency, base, plan("r1", "d1", "v1", ""))
	rejected.Plans[0].Authorized = false

	claim3 := a.Dispatch(base, []scheduler.Request{rejected, mount3, mount4})
	if claim3 == nil || claim3.RequestID() != "job03" {
		t.Fatalf("unexpected first claim %v", claim3)
	}
	if claim := a.Dispatch(base, []scheduler.Request{mount4}); claim != nil {
		t.Fatal("independent plan bypassed the in-use changer")
	}
	read2 := a.Dispatch(base, []scheduler.Request{recall, mount4})
	if read2 == nil || read2.RequestID() != "read02" {
		t.Fatal("the blocked changer plan should not reserve the other drive")
	}

	if !a.Complete(claim3) || !a.Complete(read2) {
		t.Fatal("failed to release active claims")
	}
	if a.Complete(claim3) || a.Dispatch(base, []scheduler.Request{mount4}) != nil {
		t.Fatal("stale completion or inventory permitted another mount")
	}
	inventory[resource(scheduler.Drive, "d1")] = scheduler.ResourceState{Available: true,
		ResidentVolume: "v3", ResidentSince: base}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) || a.UpdateInventory(a.BeginInventoryObservation(), 1, inventory) {
		t.Fatal("inventory revision monotonicity failed")
	}
	if a.Dispatch(base, []scheduler.Request{mount4}) != nil {
		t.Fatal("outdated plan used the new inventory")
	}
	mount4.Plans[0].InventoryRevision = 2
	claim4 := a.Dispatch(base, []scheduler.Request{mount4})
	if claim4 == nil || claim4.RequestID() != "job04" {
		t.Fatal("newly observed free changer was not usable")
	}
}

func TestAgingAndResidenceLimitGiveOldEligibleWorkItsTurn(t *testing.T) {
	a, inventory := rig(t)
	youngResident := request("young", scheduler.Recall, base, plan("resident", "d2", "v2", ""))
	olderNonresident := request("older", scheduler.Recall, base.Add(-time.Second), switchPlan("change", "d1", "v3", "v1", "c1"))
	first := a.Dispatch(base, []scheduler.Request{olderNonresident, youngResident})
	if first == nil || first.RequestID() != "young" {
		t.Fatal("eligible equal-priority resident task lacked affinity")
	}
	a.Complete(first)

	expired := a.Dispatch(base.Add(21*time.Second), []scheduler.Request{youngResident, olderNonresident})
	if expired == nil || expired.RequestID() != "older" {
		t.Fatal("elapsed residence bound did not return selection to FIFO")
	}
	a.Complete(expired)
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
		t.Fatal("could not refresh inventory")
	}

	step := base.Add(22 * time.Second)
	starved := request("long-wait", scheduler.Reclaim, step.Add(-35*time.Second), plan("aged", "d1", "v1", ""))
	youngResident.EnqueuedAt = step.Add(-time.Second)
	youngResident.Priority = scheduler.Emergency
	starved.Plans[0].InventoryRevision = 2
	youngResident.Plans[0].InventoryRevision = 2
	pastDeadline := a.Dispatch(step, []scheduler.Request{youngResident, starved})
	if pastDeadline == nil || pastDeadline.RequestID() != "long-wait" {
		t.Fatal("eligible overdue request was starved by fresh emergency work")
	}
	a.Complete(pastDeadline)

	starved.ReadyAt = step.Add(time.Second)
	if got := a.Dispatch(step, []scheduler.Request{youngResident, starved}); got == nil || got.RequestID() != "young" {
		t.Fatal("ineligible overdue work bypassed its ready time")
	}
}

func TestAtomicClaimsAcrossCompetingBufferOrders(t *testing.T) {
	for range 20 {
		a, _ := rig(t)
		left := request("left", scheduler.Recall, base, plan("p1", "d1", "v1", ""))
		right := request("right", scheduler.Recall, base, plan("p2", "d2", "v2", ""))
		left.Plans[0].Buffers = []string{"b1", "b2"}
		right.Plans[0].Buffers = []string{"b2", "b1"}
		start := make(chan struct{})
		result := make(chan *scheduler.Claim, 2)
		var group sync.WaitGroup
		for _, contender := range []scheduler.Request{left, right} {
			group.Add(1)
			go func() {
				defer group.Done()
				<-start
				result <- a.Dispatch(base, []scheduler.Request{contender})
			}()
		}
		close(start)
		group.Wait()
		first, second := <-result, <-result
		if (first == nil) == (second == nil) {
			t.Fatalf("exactly one attempt should own both buffers: %v, %v", first, second)
		}
		winner := first
		if winner == nil {
			winner = second
		}
		loser := right
		winningRequest := left
		if winner.RequestID() == "right" {
			loser, winningRequest = left, right
		}
		if a.Dispatch(base, []scheduler.Request{winningRequest}) != nil ||
			a.Dispatch(base, []scheduler.Request{loser}) != nil {
			t.Fatal("duplicate business ID or conflicting group claimed live resources")
		}
		if !a.Complete(winner) {
			t.Fatal("winner could not release its group")
		}
		claim := a.Dispatch(base, []scheduler.Request{loser})
		if claim == nil || claim.RequestID() != loser.ID || a.Complete(winner) {
			t.Fatal("loser did not acquire the full group or stale claim released it")
		}
		a.Complete(claim)
		newClaim := a.Dispatch(base, []scheduler.Request{winningRequest})
		if newClaim == nil || a.Complete(winner) || !a.Complete(newClaim) {
			t.Fatal("stale token affected the new assignment of the same business request")
		}
	}
}

func TestConflictingResidencyAndMissingResourcesStayIneligible(t *testing.T) {
	a, inventory := rig(t)
	wrongDrive := request("wrong", scheduler.Emergency, base, plan("bad", "d2", "v1", "c1"))
	safety := request("ready", scheduler.Recall, base, plan("good", "d1", "v1", ""))
	if selected := a.Dispatch(base, []scheduler.Request{wrongDrive, safety}); selected == nil || selected.RequestID() != "ready" {
		t.Fatal("a mounted volume was scheduled on a second drive")
	}
	inventory[resource(scheduler.Drive, "d1")] = scheduler.ResourceState{}
	safety.Plans[0].InventoryRevision = 2
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) || a.Dispatch(base, []scheduler.Request{safety}) != nil {
		t.Fatal("unavailable drive or its outstanding claim bypassed new inventory")
	}
}

func TestVolumeSwitchRetainsOutgoingClaimUntilCompletionAndObservation(t *testing.T) {
	a, inventory := rig(t)
	inventory[resource(scheduler.Changer, "c2")] = scheduler.ResourceState{Available: true}
	inventory[resource(scheduler.Drive, "d3")] = scheduler.ResourceState{Available: true}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
		t.Fatal("could not install second changer")
	}
	mount := request("mount", scheduler.Archive, base, switchPlan("v3-d1", "d1", "v3", "v1", "c1"))
	mount.Plans[0].InventoryRevision = 2
	claim := a.Dispatch(base, []scheduler.Request{mount})
	if claim == nil {
		t.Fatal("first switch did not acquire its claims")
	}

	// An observation during the switch can see the drive already unloaded.
	// The running task still owns the outgoing volume until completion.
	inventory[resource(scheduler.Drive, "d1")] = scheduler.ResourceState{Available: true}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 3, inventory) {
		t.Fatal("could not update inventory during the switch")
	}
	recall := request("recall", scheduler.Recall, base, plan("v1-d3", "d3", "v1", "c2"))
	recall.Plans[0].InventoryRevision = 3
	if a.Dispatch(base, []scheduler.Request{recall}) != nil {
		t.Fatal("outgoing volume was dispatched through the second changer during the switch")
	}
	delayed := a.BeginInventoryObservation()
	outOfOrder := a.BeginInventoryObservation()
	transient := maps.Clone(inventory)
	if !a.Complete(claim) || a.Dispatch(base, []scheduler.Request{recall}) != nil {
		t.Fatal("completion must keep the outgoing volume blocked until post-completion observation")
	}
	// The poll saw an empty drive while the switch was still in flight.
	// Delivering that poll after completion must not release the group.
	if !a.UpdateInventory(delayed, 4, transient) {
		t.Fatal("delayed observation could not advance the inventory for independent work")
	}
	recall.Plans[0].InventoryRevision = 4
	if a.Dispatch(base, []scheduler.Request{recall}) != nil {
		t.Fatal("late inventory delivery released the outgoing volume")
	}
	unrelated := request("unrelated", scheduler.Recall, base, plan("v2-d2", "d2", "v2", ""))
	unrelated.Plans[0].InventoryRevision = 4
	if other := a.Dispatch(base, []scheduler.Request{unrelated}); other == nil || !a.Complete(other) {
		t.Fatal("delayed observation blocked independent resident work")
	}
	inventory[resource(scheduler.Drive, "d1")] = scheduler.ResourceState{
		Available: true, ResidentVolume: "v3", ResidentSince: base,
	}
	foreign, _ := rig(t)
	if a.UpdateInventory(foreign.BeginInventoryObservation(), 5, inventory) {
		t.Fatal("another allocator supplied a valid observation")
	}
	fresh := a.BeginInventoryObservation()
	if !a.UpdateInventory(fresh, 5, inventory) {
		t.Fatal("could not observe final residency")
	}
	if a.UpdateInventory(outOfOrder, 6, transient) || a.UpdateInventory(fresh, 6, transient) {
		t.Fatal("obsolete or reused capture replaced newer residency")
	}
	recall.Plans[0].InventoryRevision = 5
	if got := a.Dispatch(base, []scheduler.Request{recall}); got == nil || got.RequestID() != "recall" {
		t.Fatal("the outgoing volume remained blocked after completion and observation")
	}
}

func TestVolumeSwitchRequiresSafeOutgoingVolume(t *testing.T) {
	a, inventory := rig(t)
	for _, outgoing := range []string{"", "v2"} {
		mount := request("unauthorized", scheduler.Archive, base,
			switchPlan("v3-d1", "d1", "v3", outgoing, "c1"))
		if a.Dispatch(base, []scheduler.Request{mount}) != nil {
			t.Fatalf("dispatch accepted outgoing volume %q instead of the one mounted", outgoing)
		}
	}
	mount := request("mount", scheduler.Archive, base, switchPlan("v3-d1", "d1", "v3", "v1", "c1"))
	mount.Plans[0].InventoryRevision = 2
	inventory[resource(scheduler.Volume, "v1")] = scheduler.ResourceState{}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) || a.Dispatch(base, []scheduler.Request{mount}) != nil {
		t.Fatal("switch can displace an unavailable volume")
	}
	inventory[resource(scheduler.Volume, "v1")] = scheduler.ResourceState{Available: true}
	inventory[resource(scheduler.Drive, "d2")] = scheduler.ResourceState{Available: true, ResidentVolume: "v1"}
	mount.Plans[0].InventoryRevision = 3
	if !a.UpdateInventory(a.BeginInventoryObservation(), 3, inventory) || a.Dispatch(base, []scheduler.Request{mount}) != nil {
		t.Fatal("switch can displace a volume with contradictory residency")
	}
}

func TestIncompleteSwitchObservationKeepsEntireGroupBlocked(t *testing.T) {
	drive := resource(scheduler.Drive, "d1")
	changer := resource(scheduler.Changer, "c1")
	incoming := resource(scheduler.Volume, "v3")
	duplicate := resource(scheduler.Drive, "d4")
	for _, tc := range []struct {
		name      string
		downgrade func(map[scheduler.Resource]scheduler.ResourceState)
	}{
		{"omitted drive", func(inv map[scheduler.Resource]scheduler.ResourceState) { delete(inv, drive) }},
		{"unknown residency", func(inv map[scheduler.Resource]scheduler.ResourceState) {
			inv[drive] = scheduler.ResourceState{}
		}},
		{"omitted changer", func(inv map[scheduler.Resource]scheduler.ResourceState) { delete(inv, changer) }},
		{"omitted incoming volume", func(inv map[scheduler.Resource]scheduler.ResourceState) { delete(inv, incoming) }},
		{"contradictory residency", func(inv map[scheduler.Resource]scheduler.ResourceState) {
			inv[drive] = scheduler.ResourceState{Available: true, ResidentVolume: "v3"}
			inv[duplicate] = scheduler.ResourceState{Available: true, ResidentVolume: "v3"}
		}},
		{"incoming in a different drive", func(inv map[scheduler.Resource]scheduler.ResourceState) {
			inv[drive] = scheduler.ResourceState{Available: true}
			inv[duplicate] = scheduler.ResourceState{Available: true, ResidentVolume: "v3"}
		}},
		{"outgoing in a different drive", func(inv map[scheduler.Resource]scheduler.ResourceState) {
			inv[duplicate] = scheduler.ResourceState{Available: true, ResidentVolume: "v1"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, inventory := rig(t)
			inventory[resource(scheduler.Changer, "c2")] = scheduler.ResourceState{Available: true}
			inventory[resource(scheduler.Drive, "d3")] = scheduler.ResourceState{Available: true}
			if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) {
				t.Fatal("could not install alternate drive and changer")
			}
			mount := request("mount", scheduler.Archive, base, switchPlan("v3-d1", "d1", "v3", "v1", "c1"))
			mount.Plans[0].InventoryRevision = 2
			if claim := a.Dispatch(base, []scheduler.Request{mount}); claim == nil || !a.Complete(claim) {
				t.Fatal("could not complete switch")
			}

			observed := make(map[scheduler.Resource]scheduler.ResourceState, len(inventory))
			for key, state := range inventory {
				observed[key] = state
			}
			observed[drive] = scheduler.ResourceState{Available: true, ResidentVolume: "v3"}
			tc.downgrade(observed)
			if !a.UpdateInventory(a.BeginInventoryObservation(), 3, observed) {
				t.Fatal("incomplete observation prevented inventory advance for other work")
			}
			outgoingRecall := request("outgoing-recall", scheduler.Recall, base, plan("v1-d3", "d3", "v1", "c2"))
			incomingRecall := request("incoming-recall", scheduler.Recall, base, plan("v3-d3", "d3", "v3", "c2"))
			changerReuse := request("reuse-changer", scheduler.Archive, base, plan("v4-d3", "d3", "v4", "c1"))
			for _, blocked := range []scheduler.Request{outgoingRecall, incomingRecall, changerReuse} {
				blocked.Plans[0].InventoryRevision = 3
				if got := a.Dispatch(base, []scheduler.Request{blocked}); got != nil {
					t.Fatalf("inconclusive observation released %s", got.RequestID())
				}
			}
			unrelated := request("unrelated", scheduler.Recall, base, plan("v2-d2", "d2", "v2", ""))
			unrelated.Plans[0].InventoryRevision = 3
			if claim := a.Dispatch(base, []scheduler.Request{unrelated}); claim == nil || !a.Complete(claim) {
				t.Fatal("inconclusive observation blocked unrelated resident work")
			}

			inventory[drive] = scheduler.ResourceState{Available: true}
			nextRevision := uint64(4)
			if _, hasOtherDrive := observed[duplicate]; hasOtherDrive {
				// Omitting a drive that reported an involved volume leaves
				// its actual residency unknown even when the original is empty.
				if !a.UpdateInventory(a.BeginInventoryObservation(), nextRevision, inventory) {
					t.Fatal("could not install observation with an omitted drive")
				}
				for _, blocked := range []scheduler.Request{outgoingRecall, incomingRecall, changerReuse} {
					blocked.Plans[0].InventoryRevision = nextRevision
					if got := a.Dispatch(base, []scheduler.Request{blocked}); got != nil {
						t.Fatalf("omitted drive released %s", got.RequestID())
					}
				}
				inventory[duplicate] = scheduler.ResourceState{Available: true}
				nextRevision++
			}
			// Independently confirm each involved drive and volume.
			if !a.UpdateInventory(a.BeginInventoryObservation(), nextRevision, inventory) {
				t.Fatal("could not install conclusive observation")
			}
			outgoingRecall.Plans[0].InventoryRevision = nextRevision
			if claim := a.Dispatch(base, []scheduler.Request{outgoingRecall}); claim == nil {
				t.Fatal("conclusive observation did not release the outgoing volume")
			}
			changerReuse.Plans[0].InventoryRevision = nextRevision
			changerReuse.Plans[0].Drive = "d1"
			if claim := a.Dispatch(base, []scheduler.Request{changerReuse}); claim == nil {
				t.Fatal("conclusive observation did not release the original drive and changer")
			}
		})
	}
}

func TestForeignResidencyObservedDuringSwitchNeedsPostCompletionReconciliation(t *testing.T) {
	a, inventory := rig(t)
	drive := resource(scheduler.Drive, "d1")
	other := resource(scheduler.Drive, "d3")
	switchRequest := request("switch", scheduler.Archive, base,
		switchPlan("v3-d1", "d1", "v3", "v1", "c1"))
	claim := a.Dispatch(base, []scheduler.Request{switchRequest})
	if claim == nil {
		t.Fatal("could not start the media switch")
	}

	inventory[drive] = scheduler.ResourceState{Available: true}
	inventory[other] = scheduler.ResourceState{Available: true, ResidentVolume: "v1"}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 2, inventory) || !a.Complete(claim) {
		t.Fatal("could not record the in-flight observation and complete the switch")
	}
	inventory[drive] = scheduler.ResourceState{Available: true, ResidentVolume: "v3"}
	delete(inventory, other)
	if !a.UpdateInventory(a.BeginInventoryObservation(), 3, inventory) {
		t.Fatal("could not install the incomplete post-completion snapshot")
	}
	read := request("resident", scheduler.Recall, base, plan("v3-d1", "d1", "v3", ""))
	read.Plans[0].InventoryRevision = 3
	if a.Dispatch(base, []scheduler.Request{read}) != nil {
		t.Fatal("post-completion snapshot omitted the drive that reported the outgoing volume")
	}
	inventory[other] = scheduler.ResourceState{Available: true}
	if !a.UpdateInventory(a.BeginInventoryObservation(), 4, inventory) {
		t.Fatal("could not confirm the other drive is now empty")
	}
	read.Plans[0].InventoryRevision = 4
	if a.Dispatch(base, []scheduler.Request{read}) == nil {
		t.Fatal("verified post-completion placement did not release the media switch")
	}
}
