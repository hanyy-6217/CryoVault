package scheduler_test

import (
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
	if !a.UpdateInventory(1, inventory) {
		t.Fatal("failed to initialize inventory")
	}
	return a, inventory
}

func plan(id, drive, volume, changer string) scheduler.Plan {
	return scheduler.Plan{ID: id, Drive: drive, Volume: volume, Changer: changer,
		Authorized: true, InventoryRevision: 1}
}

func request(id string, priority scheduler.Priority, queued time.Time, plans ...scheduler.Plan) scheduler.Request {
	return scheduler.Request{ID: id, Priority: priority, EnqueuedAt: queued, Plans: plans}
}

func TestTwoDriveFourVolumeClaimsExcludeChangerButPermitResidentRecall(t *testing.T) {
	a, inventory := rig(t)
	mount3 := request("job03", scheduler.Archive, base, plan("p3", "d1", "v3", "c1"))
	mount4 := request("job04", scheduler.Archive, base, plan("p4", "d2", "v4", "c1"))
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
	if !a.UpdateInventory(2, inventory) || a.UpdateInventory(1, inventory) {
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
	olderNonresident := request("older", scheduler.Recall, base.Add(-time.Second), plan("change", "d1", "v3", "c1"))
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
	if !a.UpdateInventory(2, inventory) {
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
	if !a.UpdateInventory(2, inventory) || a.Dispatch(base, []scheduler.Request{safety}) != nil {
		t.Fatal("unavailable drive or its outstanding claim bypassed new inventory")
	}
}
