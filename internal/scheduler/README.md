# CV-013 local scheduling foundation

Feed the allocator complete, increasing inventory revisions. Each proposed plan belongs to the revision against which the caller verified compatibility, fault domains, quotas and operation guards. A plan claims its drive, volume, any required changer and buffer tokens together. A switch from an occupied drive also authorizes and claims the outgoing volume. A concurrent inventory update that sees the drive already unloaded cannot release that claim. Both volumes require a post-completion observation before reuse. Requests for independent resident reads can run while the changer is reserved. Completion takes the original claim and follows confirmed completion or reliable isolation. Plans touching the changer require a later inventory observation before the drive, changer and involved volumes can be reused. The inventory caller must take the relevant observations after completion. A newer revision alone does not prove when its data was observed. For release, the affected resources must all be present and available, the switched drive must report one of the involved volumes or a confirmed empty state, and involved volumes must have no contradictory residency across drives. Missing or unresolved observations keep the affected group blocked while allowing unrelated work to use the newer inventory.

The policy orders eligible work by queue priority and time waited. Once a request crosses the maximum wait, the oldest eligible request is selected at the next dispatch opportunity. Resident affinity breaks ties only before the configured residence limit. Scheduling preserves the original enqueue time supplied by the durable queue.

Run the local acceptance subset with:

```sh
go test -race -count=20 ./internal/scheduler
```

Tests cover a two-drive, four-volume model for AT-016, including changer serialization, independent resident recall, fairness, stale observations and reverse-order buffer claims. Multi-node queue ownership, hardware command fencing, durable completion and the final numeric fairness bound depend on the HAL, DB and scheduling review and actual topology.

## TapeAlert and cleaning claims

Managed drives use `AssessTapeAlerts` with the complete codes from the identity-bound TapeAlert Response page. A failed observation is supplied as `nil` and isolates the drive. Once an allocator observes a managed drive, an omitted health value for the same drive also isolates it, including after a snapshot temporarily omits the drive. Deployments must populate managed-drive health before the first dispatch and after allocator restart.

IBM LTO `14h` blocks new data work on the affected drive and allows an emergency cleaning request. `15h` allows data work and makes a normal maintenance request eligible for the existing aging and fairness rules. Other active flags, including `16h`, `17h` and `23h`, isolate the drive from both kinds of dispatch pending independent reconciliation. [IBM LTO TapeAlert flags](https://www.ibm.com/docs/en/ts4300-tape-library?topic=flags-tapealert-supported-by-drive)

A cleaning plan requires explicit authorization at the current inventory revision, a confirmed empty drive, an available changer, and a cartridge with independently verified cleaning type and positive remaining uses. It acquires all three claims together. Data plans cannot load cleaning cartridges or use a normal data switch to unload one. An unresolved operation keeps its active claim. After completion, the next dispatch still needs a fresh observation of the empty drive and all affected resources, plus a decreased count or zero remaining uses on the same cartridge. Zero can record verified exhaustion or quarantine; availability records that its location is established. This is the local allocator contract. The production queue must persist requests, bounded maintenance retries, cartridge usage and operation reconciliation before issuing physical commands.
