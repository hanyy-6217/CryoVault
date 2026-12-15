# CV-013 local scheduling foundation

Call `BeginInventoryObservation` immediately before collecting a complete inventory snapshot, then pass the returned token, the inventory revision and the new readings to `UpdateInventory`. Both the capture sequence and the inventory revision advance on each accepted snapshot. Each proposed plan belongs to the revision against which the caller verified compatibility, fault domains, quotas and operation guards. A plan claims its drive, volume, any required changer and buffer tokens together. A switch from an occupied drive also authorizes and claims the outgoing volume. A concurrent inventory update that sees the drive already unloaded cannot release that claim. Both volumes require a post-completion observation before reuse. Requests for independent resident reads can run while the changer is reserved. Completion takes the original claim and follows confirmed completion or reliable isolation. Plans touching the changer require a later inventory observation before the drive, changer and involved volumes can be reused. A collection started before or during completion keeps the switch group blocked even if its result has a newer revision. It can still supply inventory for independent work. A snapshot superseded by a later accepted collection cannot overwrite the inventory. Reusing the token or submitting one from a different allocator is rejected. The collector must use live observations for each snapshot. For release, the affected resources must all be present and available, the switched drive must report one of the involved volumes or a confirmed empty state, and involved volumes must have no contradictory residency across drives. Missing or unresolved observations keep the affected group blocked while allowing unrelated work to use the newer inventory.

A switch authorizes placement in its claimed drive. If an affected volume is observed in a different drive during or after the switch, the allocator preserves the resource group. A fresh post-completion snapshot must explicitly establish the other drive's residency and show that it holds neither affected volume. Omitting that drive or reporting it unavailable keeps the group blocked.

The policy orders eligible work by queue priority and time waited. Once a request crosses the maximum wait, the oldest eligible request is selected at the next dispatch opportunity. Resident affinity breaks ties only before the configured residence limit. Scheduling preserves the original enqueue time supplied by the durable queue.

Run the local acceptance subset with:

```sh
go test -race -count=20 ./internal/scheduler
```

Tests cover a two-drive, four-volume model for AT-016, including changer serialization, independent resident recall, fairness, stale observations and reverse-order buffer claims. Multi-node queue ownership, hardware command fencing, durable completion and the final numeric fairness bound depend on the HAL, DB and scheduling review and actual topology.

## Two-drive copies with resident media

For AT-039, set `CopySource` on a data plan once both volumes are mounted on distinct drives. The caller authorizes the source read pin, the target write permit and the data path against the current inventory revision. The plan includes at least one buffer token and one bandwidth token. Under the allocator lock, `Dispatch` checks the residency and health of both drives, and makes both drives, both volumes, the buffer tokens and the bandwidth token exclusive in the same step. A failed plan acquires nothing. This path assumes that neither drive changes media during the claim. The caller must confirm completion or reliable isolation before releasing it.

```sh
go test -race -count=40 ./internal/scheduler -run 'TestReverseTwoDriveCopies|TestTwoDriveCop'
```

The tests race two copies with reversed source and target, verify that a blocked copy leaves the free drive usable, and demonstrate bandwidth exclusion between disjoint drive pairs. Inventory, pins, permits and resource tokens are supplied by fixtures. Durable cross-node reservation, bandwidth enforcement, network jitter and actual transfer with two physical drives require system acceptance.

## TapeAlert and cleaning claims

Managed drives use `AssessTapeAlerts` with the complete codes from the identity-bound TapeAlert Response page. A failed observation is supplied as `nil` and isolates the drive. Once an allocator observes a managed drive, an omitted health value for the same drive also isolates it, including after a snapshot temporarily omits the drive. With an authoritative cartridge catalog, every drive needs explicit health on the first snapshot, including after allocator restart. An omitted reading isolates that drive and leaves independently verified drives eligible.

IBM LTO `14h` blocks new data work on the affected drive and allows an emergency cleaning request. `15h` allows data work and makes a normal maintenance request eligible for the existing aging and fairness rules. Other active flags, including `16h`, `17h` and `23h`, isolate the drive from both kinds of dispatch pending independent reconciliation. [IBM LTO TapeAlert flags](https://www.ibm.com/docs/en/ts4300-tape-library?topic=flags-tapealert-supported-by-drive)

A cleaning plan requires explicit authorization at the current inventory revision, a confirmed empty drive, an available changer, and a cartridge with independently verified cleaning type and positive remaining uses. It acquires all three claims together. Data plans cannot load cleaning cartridges or use a normal data switch to unload one. An unresolved operation keeps its active claim. After completion, the next dispatch still needs a fresh observation of the empty drive and all affected resources, plus a decreased count or zero remaining uses on the same cartridge. Every drive observation must be consistent with the cleaner being outside all drives. Zero can record verified exhaustion or quarantine, and availability records that the location is established. This is the local allocator contract. The production queue must persist requests, bounded maintenance retries, cartridge usage and operation reconciliation before issuing physical commands.

When an available cartridge is first observed, its stable identity is bound to the verified media type. Omitted rows preserve that binding. A conflicting type makes the cartridge unavailable until a later valid observation agrees with the binding. The collector must supply the verified type with available cartridges, and the production catalog must preserve the binding across allocator restarts.

Call `NewWithCartridgeCatalog` when starting from an authoritative catalog snapshot. Supply types keyed by verified volume identity before applying inventory. Missing catalog authority fails startup. An empty confirmed catalog starts with no eligible volumes, and later inventory cannot enroll unlisted identities. The constructor copies the bindings. The existing `New` entry point supports stand-alone inventory models.

The authoritative snapshot carries a positive catalog revision. After the caller activates a newer complete snapshot, the allocator requires new inventory captured under that revision. A delayed capture and a plan carrying an old catalog revision are both rejected. A repeated identical revision preserves current inventory, and a rollback or a conflicting replay is rejected. Active claims and pending media reconciliation survive activation. A removed cartridge stays ineligible, and re-registration of the same identity requires the original type.
