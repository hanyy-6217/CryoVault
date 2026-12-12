# CV-013 local scheduling foundation

Feed the allocator complete, increasing inventory revisions. Each proposed plan belongs to the revision against which the caller verified compatibility, fault domains, quotas and operation guards. A plan claims its drive, volume, any required changer and buffer tokens together. A switch from an occupied drive also authorizes and claims the outgoing volume. A concurrent inventory update that sees the drive already unloaded cannot release that claim. Both volumes require a post-completion observation before reuse. Requests for independent resident reads can run while the changer is reserved. Completion takes the original claim and follows confirmed completion or reliable isolation. Plans touching the changer require a later inventory observation before those resources can be reused.

The policy orders eligible work by queue priority and time waited. Once a request crosses the maximum wait, the oldest eligible request is selected at the next dispatch opportunity. Resident affinity breaks ties only before the configured residence limit. Scheduling preserves the original enqueue time supplied by the durable queue.

Run the local acceptance subset with:

```sh
go test -race -count=20 ./internal/scheduler
```

Tests cover a two-drive, four-volume model for AT-016, including changer serialization, independent resident recall, fairness, stale observations and reverse-order buffer claims. Multi-node queue ownership, hardware command fencing, durable completion and the final numeric fairness bound depend on the HAL, DB and scheduling review and actual topology.
