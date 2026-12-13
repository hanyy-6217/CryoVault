# CV-008 local Staging admission

For the isolated single-owner path, initialize one Budget for the directory and reserve space for a stable operation ID before reading the payload. A tenant limit counts both live byte charges and active reservations. Upload, recall, and replica reservations can borrow headroom above each class's guaranteed allocation, up to the class's hard limit. Borrowing respects the remaining guarantees of other classes. Ordinary admission caps at the high watermark and resumes after usage falls to the low watermark. A separate recovery principal can continue within its recovery reserve.

## Read-only budget observation

```sh
cryovaultctl staging status --directory "$staging_dir"
cryovaultctl staging status --directory "$staging_dir" --format prometheus
go test -race ./cmd/cryovaultctl -run TestStagingStatus
```

The CLI validates one visible ledger snapshot and reports configured capacity, watermarks, latched throttling and aggregate charges, guarantees, ceilings and borrowed bytes for the four fixed classes. Charges include active reservations and staged receipts. They represent the local logical budget. Filesystem space, unaccounted files and shared storage health require separate observations. The reader can run alongside the owner. It takes no ownership lock, does not sync the directory and returns a nonzero exit with no report if the ledger is missing, invalid or replaced while being read. The result is for monitoring only. Use the authoritative paths for admission, recovery and GC decisions.

## Signed S3 PUT backpressure in the isolated gateway

Build the budget fixture and run the probe with the [S3 Python dependencies](../../tests/poc_s3/requirements.txt) and the native FoundationDB 7.4.8 client and binaries.

```sh
out=$(mktemp -d)
go build -o "$out/budget-bridge" ./tests/poc_s3/budget_bridge
LD_LIBRARY_PATH="$release" python3.11 -m tests.poc_s3.staging_pressure "$release" "$out/budget-bridge"
```

The probe authenticates the signed headers, reserves Staging capacity and only then reads the PUT payload. Exhausting each ordinary class's borrowing headroom makes a signed PUT return `503 SlowDown`. A client that sends headers alone receives the same status before transmitting its payload. Invalid signatures cannot reserve bytes. With capacity available, an invalid payload hash returns `BadDigest` and the unused reservation is released. The successful retry stages bytes and verifies the receipt before writing the isolated FoundationDB object record. GET and an independent read of the Go Staging blob verify the same bytes. The three class holds are fixture reservations.

## Signed RestoreObject admission

Reuse the same Go budget fixture with the directory-backed media probe.

```sh
LD_LIBRARY_PATH="$release" python3.11 -m tests.poc_s3.restore_pressure "$release" "$out/budget-bridge"
```

`RestoreObject` reserves recall capacity before publishing `RUNNING` or starting a reader. At capacity it returns `503 SlowDown`. After capacity is restored, two requests race for the same object. The request whose transaction receives native FDB conflict `1020` releases its unused reservation. The other starts one reader. A request for a running recall returns `RestoreAlreadyInProgress`; a repeat after `READY` returns 200 without another read or charge. Corruption detected before staging releases the unused charge, and another attempt can proceed once the fixture manifest is repaired. Ambiguous commits retain the reservation for reconciliation. The fixture uses local Staging and simulated media. Shared storage durability, ambiguous restart recovery, actual replication admission and physical tape remain separate acceptance items.

## Segmented replica admission

```sh
LD_LIBRARY_PATH="$release" python3.11 -m tests.poc5.replica_pressure "$release" "$out/budget-bridge"
```

The existing directory-backed single-drive fixture reserves local Staging before mounting its source. A blocked allocation leaves both volumes untouched and writes no FDB checkpoint. After a simulated interruption before checkpoint commit, reopening the Go budget retains the staged bytes and charge. A damaged staged copy blocks retry without a source mount. With the fixture bytes repaired, retry reuses the staged copy and validates the existing destination. Interruption after a later checkpoint commit keeps the checkpoint and the already charged bytes. After another reopen, already confirmed segments trigger no mounts. The final digest is published after both target segments are verified. The probe retains all staged and source data. Shared storage, real tape and release through the authoritative GC path remain separate acceptance items.

A caller with an expected SHA-256 and length can call StageVerified. The tentative file stays within the reservation, including when input is oversized. A failure retains the byte charge and binds a retry to the original receipt. A successful local file sync converts the reservation to a charge for the actual bytes and releases its concurrent slot. Replaying that receipt rechecks the stored file without reading the input stream or allocating a second candidate. If the file is missing or corrupt, the retry reports an error and keeps its capacity charge. Cancel handles reservations that have never started writing. Once a write has started, ConfirmReleased requires the caller's independent evidence that capacity can be released. Deletion of published data belongs to the ownership layer.

Each Staging write keeps file creation, publication, candidate cleanup and directory sync on one open directory. After directory sync, first publication and deduplication both check that the digest name still refers to the synced inode. A reused digest file is hashed and synced before acknowledgement. Receipt replay and directory inspection verify the existing file without syncing it. If the configured path resolves to a different directory during the write, the call reports an error. When replacement is detected after publication, the already published file is retained for reconciliation.

## Local restart-safe budget

Use `CreateDurableBudget` once on a dedicated empty Linux directory. Subsequent owners use `OpenDurableBudget` with the same configuration. Use `Close` to release ownership when no write is active. The owner locks the pinned local directory and the existing lock sidecar, so a sidecar replacement cannot admit another updated process. The sidecar lock coordinates with older processes while the marker is intact. All writes to that directory must go through its active durable budget. Durable operation IDs and tenant keys must be valid UTF-8 so they round-trip without aliasing in the JSON ledger. Reserve capacity for the ledger files and filesystem overhead outside the configured payload budget.

The ledger syncs the reservation before admission, the receipt and in-progress marker before input is read, and the settled charge after file and directory sync. It preserves tenant slots, watermark hysteresis and closed operation IDs across restarts. Reopening an interrupted or failed write preserves its full charge and receipt. If a source panics or exits its goroutine after receiving partial input, the owner clears the in-process writer flag while retaining that same uncertain state. For uncertain operations, `StageVerified` cannot consume input for that ID. `ConfirmReleased` requires independent caller evidence that releasing the charge is safe, including any candidate or published bytes left by the write. A ledger write failure rejects further budget mutations until the owner reopens and validates the persisted state. A missing ledger cannot be reopened or reinitialized in a previously claimed directory.

The in-memory `NewBudget` remains available for isolated callers. The local ledger rewrites a synced snapshot on each mutation and retains closed IDs, so its sizing and compaction require separate work. Cross-host ownership, power-loss acceptance, shared Staging, multipart response mapping and physical GC remain at their review gates.

```sh
go test -race ./internal/staging
```

This test covers the local admission cases of AT-013, AT-015 and AT-054. Multipart, shared backend durability, S3 backpressure mapping and hardware portions use the full acceptance plan.

For the local process-failure subcase of AT-011, run `go test -race -count=10 ./internal/staging -run '^TestStageProcessRestart$'`. The test kills one process after file and directory sync, and another while input is incomplete. It then verifies the durable receipt and checks that tentative bytes remain separate from published content. Shared-storage and host power-loss tests require their own evidence.


Run the local durable owner acceptance with `go test -race -count=20 ./internal/staging -run '^TestDurableBudget'`. It covers SIGKILL after one write settles while a second remains blocked mid-payload. Reopening the same ledger preserves the settled receipt and the other write’s full charge and concurrency slot. The suite also covers second-owner exclusion and failure after publishing data before settling the ledger.


For the post-rename boundary, run `go test -race ./internal/staging -run '^TestDurableBudget(AfterRenameSyncError|SIGKILLAfterRenameBeforeSync)$'`. The cases inject a directory-sync error and kill a child after the real atomic replacement, with the new record visible in both cases. The failed owner returns no receipt, and reopening must sync the directory before exposing the recovered charge or accepting a replay. Host power loss and loss of filesystem cache require separate acceptance.

Run `go test -race ./internal/staging -run '^TestDurableBudgetRejectsSnapshotChangesDuringDirectorySync$'` to verify snapshot identity at settlement and reopen. Both paths keep the corresponding snapshot file open across directory sync and then verify its bytes and published name. Replacing the name with a stale or byte-identical inode, or changing bytes in place during the sync, fails the operation. A settlement error leaves the owner requiring reconciliation. A reopened owner becomes available after the original snapshot is established and validated.


After `OpenDurableBudget`, a quiescent owner can call `InspectDirectory` to list closed, reserved, uncertain and settled operations with their byte charges and any observed published receipt. The report lists payload candidates, snapshot candidates and digest paths without a live reservation. Candidate names carry no operation identity. Matching published bytes leave an uncertain reservation and its charge in place. The inspection reads referenced payloads and compares the decoded on-disk snapshot with the owner's current ledger while holding the local owner mutex. A missing or malformed ledger, a replacement with stale state, or a snapshot that changes while read causes the inspection to return a ledger error and no report. It requires a dedicated directory using that owner and leaves files and ledger state intact.


Run `tests/staging/native-enospc.sh` to verify native Linux capacity failures on a 1 MiB tmpfs created in a private user and mount namespace. The payload test exhausts the backing filesystem after reserving 2 MiB of logical budget. Reopening retains the full uncertain reservation, preserves the existing receipt and permits an independent small write after candidate cleanup. The ledger test exhausts the same filesystem to exercise admission persistence. Reopening preserves the prior charge and permits the failed operation ID to be admitted when space is available. The runner requires Linux user namespaces, unshare, mount and Go race support.


Run `go test -race ./internal/staging -run '^TestDurableBudgetRetainsReleasedIDAfterOwnerLoss$'` for the local release handoff. A second owner verifies an isolated short-write fixture has no remaining candidate or published blob, records the release and is killed after snapshot replacement before directory sync. Successive owners recover and replay the release, preserve the closed operation ID, reuse its capacity and tenant slot for a new ID, and verify both live receipts. The previous owner cannot mutate the ledger after relinquishing ownership.
