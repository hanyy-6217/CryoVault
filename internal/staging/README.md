# CV-008 local Staging admission

For the isolated single-owner path, initialize one Budget for the directory and reserve space for a stable operation ID before reading the payload. A tenant limit counts both live byte charges and active reservations. Upload, recall, and replica reservations can borrow headroom above each class's guaranteed allocation, up to the class's hard limit. Borrowing respects the remaining guarantees of other classes. Ordinary admission caps at the high watermark and resumes after usage falls to the low watermark. A separate recovery principal can continue within its recovery reserve.

A caller with an expected SHA-256 and length can call StageVerified. The tentative file stays within the reservation, including when input is oversized. A failure retains the byte charge and binds a retry to the original receipt. A successful local file sync converts the reservation to a charge for the actual bytes and releases its concurrent slot. Replaying that receipt rechecks the stored file without reading the input stream or allocating a second candidate. If the file is missing or corrupt, the retry reports an error and keeps its capacity charge. Cancel handles reservations that have never started writing. Once a write has started, ConfirmReleased requires the caller's independent evidence that capacity can be released. Deletion of published data belongs to the ownership layer.

Each Staging write keeps file creation, publication, candidate cleanup and directory sync on one open directory. If the configured path resolves to a different directory during the write, the call reports an error. When replacement is detected after publication, the already published file is retained for reconciliation.

The local ledger starts with the capacity available to its owner. Preexisting files, disk accounting, restart recovery and fencing across processes need a durable authority before deployment. Shared Staging, multipart response mapping and physical GC remain at their respective review gates.

```sh
go test -race ./internal/staging
```

This test covers the local admission cases of AT-013, AT-015 and AT-054. Multipart, shared backend durability, S3 backpressure mapping and hardware portions use the full acceptance plan.

For the local process-failure subcase of AT-011, run `go test -race -count=10 ./internal/staging -run '^TestStageProcessRestart$'`. The test kills one process after file and directory sync, and another while input is incomplete. It then verifies the durable receipt and checks that tentative bytes remain separate from published content. Shared-storage and host power-loss tests require their own evidence.
