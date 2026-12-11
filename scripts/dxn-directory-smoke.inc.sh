: "${CRYO_DXN_BATCH_ROOT:?}" "${CRYO_DXN_BATCH_EXPORT:?}" "${CRYO_DXN_BATCH_DIR:?}"
: "${CRYO_DXN_BATCH_NAME:?}" "${CRYO_DXN_BATCH_INODE:?}" "${CRYO_DXN_BATCH_SNAP_ID:?}" "${CRYO_DXN_BATCH_MUTATE_HOOK:?}"

batch_id=$(cat /proc/sys/kernel/random/uuid)
other_batch_id=$(cat /proc/sys/kernel/random/uuid)
batch_scope=(-id "$batch_id" -receipt-principal "$CRYO_S3_ACCESS_KEY")
batch_create=(-receipt-principal "$CRYO_S3_ACCESS_KEY" -source-instance dxn-hyy-data1
    -nfs-root "$CRYO_DXN_BATCH_ROOT" -nfs-export "$CRYO_DXN_BATCH_EXPORT" -source-dir "$CRYO_DXN_BATCH_DIR"
    -snapshot-name "$CRYO_DXN_BATCH_NAME" -snapshot-inode "$CRYO_DXN_BATCH_INODE" -snapshot-id "$CRYO_DXN_BATCH_SNAP_ID"
    -idempotency-key "$batch_id" -archive-bucket test-bucket -archive-prefix batch/ -overhead 1048576)
batch_sql() {
    podman exec "$container" psql -v ON_ERROR_STOP=1 -Atq -c "$1"
}
batch_snapshot="$CRYO_DXN_BATCH_ROOT/$CRYO_DXN_BATCH_DIR/.snap/$CRYO_DXN_BATCH_NAME"
expect_failure 'snapshot directory inode does not match' "$cli" batch-create "${batch_create[@]}" -id "$batch_id" -snapshot-inode 1
"$cli" batch-create "${batch_create[@]}" -id "$batch_id" > "$testdir/dxn-frozen.json"
expect_failure 'different frozen request' "$cli" batch-create "${batch_create[@]}" -id "$other_batch_id" -archive-prefix different/
expect_failure 'no rows' "$cli" batch-status -id "$batch_id" -receipt-principal another-principal

# Restrict just the later volume in the lock order so a failure tests rollback
# of the earlier reservation as well. Add/remove a fixture reservation only in
# this disposable PostgreSQL database.
batch_later=$(batch_sql "SELECT max(volume_id) FROM cryophase1.media")
batch_room=$(batch_sql "SELECT total_bytes-maintenance_bytes-reserved_bytes-charged_bytes
    FROM cryophase1.media WHERE volume_id='$batch_later'")
(( batch_room > 2097252 ))
batch_pressure=$(( batch_room - 1572864 ))
batch_sql "UPDATE cryophase1.media SET reserved_bytes=reserved_bytes+$batch_pressure WHERE volume_id='$batch_later'"
batch_before=$(batch_sql "SELECT string_agg(reserved_bytes::text,',' ORDER BY volume_id) FROM cryophase1.media")
"$cli" batch-resume "${batch_scope[@]}" "${placement[@]}" > "$testdir/dxn-partial.json"
batch_after=$(batch_sql "SELECT string_agg(reserved_bytes::text,',' ORDER BY volume_id) FROM cryophase1.media")
read -r batch_first batch_first_bytes < <(python3 - "$testdir" "$batch_id" "$CRYO_DXN_BATCH_INODE" "$CRYO_DXN_BATCH_SNAP_ID" <<'PY'
import json, pathlib, sys
base=pathlib.Path(sys.argv[1])
frozen=json.loads((base/"dxn-frozen.json").read_text())
partial=json.loads((base/"dxn-partial.json").read_text())
assert frozen["batch_id"]==partial["batch_id"]==sys.argv[2]
assert frozen["policy_version"]==partial["policy_version"]=="phase1-dual-v1"
assert frozen["snapshot_version"]==partial["snapshot_version"]==f"dxn:{sys.argv[3]}:{sys.argv[4]}"
a,b=partial["entries"]
assert a["archive_key"]=="batch/a.txt" and a["state"]=="ADMITTED",partial
assert b["archive_key"]=="batch/b.txt" and b["state"]=="PENDING" and "operation_id" not in b,partial
assert "insufficient reservable tape capacity" in b["reason"],b
assert all(e["state"]=="PENDING" and "operation_id" not in e for e in frozen["entries"]),frozen
print(a["operation_id"],a["length"])
PY
)
python3 - "$batch_before" "$batch_after" "$batch_first_bytes" <<'PY'
import sys
before,after=(list(map(int,v.split(","))) for v in sys.argv[1:3])
assert [b-a for a,b in zip(before,after)]==[int(sys.argv[3])+1048576]*2,(before,after)
PY
batch_pending=$(batch_sql "SELECT operation_id FROM cryophase1.directory_batch_entries WHERE batch_id='$batch_id' AND NOT admitted")
[[ $(batch_sql "SELECT count(*) FROM cryophase1.jobs WHERE id='$batch_pending'") == 0 ]]
[[ $(signed_code GET "${endpoint_a%/*}?cryo-receipt=$batch_pending" "$empty_sha" "") == 404 ]]
expect_failure 'still depends on the snapshot' "$cli" batch-release "${batch_scope[@]}"

"$CRYO_DXN_BATCH_MUTATE_HOOK" "$CRYO_DXN_BATCH_DIR"
! cmp -s "$batch_snapshot/b.txt" "$CRYO_DXN_BATCH_ROOT/$CRYO_DXN_BATCH_DIR/b.txt"
test -f "$CRYO_DXN_BATCH_ROOT/$CRYO_DXN_BATCH_DIR/c.txt"
test ! -e "$batch_snapshot/c.txt"
"$cli" batch-create "${batch_create[@]}" -id "$other_batch_id" > "$testdir/dxn-dedup.json"
cmp "$testdir/dxn-partial.json" "$testdir/dxn-dedup.json"
batch_sql "UPDATE cryophase1.media SET reserved_bytes=reserved_bytes-$batch_pressure WHERE volume_id='$batch_later'"

# End the synchronous wait for the newly admitted entry. The primary sees the
# transaction locally, but the API must report uncertainty until verified.
receiver=$(podman exec "$container" psql -p 5433 -At -c 'SELECT pid FROM pg_stat_wal_receiver')
[[ -n "$receiver" ]]
podman exec "$container" kill -STOP "$receiver"
CRYO_PRIMARY_DSN="${CRYO_PRIMARY_DSN}&application_name=cryo-batch-unknown" \
    "$cli" batch-resume "${batch_scope[@]}" "${placement[@]}" >"$testdir/dxn-batch-unknown.log" 2>&1 &
probe=$!
for _ in {1..30}; do
    batch_backend=$(batch_sql "SELECT pid FROM pg_stat_activity WHERE application_name='cryo-batch-unknown' AND wait_event='SyncRep'")
    [[ -n "$batch_backend" ]] && break
    sleep .1
done
[[ -n "$batch_backend" ]]
[[ $(batch_sql "SELECT pg_cancel_backend($batch_backend)") == t ]]
if wait "$probe"; then echo 'canceled batch admission was incorrectly confirmed' >&2; exit 1; fi
probe=
grep -q 'synchronous commit outcome requires verification' "$testdir/dxn-batch-unknown.log"
[[ $(batch_sql "SELECT count(*) FROM cryophase1.jobs WHERE id='$batch_pending'") == 1 ]]
expect_failure 'synchronous commit outcome requires verification' "$cli" batch-status "${batch_scope[@]}"
resume_sync
for _ in {1..30}; do
    if "$cli" batch-status "${batch_scope[@]}" >"$testdir/dxn-status-after-sync.json" 2>/dev/null; then break; fi
    sleep .2
done
"$cli" batch-resume "${batch_scope[@]}" "${placement[@]}" > "$testdir/dxn-resumed.json"
python3 - "$testdir/dxn-resumed.json" "$batch_id" "$batch_first" "$batch_pending" <<'PY'
import json,sys
r=json.load(open(sys.argv[1]))
assert r["batch_id"]==sys.argv[2],r
assert [(x["archive_key"],x["state"],x["operation_id"]) for x in r["entries"]]==[
    ("batch/a.txt","ADMITTED",sys.argv[3]), ("batch/b.txt","ADMITTED",sys.argv[4])],r
PY
cmp "$testdir/dxn-status-after-sync.json" "$testdir/dxn-resumed.json"
for object in "$batch_first" "$batch_pending"; do
    "$cli" work "${shallow[@]}" -id "$object"
    [[ $(signed_code GET "${endpoint_a%/*}?cryo-receipt=$object" "$empty_sha" "") == 202 ]]
    "$cli" work "${deep[@]}" -id "$object" -copy 2
    [[ $(signed_code GET "${endpoint_b%/*}?cryo-receipt=$object" "$empty_sha" "") == 200 ]]
    cp "$received" "$testdir/dxn-receipt-$object.json"
    "$cli" recall "${deep[@]}" -id "$object" -copy 2 -out "$testdir/dxn-recalled-$object"
done
cmp "$testdir/dxn-recalled-$batch_first" "$batch_snapshot/a.txt"
cmp "$testdir/dxn-recalled-$batch_pending" "$batch_snapshot/b.txt"
python3 - "$testdir" "$batch_pending" "$CRYO_DXN_BATCH_INODE" "$CRYO_DXN_BATCH_SNAP_ID" <<'PY'
import json, pathlib, sys
receipt=json.loads((pathlib.Path(sys.argv[1])/f"dxn-receipt-{sys.argv[2]}.json").read_text())["receipt"]
assert receipt["source_version"]==f"dxn:{sys.argv[3]}:{sys.argv[4]}" and receipt["source_key"].endswith("/b.txt"),receipt
PY
"$cli" batch-release "${batch_scope[@]}" > "$testdir/dxn-released.json"
grep -q '"snapshot_reference_released":true' "$testdir/dxn-released.json"
test -e "$batch_snapshot/b.txt"
printf 'DXN native snapshot batch: frozen manifest, partial reservations, uncertain admission, same-batch resume, authorized receipt and recall verified.\n'
