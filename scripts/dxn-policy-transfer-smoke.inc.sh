: "${CRYO_DXN_TRANSFER_ROOT:?}" "${CRYO_DXN_TRANSFER_EXPORT:?}" "${CRYO_DXN_TRANSFER_DIR:?}"
: "${CRYO_DXN_TRANSFER_NAME:?}" "${CRYO_DXN_TRANSFER_INODE:?}" "${CRYO_DXN_TRANSFER_SNAP_ID:?}"
: "${CRYO_DXN_TRANSFER_HOOK:?}"
transfer_old=$(cat /proc/sys/kernel/random/uuid)
transfer_new=$(cat /proc/sys/kernel/random/uuid)
transfer_other=$(cat /proc/sys/kernel/random/uuid)
transfer_principal=(-receipt-principal "$CRYO_S3_ACCESS_KEY")
transfer_snapshot="$CRYO_DXN_TRANSFER_ROOT/$CRYO_DXN_TRANSFER_DIR/.snap/$CRYO_DXN_TRANSFER_NAME"
transfer_sql() {
    podman exec "$container" psql -v ON_ERROR_STOP=1 -Atq -c "$1"
}
"$cli" pool-create -id dxn-target -media-type ltfs -max-copy-bytes 1048576 -maintenance 1024
expect_failure 'pool placement rules are immutable' "$cli" pool-create -id dxn-target -media-type other -max-copy-bytes 1048576
expect_failure 'only ASYNC policy versions' "$cli" policy-create -id dxn-sync -first-pool phase1-default -second-pool phase1-default -mode SYNC_DUAL
"$cli" policy-create -id dxn-size-v1 -first-pool dxn-target
"$cli" pool-update -id dxn-target -accept-new-policies=false
"$cli" pool-show -id dxn-target | python3 -c 'import json,sys; p=json.load(sys.stdin); assert p["maintenance_bytes"]==1024 and not p["accepts_new_policies"],p'
expect_failure 'closed to new policies' "$cli" policy-create -id dxn-pool-retired-v2 -first-pool dxn-target
expect_failure 'foreign key constraint' "$cli" pool-delete -id dxn-target
expect_failure 'single-volume size limit: pool dxn-target' "$cli" enqueue "${shallow[@]}" -policy dxn-size-v1 \
    -id "$(cat /proc/sys/kernel/random/uuid)" -source "$transfer_snapshot/a.txt" \
    -sha256 "$(sha256sum "$transfer_snapshot/a.txt" | cut -d ' ' -f1)" -budget 1048577
expect_failure 'pool dxn-target' "$cli" enqueue "${shallow[@]}" -policy dxn-size-v1 \
    -id "$(cat /proc/sys/kernel/random/uuid)" -source "$transfer_snapshot/a.txt" \
    -sha256 "$(sha256sum "$transfer_snapshot/a.txt" | cut -d ' ' -f1)" -budget 1024
"$cli" policy-retire -id dxn-size-v1
"$cli" policy-delete -id dxn-size-v1
"$cli" pool-delete -id dxn-target
expect_failure 'cannot be reused' "$cli" pool-create -id dxn-target -media-type ltfs -max-copy-bytes 1048576

"$cli" policy-create -id dxn-dual-v1 -first-pool phase1-default -second-pool phase1-default
expect_failure 'policy placement is immutable' "$cli" policy-create -id dxn-dual-v1 -first-pool phase1-default
"$cli" policy-create -id dxn-single-v2 -first-pool phase1-default
"$cli" batch-create -id "$transfer_old" "${transfer_principal[@]}" -policy dxn-dual-v1 \
    -source-instance dxn-hyy-data1 -source-dir "$CRYO_DXN_TRANSFER_DIR" -nfs-root "$CRYO_DXN_TRANSFER_ROOT" \
    -nfs-export "$CRYO_DXN_TRANSFER_EXPORT" -snapshot-name "$CRYO_DXN_TRANSFER_NAME" \
    -snapshot-inode "$CRYO_DXN_TRANSFER_INODE" -snapshot-id "$CRYO_DXN_TRANSFER_SNAP_ID" \
    -archive-bucket test-bucket -archive-prefix transfer/ > "$testdir/transfer-frozen.json"

transfer_later=$(transfer_sql "SELECT max(volume_id) FROM cryophase1.media")
transfer_room=$(transfer_sql "SELECT total_bytes-maintenance_bytes-reserved_bytes-charged_bytes
    FROM cryophase1.media WHERE volume_id='$transfer_later'")
(( transfer_room > 2097252 ))
transfer_pressure=$(( transfer_room - 1572864 ))
transfer_sql "UPDATE cryophase1.media SET reserved_bytes=reserved_bytes+$transfer_pressure WHERE volume_id='$transfer_later'"
"$cli" batch-resume -id "$transfer_old" "${transfer_principal[@]}" "${placement[@]}" > "$testdir/transfer-partial.json"
transfer_first=$(python3 - "$testdir/transfer-partial.json" <<'PY'
import json,sys
b=json.load(open(sys.argv[1]))
assert b["policy_version"]=="dxn-dual-v1",b
a,z=b["entries"]
assert a["state"]=="ADMITTED" and a["archive_key"]=="transfer/a.txt",a
assert z["state"]=="PENDING" and z["archive_key"]=="transfer/b.txt" and "pool phase1-default" in z["reason"],z
print(a["operation_id"])
PY
)
transfer_old_pending=$(transfer_sql "SELECT operation_id FROM cryophase1.directory_batch_entries WHERE batch_id='$transfer_old' AND NOT admitted")
"$cli" policy-retire -id dxn-dual-v1
expect_failure 'foreign key constraint' "$cli" policy-delete -id dxn-dual-v1
"$CRYO_DXN_TRANSFER_HOOK" "$CRYO_DXN_TRANSFER_DIR"
! cmp -s "$transfer_snapshot/b.txt" "$CRYO_DXN_TRANSFER_ROOT/$CRYO_DXN_TRANSFER_DIR/b.txt"
test -f "$CRYO_DXN_TRANSFER_ROOT/$CRYO_DXN_TRANSFER_DIR/c.txt"
test ! -e "$transfer_snapshot/c.txt"

transfer_flags=(-id "$transfer_old" "${transfer_principal[@]}" -new-id "$transfer_new" -policy dxn-single-v2)
receiver=$(podman exec "$container" psql -p 5433 -At -c 'SELECT pid FROM pg_stat_wal_receiver')
[[ -n "$receiver" ]]
podman exec "$container" kill -STOP "$receiver"
CRYO_PRIMARY_DSN="${CRYO_PRIMARY_DSN}&application_name=cryo-transfer-unknown" \
    "$cli" batch-transfer "${transfer_flags[@]}" >"$testdir/dxn-transfer-unknown.log" 2>&1 &
probe=$!
for _ in {1..30}; do
    transfer_backend=$(transfer_sql "SELECT pid FROM pg_stat_activity WHERE application_name='cryo-transfer-unknown' AND wait_event='SyncRep'")
    [[ -n "$transfer_backend" ]] && break
    sleep .1
done
[[ -n "$transfer_backend" ]]
[[ $(transfer_sql "SELECT pg_cancel_backend($transfer_backend)") == t ]]
if wait "$probe"; then echo 'canceled transfer was incorrectly confirmed' >&2; exit 1; fi
probe=
grep -q 'synchronous commit outcome requires verification' "$testdir/dxn-transfer-unknown.log"
expect_failure 'synchronous commit outcome requires verification' "$cli" batch-resume -id "$transfer_old" "${transfer_principal[@]}" "${placement[@]}"
expect_failure 'synchronous commit outcome requires verification' "$cli" batch-status -id "$transfer_new" "${transfer_principal[@]}"
resume_sync
for _ in {1..30}; do
    if "$cli" batch-status -id "$transfer_new" "${transfer_principal[@]}" >/dev/null 2>&1; then break; fi
    sleep .2
done
"$cli" batch-transfer "${transfer_flags[@]}" > "$testdir/transfer-new-frozen.json"
"$cli" batch-transfer "${transfer_flags[@]}" > "$testdir/transfer-retry.json"
cmp "$testdir/transfer-new-frozen.json" "$testdir/transfer-retry.json"
expect_failure 'already been transferred' "$cli" batch-transfer "${transfer_flags[@]}" -new-id "$transfer_other"
transfer_sql "UPDATE cryophase1.media SET reserved_bytes=reserved_bytes-$transfer_pressure WHERE volume_id='$transfer_later'"
"$cli" batch-resume -id "$transfer_old" "${transfer_principal[@]}" "${placement[@]}" > "$testdir/transfer-old-final.json"
"$cli" batch-resume -id "$transfer_new" "${transfer_principal[@]}" "${shallow[@]}" > "$testdir/transfer-new-final.json"
transfer_second=$(python3 - "$testdir" "$transfer_old" "$transfer_new" "$transfer_first" <<'PY'
import json,pathlib,sys
d=pathlib.Path(sys.argv[1])
old=json.loads((d/"transfer-old-final.json").read_text())
new=json.loads((d/"transfer-new-final.json").read_text())
frozen=json.loads((d/"transfer-new-frozen.json").read_text())
assert old["batch_id"]==sys.argv[2] and old["closed"] and old["policy_version"]=="dxn-dual-v1",old
assert [(x["state"],x["archive_key"]) for x in old["entries"]]==[("ADMITTED","transfer/a.txt"),("TRANSFERRED","transfer/b.txt")],old
a,b=old["entries"]
assert a["operation_id"]==sys.argv[4] and b["transferred_to"]==sys.argv[3] and "operation_id" not in b,old
assert new["batch_id"]==sys.argv[3] and new["transferred_from"]==sys.argv[2] and new["policy_version"]=="dxn-single-v2",new
assert new["snapshot_version"]==old["snapshot_version"],new
assert len(new["entries"])==1 and len(frozen["entries"])==1,new
z=new["entries"][0]
assert frozen["entries"][0]["state"]=="PENDING"
assert z["state"]=="ADMITTED" and z["archive_key"]==b["archive_key"] and z["source_key"]==b["source_key"] and z["sha256"]==b["sha256"],z
print(z["operation_id"])
PY
)
[[ "$transfer_second" != "$transfer_old_pending" ]]
[[ $(transfer_sql "SELECT count(*) FROM cryophase1.jobs WHERE id='$transfer_old_pending'") == 0 ]]
[[ $(transfer_sql "SELECT count(*) FROM cryophase1.archive_bindings WHERE object_key LIKE 'transfer/%'") == 2 ]]
"$cli" batch-resume -id "$transfer_old" "${transfer_principal[@]}" "${placement[@]}" | cmp - "$testdir/transfer-old-final.json"
"$cli" batch-resume -id "$transfer_new" "${transfer_principal[@]}" "${shallow[@]}" | cmp - "$testdir/transfer-new-final.json"
"$cli" work "${shallow[@]}" -id "$transfer_first"
[[ $(signed_code GET "${endpoint_a%/*}?cryo-receipt=$transfer_first" "$empty_sha" "") == 202 ]]
"$cli" work "${deep[@]}" -id "$transfer_first" -copy 2
"$cli" work "${shallow[@]}" -id "$transfer_second"
expect_failure 'copy not admitted by this job policy' "$cli" work "${deep[@]}" -id "$transfer_second" -copy 2

for pair in "$transfer_first:2" "$transfer_second:1"; do
    transfer_object=${pair%:*}
    transfer_count=${pair#*:}
    [[ $(signed_code GET "${endpoint_b%/*}?cryo-receipt=$transfer_object" "$empty_sha" "") == 200 ]]
    python3 - "$received" "$transfer_count" <<'PY'
import json,sys
r=json.load(open(sys.argv[1]))["receipt"]
assert r["actual_copies"]==r["target_copies"]==int(sys.argv[2]),r
PY
done
[[ $(transfer_sql "SELECT policy_version FROM cryophase1.objects WHERE id='$transfer_first'") == dxn-dual-v1 ]]
[[ $(transfer_sql "SELECT policy_version FROM cryophase1.objects WHERE id='$transfer_second'") == dxn-single-v2 ]]
"$cli" recall "${shallow[@]}" -id "$transfer_second" -out "$testdir/dxn-transfer-recalled"
cmp "$testdir/dxn-transfer-recalled" "$transfer_snapshot/b.txt"
"$cli" batch-release -id "$transfer_old" "${transfer_principal[@]}" | grep -q '"snapshot_reference_released":true'
"$cli" batch-release -id "$transfer_new" "${transfer_principal[@]}" | grep -q '"snapshot_reference_released":true'
test -f "$transfer_snapshot/b.txt"
printf 'DXN policy transfer: only pending snapshot entries moved, source job retained its dual policy, successor used one copy, uncertain transfer retry did not duplicate jobs.\n'
