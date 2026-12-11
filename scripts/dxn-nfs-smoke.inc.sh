# The upstream operator owns writes to this disposable fixture. This process
# reads only from the NFS export mounted in CRYO_NFS_TEST_ROOT.
: "${CRYO_NFS_TEST_ROOT:?}" "${CRYO_NFS_TEST_EXPORT:?}" "${CRYO_NFS_TEST_PREFIX:?}" "${CRYO_NFS_REPLACE_HOOK:?}"
nfs_id=$(cat /proc/sys/kernel/random/uuid)
nfs_version_path="$CRYO_NFS_TEST_PREFIX/versions/v1"
nfs_source_key="$CRYO_NFS_TEST_PREFIX/live/report.dat"
nfs_export="$CRYO_NFS_TEST_EXPORT"
fixture="$CRYO_NFS_TEST_ROOT/$nfs_version_path"
cmp "$fixture" "$CRYO_NFS_TEST_ROOT/$nfs_source_key"
nfs_sha=$(sha256sum "$fixture" | cut -d ' ' -f 1)
nfs_length=$(wc -c < "$fixture")
nfs_req=(-id "$nfs_id" -sha256 "$nfs_sha" -budget 1048576 "${placement[@]}"
    -receipt-principal "$CRYO_S3_ACCESS_KEY" -source-instance dxn-hyy-data1
    -source-key "$nfs_source_key" -source-version v1 -archive-bucket test-bucket
    -archive-key dxn/report.dat -nfs-root "$CRYO_NFS_TEST_ROOT"
    -nfs-export "$nfs_export" -nfs-version-path "$nfs_version_path")
expect_failure 'expected read-only NFS export' "$cli" enqueue-nfs "${nfs_req[@]}" -nfs-export "$nfs_export-wrong"
expect_failure 'distinct relative paths' "$cli" enqueue-nfs "${nfs_req[@]}" -nfs-version-path "$nfs_source_key"
"$cli" enqueue-nfs "${nfs_req[@]}"
"$cli" enqueue-nfs "${nfs_req[@]}"
nfs_receipt="${endpoint_a%/*}?cryo-receipt=$nfs_id"
"$cli" work "${shallow[@]}" -id "$nfs_id"
[[ $(signed_code GET "$nfs_receipt" "$empty_sha" "") == 202 ]]
python3 - "$received" <<'PYTHON'
import json,sys
r=json.load(open(sys.argv[1]))
assert r["first_copy_confirmed"] and not r["protected"] and "receipt" not in r,r
PYTHON
"$CRYO_NFS_REPLACE_HOOK" "$CRYO_NFS_TEST_PREFIX"
for _ in {1..10}; do
    if ! cmp -s "$fixture" "$CRYO_NFS_TEST_ROOT/$nfs_source_key"; then break; fi
    sleep 1
done
[[ $(sha256sum "$fixture" | cut -d ' ' -f 1) == "$nfs_sha" ]]
current_sha=$(sha256sum "$CRYO_NFS_TEST_ROOT/$nfs_source_key" | cut -d ' ' -f 1)
[[ "$current_sha" != "$nfs_sha" ]]
"$cli" work "${deep[@]}" -id "$nfs_id" -copy 2
[[ $(signed_code GET "$nfs_receipt" "$empty_sha" "") == 200 ]]
cp "$received" "$testdir/dxn-nfs-receipt.json"
[[ $(signed_code GET "${endpoint_b%/*}?cryo-receipt=$nfs_id" "$empty_sha" "") == 200 ]]
cmp "$received" "$testdir/dxn-nfs-receipt.json"
python3 - "$received" "$nfs_id" "$nfs_source_key" "$nfs_sha" "$nfs_length" "$current_sha" <<'PYTHON'
import json,sys
r=json.load(open(sys.argv[1]))
assert r["status"]=="SUCCEEDED" and r["protected"],r
receipt=r["receipt"]
assert (receipt["source_instance"],receipt["source_key"],receipt["source_version"])==("dxn-hyy-data1",sys.argv[3],"v1"),r
assert receipt["archive_version_id"]==sys.argv[2] and receipt["operation_id"]==sys.argv[2],r
assert receipt["length"]==int(sys.argv[5]) and receipt["sha256"]==sys.argv[4],r
# Upstream-side matching: a replacement at the same logical path is not
# eligible under the earlier receipt, even if the source key is identical.
def matches(version,sha):
    return (version,sha)==(receipt["source_version"],receipt["sha256"])
assert matches("v1",sys.argv[4]) and not matches("v2",sys.argv[6])
PYTHON
"$cli" recall "${deep[@]}" -id "$nfs_id" -copy 2 -out "$testdir/dxn-nfs-recalled"
cmp "$fixture" "$testdir/dxn-nfs-recalled"
test -f "$CRYO_NFS_TEST_ROOT/$nfs_source_key"
printf 'DXN NFS: both copies used v1, cross-gateway receipt reused, current v2 ineligible under v1 receipt.\n'
