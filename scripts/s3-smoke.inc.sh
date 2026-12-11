# Sourced by phase1-smoke.sh after both media are registered.
export CRYO_S3_ACCESS_KEY=cryo-lab CRYO_S3_SECRET_KEY=local-smoke-signing-key
read -r port_a port_b < <(python3 -c 'import socket; ss=[socket.socket(),socket.socket()]; [s.bind(("127.0.0.1",0)) for s in ss]; print(*(s.getsockname()[1] for s in ss))')
endpoint_a="http://127.0.0.1:$port_a/test-bucket/object.bin"
endpoint_b="http://127.0.0.1:$port_b/test-bucket/object.bin"
identity_a=$("$cli" job -id "$job_id" | python3 -c 'import json,sys; print(json.load(sys.stdin)["copies"][0]["volume_id"])')
identity_b=$("$cli" job -id "$job_id" | python3 -c 'import json,sys; print(json.load(sys.stdin)["copies"][1]["volume_id"])')
gateway_args=(-lab-http -bucket test-bucket -stage "$testdir/shared"
    -first-volume "$identity_a" -first-tape "$CRYO_TAPE_ONE"
    -second-volume "$identity_b" -second-tape "$CRYO_TAPE_TWO"
    -upload-quota 20971520 -recall-quota 20971520 -copy-overhead 1048576)
"$cli" s3 "${gateway_args[@]}" -listen "127.0.0.1:$port_a" >"$testdir/s3-a.log" 2>&1 &
gateway_a=$!
"$cli" s3 "${gateway_args[@]}" -listen "127.0.0.1:$port_b" >"$testdir/s3-b.log" 2>&1 &
gateway_b=$!
"$cli" worker "${placement[@]}" >"$testdir/s3-worker.log" 2>&1 &
worker=$!
for _ in {1..30}; do
    if curl -s -o /dev/null "$endpoint_a" && curl -s -o /dev/null "$endpoint_b"; then break; fi
    sleep 1
done
empty_sha=$(printf '' | sha256sum | cut -d ' ' -f 1)
received="$testdir/s3-body"
headers="$testdir/s3-headers"
signed_curl() {
    local method=$1 url=$2 digest=$3 idem=$4
    shift 4
    local -a sig
    mapfile -t sig < <(python3 - "$method" "$url" "$digest" "$idem" <<'PYTHON'
import datetime, hashlib, hmac, os, sys, urllib.parse

method, url, digest, idem = sys.argv[1:]
parts = urllib.parse.urlsplit(url)
stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
scope = stamp[:8] + "/us-east-1/s3/aws4_request"
headers = {"host": parts.netloc, "x-amz-date": stamp, "x-amz-content-sha256": digest}
if idem:
    headers["x-cryo-idempotency-key"] = idem
names = sorted(headers)
signing_headers = ";".join(names)
escape = lambda v: urllib.parse.quote(v, safe="")
query = "&".join(sorted(escape(k) + "=" + escape(v) for k,v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)))
canonical = "\n".join([method, parts.path, query, "".join(k+":"+headers[k]+"\n" for k in names), signing_headers, digest])
string = "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hashlib.sha256(canonical.encode()).hexdigest()
key = ("AWS4" + os.environ["CRYO_S3_SECRET_KEY"]).encode()
for part in scope.split("/"):
    key = hmac.digest(key, part.encode(), "sha256")
signature = hmac.new(key, string.encode(), "sha256").hexdigest()
print("Authorization: AWS4-HMAC-SHA256 Credential=" + os.environ["CRYO_S3_ACCESS_KEY"] + "/" + scope + ", SignedHeaders=" + signing_headers + ", Signature=" + signature)
for k in names:
    if k != "host":
        print(k+": "+headers[k])
PYTHON
)
    local -a args=()
    for header in "${sig[@]}"; do args+=(-H "$header"); done
    curl -sS "${args[@]}" "$@" "$url"
}
get_code() {
    curl -sS --max-time 6 -o "$received" -D "$headers" -w '%{http_code}' "$@"
}
signed_code() {
    signed_curl "$@" --max-time 6 -o "$received" -D "$headers" -w '%{http_code}'
}
[[ $(get_code "$endpoint_b") == 403 ]]
printf 'phase-1 gateway download payload\n' > "$testdir/s3-source"
s3_sha=$(sha256sum "$testdir/s3-source" | cut -d ' ' -f 1)
upload=(-T "$testdir/s3-source")
[[ $(signed_code PUT "$endpoint_b" "$empty_sha" rejected "${upload[@]}") == 400 ]]
grep -q BadDigest "$received"
[[ $(podman exec "$container" psql -At -c 'SELECT count(*) FROM cryophase1.s3_uploads') == 0 ]]
[[ -z $(find "$testdir/shared/uploads" -mindepth 1 -maxdepth 1 -print) ]]
[[ $(signed_curl PUT "$endpoint_a" "$s3_sha" one --max-time 45 -D "$testdir/put-headers" -o "$testdir/put-body" -w '%{http_code}' "${upload[@]}") == 200 ]]
version=$(awk 'BEGIN{IGNORECASE=1} tolower($1)=="x-amz-version-id:" {gsub("\r","",$2); print $2}' "$testdir/put-headers")
[[ -n "$version" ]]
[[ $(signed_code GET "$endpoint_b" "$empty_sha" "") == 403 ]]
grep -q 'InvalidObjectState' "$received"
[[ $(signed_code PUT "$endpoint_b" "$s3_sha" one "${upload[@]}") == 200 ]]
[[ $(podman exec "$container" psql -At -c 'SELECT count(*) FROM cryophase1.s3_uploads') == 1 ]]
printf '<RestoreRequest><Days>1</Days></RestoreRequest>' > "$testdir/request.xml"
xml_sha=$(sha256sum "$testdir/request.xml" | cut -d ' ' -f 1)
[[ $(signed_code POST "$endpoint_b?restore" "$xml_sha" "" --data-binary "@$testdir/request.xml") == 202 ]]
for _ in {1..30}; do
    if [[ $(signed_code GET "$endpoint_a?versionId=$version" "$empty_sha" "") == 200 ]]; then break; fi
    sleep 1
done
cmp "$received" "$testdir/s3-source"
grep -qi 'ongoing-request="false"' "$headers"
[[ $(signed_code GET "$endpoint_b?versionId=$version" "$empty_sha" "" -H 'Range: bytes=0-6') == 206 ]]
[[ $(cat "$received") == 'phase-1' ]]
printf 'S3 upload, restore and Range passed while independent WAL archive was interrupted.\n'

mp_a="${endpoint_a%/*}/multipart.bin"
mp_b="${endpoint_b%/*}/multipart.bin"
[[ $(signed_code POST "$mp_a?uploads" "$empty_sha" "" -X POST) == 200 ]]
mp_id=$(python3 -c 'import sys,xml.etree.ElementTree as E; print(E.parse(sys.argv[1]).getroot().findtext("UploadId"))' "$received")
[[ -n "$mp_id" ]]
head -c 5242880 /dev/urandom >"$testdir/mp-first"
printf 'replaced part' >"$testdir/mp-old"
printf 'final part' >"$testdir/mp-final"
put_part() {
    local no=$1 file=$2 dest=$3 digest
    digest=$(sha256sum "$file" | cut -d ' ' -f 1)
    [[ $(signed_code PUT "$dest?uploadId=$mp_id&partNumber=$no" "$digest" "" -T "$file") == 200 ]]
    awk 'tolower($1)=="etag:" {gsub("\r","",$2); print $2}' "$headers"
}
first_tag=$(put_part 1 "$testdir/mp-first" "$mp_a")
old_tag=$(put_part 2 "$testdir/mp-old" "$mp_a")
final_tag=$(put_part 2 "$testdir/mp-final" "$mp_b")
[[ "$old_tag" != "$final_tag" ]]
part_state=$(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.multipart_parts WHERE upload_id='$mp_id' AND state='CURRENT'")
[[ "$part_state" == 2 ]]
cat "$testdir/mp-first" "$testdir/mp-final" >"$testdir/mp-source"
printf '<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part><Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>' "$first_tag" "$old_tag" >"$testdir/mp-conflict.xml"
conflict_sha=$(sha256sum "$testdir/mp-conflict.xml" | cut -d ' ' -f 1)
[[ $(signed_code POST "$mp_a?uploadId=$mp_id" "$conflict_sha" "" --data-binary "@$testdir/mp-conflict.xml") == 400 ]]
grep -q InvalidPart "$received"
sed "s/$old_tag/$final_tag/" "$testdir/mp-conflict.xml" >"$testdir/mp-complete.xml"
complete_sha=$(sha256sum "$testdir/mp-complete.xml" | cut -d ' ' -f 1)
kill -TERM "$worker"
wait "$worker"
worker=
set +e
signed_curl POST "$mp_a?uploadId=$mp_id" "$complete_sha" "" --max-time 4     -o "$testdir/mp-original-body" --data-binary "@$testdir/mp-complete.xml" 2>"$testdir/mp-original-error"
mp_timeout=$?
set -e
[[ "$mp_timeout" == 28 ]]
[[ $(signed_code HEAD "$mp_b" "$empty_sha" "" -I) == 404 ]]
[[ $(signed_code POST "$mp_b?uploadId=$mp_id" "$conflict_sha" "" --data-binary "@$testdir/mp-conflict.xml") == 409 ]]
[[ ! -e "$testdir/shared/uploads/$mp_id" ]]
[[ $(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.multipart_parts WHERE upload_id='$mp_id' AND state='FROZEN'") == 2 ]]
"$cli" worker "${placement[@]}" >"$testdir/s3-worker-resumed.log" 2>&1 &
worker=$!
for _ in {1..30}; do
    if [[ $(signed_code HEAD "$mp_b" "$empty_sha" "" -I) == 200 ]]; then break; fi
    sleep 1
done
[[ $(signed_code POST "$mp_b?uploadId=$mp_id" "$complete_sha" "" --data-binary "@$testdir/mp-complete.xml") == 200 ]]
cp "$received" "$testdir/mp-completed.xml"
[[ $(signed_code POST "$mp_a?uploadId=$mp_id" "$complete_sha" "" --data-binary "@$testdir/mp-complete.xml") == 200 ]]
cmp "$received" "$testdir/mp-completed.xml"
[[ $(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.jobs WHERE id='$mp_id'") == 1 ]]
[[ $(signed_code POST "$mp_a?restore" "$xml_sha" "" --data-binary "@$testdir/request.xml") == 202 ]]
for _ in {1..30}; do
    [[ $(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.s3_restores WHERE object_id='$mp_id' AND expires IS NOT NULL") == 1 ]] && break
    sleep 1
done
for _ in {1..30}; do
    if [[ $(signed_code GET "$mp_b?versionId=$mp_id" "$empty_sha" "") == 200 ]]; then break; fi
    sleep 1
done
cmp "$received" "$testdir/mp-source"
printf 'S3 Multipart: replacement, frozen manifest, timeout, cross-instance retry and recall verified.\n'

# Finish the data writes first, then interrupt the synchronous publication wait.
# Keep the old version downloadable and the new version's staged bytes pinned.
kill -TERM "$worker"
wait "$worker"
worker=
printf 'an unpublished overwrite\n' > "$testdir/s3-overwrite"
new_sha=$(sha256sum "$testdir/s3-overwrite" | cut -d ' ' -f 1)
set +e
signed_curl PUT "$endpoint_a" "$new_sha" overwrite --max-time 4     -o "$testdir/overwrite-body" -T "$testdir/s3-overwrite" 2>"$testdir/overwrite-error"
put_timeout=$?
set -e
[[ "$put_timeout" == 28 ]]
new_id=$(podman exec "$container" psql -At -c "SELECT id FROM cryophase1.s3_uploads WHERE request_key='overwrite' AND stage='ADMITTED'")
[[ -n "$new_id" ]]
stage_path="$testdir/shared/uploads/$new_id"
test -f "$stage_path"
"$cli" copy "${shallow[@]}" -id "$new_id" -copy 1 -source "$stage_path" -sha256 "$new_sha"
"$cli" copy "${deep[@]}" -id "$new_id" -copy 2 -source "$stage_path" -sha256 "$new_sha"
"$cli" catalog "${shallow[@]}" -id "$new_id" -copy 1
"$cli" catalog "${deep[@]}" -id "$new_id" -copy 2
[[ $("$cli" status -id "$new_id") == *'"protected":true'* ]]
cancel_sync_publish() {
    local object=$1 log=$2 pending_pid
    receiver=$(podman exec "$container" psql -p 5433 -At -c 'SELECT pid FROM pg_stat_wal_receiver')
[[ -n "$receiver" ]]
podman exec "$container" kill -STOP "$receiver"
CRYO_PRIMARY_DSN="${CRYO_PRIMARY_DSN}&application_name=cryo-unknown-probe"     "$cli" protect -id "$object" >"$log" 2>&1 &
probe=$!
for _ in {1..30}; do
    pending_pid=$(podman exec "$container" psql -At -c "SELECT pid FROM pg_stat_activity WHERE application_name='cryo-unknown-probe' AND wait_event='SyncRep'")
    [[ -n "$pending_pid" ]] && break
    sleep .1
done
[[ -n "$pending_pid" ]]
[[ $(podman exec "$container" psql -At -c "SELECT pg_cancel_backend($pending_pid)") == t ]]
if wait "$probe"; then echo 'canceled synchronous wait was incorrectly confirmed' >&2; exit 1; fi
probe=
grep -q 'synchronous commit outcome requires verification' "$log"
}
resume_sync() {
    podman exec "$container" kill -CONT "$receiver"
    receiver=
}
cancel_sync_publish "$new_id" "$testdir/unknown.log"
pending_publication=$(podman exec "$container" psql -At -c "SELECT publication FROM cryophase1.objects WHERE id='$new_id'")
[[ -n "$pending_publication" ]]
[[ $(signed_code GET "$endpoint_b" "$empty_sha" "") == 200 ]]
cmp "$received" "$testdir/s3-source"
[[ $(signed_code HEAD "$endpoint_a?versionId=$new_id" "$empty_sha" "" -I) == 404 ]]
test -f "$stage_path"
[[ $(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.sync_confirmations WHERE kind='publication' AND subject='$new_id' AND confirmed_at IS NOT NULL") == 0 ]]
resume_sync
[[ $(signed_code PUT "$endpoint_b" "$new_sha" overwrite -T "$testdir/s3-overwrite") == 200 ]]
[[ $(podman exec "$container" psql -At -c "SELECT publication FROM cryophase1.objects WHERE id='$new_id'") == "$pending_publication" ]]
[[ $(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.jobs WHERE id='$new_id'") == 1 ]]
for _ in {1..20}; do
    if [[ ! -e "$stage_path" ]]; then break; fi
    sleep 1
done
test ! -e "$stage_path"
[[ $(signed_code GET "$endpoint_b" "$empty_sha" "") == 403 ]]
[[ $(signed_code GET "$endpoint_a?versionId=$version" "$empty_sha" "") == 200 ]]
cmp "$received" "$testdir/s3-source"
printf 'Canceled synchronous COMMIT left the previous version visible and staging intact; retry published the same record.\n'

# Exercise an upstream operation independently of S3 upload admission.
bound_id=$(cat /proc/sys/kernel/random/uuid)
printf 'bound upstream snapshot\n' > "$testdir/upstream"
bound_sha=$(sha256sum "$testdir/upstream" | cut -d ' ' -f 1)
bound_request=(-id "$bound_id" -source "$testdir/upstream" -sha256 "$bound_sha" -budget 1048576
    -receipt-principal "$CRYO_S3_ACCESS_KEY" -source-instance loongstore-lab
    -source-key 'docs/report.csv' -source-version 'snapshot:42' -archive-bucket test-bucket
    -archive-key 'bound/report.csv' "${placement[@]}")
"$cli" enqueue "${bound_request[@]}"
"$cli" enqueue "${bound_request[@]}"
expect_failure 'different receipt binding' "$cli" enqueue "${bound_request[@]}" -source-version 'snapshot:43'
receipt_a="${endpoint_a%/*}?cryo-receipt=$bound_id"
receipt_b="${endpoint_b%/*}?cryo-receipt=$bound_id"
assert_progress() {
    local expected_first=$1 expected_protected=$2
    [[ $(signed_code GET "$receipt_a" "$empty_sha" "") == 202 ]]
    python3 - "$received" "$expected_first" "$expected_protected" <<'PYTHON'
import json, sys
r=json.load(open(sys.argv[1]))
assert r["status"]=="IN_PROGRESS" and "receipt" not in r, r
assert r["first_copy_confirmed"]==(sys.argv[2]=="true"),r
assert r["protected"]==(sys.argv[3]=="true"),r
PYTHON
}
assert_progress false false
[[ $(get_code "$receipt_a") == 403 ]]
[[ $(signed_code GET "${endpoint_a%/test-bucket/*}/other-bucket?cryo-receipt=$bound_id" "$empty_sha" "") == 403 ]]
port_c=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
CRYO_S3_PRINCIPAL=another-archive-client "$cli" s3 "${gateway_args[@]}" -listen "127.0.0.1:$port_c" >"$testdir/s3-c.log" 2>&1 &
gateway_c=$!
receipt_c="http://127.0.0.1:$port_c/test-bucket?cryo-receipt=$bound_id"
for _ in {1..20}; do
    if curl -s -o /dev/null "$receipt_c"; then break; fi
    sleep 1
done
[[ $(signed_code GET "$receipt_c" "$empty_sha" "") == 404 ]]
"$cli" work "${shallow[@]}" -id "$bound_id"
assert_progress true false
"$cli" copy "${deep[@]}" -id "$bound_id" -copy 2 -source "$testdir/upstream" -sha256 "$bound_sha"
"$cli" catalog "${deep[@]}" -id "$bound_id" -copy 2
assert_progress true true

cancel_sync_publish "$bound_id" "$testdir/receipt-unknown.log"
[[ $(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.archive_receipts WHERE operation_id='$bound_id'") == 1 ]]
assert_progress true true
archive_url="${endpoint_a%/*}/bound/report.csv"
[[ $(signed_code HEAD "$archive_url" "$empty_sha" "" -I) == 404 ]]
resume_sync
for _ in {1..20}; do
    if [[ $(signed_code GET "$receipt_a" "$empty_sha" "") == 200 ]]; then break; fi
    sleep .2
done
cp "$received" "$testdir/archive-receipt.json"
python3 - "$testdir/archive-receipt.json" "$bound_id" "$bound_sha" "$(wc -c < "$testdir/upstream")" <<'PYTHON'
import json,sys
r=json.load(open(sys.argv[1]))
assert r["status"]=="SUCCEEDED" and r["first_copy_confirmed"] and r["protected"],r
assert r["receipt"]==dict(operation_id=sys.argv[2], source_instance="loongstore-lab",
    source_key="docs/report.csv",source_version="snapshot:42",archive_bucket="test-bucket",
    archive_key="bound/report.csv",archive_version_id=sys.argv[2],length=int(sys.argv[4]),
    sha256=sys.argv[3],protection_status="PROTECTED",target_copies=2,actual_copies=2),r
PYTHON
[[ $(signed_code GET "$receipt_b" "$empty_sha" "") == 200 ]]
cmp "$received" "$testdir/archive-receipt.json"
"$cli" protect -id "$bound_id"
[[ $(signed_code GET "$receipt_b" "$empty_sha" "") == 200 ]]
cmp "$received" "$testdir/archive-receipt.json"
[[ $(signed_code HEAD "$archive_url" "$empty_sha" "" -I) == 200 ]]
grep -qi "x-amz-version-id: $bound_id" "$headers"
[[ $(podman exec "$container" psql -At -c "SELECT count(*) FROM cryophase1.archive_receipts WHERE operation_id='$bound_id'") == 1 ]]
printf 'Archive receipt authorization, progress, unknown commit, and stable retry verified.\n'

# Changing the current source at the same path cannot change the receipt or
# the bytes archived under the old source version.
cp "$testdir/upstream" "$testdir/expected-upstream"
printf 'replacement at the same path\n' > "$testdir/upstream"
[[ $(signed_code GET "$receipt_b" "$empty_sha" "") == 200 ]]
cmp "$received" "$testdir/archive-receipt.json"
[[ $(signed_code POST "$archive_url?restore&versionId=$bound_id" "$xml_sha" "" --data-binary "@$testdir/request.xml") == 202 ]]
"$cli" recall-work "${shallow[@]}"
for _ in {1..20}; do
    if [[ $(signed_code GET "$archive_url?versionId=$bound_id" "$empty_sha" "") == 200 ]]; then break; fi
    sleep .2
done
cmp "$received" "$testdir/expected-upstream"
printf 'Bound archive version remained readable after the upstream path was replaced.\n'

if [[ -n ${CRYO_NFS_TEST_ROOT:-} ]]; then
    source "$(dirname "$0")/dxn-nfs-smoke.inc.sh"
fi

if [[ -n ${CRYO_DXN_BATCH_ROOT:-} ]]; then
    source "$(dirname "$0")/dxn-directory-smoke.inc.sh"
fi

if [[ -n ${CRYO_DXN_TRANSFER_ROOT:-} ]]; then
    source "$(dirname "$0")/dxn-policy-transfer-smoke.inc.sh"
fi
