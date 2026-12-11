#!/usr/bin/env bash
set -euo pipefail

cli=${1:?usage: scripts/phase1-smoke.sh /path/to/cryophase1}
image=${CRYO_PG_IMAGE:-docker.io/library/postgres:17}
container=$(podman run -d --user postgres --stop-signal SIGTERM --entrypoint bash \
    -p 127.0.0.1::5432 -p 127.0.0.1::5433 -p 127.0.0.1::5434 "$image" -c 'trap "exit 0" TERM; while :; do sleep 1 & wait "$!"; done')
worker=
receiver=
probe=
gateway_a=
gateway_b=
gateway_c=
upload_pid=
cleanup() {
    if [[ -n "$receiver" ]]; then podman exec "$container" kill -CONT "$receiver" || true; fi
    if [[ -n "$probe" ]]; then kill -TERM "$probe" 2>/dev/null || true; wait "$probe" || true; fi
    for pid in "$upload_pid" "$gateway_a" "$gateway_b" "$gateway_c"; do
        if [[ -n "$pid" ]]; then kill -TERM "$pid" 2>/dev/null || true; wait "$pid" || true; fi
    done
    if [[ -n "$worker" ]]; then kill -TERM "$worker" 2>/dev/null || true; wait "$worker" || true; fi
    podman exec "$container" bash -c 'for role in witness sync primary; do
        dir="/tmp/pg-$role"
        if [[ -f "$dir/postmaster.pid" ]]; then pg_ctl -D "$dir" -m fast -t 5 stop; fi
    done' >/dev/null 2>&1 || true
    podman stop --time 2 "$container" >/dev/null
    podman rm "$container" >/dev/null
}
trap cleanup EXIT

podman exec -i "$container" bash -se <<'SETUP'
mkdir /tmp/pg-archive
touch /tmp/pg-ship
cat > /tmp/pg-archive-wal <<'ARCHIVE'
#!/bin/sh
set -eu
test -f /tmp/pg-ship
cp "$1" "/tmp/pg-archive/$2.incoming"
sync "/tmp/pg-archive/$2.incoming"
mv "/tmp/pg-archive/$2.incoming" "/tmp/pg-archive/$2"
sync -f /tmp/pg-archive
ARCHIVE
chmod 700 /tmp/pg-archive-wal
initdb -D /tmp/pg-primary --auth=trust --username=postgres --no-locale >/dev/null
echo 'host all all all trust' >> /tmp/pg-primary/pg_hba.conf
cat >> /tmp/pg-primary/postgresql.conf <<'PRIMARY'
listen_addresses = '*'
archive_mode = on
archive_command = '/tmp/pg-archive-wal "%p" "%f"'
wal_level = replica
PRIMARY
pg_ctl -D /tmp/pg-primary -l /tmp/pg-primary.log start >/dev/null
pg_basebackup -h 127.0.0.1 -D /tmp/pg-sync -R -X stream
echo "port = 5433" >> /tmp/pg-sync/postgresql.conf
echo "archive_mode = off" >> /tmp/pg-sync/postgresql.conf
echo "primary_conninfo = 'host=127.0.0.1 port=5432 user=postgres application_name=cryo_sync'" >> /tmp/pg-sync/postgresql.auto.conf
pg_ctl -D /tmp/pg-sync -l /tmp/pg-sync.log start >/dev/null
psql -v ON_ERROR_STOP=1 -c "ALTER SYSTEM SET synchronous_standby_names = 'cryo_sync'" >/dev/null
psql -v ON_ERROR_STOP=1 -c 'SELECT pg_reload_conf()' >/dev/null
SETUP

export CRYO_PRIMARY_DSN="postgresql://postgres@$(podman port "$container" 5432)/postgres?sslmode=disable"
for _ in {1..30}; do
    if "$cli" init; then break; fi
    sleep 1
done
"$cli" init

podman exec -i "$container" bash -se <<'WITNESS'
pg_basebackup -h 127.0.0.1 -D /tmp/pg-witness -X stream
pg_verifybackup /tmp/pg-witness
touch /tmp/pg-witness/standby.signal
cat >> /tmp/pg-witness/postgresql.conf <<'RECOVERY'
port = 5434
archive_mode = off
synchronous_standby_names = ''
primary_conninfo = ''
restore_command = 'cp /tmp/pg-archive/%f %p'
RECOVERY
pg_ctl -D /tmp/pg-witness -l /tmp/pg-witness.log start >/dev/null
unlink /tmp/pg-ship
WITNESS

testdir=$(mktemp -d)
if [[ -n ${CRYO_TEST_MOUNTS:-} ]]; then
    : "${CRYO_TAPE_ONE:?set the first dedicated LTFS barcode}"
    : "${CRYO_TAPE_TWO:?set the second dedicated LTFS barcode}"
    IFS=: read -r volume1 volume2 <<< "$CRYO_TEST_MOUNTS"
    testmode=()
else
    volume1="$testdir/tape1"
    volume2="$testdir/tape2"
    mkdir "$volume1" "$volume2"
    CRYO_TAPE_ONE=TEST0001
    CRYO_TAPE_TWO=TEST0002
    testmode=(-directory-test)
fi
id=$(cat /proc/sys/kernel/random/uuid)
source="$testdir/input"
out="$testdir/recalled"
head -c 16777216 /dev/urandom > "$source"
sha=$(sha256sum "$source" | cut -d ' ' -f 1)
first=(-id "$id" -copy 1 -mount "$volume1" -tape "$CRYO_TAPE_ONE" "${testmode[@]}")
second=(-id "$id" -copy 2 -mount "$volume2" -tape "$CRYO_TAPE_TWO" "${testmode[@]}")
assert_state() {
    local result
    result=$("$cli" status -id "$id")
    printf '%s\n' "$result"
    python3 -c 'import json,sys; s=json.loads(sys.argv[1]); assert [s[k] for k in ("first_copy_confirmed","protected","sync_published")] == [x=="true" for x in sys.argv[2:]], s' "$result" "$@"
}
expect_failure() {
    local expected=$1 result
    shift
    if result=$("$@" 2>&1); then
        printf 'expected failure: %s\n' "$*" >&2
        return 1
    fi
    printf '%s\n' "$result"
    [[ "$result" == *"$expected"* ]]
}
"$cli" copy "${first[@]}" -source "$source" -sha256 "$sha"
assert_state true false false
expect_failure 'both copies need durable on-volume catalogs' "$cli" protect -id "$id"
expect_failure 'replicas_object_id_tape_key' "$cli" copy "${first[@]}" -copy 2 -source "$source" -sha256 "$sha"
"$cli" copy "${second[@]}" -source "$source" -sha256 "$sha"
expect_failure 'both copies need durable on-volume catalogs' "$cli" protect -id "$id"
"$cli" catalog "${first[@]}"
"$cli" catalog "${second[@]}"
# Protection is a separate boundary before the synchronous publication write.
assert_state true true false
expect_failure 'object is not synchronously published' "$cli" recall "${first[@]}" -out "$out"
"$cli" protect -id "$id"
assert_state true true true
job_id=$(cat /proc/sys/kernel/random/uuid)
shallow=(-mount "$volume1" -tape "$CRYO_TAPE_ONE" "${testmode[@]}")
deep=(-mount "$volume2" -tape "$CRYO_TAPE_TWO" "${testmode[@]}")
placement=("${shallow[@]}" -second-mount "$volume2" -second-tape "$CRYO_TAPE_TWO")
"$cli" media "${shallow[@]}" -capacity 67108864 -maintenance 4194304
"$cli" media "${deep[@]}" -capacity 41943040 -maintenance 4194304
job_request=(-id "$job_id" -source "$source" -sha256 "$sha" -budget 20971520 "${placement[@]}")
"$cli" enqueue "${job_request[@]}"
"$cli" enqueue "${job_request[@]}"
another_id=$(cat /proc/sys/kernel/random/uuid)
expect_failure 'insufficient reservable tape capacity' "$cli" enqueue "${job_request[@]}" -id "$another_id"
accounting=$(podman exec "$container" psql -At -c "SELECT string_agg(reserved_bytes::text, ',' ORDER BY barcode) FROM cryophase1.media")
[[ "$accounting" == '20971520,20971520' ]]
assert_job() {
    "$cli" job -id "$job_id" | python3 -c 'import json,sys; j=json.load(sys.stdin); assert [c["stage"] for c in j["copies"]] == sys.argv[1:3],j; assert tuple(j["confirmation"][k] for k in ("first_copy_confirmed","protected","sync_published")) == tuple(x=="true" for x in sys.argv[3:]),j; print(j)' "$@"
}
assert_job RESERVED RESERVED false false false
"$cli" work "${shallow[@]}" -id "$job_id"
assert_job CATALOGED RESERVED true false false
"$cli" worker "${placement[@]}" >"$testdir/worker.log" 2>&1 &
worker=$!
for _ in {1..30}; do
    job_status=$("$cli" job -id "$job_id")
    if [[ "$job_status" == *'"sync_published":true'* ]]; then break; fi
    sleep 1
done
kill -TERM "$worker"
wait "$worker"
worker=
assert_job CATALOGED CATALOGED true true true
accounting=$(podman exec "$container" psql -At -c "SELECT string_agg(reserved_bytes || ':' || charged_bytes, ',' ORDER BY barcode) FROM cryophase1.media")
[[ "$accounting" == '0:20971520,0:20971520' ]]
recall_id=$(cat /proc/sys/kernel/random/uuid)
scheduled_out="$testdir/scheduled-recall"
recall_request=(-id "$recall_id" -object "$job_id" -out "$scheduled_out")
test ! -e "$scheduled_out"
# Even the archive-only recovery instance has not yet replayed this publication.
[[ $(podman exec "$container" psql -p 5434 -At -c "SELECT count(*) FROM cryophase1.objects WHERE id='$id'") == 0 ]]
assert_state true true true
assert_job CATALOGED CATALOGED true true true
"$cli" recall "${deep[@]}" -id "$job_id" -copy 2 -out "$testdir/job-recall"
cmp "$source" "$testdir/job-recall"
"$cli" recall "${first[@]}" -out "$out"
cmp "$source" "$out"
"$cli" recall "${second[@]}" -out "$testdir/recalled-from-copy2"
cmp "$source" "$testdir/recalled-from-copy2"
sha256sum "$source" "$out" "$testdir/recalled-from-copy2"
assert_recall_job() {
    "$cli" recall-job -id "$recall_id" | python3 -c 'import json,sys; r=json.load(sys.stdin); assert r["stage"] == sys.argv[1] and r.get("copy",0) == int(sys.argv[2]), r; print(r)' "$@"
}
"$cli" recall-enqueue "${recall_request[@]}"
"$cli" recall-enqueue "${recall_request[@]}"
assert_recall_job QUEUED 0
if (( ${#testmode[@]} )); then
    recall_source=("$volume1"/cryo-"$job_id"-*.bin)
    printf 'corrupt' > "${recall_source[0]}"
    "$cli" recall-work "${shallow[@]}"
    assert_recall_job QUEUED 1
    test ! -e "$scheduled_out"
    "$cli" recall-work "${shallow[@]}"
    assert_recall_job QUEUED 1
fi
"$cli" recall-work "${deep[@]}"
assert_recall_job COMPLETE 2
cmp "$source" "$scheduled_out"
"$cli" recall-enqueue "${recall_request[@]}"
if (( ${#testmode[@]} )); then
    replica_file=("$volume1"/cryo-"$id"-*.bin)
    printf 'corrupt' > "${replica_file[0]}"
    expect_failure 'recalled data failed length or SHA-256 check' \
        "$cli" recall "${first[@]}" -out "$testdir/corrupt-recall"
    test ! -e "$testdir/corrupt-recall"
fi
if [[ ${CRYO_S3_SMOKE:-0} == 1 ]]; then
    source "$(dirname "$0")/s3-smoke.inc.sh"
fi
# Restore the archived stream independently and check that PITR catches up.
podman exec "$container" touch /tmp/pg-ship
podman exec "$container" psql -At -c 'SELECT pg_switch_wal()' >/dev/null
for _ in {1..45}; do
    if [[ $(podman exec "$container" psql -p 5434 -At -c "SELECT count(*) FROM cryophase1.objects WHERE id='$id' AND publication IS NOT NULL") == 1 ]]; then break; fi
    sleep 1
done
[[ $(podman exec "$container" psql -p 5434 -At -c "SELECT count(*) FROM cryophase1.objects WHERE id='$id' AND publication IS NOT NULL") == 1 ]]
printf 'Phase 1 boundary checks passed. Test results: %s\n' "$testdir"
