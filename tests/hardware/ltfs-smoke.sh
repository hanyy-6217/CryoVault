#!/usr/bin/env bash
# Write one uniquely named artifact to the authorized LTFS volume, then verify
# it on a fresh mount in a separate invocation.
set -euo pipefail

if (( $# < 3 || $# > 4 )) || [[ $1 != write && $1 != verify ]] ||
    [[ $# == 4 && ( $1 != write || $4 != --allow-humidity-alert ) ]]; then
    printf 'Usage: ltfs-smoke.sh {write|verify} /var/tmp/cryovault-ltfs.RUN BARCODE [--allow-humidity-alert]\n' >&2
    exit 2
fi
phase=$1
work=$(realpath -e "$2")
barcode=$3
alert_override=${4:-}
if [[ ! $work =~ ^/var/tmp/cryovault-ltfs\.[[:alnum:]]+$ || ! $barcode =~ ^[A-Z0-9]{8}$ ]]; then
    printf 'Expected an isolated run directory and an exact 8-character barcode\n' >&2
    exit 2
fi
mount="$work/mount"
volume="$mount/$barcode"
name="cryovault-poc2-${work##*.}.bin"
source="$work/sample.bin"
proof="$work/sample.sha256"
if [[ $(findmnt -M "$mount" -no TARGET) != "$mount" || ! -d $volume || -L $volume ]]; then
    printf 'The expected LTFS volume is unavailable at its dedicated mount\n' >&2
    exit 1
fi

fstype=$(findmnt -M "$mount" -no FSTYPE)
case "$fstype" in
    fuse|fuse.ltfs) ;;
    *) printf 'The mount is not LTFS FUSE\n' >&2; exit 1 ;;
esac
if [[ $phase == verify ]]; then
    options=$(findmnt -M "$mount" -no OPTIONS)
    if [[ ,$options, != *,ro,* ]]; then
        printf 'Verify requires the fresh mount to be read-only\n' >&2
        exit 1
    fi
fi

if [[ $phase == write ]]; then
    /opt/ibm/ltfsle/bin/leadm tape show --server=localhost:17600 "$barcode" |
        python3 -c '
import json
import sys
status = json.load(sys.stdin)
if status.get("obj_id") != sys.argv[1] or status.get("handling") != "MOUNTED":
    sys.exit("LTFS did not confirm the requested mounted tape")
if status.get("format_condition") != "WRITABLE":
    sys.exit("LTFS write check failed: volume is not writable")
alert = status.get("tape_alert")
if alert == 17179869184 and sys.argv[2] == "--allow-humidity-alert":
    print("Operator exception: proceeding with Drive humidity TapeAlert", file=sys.stderr)
elif alert != 0:
    sys.exit("LTFS write check failed: active or unknown TapeAlert")
' "$barcode" "$alert_override"
    if [[ -e $source || -e $proof || -e "$volume/$name" ]]; then
        printf 'This run already has material to reconcile; refusing to repeat the write\n' >&2
        exit 1
    fi
    umask 077
    dd if=/dev/urandom of="$source" bs=1M count=32 status=none
    sha256sum "$source" | cut -d ' ' -f1 > "$proof"
    # noclobber fails safely if the destination appears after the existence check.
    (
        set -o noclobber
        cat "$source" > "$volume/$name"
    )
    /opt/ibm/ltfsle/bin/leadm tape sync --server=localhost:17600 "$barcode"
    printf 'Synchronized %s/%s; SHA256 ' "$barcode" "$name"
    cat "$proof"
else
    expected=$(cat "$proof")
    actual=$(sha256sum "$volume/$name" | cut -d ' ' -f1)
    test "$actual" = "$expected"
    printf 'Verified %s/%s; SHA256 %s\n' "$barcode" "$name" "$actual"
fi
