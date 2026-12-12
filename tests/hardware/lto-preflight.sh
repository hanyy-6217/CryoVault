#!/usr/bin/env bash
# Read-only discovery and reservation diagnostics for an authorized test host.
set -euo pipefail

usage() {
    cat <<'HELP'
Usage: lto-preflight.sh [DRIVE_SG_PATH [CHANGER_SG_PATH]]

Without paths, print the Linux tape and changer inventory and FC port identities.
With paths, read the given devices' persistent reservation state. The optional
changer path also enables a read-only slot inventory. Paths must be /dev/sgN.
HELP
}

check_device() {
    local node=$1 expected_type=$2
    if [[ ! $node =~ ^/dev/sg[0-9]+$ || ! -c $node ]]; then
        printf 'Not a SCSI generic character device: %s\n' "$node" >&2
        exit 2
    fi

    local class=/sys/class/scsi_generic/${node##*/}/device
    if [[ ! -r $class/type || $(cat "$class/type") != "$expected_type" ]]; then
        printf 'Wrong or unknown SCSI peripheral type for %s\n' "$node" >&2
        exit 2
    fi
}

inventory() {
    printf 'Host: '
    hostname
    uname -srmo
    if command -v lsscsi >/dev/null; then
        lsscsi -g | awk '$2 == "tape" || $2 == "mediumx"'
    else
        printf 'lsscsi unavailable\n'
    fi
    local port
    for port in /sys/class/fc_host/host*/port_name; do
        if [[ -r $port ]]; then
            printf '%s %s\n' "$port" "$(cat "$port")"
        fi
    done
    findmnt -rn -o TARGET,FSTYPE,SOURCE | awk 'tolower($0) ~ /ltfs/'
}

reservation() {
    local node=$1
    printf '\nPR IN %s\n' "$node"
    timeout 10 sg_persist --in --readonly --report-capabilities "$node"
    timeout 10 sg_persist --in --readonly --read-full-status "$node" |
        sed -E 's/(Key=)0x[0-9a-f]+/\1[redacted]/Ig'
}

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
    usage
    exit 0
fi
if (( $# > 2 )); then
    usage >&2
    exit 2
fi

if (( $# >= 1 )); then
    check_device "$1" 1
fi
if (( $# == 2 )); then
    check_device "$2" 8
fi

inventory
if (( $# >= 1 )); then
    reservation "$1"
fi
if (( $# == 2 )); then
    reservation "$2"
    printf '\nSlot inventory %s\n' "$2"
    timeout 12 mtx -f "$2" status
fi
