#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
probe_dir=$(mktemp -d)
mkdir -- "$probe_dir/fs"
trap 'rm -f -- "$probe_dir/staging.test"; rmdir -- "$probe_dir/fs" "$probe_dir"' EXIT

cd -- "$repo_root"
go test -race -c -o "$probe_dir/staging.test" ./internal/staging
parent_mount_ns=$(readlink /proc/self/ns/mnt)

unshare --user --map-root-user --mount --propagation private --fork bash -ec '
    mount -t tmpfs -o size=1m,mode=0700,nodev,nosuid,noexec tmpfs "$1"
    export CRYOVAULT_ENOSPC_TMPFS="$1"
    export CRYOVAULT_ENOSPC_PARENT_MNT_NS="$3"
    exec "$2" -test.v -test.run=^TestDurableBudgetNativeENOSPC$
' cryovault-native-enospc "$probe_dir/fs" "$probe_dir/staging.test" "$parent_mount_ns"
