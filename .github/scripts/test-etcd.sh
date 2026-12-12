#!/usr/bin/env bash
set -euo pipefail

archive=etcd-v3.6.17-linux-amd64.tar.gz
digest=5c6365e03d0c81f605458f3f9a115f6daaebca08d1fb42d3ab0f1a38fd30909c
directory=$(mktemp -d "${RUNNER_TEMP:?}/cryovault-etcd.XXXXXXXX")
curl -fLsS --retry 2 "https://github.com/etcd-io/etcd/releases/download/v3.6.17/$archive" -o "$directory/$archive"
(cd "$directory" && printf '%s  %s\n' "$digest" "$archive" | sha256sum -c - >&2)
tar -xzf "$directory/$archive" -C "$directory"
printf '%s\n' "$directory/etcd-v3.6.17-linux-amd64/etcd"
