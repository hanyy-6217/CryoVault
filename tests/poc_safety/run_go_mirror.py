"""Start private services for the native Go safety mirror integration test."""

import argparse
import json
import os
from pathlib import Path
import subprocess

import fdb

from tests.poc4.fdb_probe import local_cluster
from tests.poc_control.fixtures import b64, etcd


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fdb_release", type=Path)
    parser.add_argument("etcd_binary", type=Path)
    parser.add_argument("go_test_binary", type=Path)
    args = parser.parse_args()
    fdb.api_version(740)
    with etcd(args.etcd_binary.resolve()) as service, local_cluster(
            args.fdb_release.resolve(), with_process=True) as (_, process):
        service.request("/v3/kv/put", {
            "key": b64(b"/cryovault/safety/mirror-integration/state"),
            "value": b64(json.dumps({
                "Fence": {"Incarnation": "mirror-inc-a", "Epoch": 4},
                "Mode": "RUNNING",
            }).encode()),
        })
        env = dict(os.environ, CRYOVAULT_TEST_FDB_CLUSTER=process.args[process.args.index("-C") + 1],
                   CRYOVAULT_TEST_ETCD_URL=service.url)
        subprocess.run([str(args.go_test_binary.resolve()), "-test.v"], env=env, check=True, timeout=30)


if __name__ == "__main__":
    main()
