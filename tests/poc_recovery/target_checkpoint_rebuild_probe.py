"""Restore a replacement target after the source has already trimmed its history."""

import argparse
import json
from pathlib import Path
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import commit, expect_conflict, local_cluster
from tests.poc_recovery.backup_restore_probe import (
    agent, backup_tools, checkpoint_version, isolated_config, keyspace_digest, run_cli, snapshot,
)
from tests.poc_recovery.remote_ack_probe import (
    CHECKPOINT, FIRST, FIRST_END, NEXT, NEXT_END, assert_intact, assert_trimmed, exported,
)
from tests.poc_recovery.target_rebuild_probe import Source, Target

CASE = "checkpoint-rebuild"
LATER = exported(NEXT_END, (30, "archive:later", b"third-range"))


def restore_checkpoint(original, original_cluster, replacement, replacement_cluster, tools, work):
    backup_cli, restore_cli, agent_binary = tools
    initial_version, initial = snapshot(original)
    assert snapshot(replacement)[1] == {}
    root = work / "backup"
    root.mkdir()
    with (agent(agent_binary, original_cluster, work / "original-agent.log"),
          agent(agent_binary, replacement_cluster, work / "replacement-agent.log")):
        run_cli(backup_cli, "start", "-C", str(original_cluster), "-d", root.as_uri(), "-w")
        containers = [entry for entry in root.iterdir() if entry.is_dir() and not entry.is_symlink()]
        assert len(containers) == 1, containers
        url = containers[0].as_uri()
        version = checkpoint_version(backup_cli, url, original_cluster)
        assert version >= initial_version
        run_cli(restore_cli, "start", "--dest-cluster-file", str(replacement_cluster),
                "-r", url, "-v", str(version), "--user-data", "-w")
    _, restored = snapshot(replacement)
    assert restored == initial == snapshot(original)[1]
    return version, restored


def exercise(release, tools, work):
    with (local_cluster(release, with_process=True, storage_engine="ssd") as (source_db, source_server),
          local_cluster(release, with_process=True, storage_engine="ssd") as (original_db, original_server),
          local_cluster(release, with_process=True, storage_engine="ssd") as (replacement_db, replacement_server)):
        clusters = [isolated_config(server) for server in (source_server, original_server, replacement_server)]
        assert len({cluster.read_bytes() for cluster in clusters}) == len(clusters)
        source = Source(source_db, CASE)
        original = Target(original_db, CASE)
        replacement = Target(replacement_db, CASE)
        prior, current = (1, "original"), (2, "replacement")
        source.seed()
        original.start(prior)
        for export in (FIRST, NEXT, LATER):
            source.source_seed(export, retain_until=0)
        first_receipt, next_receipt = source.receipt(FIRST), source.receipt(NEXT)
        commit(original.store_content(FIRST))
        commit(original.prepare_target_confirmation(first_receipt))
        commit(original.prepare_apply_checkpoint(FIRST_END))
        commit(source.activate(None, prior, CHECKPOINT))
        commit(source.accept(original.deliver(first_receipt)))
        commit(source.prepare_trim(FIRST_END, 1))
        assert_trimmed(source, original)
        assert source.begin_rebuild(prior, current, CHECKPOINT) is None
        commit(source.begin_rebuild(prior, current, FIRST_END))

        backup_version, restored = restore_checkpoint(
            original_db, clusters[1], replacement_db, clusters[2], tools, work)
        assert replacement.admission() != tuples.pack((current, FIRST_END))
        assert replacement.resume_checkpoint(prior, current, CHECKPOINT) is None
        applied = replacement.key("checkpoint-applied")
        del replacement_db[applied]
        assert replacement.resume_checkpoint(prior, current, FIRST_END) is None
        replacement_db[applied] = tuples.pack((FIRST_END,))
        assert replacement.resume_checkpoint(prior, current, FIRST_END) is None
        replacement_db[applied] = restored[applied]
        sequence, digest, _ = FIRST[3][0]
        page = replacement.key("manifest", sequence, digest)
        del replacement_db[page]
        assert replacement.resume_checkpoint(prior, current, FIRST_END) is None
        replacement_db[page] = restored[page]
        old_version = replacement.key("version", "old")
        ready = replacement.resume_checkpoint(prior, current, FIRST_END)
        assert ready is not None
        replacement_db[old_version] = b"LIVE"
        assert replacement.resume_checkpoint(prior, current, FIRST_END) is None
        expect_conflict(ready)
        del replacement_db[old_version]
        assert replacement.resume_checkpoint(prior, current, FIRST_END) is None
        assert source.prepare_trim(NEXT_END, 1) is None
        assert_intact(source, NEXT)
        replacement_db[old_version] = restored[old_version]
        commit(replacement.resume_checkpoint(prior, current, FIRST_END))
        replacement = Target(replacement_db, CASE)
        assert replacement.admission() == tuples.pack((current, FIRST_END))
        replacement_db[old_version] = b"LIVE"
        assert replacement.admission() is None
        replacement_db[old_version] = restored[old_version]
        assert replacement.deliver(first_receipt) is None
        assert replacement.store_content(FIRST) is None
        del replacement_db[replacement.key("receipt", FIRST_END)]

        commit(replacement.store_content((*NEXT[:3], NEXT[3][:-1])))
        assert replacement.prepare_target_confirmation(next_receipt) is None
        assert replacement.deliver(next_receipt) is None
        assert source.activate(prior, current, FIRST_END, original.admission()) is None
        commit(source.activate(prior, current, FIRST_END, replacement.admission()))
        commit(original.store_content(NEXT))
        commit(original.prepare_target_confirmation(next_receipt))
        assert source.accept(original.deliver(next_receipt)) is None
        assert source.prepare_trim(NEXT_END, 1) is None
        assert_trimmed(source, replacement)

        commit(replacement.store_content(NEXT))
        commit(replacement.prepare_target_confirmation(next_receipt))
        delivery = replacement.deliver(next_receipt)
        assert delivery == (current, next_receipt)
        commit(source.accept(delivery))
        for guard in (source.key("consumer", "replication"), source.key("consumer", "recovery"),
                      source.key("supported-checkpoint")):
            assert source.prepare_trim(NEXT_END, 1) is None
            assert_intact(source, NEXT)
            source_db[guard] = tuples.pack((NEXT_END,))
        commit(source.prepare_trim(NEXT_END, 1))
        assert source_db[source.cutoff] == tuples.pack((NEXT_END,))
        for export in (FIRST, NEXT):
            assert all(item is None for group in source.snapshot_content(export) for item in group)
        assert_intact(source, LATER)
        assert_intact(replacement, NEXT)
        assert replacement_db[replacement.key("version", "old")] == b"RETIRED"
        assert replacement_db[replacement.key("version", "new")] == b"LIVE"
        print(json.dumps({
            "case": "p4-14-native-restored-cutoff", "isolated_fdb_instances": len(clusters),
            "native_backup_read_version": backup_version, "restored_user_keys": len(restored),
            "checkpoint_sha256": keyspace_digest(restored),
            "source_cutoff_before_rebuild": FIRST_END, "source_cutoff_after_confirmation_and_guards": NEXT_END,
            "old_receipt_rejected": True, "missing_applied_marker_and_page_rejected": True,
            "partial_next_range_rejected": True, "stale_target_rejected": True,
            "supported_checkpoint_and_consumers_required": True, "later_boundary_retained": LATER[1],
            "restored_tombstone_retained": True, "stale_state_activation_conflict": 1020,
            "missing_and_resurrected_tombstone_rejected": True, "bare_applied_watermark_rejected": True,
            "admission_rechecks_restored_state": True,
        }, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("client_root", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    release = args.release.resolve()
    tools = backup_tools(release, args.client_root.resolve())
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-fdb-checkpoint-rebuild-") as work:
        exercise(release, tools, Path(work))


if __name__ == "__main__":
    main()
