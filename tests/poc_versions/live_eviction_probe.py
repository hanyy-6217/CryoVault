"""AT-050: a LIVE historical version can lose its cache without retiring its data."""

import argparse
from contextlib import closing
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import stat
import tempfile

import fdb
import fdb.tuple as tuples

from tests.poc4.fdb_probe import Probe, commit, expect_conflict, local_cluster
from tests.poc_s3.acceptance import sdk
from tests.poc_s3.s3_flow import BUCKET, S3Error, gateway, save_exclusive
from tests.poc_versions.s3_version_probe import DATA, VersionFlow, VersionHandler

NAME = "cache-eviction"
VERSION = "1"
BODY = b"historical version with two verified replicas"
CURRENT = b"current logical version"
BLOB = sha256(BODY).hexdigest()
DOMAINS = ("site-a", "site-b")
REPETITIONS = 20


class Tiered(VersionFlow):
    def __init__(self, db, directory, label, *, reopen=False):
        if not reopen:
            directory.mkdir()
        super().__init__(db, directory, label, "SIMULATED")
        self.staged = directory / "staging" / BLOB
        self.stage_guard = self.key("source", "staging", BLOB)
        self.stage_ref = self.key("ref", "staging", BLOB, NAME, VERSION)
        self.policy = self.key("protection-policy", BLOB)
        self.ticket = self.key("eviction", NAME, VERSION)
        self.generation = self.key("cache-generation", BLOB)
        self.backend_ticket = self.key("backend-eviction", NAME, VERSION)
        self.completion = self.key("cache-eviction-complete", NAME, VERSION)
        self.bundles = [Probe(db, f"eviction-{label}-{slot}") for slot in range(len(DOMAINS))]
        self.media = [directory / f"{domain}.bin" for domain in DOMAINS]
        if reopen:
            return
        assert self.add(NAME, BODY) == VERSION
        assert self.add(NAME, CURRENT) == "2"
        save_exclusive(self.staged, BODY, durable=True)
        db[self.policy] = tuples.pack((1, 2))
        db[self.generation] = tuples.pack((1,))
        for slot, bundle in enumerate(self.bundles):
            bundle.begin_attempt()
            save_exclusive(self.media[slot], BODY, durable=True)
            tr = bundle.transaction()
            tr[bundle.key("loc", b"A", 0)] = tuples.pack((slot, BLOB, 7))
            tr[self.key("copy-health", BLOB, slot)] = tuples.pack((DOMAINS[slot], 7, b"VERIFIED"))
            commit(tr)
            commit(bundle.prepared_publish(b"A", 1))

    def dependency(self, slot):
        return self.key("cache-fallback", BLOB, slot)

    def protection(self, tr):
        policy = tr[self.policy].value
        revision, minimum = tuples.unpack(policy)
        selected = []
        domains = set()
        for slot, bundle in enumerate(self.bundles):
            health = tr[self.key("copy-health", BLOB, slot)].value
            if not health:
                continue
            domain, generation, state = tuples.unpack(health)
            location, = bundle.locations_at(tr, (0,))
            if (state == b"VERIFIED" and domain not in domains and
                    location == tuples.pack((slot, BLOB, generation))):
                domains.add(domain)
                selected.append(slot)
        if len(selected) < minimum:
            return None
        return tuples.pack((NAME, VERSION, BLOB, revision, tuple(selected))), selected

    def prepare_invalidate(self, slot, *, same_domain=False):
        tr = self.transaction()
        if tr[self.dependency(slot)].value is not None:
            return None
        health = self.key("copy-health", BLOB, slot)
        assert tr[health].value is not None
        replacement = (DOMAINS[0], 7, b"VERIFIED") if same_domain else (DOMAINS[slot], 7, b"OFFLINE")
        tr[health] = tuples.pack(replacement)
        return tr

    def prepare_evict(self):
        tr = self.transaction()
        if (tr[self.stage_guard].value != b"ACTIVE" or tr[self.ticket].value is not None or
                tr[self.key("version", NAME, VERSION)].value != tuples.pack((DATA, 1, BLOB)) or
                tr[self.key("hold", NAME, VERSION)].value is not None or
                tr[self.key("retention", NAME, VERSION)].value is not None):
            return None
        refs = tuples.range(self.prefix + ("ref", "staging", BLOB))
        owners = list(tr.get_range(refs.start, refs.stop, limit=2))
        if [(row.key, row.value) for row in owners] != [(self.stage_ref, b"LIVE")]:
            return None
        if self.has_collection_dependency(tr, "staging", BLOB):
            return None
        alternate = self.protection(tr)
        if alternate is None:
            return None
        ticket, selected = alternate
        parent = self.cache_parent_identity()
        original = self.staged.lstat()
        if parent is None or not stat.S_ISREG(original.st_mode):
            return None
        generation, = tuples.unpack(tr[self.generation].value)
        tr[self.stage_guard] = b"EVICTING"
        tr[self.ticket] = ticket
        tr[self.backend_ticket] = tuples.pack((generation, original.st_dev, original.st_ino, parent, ticket))
        for slot in selected:
            tr[self.dependency(slot)] = ticket
        return tr

    def quarantine_path(self, backend_ticket):
        return self.staged.with_name("evicted-" + sha256(backend_ticket).hexdigest())

    def cache_parent_identity(self):
        try:
            parent = self.staged.parent.lstat()
        except FileNotFoundError:
            return None
        return (parent.st_dev, parent.st_ino) if stat.S_ISDIR(parent.st_mode) else None

    @staticmethod
    def cache_entry_exists(directory, name):
        try:
            os.stat(name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            return False
        return True

    @staticmethod
    def matches_cache_file(directory, name, device, inode):
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(fd, "rb") as stream:
            metadata = os.fstat(stream.fileno())
            return (stat.S_ISREG(metadata.st_mode) and (metadata.st_dev, metadata.st_ino) == (device, inode)
                    and sha256(stream.read(len(BODY) + 1)).hexdigest() == BLOB)

    def move_cache_file(self, backend_ticket, after_rename, after_sync):
        _, device, inode, parent, _ = tuples.unpack(backend_ticket)
        quarantine = self.quarantine_path(backend_ticket).name
        staged = self.staged.name
        if self.cache_parent_identity() != parent:
            return False
        directory = os.open(self.staged.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(directory, fcntl.LOCK_EX)
            opened = os.fstat(directory)
            if (opened.st_dev, opened.st_ino) != parent or self.cache_parent_identity() != parent:
                return False
            if self.cache_entry_exists(directory, quarantine):
                if (self.cache_entry_exists(directory, staged)
                        or not self.matches_cache_file(directory, quarantine, device, inode)):
                    return False
            else:
                if (not self.cache_entry_exists(directory, staged)
                        or not self.matches_cache_file(directory, staged, device, inode)):
                    return False
                os.rename(staged, quarantine, src_dir_fd=directory, dst_dir_fd=directory)
                if after_rename is not None:
                    after_rename()
            os.fsync(directory)
            if after_sync is not None:
                after_sync()
            return (self.cache_parent_identity() == parent and not self.cache_entry_exists(directory, staged)
                    and self.matches_cache_file(directory, quarantine, device, inode))
        finally:
            os.close(directory)

    def finish_eviction(self, *, after_rename=None, after_sync=None):
        tr = self.transaction()
        alternate = self.protection(tr)
        if (alternate is None or tr[self.stage_guard].value != b"EVICTING" or
                tr[self.key("version", NAME, VERSION)].value != tuples.pack((DATA, 1, BLOB)) or
                tr[self.key("hold", NAME, VERSION)].value is not None or
                tr[self.key("retention", NAME, VERSION)].value is not None):
            return False
        ticket, slots = alternate
        backend_ticket = tr[self.backend_ticket].value
        if (backend_ticket is None or tr[self.ticket].value != ticket or
                any(tr[self.dependency(slot)].value != ticket for slot in slots) or
                tr[self.stage_ref].value != b"LIVE" or tr[self.completion].value is not None):
            return False
        fields = tuples.unpack(backend_ticket)
        if len(fields) != 5:
            return False
        generation, _, _, _, authorized = fields
        if authorized != ticket or tr[self.generation].value != tuples.pack((generation,)):
            return False
        if self.has_collection_dependency(tr, "staging", BLOB):
            return False
        for slot in slots:
            self.checked_bytes(self.media[slot], {"size": len(BODY), "sha256": BLOB})
        if not self.move_cache_file(backend_ticket, after_rename, after_sync):
            return False
        tr[self.stage_guard] = b"COLD"
        del tr[self.stage_ref]
        tr[self.completion] = backend_ticket
        commit(tr)
        return True

    def read_payload(self, tr, name, version, blob):
        if blob != BLOB:
            return super().read_payload(tr, name, version, blob)
        expected = {"size": len(BODY), "sha256": BLOB}
        state = tr[self.stage_guard].value
        if state == b"ACTIVE":
            pin = self.key("pin", "staging", BLOB, secrets.token_hex(16))
            tr[pin] = b"HELD"
            commit(tr)
            try:
                return self.checked_bytes(self.staged, expected)
            finally:
                del self.database[pin]
        alternate = self.protection(tr)
        if state not in (b"EVICTING", b"COLD") or alternate is None:
            raise S3Error(503, "ServiceUnavailable")
        ticket, slots = alternate
        if not all(tr[self.dependency(slot)].value == ticket for slot in slots):
            raise S3Error(503, "ServiceUnavailable")
        return self.checked_bytes(self.media[slots[0]], expected)


def verify_versions(flow, *, hot):
    assert flow.read(NAME) == (DATA, "2", CURRENT)
    assert flow.read(NAME, VERSION) == (DATA, VERSION, BODY)
    assert flow.database[flow.key("version", NAME, VERSION)] == tuples.pack((DATA, 1, BLOB))
    assert flow.database[flow.stage_ref] == (b"LIVE" if hot else None)
    assert flow.staged.exists() == hot
    for archive in flow.bundles:
        assert [event.value for event in archive.events()] == [b"A"]
    for source in ("staging", "tape"):
        assert flow.prepare_claim(source, BLOB, b"retire-live-version") is None


def exercise_recovery_dependencies(db, root):
    checkpoint = b"checkpoint-10"
    later_checkpoint = b"checkpoint-12"
    for run in range(REPETITIONS):
        early = Tiered(db, root / f"checkpoint-{run}", f"checkpoint-{run}")
        eviction = early.prepare_evict()
        commit(early.prepare_recovery_dependency(BLOB, checkpoint, 1))
        expect_conflict(eviction)
        commit(early.prepare_recovery_dependency(BLOB, later_checkpoint, 2))
        assert early.prepare_recovery_release(BLOB, later_checkpoint, 1) is None
        commit(early.prepare_recovery_release(BLOB, checkpoint, 1))
        assert early.prepare_evict() is None
        assert db[early.ticket] is None and early.staged.read_bytes() == BODY
        assert not list(early.staged.parent.glob("evicted-*"))
        verify_versions(early, hot=True)
        commit(early.prepare_recovery_release(BLOB, later_checkpoint, 2))
        commit(early.prepare_evict())
        assert early.finish_eviction()
        verify_versions(early, hot=False)

        late = Tiered(db, root / f"stale-checkpoint-{run}", f"stale-checkpoint-{run}")
        prepared = late.prepare_recovery_dependency(BLOB, checkpoint, 1)
        commit(late.prepare_evict())
        expect_conflict(prepared)
        assert late.prepare_recovery_dependency(BLOB, checkpoint, 1) is None

        # Inject a recovered dependency after admission. The executor must
        # recheck authority before any filesystem change.
        dependency = late.key("shared-dependency", BLOB, checkpoint)
        db[dependency] = tuples.pack((1,))
        assert not late.finish_eviction()
        assert late.staged.read_bytes() == BODY and db[late.completion] is None
        assert not list(late.staged.parent.glob("evicted-*"))
        assert late.read(NAME, VERSION) == (DATA, VERSION, BODY)
        commit(late.prepare_recovery_release(BLOB, checkpoint, 1))
        assert late.finish_eviction() and not late.finish_eviction()
        verify_versions(late, hot=False)


def exercise(db, root):
    exercise_recovery_dependencies(db, root)
    for run in range(REPETITIONS):
        early = Tiered(db, root / f"pin-{run}", f"pin-{run}")
        eviction = early.prepare_evict()
        commit(early.prepare_pin("staging", BLOB))
        expect_conflict(eviction)
        assert early.prepare_evict() is None
        verify_versions(early, hot=True)

        late = Tiered(db, root / f"evict-{run}", f"evict-{run}")
        pin = late.prepare_pin("staging", BLOB)
        invalidate = late.prepare_invalidate(1)
        commit(late.prepare_evict())
        expect_conflict(pin)
        expect_conflict(invalidate)
        assert late.prepare_pin("staging", BLOB) is None and late.prepare_invalidate(1) is None
        assert late.read(NAME, VERSION) == (DATA, VERSION, BODY)
        assert late.finish_eviction() and not late.finish_eviction()
        verify_versions(late, hot=False)

        protection = Tiered(db, root / f"protection-{run}", f"protection-{run}")
        old_authorization = protection.prepare_evict()
        commit(protection.prepare_invalidate(1, same_domain=bool(run % 2)))
        expect_conflict(old_authorization)
        assert protection.prepare_evict() is None
        verify_versions(protection, hot=True)

    shared = Tiered(db, root / "shared", "shared")
    assert shared.add("other-live-owner", BODY) == "1"
    assert shared.prepare_evict() is None
    verify_versions(shared, hot=True)
    assert shared.read("other-live-owner", "1") == (DATA, "1", BODY)

    damaged = Tiered(db, root / "damaged", "damaged")
    commit(damaged.prepare_evict())
    damaged.media[1].write_bytes(b"damaged replica bytes")
    try:
        damaged.finish_eviction()
    except S3Error as error:
        assert error.code == "ServiceUnavailable"
    else:
        raise AssertionError("only one valid fallback copy authorized eviction")
    assert damaged.staged.read_bytes() == BODY and db[damaged.stage_ref] == b"LIVE"
    damaged.media[1].write_bytes(BODY)
    assert damaged.finish_eviction()
    verify_versions(damaged, hot=False)

    signed = Tiered(db, root / "signed", "signed")
    auth = ("signed-live-eviction", secrets.token_hex(32))
    request = {"Bucket": BUCKET, "Key": NAME, "VersionId": VERSION}
    with gateway(signed, auth, VersionHandler) as endpoint, closing(sdk(endpoint, auth)) as client:
        for phase in ("active", "evicting", "cold"):
            head = client.head_object(**request)
            assert head["VersionId"] == VERSION and head["ContentLength"] == len(BODY)
            with client.get_object(**request)["Body"] as data:
                assert data.read() == BODY
            if phase == "active":
                commit(signed.prepare_evict())
            elif phase == "evicting":
                hold = signed.key("hold", NAME, VERSION)
                db[hold] = b"legal"
                assert not signed.finish_eviction() and signed.staged.read_bytes() == BODY
                del db[hold]
                assert signed.finish_eviction()
        assert client.head_object(Bucket=BUCKET, Key=NAME)["VersionId"] == "2"
    verify_versions(signed, hot=False)
    print(json.dumps({"runs_per_race": REPETITIONS, "distinct_domains_required": len(DOMAINS),
                      "shared_cache_preserved": True, "signed_states_verified": 3,
                      "damaged_fallback_blocked": True, "post_admission_hold_blocked": True,
                      "shared_checkpoint_orders_verified": REPETITIONS * 2,
                      "recovered_dependency_blocked_before_move": True, "history_bytes_verified": len(BODY)}, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires enabled assertions")
    fdb.api_version(740)
    with tempfile.TemporaryDirectory(prefix="cryo-live-eviction-") as work:
        with local_cluster(args.release.resolve()) as db:
            exercise(db, Path(work))


if __name__ == "__main__":
    main()
