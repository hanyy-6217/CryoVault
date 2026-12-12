"""CR4-003 fixture: incomplete remote evidence cannot open a restored namespace."""

from dataclasses import asdict, dataclass, replace
import hashlib
import json
import unittest


def digest(data):
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Event:
    sequence: int
    operation: str
    version: str
    page_digest: str


@dataclass(frozen=True)
class Batch:
    predecessor: int
    end: int
    events: tuple
    events_digest: str


def batch_digest(events):
    encoded = json.dumps([asdict(event) for event in events], sort_keys=True, separators=(",", ":"))
    return digest(encoded.encode())


def confirmed_prefix(checkpoint, batches, pages):
    watermark = checkpoint
    accepted = []
    for batch in batches:
        if batch.predecessor != watermark or not batch.events or batch.events_digest != batch_digest(batch.events):
            break
        sequence = watermark
        for event in batch.events:
            if event.sequence <= sequence:
                break
            payload = pages.get(event.page_digest)
            if payload is None or digest(payload) != event.page_digest:
                break
            sequence = event.sequence
        else:
            if sequence == batch.end:
                accepted.extend(batch.events)
                watermark = sequence
                continue
        break
    return watermark, accepted


def restored_visible(snapshot, events, authoritative_end, watermark):
    live = set(snapshot)
    tombstones = set()
    for event in events:
        if event.operation == "retire":
            tombstones.add(event.version)
            live.discard(event.version)
        elif event.operation == "accept" and event.version not in tombstones:
            live.add(event.version)
    # This fixture has no independent per-version proof for an unknown suffix.
    if authoritative_end is None or watermark != authoritative_end:
        return set()
    return live


class RecoveryProbe(unittest.TestCase):
    def setUp(self):
        self.retire_payload = b"confirmed retirement of old version"
        self.commit_payload = b"later archive metadata for same logical version"
        self.retire = Event(13, "retire", "old-version", digest(self.retire_payload))
        self.commit = Event(18, "archive", "old-version", digest(self.commit_payload))
        self.first = Batch(10, 13, (self.retire,), batch_digest((self.retire,)))
        self.second = Batch(13, 18, (self.commit,), batch_digest((self.commit,)))
        self.pages = {
            self.retire.page_digest: self.retire_payload,
            self.commit.page_digest: self.commit_payload,
        }

    def test_missing_or_corrupt_page_preserves_previous_watermark(self):
        for pages in ({}, {self.retire.page_digest: b"tampered"}):
            with self.subTest(pages=pages):
                self.assertEqual(confirmed_prefix(10, (self.first, self.second), pages), (10, []))
        watermark, events = confirmed_prefix(10, (self.first, self.second), {
            self.retire.page_digest: self.retire_payload,
        })
        self.assertEqual((watermark, events), (13, [self.retire]))

    def test_later_batch_does_not_cross_a_missing_predecessor(self):
        self.assertEqual(confirmed_prefix(10, (self.second,), self.pages), (10, []))
        altered = replace(self.first, events_digest=digest(b"wrong"))
        self.assertEqual(confirmed_prefix(10, (altered,), self.pages), (10, []))

    def test_replay_does_not_resurrect_retired_version(self):
        watermark, events = confirmed_prefix(10, (self.first, self.second), self.pages)
        self.assertEqual(watermark, 18)
        self.assertEqual(restored_visible({"old-version", "unchanged"}, events, 18, watermark), {"unchanged"})

    def test_archive_event_cannot_create_a_logical_version(self):
        self.assertEqual(restored_visible(set(), [self.commit], 18, 18), set())

    def test_unknown_suffix_keeps_old_snapshot_out_of_service(self):
        for ending in (None, 18):
            with self.subTest(ending=ending):
                self.assertEqual(restored_visible({"old-version"}, [], ending, 10), set())


if __name__ == "__main__":
    unittest.main(verbosity=2)
