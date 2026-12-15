"""Bounded C08 reconciliation over the isolated recovery PoC's keyspace."""

from hashlib import sha256
import json
import struct

import fdb.tuple as tuples


REVIEWER = "test-recovery-reviewer"


def report_key(fixture, *parts):
    return fixture.key("reconciliation", *parts)


def stamp_evidence(fixture, tr):
    # Stamp the same commit that changes authoritative evidence. Restoring
    # identical bytes in a later transaction still creates a new revision.
    tr.set_versionstamped_value(report_key(fixture, "evidence-revision"),
                               tuples.pack_with_versionstamp((tuples.Versionstamp.incomplete(),)))


def valid_revision(revision):
    try:
        stamp, = tuples.unpack(revision)
    except (ValueError, TypeError, IndexError, struct.error):
        return False
    return isinstance(stamp, tuples.Versionstamp) and stamp.is_complete() and stamp.user_version == 0


def receipt_fields(value):
    try:
        return tuples.unpack(value) if value is not None else ()
    except (ValueError, TypeError, IndexError, struct.error):
        return ()


def write_scope_fields(scope, generation):
    fields = receipt_fields(scope)
    if (len(fields) != 3 or any(not isinstance(field, str) or not 0 < len(field) <= 128 for field in fields[:2])
            or type(fields[2]) is not int or not 0 < fields[2] <= (1 << 63) - 1
            or not generation or not generation.isdigit() or not 0 < len(generation) <= 20):
        return None
    return (*fields, generation)


def receipt_prefix_digest(checkpoint, end, receipts):
    return sha256(tuples.pack((checkpoint, end, tuple(receipts)))).digest()


def receipt_prefix_findings(checkpoint, expected_end, confirmed, applied, fingerprint):
    """Prove exact, matching replay receipts from the checkpoint to the end."""
    boundary = receipt_fields(checkpoint)
    if (len(boundary) != 1 or type(boundary[0]) is not int or
            not 0 <= boundary[0] <= expected_end):
        return ("event_receipt_chain_incomplete",)
    if any(len(key) != 1 or type(key[0]) is not int for key, _ in (*confirmed, *applied)):
        return ("event_receipt_mismatch",)
    previous = boundary[0]
    applied_by_sequence = dict(applied)
    codes = []
    ordered = sorted(confirmed)
    for key, receipt in ordered:
        sequence, = key
        record = receipt_fields(receipt)
        if (len(record) != 5 or type(record[0]) is not int or type(record[1]) is not int or
                record[:2] != (sequence, previous) or not previous < sequence <= expected_end or
                not all(isinstance(item, str) and item for item in record[2:]) or
                len(record[4]) != 64 or any(char not in "0123456789abcdef" for char in record[4]) or
                applied_by_sequence.get(key) != receipt):
            codes.append("event_receipt_mismatch")
            break
        previous = sequence
    if previous != expected_end or len(applied) != len(confirmed):
        codes.append("event_receipt_chain_incomplete")
    if not codes and fingerprint != receipt_prefix_digest(boundary[0], expected_end, (raw for _, raw in ordered)):
        codes.append("event_receipt_digest_mismatch")
    return tuple(codes)


def render_report(fixture, tr, expected_end):
    # Use regular reads so publishing a report or consuming it for an unlock
    # conflicts with a concurrent change to any of the audited inputs.
    span = tuples.range(fixture.prefix)
    rows = [(tuples.unpack(row.key)[len(fixture.prefix):], row.value)
            for row in tr.get_range(span.start, span.stop)]
    facts = {key: value for key, value in rows if key[0] not in ("reconciliation", "mode", "normal-operation")}
    revision = tr[report_key(fixture, "evidence-revision")].value
    dimensions = {code: [] for code in ("D1", "D2", "D3", "D4")}

    def finding(dimension, code, version=None, location=None, blocking=True, **details):
        item = {"code": code, "blocking": blocking, **details}
        if version is not None:
            item["version"] = version
        if location is not None:
            item["location"] = location.decode("ascii")
        dimensions[dimension].append(item)

    versions = {key[1]: value for key, value in facts.items() if key[0] == "version"}
    locations = {key[1]: value for key, value in facts.items() if key[0] == "location"}
    placements = {key[1]: tuples.unpack(value) for key, value in facts.items() if key[0] == "audit-placement"}
    by_version = {}
    for position, placement in sorted(placements.items()):
        by_version.setdefault(placement[0], {})[position] = placement
    members = set(versions) | set(locations) | set(by_version)
    for name in sorted(members):
        state, location = versions.get(name), locations.get(name)
        version_placements = by_version.get(name, {})
        if state == b"RETIRED":
            if location is not None:
                finding("D1", "retired_version_has_authoritative_location", name, location)
            for position in version_placements:
                finding("D1", "retired_media_quarantined", name, position, blocking=False)
            continue
        if state != b"LIVE":
            finding("D1", "version_not_proven_live", name, location)
            continue

        if location not in version_placements:
            finding("D2", "missing_authoritative_placement", name, location)
        verified_positions = {}
        for position, placement in version_placements.items():
            _, volume, generation, attempt, checksum, committed = placement
            if committed != b"COMMITTED" or not attempt:
                finding("D2", "uncommitted_attempt", name, position)
                continue
            current_generation = facts.get(("volume", volume))
            if not generation or current_generation != generation:
                finding("D2", "stale_placement_generation", name, position, volume=volume,
                        placement_generation=generation.decode("ascii"),
                        current_generation=current_generation.decode("ascii") if current_generation else None)
                continue
            actual = facts.get(("audit-medium", position))
            if actual is None:
                finding("D3", "media_not_observed", name, position)
                continue
            status, observed_volume, observed_generation, observed_attempt, observed_checksum = tuples.unpack(actual)
            if status != b"L3":
                finding("D3", {b"OFFLINE": "media_offline", b"UNREADABLE": "media_unreadable"}.get(
                    status, "media_unverified"), name, position)
                continue
            if (observed_volume, observed_generation, observed_attempt) != (volume, generation, attempt):
                finding("D3", "media_identity_mismatch", name, position, expected_volume=volume,
                        observed_volume=observed_volume, expected_generation=generation.decode("ascii"),
                        observed_generation=observed_generation.decode("ascii"),
                        expected_attempt=attempt.decode("ascii"), observed_attempt=observed_attempt.decode("ascii"))
                continue
            if len(checksum) != 32 or observed_checksum != checksum:
                finding("D3", "media_checksum_mismatch", name, position)
                continue
            domain = facts.get(("audit-domain", volume))
            if not domain:
                finding("D4", "missing_failure_domain", name, position)
                continue
            verified_positions[position] = domain

        if location not in verified_positions:
            finding("D3", "authoritative_position_not_verified", name, location)
        policy = facts.get(("audit-required-domains", name))
        requirements = tuples.unpack(policy) if policy is not None else ()
        if len(requirements) != 1 or type(requirements[0]) is not int or requirements[0] < 1:
            finding("D4", "missing_protection_policy", name)
        elif len(set(verified_positions.values())) < requirements[0]:
            finding("D4", "insufficient_distinct_failure_domains", name,
                    required_domains=requirements[0], verified_domains=len(set(verified_positions.values())),
                    verified_copies=len(verified_positions))

    checkpoint = facts.get(("checkpoint-read-version",))
    confirmed = facts.get(("confirmed",))
    applied = facts.get(("cursor",))
    if confirmed != tuples.pack((expected_end,)) or applied != confirmed:
        finding("D4", "event_prefix_incomplete")
    else:
        confirmed_rows = [(key[1:], value) for key, value in facts.items() if key[0] == "confirmed-event"]
        applied_rows = [(key[1:], value) for key, value in facts.items() if key[0] == "applied"]
        for code in receipt_prefix_findings(facts.get(("checkpoint-event",)), expected_end,
                                            confirmed_rows, applied_rows, facts.get(("confirmed-receipt-digest",))):
            finding("D4", code)
    scope = write_scope_fields(facts.get(("business-write-scope",)), facts.get(("volume", "cold")))
    if scope is None:
        finding("D4", "invalid_business_write_scope")
    if any(key[0] == "format-intent" for key in facts):
        finding("D4", "unresolved_format_operation")
    if revision is None:
        finding("D4", "evidence_revision_missing")
    elif not valid_revision(revision):
        finding("D4", "evidence_revision_invalid")

    def number(value):
        return tuples.unpack(value)[0] if value is not None else None

    evidence_hash = sha256(tuples.pack(tuple((key, value) for key, value in facts.items()))).hexdigest()
    result = {
        "recovery_run_id": fixture.prefix[-1],
        "checkpoint_read_version": number(checkpoint),
        "required_event": expected_end,
        "confirmed_event": number(confirmed),
        "applied_event": number(applied),
        "evidence_revision": revision.hex() if revision is not None else None,
        "evidence_sha256": evidence_hash,
        "write_scope": (None if scope is None else {
            "tenant": scope[0], "bucket": scope[1], "epoch": scope[2], "volume_generation": scope[3].decode("ascii"),
        }),
        "dimensions": dimensions,
    }
    if not result["checkpoint_read_version"]:
        finding("D4", "checkpoint_identity_missing")
    return result


def encode_report(report):
    return json.dumps(report, sort_keys=True, separators=(",", ":")).encode()


def prepare_report(fixture, expected_end, readonly_mode):
    tr = fixture.transaction()
    if tr[fixture.key("mode")].value != readonly_mode:
        return None, None
    report = render_report(fixture, tr, expected_end)
    body = encode_report(report)
    key = report_key(fixture, "report", sha256(body).digest())
    tr[key] = body
    return tr, report


def current_complete_report(fixture, tr, expected_end):
    report = render_report(fixture, tr, expected_end)
    if any(finding["blocking"] for findings in report["dimensions"].values() for finding in findings):
        return None
    body = encode_report(report)
    fingerprint = sha256(body).digest()
    body_in_ledger = tr[report_key(fixture, "report", fingerprint)].value
    return fingerprint if body_in_ledger == body else None


def prepare_report_approval(fixture, expected_end, readonly_mode, fingerprint):
    tr = fixture.transaction()
    if (not isinstance(fingerprint, bytes) or len(fingerprint) != 32 or
            tr[fixture.key("mode")].value != readonly_mode or
            current_complete_report(fixture, tr, expected_end) != fingerprint):
        return None
    tr[report_key(fixture, "approval", fingerprint)] = tuples.pack((REVIEWER, fingerprint))
    return tr


def reviewed_report_fingerprint(fixture, tr, expected_end):
    fingerprint = current_complete_report(fixture, tr, expected_end)
    if fingerprint is None:
        return None
    approval = tr[report_key(fixture, "approval", fingerprint)].value
    return fingerprint if approval == tuples.pack((REVIEWER, fingerprint)) else None
