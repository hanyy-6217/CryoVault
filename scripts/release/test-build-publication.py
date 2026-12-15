#!/usr/bin/env python3
"""Exercise atomic release output with an interrupted build and a racing creator."""

import errno
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import platform
import tempfile
import unittest
from unittest.mock import patch


SPEC = spec_from_file_location("worker_dist", Path(__file__).with_name("worker-dist.py"))
DIST = module_from_spec(SPEC)
SPEC.loader.exec_module(DIST)


def fixture(bundle):
    binaries = bundle / "bin"
    binaries.mkdir(parents=True)
    files = {}
    for binary in DIST.BINARIES:
        data = binary.encode()
        path = binaries / binary
        path.write_bytes(data)
        path.chmod(0o700)
        files[binary] = sha256(data).hexdigest()
    manifest = {"schema": 1, "source_commit": "a" * 40, "linux_machine": platform.machine(), "binaries": files}
    (bundle / "manifest.json").write_text(json.dumps(manifest))


class BuildPublicationTests(unittest.TestCase):
    def test_bundle_pin_rejects_a_different_manifest_before_smoke(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle, root = Path(tmp) / "bundle", Path(tmp) / "root"
            fixture(bundle)
            DIST.initialize(root)
            with patch.object(DIST, "smoke") as smoke:
                with self.assertRaisesRegex(ValueError, "does not match expected release ID"):
                    DIST.preflight_snapshot(bundle, "0" * 64)
                with self.assertRaisesRegex(ValueError, "does not match expected release ID"):
                    DIST.stage(root, bundle, "0" * 64)
                smoke.assert_not_called()
            self.assertEqual(list((root / "releases").iterdir()), [])

    def test_preflight_and_stage_verify_the_private_copy_before_smoke(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle, alternate, root = (Path(tmp) / name for name in ("bundle", "alternate", "root"))
            fixture(bundle)
            fixture(alternate)
            manifest_path = alternate / "manifest.json"
            manifest = json.loads(manifest_path.read_text())
            manifest["source_commit"] = "b" * 40
            manifest_path.write_text(json.dumps(manifest))
            DIST.initialize(root)
            release_id = DIST.load_manifest(bundle)
            copytree = DIST.shutil.copytree

            def copy_alternate(source, destination, *args, **kwargs):
                if source == bundle:
                    source = alternate
                return copytree(source, destination, *args, **kwargs)

            with patch.object(DIST.shutil, "copytree", side_effect=copy_alternate), patch.object(DIST, "smoke") as smoke:
                with self.assertRaisesRegex(ValueError, "does not match expected release ID"):
                    DIST.preflight_snapshot(bundle, None)
                with self.assertRaisesRegex(ValueError, "does not match expected release ID"):
                    DIST.stage(root, bundle, release_id)
                smoke.assert_not_called()
            self.assertEqual(list((root / "releases").iterdir()), [])

    def test_native_preflight_rejects_a_different_client_revision(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = Path(tmp) / "native"
            fixture(bundle)
            path = bundle / "manifest.json"
            manifest = json.loads(path.read_text())
            manifest["fdb_client"] = "7.4.8,3ce230b696166af33e55aae95c54a185a761981e,fdb00b074000000"
            path.write_text(json.dumps(manifest))
            DIST.load_manifest(bundle)
            different = "7.4.8," + "1" * 40 + ",fdb00b074000000"
            with patch.object(DIST, "fdb_client_version", return_value=different):
                with patch.object(DIST.subprocess, "Popen") as launch:
                    with self.assertRaisesRegex(ValueError, "FoundationDB runtime client mismatch"):
                        DIST.preflight(bundle)
            launch.assert_not_called()

    def test_no_consumer_sees_an_incomplete_bundle(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            built = root / "built"
            rename = DIST.rename_new
            synchronized = []
            sync = DIST.sync_path

            def sync_and_record(path):
                sync(path)
                synchronized.append(path)

            def observe(source, destination):
                self.assertFalse(destination.exists())
                self.assertEqual(set(synchronized), {source, source / "manifest.json", source / "bin",
                                                      *(source / "bin" / binary for binary in DIST.BINARIES)})
                before = source.stat()
                expected = DIST.load_manifest(source)
                rename(source, destination)
                self.assertTrue(os.path.samestat(before, destination.stat()))
                self.assertEqual(DIST.load_manifest(destination), expected)

            def compile_fixture(_source, _build, bundle, *_metadata):
                fixture(bundle)

            with patch.object(DIST, "output", side_effect=["a" * 40, "12345"]), \
                    patch.object(DIST.subprocess, "run"), \
                    patch.object(DIST, "compile_snapshot", side_effect=compile_fixture), \
                    patch.object(DIST, "rename_new", side_effect=observe) as called, \
                    patch.object(DIST, "sync_path", side_effect=sync_and_record):
                DIST.build_bundle(built, "HEAD", None)
            called.assert_called_once()
            self.assertEqual(synchronized[-2], root)
            self.assertEqual(synchronized[-1].parent, root)
            self.assertTrue(built.is_dir())

    def test_late_empty_destination_keeps_its_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            candidate, destination = root / "bundle", root / "output"
            fixture(candidate)
            release_id = DIST.load_manifest(candidate)
            rename = DIST.rename_new

            def arrive_first(source, target):
                target.mkdir(mode=0o700)
                identity = target.stat()
                try:
                    rename(source, target)
                finally:
                    self.assertTrue(os.path.samestat(identity, target.stat()))
                    self.assertEqual(list(target.iterdir()), [])

            with patch.object(DIST, "rename_new", side_effect=arrive_first):
                with self.assertRaises(OSError) as failure:
                    DIST.publish_bundle(candidate, destination)
            self.assertEqual(failure.exception.errno, errno.EEXIST)
            self.assertEqual(DIST.load_manifest(candidate), release_id)

    def test_process_exit_at_publication_leaves_no_output_or_a_whole_bundle(self):
        for published in (False, True):
            with self.subTest(published=published), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                candidate, destination = root / "bundle", root / "output"
                fixture(candidate)
                expected = DIST.load_manifest(candidate)
                rename = DIST.rename_new
                pid = os.fork()
                if not pid:
                    def interrupted(source, target):
                        if published:
                            rename(source, target)
                        os._exit(91)

                    DIST.rename_new = interrupted
                    try:
                        DIST.publish_bundle(candidate, destination)
                    finally:
                        os._exit(92)
                _, status = os.waitpid(pid, 0)
                self.assertEqual(os.waitstatus_to_exitcode(status), 91)
                if published:
                    self.assertEqual(DIST.load_manifest(destination), expected)
                    self.assertFalse(candidate.exists())
                else:
                    self.assertFalse(destination.exists())
                    self.assertEqual(DIST.load_manifest(candidate), expected)


class InstallRootPublicationTests(unittest.TestCase):
    def test_interrupted_init_leaves_an_absent_or_usable_root(self):
        for published in (False, True):
            with self.subTest(published=published), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp) / "install"
                rename = DIST.rename_new
                pid = os.fork()
                if not pid:
                    def exit_at_publish(source, destination):
                        if published:
                            rename(source, destination)
                        os._exit(91)

                    DIST.rename_new = exit_at_publish
                    try:
                        DIST.initialize(root)
                    finally:
                        os._exit(92)
                _, status = os.waitpid(pid, 0)
                self.assertEqual(os.waitstatus_to_exitcode(status), 91)
                if not published:
                    self.assertFalse(root.exists())
                    DIST.initialize(root)
                self.assertEqual(DIST.status(root), {"selected_release_id": None})
                root_stat = root.stat()
                with patch.object(DIST, "sync_path", wraps=DIST.sync_path) as sync:
                    DIST.resume_initialize(root)
                self.assertEqual([call.args[0] for call in sync.call_args_list], [root.parent])
                self.assertTrue(os.path.samestat(root_stat, root.stat()))

    def test_init_syncs_complete_private_root_before_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "install"
            rename = DIST.rename_new
            synced = []
            sync = DIST.sync_path

            def record_sync(path):
                sync(path)
                synced.append(path)

            def verify_then_rename(source, destination):
                self.assertFalse(destination.exists())
                self.assertEqual(synced, [source / ".cryovault-dev-install", source / "releases", source])
                self.assertEqual(DIST.status(source), {"selected_release_id": None})
                rename(source, destination)

            with patch.object(DIST, "rename_new", side_effect=verify_then_rename) as publish, \
                    patch.object(DIST, "sync_path", side_effect=record_sync):
                DIST.initialize(root)
            publish.assert_called_once()
            self.assertEqual(synced[-1], root.parent)

    def test_concurrent_target_and_incomplete_root_are_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "install"
            rename = DIST.rename_new

            def competing_init(source, destination):
                with patch.object(DIST, "rename_new", side_effect=rename):
                    DIST.initialize(destination)
                stat = destination.stat()
                try:
                    rename(source, destination)
                finally:
                    self.assertTrue(os.path.samestat(stat, destination.stat()))

            with patch.object(DIST, "rename_new", side_effect=competing_init):
                with self.assertRaises(FileExistsError):
                    DIST.initialize(root)
            self.assertEqual(DIST.status(root), {"selected_release_id": None})
            incomplete = Path(tmp) / "incomplete"
            incomplete.mkdir(mode=0o700)
            (incomplete / "releases").mkdir(mode=0o700)
            stat = incomplete.stat()
            with self.assertRaisesRegex(ValueError, "created by worker-dist.py init"):
                DIST.resume_initialize(incomplete)
            self.assertTrue(os.path.samestat(stat, incomplete.stat()))
            self.assertEqual(list(incomplete.iterdir()), [incomplete / "releases"])


if __name__ == "__main__":
    unittest.main()
