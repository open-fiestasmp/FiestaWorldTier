from __future__ import annotations

import sys
import os
import json
import errno
import multiprocessing
import shutil
import tempfile
import threading
import unittest
from contextlib import closing, contextmanager, nullcontext
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fiesta_world_tier import DirectoryObjectStore, RegionBundle, RegionKey, TierError, TierManager


class Lease:
    def __init__(self, allow: bool = True):
        self.allow = allow
        self.calls = 0

    @contextmanager
    def acquire(self, _key):
        self.calls += 1
        yield self.allow


class BrokenStore(DirectoryObjectStore):
    def publish(self, key, files, *, pin=False):
        raise OSError("fixture upload interrupted")


def _compete_directory_guard(root, attempted, acquired):
    other = DirectoryObjectStore(Path(root), max_bytes=1000)
    attempted.set()
    with other.eviction_guard():
        acquired.set()


def _open_owner_journal(root, remote, journal, start, result):
    start.wait()
    try:
        manager = TierManager(Path(root), Path(journal), DirectoryObjectStore(Path(remote), 10_000_000),
                              lambda _key: nullcontext(True), local_free_reserve_bytes=0)
        result.put(("ok", manager.owner_id))
    except Exception as exc:
        result.put(("error", type(exc).__name__))


class DirectoryWriterLockTests(unittest.TestCase):
    def test_eviction_guard_blocks_other_store_until_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = DirectoryObjectStore(root, max_bytes=1000)
            second = DirectoryObjectStore(root, max_bytes=1000)
            attempted, acquired = threading.Event(), threading.Event()

            def compete():
                attempted.set()
                with second.eviction_guard():
                    acquired.set()

            with first.eviction_guard():
                worker = threading.Thread(target=compete, daemon=True)
                worker.start()
                self.assertTrue(attempted.wait(2))
                self.assertFalse(acquired.wait(0.1))
            self.assertTrue(acquired.wait(2))
            worker.join(2)
            self.assertFalse(worker.is_alive())

    def test_eviction_guard_blocks_another_process_until_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = DirectoryObjectStore(root, max_bytes=1000)
            ctx = multiprocessing.get_context("fork")
            attempted, acquired = ctx.Event(), ctx.Event()
            with first.eviction_guard():
                worker = ctx.Process(target=_compete_directory_guard, args=(root, attempted, acquired))
                worker.start()
                self.assertTrue(attempted.wait(2))
                self.assertFalse(acquired.wait(0.2))
            worker.join(2)
            if worker.is_alive():
                worker.terminate()
                worker.join(2)
                self.fail("contender did not acquire lock after release")
            self.assertEqual(worker.exitcode, 0)
            self.assertTrue(acquired.is_set())


class MutatingManifestStore(DirectoryObjectStore):
    def fetch(self, key, destination, *, expected_manifest=None, expected_manifest_hash=None):
        manifest = expected_manifest or self.read_manifest(key)
        self._manifest_path(key).write_text(json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8")
        return super().fetch(
            key,
            destination,
            expected_manifest=manifest,
            expected_manifest_hash=expected_manifest_hash or self.manifest_hash(key),
        )


def _offload_crash_at_member_delete(root, remote, journal, snapshot_id, manifest_hash, stop_after):
    key = RegionKey("overworld", -2, 5)
    world_root = (Path(root) / "world").resolve()
    original_unlink = Path.unlink
    deleted = 0

    def unlink_then_crash(path, *args, **kwargs):
        nonlocal deleted
        result = original_unlink(path, *args, **kwargs)
        if path.parent.resolve() in {world_root / part for part in ("region", "entities", "poi")}:
            deleted += 1
            if deleted == stop_after:
                os._exit(86)
        return result

    manager = TierManager(
        Path(root), Path(journal), DirectoryObjectStore(Path(remote), max_bytes=10_000_000),
        lambda _key: nullcontext(True), local_free_reserve_bytes=0,
    )
    with patch.object(Path, "unlink", unlink_then_crash):
        manager.finalize_offload_snapshot(key, snapshot_id, manifest_hash, age_seconds=1)
    os._exit(87)


def _offload_crash_at_transition(root, remote, journal, snapshot_id, manifest_hash, boundary):
    key = RegionKey("overworld", -2, 5)
    manager = TierManager(
        Path(root), Path(journal), DirectoryObjectStore(Path(remote), max_bytes=10_000_000),
        lambda _key: nullcontext(True), local_free_reserve_bytes=0,
    )
    if boundary in ("EVICTING", "REMOTE_ONLY"):
        set_state = manager._set_state

        def set_then_crash(_key, state, *args, **kwargs):
            set_state(_key, state, *args, **kwargs)
            if state == boundary:
                os._exit(86)

        manager._set_state = set_then_crash
    elif boundary == "pin_written":
        pin = manager.store.pin_object

        def pin_then_crash(*args, **kwargs):
            pin(*args, **kwargs)
            os._exit(86)

        manager.store.pin_object = pin_then_crash
    elif boundary == "marker_written":
        write_marker = manager._write_remote_marker

        def write_then_crash(*args, **kwargs):
            write_marker(*args, **kwargs)
            os._exit(86)

        manager._write_remote_marker = write_then_crash
    manager.finalize_offload_snapshot(key, snapshot_id, manifest_hash, age_seconds=1)
    os._exit(87)


def _restore_crash_at_member_publish(root, remote, journal, stop_after):
    stage_root = (Path(root) / ".world-tier-stage").resolve()
    original_replace = os.replace
    staged_moves = 0

    def replace_then_crash(source, destination):
        nonlocal staged_moves
        is_staged = Path(source).resolve().is_relative_to(stage_root)
        result = original_replace(source, destination)
        if is_staged:
            staged_moves += 1
            if staged_moves == stop_after:
                os._exit(86)
        return result

    def acquire(_key):
        return nullcontext(True)

    manager = TierManager(
        Path(root),
        Path(journal),
        DirectoryObjectStore(Path(remote), max_bytes=10_000_000),
        acquire,
        local_free_reserve_bytes=0,
    )
    with patch("fiesta_world_tier.store.os.replace", side_effect=replace_then_crash):
        manager.restore(RegionKey("overworld", -2, 5))
    os._exit(87)


def _abort_crash_after_unpin(root, remote, journal, snapshot_id, digest):
    store = DirectoryObjectStore(Path(remote), max_bytes=10_000_000)
    manager = TierManager(Path(root), Path(journal), store, lambda _key: nullcontext(True),
                          local_free_reserve_bytes=0)
    unpin = store.unpin_object

    def unpin_then_crash(*args, **kwargs):
        unpin(*args, **kwargs)
        os._exit(86)

    store.unpin_object = unpin_then_crash
    manager.abort_offload_snapshot(RegionKey("overworld", -2, 5), snapshot_id, digest)
    os._exit(87)


def _restore_crash_at_cleanup_boundary(root, remote, journal, boundary):
    key = RegionKey("overworld", -2, 5)
    store = DirectoryObjectStore(Path(remote), max_bytes=10_000_000)

    def acquire(_key):
        return nullcontext(True)

    manager = TierManager(
        Path(root),
        Path(journal),
        store,
        acquire,
        local_free_reserve_bytes=0,
    )
    if boundary == "marker_removed":
        remove_marker = manager._remove_remote_marker

        def remove_then_crash(*args, **kwargs):
            remove_marker(*args, **kwargs)
            os._exit(86)

        manager._remove_remote_marker = remove_then_crash
    elif boundary == "cached":
        set_state = manager._set_state

        def set_then_crash(_key, state, *args, **kwargs):
            set_state(_key, state, *args, **kwargs)
            if state == "CACHED":
                os._exit(86)

        manager._set_state = set_then_crash
    elif boundary == "unpinned":
        unpin = store.unpin_object

        def unpin_then_crash(*args, **kwargs):
            unpin(*args, **kwargs)
            os._exit(86)

        store.unpin_object = unpin_then_crash
    elif boundary == "partial_delete":
        def delete_then_crash(_key, *args, **kwargs):
            manifest = store.read_manifest(_key)
            member = sorted(manifest["files"])[0]
            (store._object_path(_key) / member).unlink()
            os._exit(86)

        store.delete = delete_then_crash
    elif boundary == "manifest_removed":
        def delete_then_crash(_key, *args, **kwargs):
            object_dir = store._object_path(_key)
            manifest = store.read_manifest(_key)
            for member in sorted(manifest["files"]):
                (object_dir / member).unlink()
            for component in ("region", "entities", "poi"):
                directory = object_dir / component
                if directory.exists():
                    directory.rmdir()
            store._manifest_path(_key).unlink()
            os._exit(86)

        store.delete = delete_then_crash
    elif boundary == "remote_deleted":
        delete = store.delete

        def delete_then_crash(*args, **kwargs):
            delete(*args, **kwargs)
            os._exit(86)

        store.delete = delete_then_crash
    manager.restore(key)
    os._exit(87)


class RegionTierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "server"
        self.remote = Path(self.temp.name) / "remote"
        self.root.mkdir()
        self.key = RegionKey("overworld", -2, 5)
        self.files = RegionBundle(self.root, self.key).files
        self.lease = Lease()
        self.store = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        self.manager = TierManager(
            self.root,
            Path(self.temp.name) / "journal" / "tier.sqlite",
            self.store,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )
        self.create_bundle()

    def tearDown(self):
        self.temp.cleanup()

    def test_tier_owner_identity_persists_and_differs_between_journals(self):
        reopened = TierManager(self.root, self.manager.journal, self.store, self.lease.acquire,
                               local_free_reserve_bytes=0)
        other = TierManager(self.root, Path(self.temp.name) / "other.sqlite", self.store,
                            self.lease.acquire, local_free_reserve_bytes=0)
        self.assertEqual(self.manager.owner_id, reopened.owner_id)
        self.assertNotEqual(self.manager.owner_id, other.owner_id)

    def test_concurrent_journal_initialization_never_creates_distinct_owners(self):
        journal = Path(self.temp.name) / "concurrent" / "tier.sqlite"
        ctx = multiprocessing.get_context("fork")
        start = ctx.Event()
        result = ctx.Queue()
        workers = [ctx.Process(target=_open_owner_journal,
                               args=(self.root, self.remote, journal, start, result)) for _ in range(4)]
        for worker in workers:
            worker.start()
        start.set()
        for worker in workers:
            worker.join(15)
            if worker.is_alive():
                worker.terminate()
                worker.join(5)
                self.fail("concurrent journal initialization did not finish")
            self.assertEqual(worker.exitcode, 0)
        outcomes = [result.get(timeout=2) for _ in workers]
        owners = {value for status, value in outcomes if status == "ok"}
        errors = [value for status, value in outcomes if status == "error"]
        self.assertEqual(len(owners), 1, outcomes)
        self.assertTrue(all(error == "OperationalError" for error in errors), outcomes)
        reopened = TierManager(self.root, journal, self.store, self.lease.acquire, local_free_reserve_bytes=0)
        self.assertEqual(reopened.owner_id, next(iter(owners)))

    def test_copied_journal_is_rejected_at_a_different_world_root(self):
        copied = Path(self.temp.name) / "copied.sqlite"
        with self.manager._db() as source:
            import sqlite3
            with closing(sqlite3.connect(copied)) as destination:
                source.backup(destination)
        other_root = Path(self.temp.name) / "copied-server"
        other_root.mkdir()
        with self.assertRaisesRegex(TierError, "different server binding"):
            TierManager(other_root, copied, self.store, self.lease.acquire, local_free_reserve_bytes=0)

    def test_legacy_nonlocal_journal_requires_recovery_before_owner_assignment(self):
        for state in ("UPLOADING", "EVICTING", "REMOTE_ONLY", "RESTORING", "CACHED"):
            with self.subTest(state=state):
                self.manager._set_state(self.key, state, "a" * 64)
                with self.manager._db() as db:
                    db.execute("DROP TABLE tier_identity")
                    db.execute("DROP TABLE tier_binding")
                with self.assertRaisesRegex(TierError, "legacy journal contains nonlocal"):
                    TierManager(self.root, self.manager.journal, self.store, self.lease.acquire,
                                local_free_reserve_bytes=0)
                self.assertEqual(self.manager.state(self.key), state)
                with self.manager._db() as db:
                    db.execute("CREATE TABLE IF NOT EXISTS tier_identity (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), owner TEXT NOT NULL)")
                    db.execute("DELETE FROM tier_identity")
                    db.execute("INSERT INTO tier_identity VALUES(1, ?)", (self.manager.owner_id,))
                    db.execute("CREATE TABLE IF NOT EXISTS tier_binding (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), binding TEXT NOT NULL)")
                # The next iteration only needs a legacy database with a region row.

    def test_pin_blocks_delete_from_another_store_instance(self):
        manifest, digest = self.store.publish(self.key, self.files())
        self.store.pin_object(self.key, digest, self.manager.owner_id)
        with patch("fiesta_world_tier.store.os.fsync", wraps=os.fsync) as fsync:
            self.store.pin_object(self.key, digest, self.manager.owner_id)
            self.assertGreaterEqual(fsync.call_count, 2)
        other = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        with self.assertRaisesRegex(TierError, "pinned"):
            other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)
        self.assertTrue(other.object_exists(self.key))
        self.assertEqual(other.read_manifest(self.key), manifest)
        other.unpin_object(self.key, digest, "f" * 32)
        with self.assertRaisesRegex(TierError, "pinned"):
            other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)

    def test_legacy_remote_pin_blocks_cleanup(self):
        _manifest, digest = self.store.publish(self.key, self.files())
        legacy_pin = self.remote / ".pins" / self.key.dimension / f"r.{self.key.x}.{self.key.z}.json"
        legacy_pin.parent.mkdir(parents=True)
        legacy_pin.write_text(json.dumps({"format": 1, "manifest_sha256": digest}), encoding="utf-8")

        with self.assertRaisesRegex(TierError, "legacy pin"):
            self.store.delete(self.key, expected_manifest_hash=digest)

        self.assertTrue(self.store.object_exists(self.key))

    def test_publish_syncs_component_directories_before_publication(self):
        events = []
        sync_dir = self.store._fsync_dir
        replace = os.replace

        def record_sync(path):
            events.append(("sync", Path(path)))
            sync_dir(path)

        def record_replace(source, destination):
            events.append(("publish", Path(destination)))
            replace(source, destination)

        with patch.object(self.store, "_fsync_dir", side_effect=record_sync), \
                patch("fiesta_world_tier.store.os.replace", side_effect=record_replace):
            self.store.publish(self.key, self.files())

        published = next(i for i, (kind, _) in enumerate(events) if kind == "publish")
        before = [path for kind, path in events[:published] if kind == "sync"]
        for component in ("region", "entities", "poi"):
            self.assertTrue(any(path.name == component for path in before), events)
        self.assertIn(self.store.objects, before)
        self.assertIn(("sync", self.store._object_path(self.key).parent), events[published + 1:])

    def test_component_sync_failure_does_not_publish_or_remove_local_data(self):
        original = self.local_contents()
        sync_dir = self.store._fsync_dir

        def fail_component(path):
            if Path(path).name == "region":
                raise OSError("simulated directory sync failure")
            sync_dir(path)

        with patch.object(self.store, "_fsync_dir", side_effect=fail_component):
            with self.assertRaisesRegex(OSError, "directory sync failure"):
                self.store.publish(self.key, self.files())
        self.assertEqual(self.local_contents(), original)
        self.assertFalse(self.store.object_exists(self.key))
    def test_legacy_offload_pin_survives_until_restore(self):
        original = self.local_contents()
        self.manager.offload(self.key)
        manifest, digest = self.store.read_manifest_with_hash(self.key)
        other = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        with self.assertRaisesRegex(TierError, "pinned"):
            other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)
        self.manager.restore(self.key)
        self.assertEqual(self.local_contents(), original)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(other.object_exists(self.key))

    def test_two_servers_keep_shared_bundle_until_both_restore(self):
        original = self.local_contents()
        other_root = Path(self.temp.name) / "second-server"
        for member, content in original.items():
            path = other_root / "world" / member
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        second_store = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        second_manager = TierManager(
            other_root, Path(self.temp.name) / "second.sqlite", second_store,
            Lease().acquire, local_free_reserve_bytes=0,
        )
        self.manager.offload(self.key)
        second_manager.offload(self.key)
        second_manager.restore(self.key)
        self.assertTrue(self.store.object_exists(self.key), "first server still depends on the remote bundle")
        self.manager.restore(self.key)
        self.assertEqual(self.local_contents(), original)

    def test_two_server_restore_crash_keeps_other_owners_pin(self):
        original = self.local_contents()
        for boundary in ("cached", "unpinned"):
            with self.subTest(boundary=boundary):
                self.reset_fixture()
                second_root = Path(self.temp.name) / "second-server"
                shutil.rmtree(second_root, ignore_errors=True)
                second_journal = Path(self.temp.name) / "second-journal" / "tier.sqlite"
                shutil.rmtree(second_journal.parent, ignore_errors=True)
                for member, content in original.items():
                    path = second_root / "world" / member
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(content)
                second_store = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
                second = TierManager(second_root, second_journal, second_store,
                                     Lease().acquire, local_free_reserve_bytes=0)
                self.manager.offload(self.key)
                second.offload(self.key)
                process = multiprocessing.get_context("fork").Process(
                    target=_restore_crash_at_cleanup_boundary,
                    args=(second_root, self.remote, second_journal, boundary),
                )
                process.start()
                process.join(30)
                if process.is_alive():
                    process.terminate()
                    process.join(5)
                    self.fail("restore child did not reach crash point")
                self.assertEqual(process.exitcode, 86)
                second.recover(self.key)
                self.assertTrue(self.store.object_exists(self.key))
                with self.assertRaisesRegex(TierError, "pinned"):
                    second_store.delete(self.key)
                self.manager.restore(self.key)
                self.assertEqual(self.local_contents(), original)

    def test_crash_after_pin_preserves_local_and_remote_bundle(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        journal = Path(self.temp.name) / "journal" / "tier.sqlite"
        worker = multiprocessing.get_context("fork").Process(
            target=_offload_crash_at_transition,
            args=(self.root, self.remote, journal, snapshot_id, digest, "pin_written"),
        )
        worker.start()
        worker.join(30)
        if worker.is_alive():
            worker.terminate()
            worker.join(5)
            self.fail("offload child did not reach its crash point")
        self.assertEqual(worker.exitcode, 86)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertEqual(self.local_contents(), original)
        other = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        with self.assertRaisesRegex(TierError, "pinned"):
            other.delete(self.key)
        self.manager.recover(self.key)
        self.assertEqual(self.local_contents(), original)
        self.assertTrue(other.object_exists(self.key))
        self.manager.abort_offload_snapshot(self.key, snapshot_id, digest)
        self.assertEqual(self.local_contents(), original)
        self.assertFalse(other.object_exists(self.key))

    def test_abort_retains_bundle_pinned_by_another_owner(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "32345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.store.pin_object(self.key, digest, self.manager.owner_id)
        other_owner = "f" * 32
        self.store.pin_object(self.key, digest, other_owner)

        self.manager.abort_offload_snapshot(self.key, snapshot_id, digest)

        self.assertEqual(self.local_contents(), original)
        self.assertFalse(self.manager._offload_snapshot_dir(snapshot_id).exists())
        self.assertTrue(self.store.object_exists(self.key))
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key)
        self.store.unpin_object(self.key, digest, other_owner)
        self.store.delete(self.key)

    def test_abort_preserves_bundle_pinned_between_unpin_and_delete(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "34345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.store.pin_object(self.key, digest, self.manager.owner_id)
        other_owner = "e" * 32
        other = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        unpinned = threading.Event()
        continue_abort = threading.Event()
        original_unpin = self.store.unpin_object
        errors = []

        def pause_after_unpin(*args, **kwargs):
            original_unpin(*args, **kwargs)
            unpinned.set()
            if not continue_abort.wait(5):
                raise TimeoutError("abort did not resume after the competing pin")

        def abort_snapshot():
            try:
                self.manager.abort_offload_snapshot(self.key, snapshot_id, digest)
            except Exception as exc:
                errors.append(exc)

        with patch.object(self.store, "unpin_object", side_effect=pause_after_unpin):
            worker = threading.Thread(target=abort_snapshot, daemon=True)
            worker.start()
            try:
                self.assertTrue(unpinned.wait(3), "abort did not reach the unpin boundary")
                other.pin_object(self.key, digest, other_owner)
            finally:
                continue_abort.set()
            worker.join(5)

        self.assertFalse(worker.is_alive(), "abort did not finish after the competing pin")
        self.assertEqual(errors, [])
        self.assertEqual(self.local_contents(), original)
        self.assertTrue(other.object_exists(self.key))
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key)
        other.unpin_object(self.key, digest, other_owner)
        self.store.delete(self.key)

    def test_abort_crash_after_unpin_preserves_other_owner_and_can_retry(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "42345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.store.pin_object(self.key, digest, self.manager.owner_id)
        other_owner = "f" * 32
        self.store.pin_object(self.key, digest, other_owner)
        worker = multiprocessing.get_context("fork").Process(
            target=_abort_crash_after_unpin,
            args=(self.root, self.remote, self.manager.journal, snapshot_id, digest),
        )
        worker.start()
        worker.join(30)
        if worker.is_alive():
            worker.terminate()
            worker.join(5)
            self.fail("abort child did not reach crash point")
        self.assertEqual(worker.exitcode, 86)
        self.assertEqual(self.local_contents(), original)
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key)

        self.manager.abort_offload_snapshot(self.key, snapshot_id, digest)
        self.assertEqual(self.local_contents(), original)
        self.assertFalse(self.manager._offload_snapshot_dir(snapshot_id).exists())
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key)
        self.store.unpin_object(self.key, digest, other_owner)
        self.store.delete(self.key)

    def test_abort_does_not_unpin_when_local_data_changed(self):
        self.manager.record_access(self.key, when=100)
        snapshot_id = "22345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.store.pin_object(self.key, digest, self.manager.owner_id)
        local = self.root / "world/region/r.-2.5.mca"
        content = local.read_bytes()
        local.write_bytes(bytes([content[0] ^ 1]) + content[1:])
        with self.assertRaisesRegex(TierError, "retaining recovery copies"):
            self.manager.abort_offload_snapshot(self.key, snapshot_id, digest)
        self.assertTrue(self.manager._offload_snapshot_dir(snapshot_id).exists())
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key)
        self.assertTrue(self.store.object_exists(self.key))

    def test_interrupted_pin_write_fails_closed_and_preserves_local_bundle(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "52345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        pin = self.store._object_path(self.key) / f".fiesta-pin-{self.manager.owner_id}"

        def interrupted_pin(*_args):
            pin.write_bytes(digest[:12].encode("ascii"))
            raise OSError("simulated interrupted pin write")

        with patch.object(self.store, "pin_object", side_effect=interrupted_pin):
            with self.assertRaisesRegex(OSError, "interrupted pin"):
                self.manager.finalize_offload_snapshot(self.key, snapshot_id, digest, age_seconds=1)

        self.assertEqual(self.local_contents(), original)
        self.assertTrue(self.store.object_exists(self.key))
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key)
        with self.assertRaisesRegex(TierError, "pin is invalid"):
            self.store.pin_object(self.key, digest, self.manager.owner_id)
        with self.assertRaisesRegex(TierError, "pin is invalid"):
            self.store.unpin_object(self.key, digest, self.manager.owner_id)

    def test_pin_rejects_wrong_manifest_and_symlink(self):
        _manifest, digest = self.store.publish(self.key, self.files())
        with self.assertRaisesRegex(TierError, "manifest changed"):
            self.store.pin_object(self.key, "0" * 64, self.manager.owner_id)
        pin = self.store._object_path(self.key) / f".fiesta-pin-{self.manager.owner_id}"
        pin.symlink_to(self.store._manifest_path(self.key))
        with self.assertRaises(TierError):
            self.store.pin_object(self.key, digest, self.manager.owner_id)
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key)

    def test_unpin_rejects_symlink_fifo_and_malformed_content(self):
        _manifest, digest = self.store.publish(self.key, self.files())
        pin = self.store._object_path(self.key) / f".fiesta-pin-{self.manager.owner_id}"
        for kind in ("symlink", "fifo", "malformed"):
            with self.subTest(kind=kind):
                if kind == "symlink":
                    pin.symlink_to(self.store._manifest_path(self.key))
                elif kind == "fifo":
                    os.mkfifo(pin)
                else:
                    pin.write_bytes(b"incomplete")
                with self.assertRaises(TierError):
                    self.store.unpin_object(self.key, digest, self.manager.owner_id)
                with self.assertRaisesRegex(TierError, "pinned"):
                    self.store.delete(self.key)
                pin.unlink()

    def test_pin_operations_reject_unsafe_owner_ids(self):
        _manifest, digest = self.store.publish(self.key, self.files())
        for owner in ("", "../escape", "a" * 31, "A" * 32, "a" * 33, "a" * 31 + "/"):
            with self.subTest(owner=owner):
                with self.assertRaisesRegex(TierError, "invalid pin identity"):
                    self.store.pin_object(self.key, digest, owner)
                with self.assertRaisesRegex(TierError, "invalid pin identity"):
                    self.store.unpin_object(self.key, digest, owner)
        self.assertFalse(list(self.store._object_path(self.key).glob(".fiesta-pin*")))

    def reset_fixture(self):
        shutil.rmtree(self.root, ignore_errors=True)
        shutil.rmtree(self.remote, ignore_errors=True)
        shutil.rmtree(Path(self.temp.name) / "journal", ignore_errors=True)
        self.root.mkdir()
        self.create_bundle()
        self.store = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        self.manager = TierManager(
            self.root,
            Path(self.temp.name) / "journal" / "tier.sqlite",
            self.store,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )

    def create_bundle(self):
        root = self.root / "world"
        for component, content in (
            ("region", b"terrain region bytes"),
            ("entities", b"entity region bytes"),
            ("poi", b"poi region bytes"),
        ):
            path = root / component / "r.-2.5.mca"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        for component in ("region", "entities", "poi"):
            component_dir = root / component
            (component_dir / "c.-64.160.mcc").write_bytes(f"{component} external chunk data".encode())
            (component_dir / "c.0.0.mcc").write_bytes(b"different region; leave local")

    def local_contents(self):
        return {
            component: path.read_bytes()
            for component, path in RegionBundle(self.root, self.key).files().items()
        }

    def test_offload_restore_round_trip(self):
        original = self.local_contents()
        for component in ("region", "entities", "poi"):
            self.assertIn(f"{component}/c.-64.160.mcc", original)
            self.assertNotIn(f"{component}/c.0.0.mcc", original)
        self.manager.record_access(self.key, when=100)
        self.assertEqual(self.manager.cold_regions(500, now=700), [self.key])
        self.manager.offload(self.key)
        self.assertEqual(self.manager.state(self.key), "REMOTE_ONLY")
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())
        marker = self.root / "world/.world-tier/remote/r.-2.5.json"
        marker_payload = json.loads(marker.read_text(encoding="utf-8"))
        self.assertEqual(marker_payload["dimension_key"], "minecraft:overworld")
        self.assertEqual(marker_payload["manifest_sha256"], self.store.manifest_hash(self.key))
        self.assertGreater(self.store.usage(), 0)

        self.manager.restore(self.key)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertEqual(self.local_contents(), original)
        self.assertEqual(self.store.usage(), 0)
        self.assertFalse(marker.exists())
        self.assertEqual(self.lease.calls, 2)

    def test_remote_only_bundle_is_pinned_until_restore_is_durable(self):
        self.manager.offload(self.key)
        digest = self.manager.stored_manifest_hash(self.key)
        pin = self.store._object_path(self.key) / f".fiesta-pin-{self.manager.owner_id}"

        self.assertEqual(pin.read_text(encoding="ascii").strip(), digest)
        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key, expected_manifest_hash=digest)
        self.assertTrue(self.store.object_exists(self.key))

        self.manager.restore(self.key)

        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(pin.exists())
        self.assertFalse(self.store.object_exists(self.key))

    def test_remote_pin_prevents_delete_between_fetch_and_local_publication(self):
        fetch_completed = threading.Event()
        allow_restore = threading.Event()

        class BlockingFetchStore(DirectoryObjectStore):
            def fetch(self, key, destination, *, expected_manifest=None, expected_manifest_hash=None):
                manifest = super().fetch(
                    key,
                    destination,
                    expected_manifest=expected_manifest,
                    expected_manifest_hash=expected_manifest_hash,
                )
                fetch_completed.set()
                if not allow_restore.wait(5):
                    raise TimeoutError("fixture did not release restore")
                return manifest

        store = BlockingFetchStore(self.remote, max_bytes=10_000_000)
        manager = TierManager(
            self.root,
            Path(self.temp.name) / "journal" / "tier.sqlite",
            store,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )
        manager.offload(self.key)
        digest = manager.stored_manifest_hash(self.key)
        failure = []

        def restore():
            try:
                manager.restore(self.key)
            except Exception as exc:
                failure.append(exc)

        worker = threading.Thread(target=restore)
        worker.start()
        self.assertTrue(fetch_completed.wait(5))
        other_store = DirectoryObjectStore(self.remote, max_bytes=10_000_000)
        with self.assertRaisesRegex(TierError, "pinned"):
            other_store.delete(self.key, expected_manifest_hash=digest)
        self.assertTrue(store.object_exists(self.key))

        allow_restore.set()
        worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(failure, [])
        self.assertEqual(manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(store.object_exists(self.key))

    def test_publish_manifest_uses_bundle_member_name(self):
        files = RegionBundle(self.root, self.key).files()
        renamed_source = self.root / "renamed-entity-source.tmp"
        renamed_source.write_bytes(files["entities/r.-2.5.mca"].read_bytes())
        files["entities/r.-2.5.mca"] = renamed_source

        manifest, _digest = self.store.publish(self.key, files)

        self.assertEqual(manifest["files"]["entities/r.-2.5.mca"]["name"], "r.-2.5.mca")
        restored = self.root / "renamed-source-restore"
        self.assertEqual(self.store.fetch(self.key, restored), manifest)
        self.assertEqual(
            (restored / "entities/r.-2.5.mca").read_bytes(),
            renamed_source.read_bytes(),
        )

    def test_manifest_accepts_external_sidecars_for_every_region_component(self):
        for component in ("region", "entities", "poi"):
            self.assertTrue(self.store._valid_member(self.key, f"{component}/c.-64.160.mcc"))
            self.assertFalse(self.store._valid_member(self.key, f"{component}/c.0.0.mcc"))

    def test_nether_and_end_bundles_restore_all_components_and_sidecars(self):
        for dimension, world_path in (
            ("nether", "world_nether/DIM-1"),
            ("end", "world_the_end/DIM1"),
        ):
            key = RegionKey(dimension, -2, 5)
            root = self.root / world_path
            expected = {}
            for component in ("region", "entities", "poi"):
                for filename in ("r.-2.5.mca", "c.-64.160.mcc"):
                    path = root / component / filename
                    path.parent.mkdir(parents=True, exist_ok=True)
                    content = f"{dimension}/{component}/{filename}".encode()
                    path.write_bytes(content)
                    expected[f"{component}/{filename}"] = content

            self.assertEqual(
                {member: path.read_bytes() for member, path in RegionBundle(self.root, key).files().items()},
                expected,
            )
            self.manager.offload(key)
            self.assertEqual(self.manager.state(key), "REMOTE_ONLY")
            self.manager.restore(key)
            self.assertEqual(self.manager.state(key), "LOCAL_ONLY")
            restored = RegionBundle(self.root, key).files()
            self.assertEqual({member: path.read_bytes() for member, path in restored.items()}, expected)

    def test_staged_offload_releases_lease_during_publish_and_finalizes_unchanged_bundle(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        snapshot_dir, _metadata, staged = self.manager._read_offload_snapshot(self.key, snapshot_id)
        for member, path in staged.items():
            source = RegionBundle(self.root, self.key).files()[member]
            self.assertNotEqual(path.stat().st_ino, source.stat().st_ino)
            self.assertEqual(path.read_bytes(), original[member])

        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.assertTrue(self.store.object_exists(self.key))
        self.assertEqual(self.local_contents(), original)
        self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(self.manager.state(self.key), "REMOTE_ONLY")
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())
        self.assertFalse(snapshot_dir.exists())
        self.assertEqual(self.store.manifest_hash(self.key), manifest_hash)

    def test_staged_offload_aborts_if_region_was_accessed_during_remote_publish(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "22345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.manager.record_access(self.key)
        with self.assertRaisesRegex(TierError, "recently accessed"):
            self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.manager.abort_offload_snapshot(self.key, snapshot_id, manifest_hash)
        self.assertEqual(self.local_contents(), original)
        self.assertFalse(self.store.object_exists(self.key))

    def test_staged_offload_aborts_if_local_region_changes_during_publish(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "32345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        region = self.root / "world/region/r.-2.5.mca"
        region.write_bytes(b"changed while uploading")
        with self.assertRaisesRegex(TierError, "changed while its remote bundle was uploading"):
            self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        with self.assertRaisesRegex(TierError, "retaining recovery copies"):
            self.manager.abort_offload_snapshot(self.key, snapshot_id, manifest_hash)
        self.assertEqual(region.read_bytes(), b"changed while uploading")
        # Retain ambiguous remote data until the local bundle can be verified.
        self.assertTrue(self.store.object_exists(self.key))
        self.assertNotEqual(self.local_contents(), original)

    def test_staged_offload_refuses_corrupt_remote_members_before_eviction(self):
        original = self.local_contents()
        for member in sorted(original):
            with self.subTest(member=member):
                self.reset_fixture()
                self.manager.record_access(self.key, when=100)
                snapshot_id = "82345678-1234-1234-1234-123456789abc"
                self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
                manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
                remote_member = self.store._object_path(self.key) / member
                content = remote_member.read_bytes()
                remote_member.write_bytes(bytes([content[0] ^ 1]) + content[1:])
                with self.assertRaisesRegex(TierError, "verification failed"):
                    self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
                self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
                self.assertFalse(self.manager._marker_path(self.key).exists())
                self.assertEqual(self.local_contents(), original)

    def test_staged_offload_refuses_missing_remote_member_before_eviction(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "92345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        (self.store._object_path(self.key) / "poi/r.-2.5.mca").unlink()
        with self.assertRaisesRegex(TierError, "missing"):
            self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(self.local_contents(), original)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(self.manager._marker_path(self.key).exists())

    def test_staged_offload_checks_source_again_after_remote_verification(self):
        self.manager.record_access(self.key, when=100)
        snapshot_id = "a2345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        source = self.root / "world/region/r.-2.5.mca"
        fetch = self.store.fetch
        def fetch_then_change_source(*args, **kwargs):
            result = fetch(*args, **kwargs)
            source.write_bytes(b"changed during verification")
            return result
        with patch.object(self.store, "fetch", side_effect=fetch_then_change_source):
            with self.assertRaisesRegex(TierError, "changed while its remote bundle was uploading"):
                self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(source.read_bytes(), b"changed during verification")
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(self.manager._marker_path(self.key).exists())

    def test_staged_offload_rejects_manifest_change_after_download(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "e2345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        fetch = self.store.fetch
        def fetch_then_change_manifest(*args, **kwargs):
            result = fetch(*args, **kwargs)
            path = self.store._manifest_path(self.key)
            data = json.loads(path.read_text())
            data["extra"] = "changed after download"
            path.write_text(json.dumps(data))
            return result
        with patch.object(self.store, "fetch", side_effect=fetch_then_change_manifest):
            with self.assertRaisesRegex(TierError, "remote manifest changed after verification"):
                self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(self.local_contents(), original)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(self.manager._marker_path(self.key).exists())

    def test_staged_offload_rechecks_local_member_set_after_remote_verification(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "72345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        extra = self.root / "world/region/c.-63.161.mcc"
        fetch = self.store.fetch
        def fetch_then_add_sidecar(*args, **kwargs):
            result = fetch(*args, **kwargs)
            extra.write_bytes(b"new sidecar")
            return result
        with patch.object(self.store, "fetch", side_effect=fetch_then_add_sidecar):
            with self.assertRaisesRegex(TierError, "local bundle members changed during verification"):
                self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(extra.read_bytes(), b"new sidecar")
        self.assertEqual({k: v for k, v in self.local_contents().items() if k in original}, original)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(self.manager._marker_path(self.key).exists())

    def test_staged_offload_respects_free_space_for_remote_verification(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "b2345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.manager.local_free_reserve_bytes = shutil.disk_usage(self.root).free
        with self.assertRaisesRegex(TierError, "insufficient local free space to verify"):
            self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(self.local_contents(), original)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(self.manager._marker_path(self.key).exists())

    def test_staged_offload_checks_both_stage_and_server_filesystems(self):
        original = self.local_contents()
        for low_path in ("stage", "server"):
            with self.subTest(low_path=low_path):
                self.reset_fixture()
                self.manager.record_access(self.key, when=100)
                snapshot_id = "f2345678-1234-1234-1234-123456789abc"
                self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
                manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
                self.manager.local_free_reserve_bytes = 1000
                usage = shutil.disk_usage(self.root)
                def sample(path):
                    is_stage = Path(path) == self.root / ".world-tier-stage"
                    free = 999 if (is_stage == (low_path == "stage")) else 1_000_000
                    return type(usage)(usage.total, usage.used, free)
                with patch("fiesta_world_tier.store.shutil.disk_usage", side_effect=sample):
                    with self.assertRaisesRegex(TierError, "insufficient local free space to verify"):
                        self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
                self.assertEqual(self.local_contents(), original)
                self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
                self.assertFalse(self.manager._marker_path(self.key).exists())

    def test_staged_offload_preserves_local_files_if_verification_fails(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "c2345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        with patch.object(self.store, "fetch", side_effect=TierError("remote unavailable")):
            with self.assertRaisesRegex(TierError, "remote unavailable"):
                self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(self.local_contents(), original)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(self.manager._marker_path(self.key).exists())
        self.assertFalse(list((self.root / ".world-tier-stage").glob("restore-verify-*")))

    def test_staged_offload_rechecks_reserve_after_remote_verification(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "d2345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        self.manager.local_free_reserve_bytes = 1000
        usage = shutil.disk_usage(self.root)
        before = type(usage)(usage.total, usage.used, 1_000_000)
        after = type(usage)(usage.total, usage.used, 999)
        with patch("fiesta_world_tier.store.shutil.disk_usage", side_effect=[before, before, after]):
            with self.assertRaisesRegex(TierError, "reserve would be breached"):
                self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(self.local_contents(), original)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(self.manager._marker_path(self.key).exists())
        self.assertFalse(list((self.root / ".world-tier-stage").glob("restore-verify-*")))

    def test_staged_offload_recovers_after_interrupted_local_eviction(self):
        original = self.local_contents()
        self.manager.record_access(self.key, when=100)
        snapshot_id = "33345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)

        interrupted_member = self.root / "world/entities/r.-2.5.mca"
        original_unlink = Path.unlink

        def interrupt_entity_delete(path, *args, **kwargs):
            if path == interrupted_member:
                raise OSError("simulated eviction interruption")
            return original_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", interrupt_entity_delete):
            with self.assertRaisesRegex(OSError, "simulated eviction interruption"):
                self.manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)

        marker = self.manager._marker_path(self.key)
        self.assertTrue(marker.is_file())
        self.assertEqual(self.manager.state(self.key), "EVICTING")
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())
        self.assertTrue(self.store.object_exists(self.key))

        with self.assertRaisesRegex(TierError, "remote marker is present; retaining recovery copy"):
            self.manager.abort_offload_snapshot(self.key, snapshot_id, manifest_hash)
        self.assertTrue(self.manager._offload_snapshot_dir(snapshot_id).is_dir())
        self.assertTrue(self.store.object_exists(self.key))
        restarted_manager = TierManager(
            self.root,
            self.manager.journal,
            self.store,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )
        restarted_manager.recover(self.key)

        self.assertEqual(restarted_manager.state(self.key), "LOCAL_ONLY")
        self.assertEqual(self.local_contents(), original)
        self.assertFalse(marker.exists())
        self.assertEqual(self.store.usage(), 0)
        restarted_manager.abort_offload_snapshot(self.key, snapshot_id, manifest_hash)
        self.assertFalse(self.manager._offload_snapshot_dir(snapshot_id).exists())

    def test_staged_offload_recovers_after_crash_at_every_member_deletion(self):
        original = self.local_contents()
        member_count = len(original)
        journal = Path(self.temp.name) / "journal" / "tier.sqlite"
        snapshot_id = "33345678-1234-1234-1234-123456789abc"
        for stop_after in range(1, member_count + 1):
            with self.subTest(deleted_members=stop_after):
                self.reset_fixture()
                self.manager.record_access(self.key, when=100)
                self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
                manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
                process = multiprocessing.get_context("fork").Process(
                    target=_offload_crash_at_member_delete,
                    args=(self.root, self.remote, journal, snapshot_id, manifest_hash, stop_after),
                )
                process.start()
                process.join(30)
                if process.is_alive():
                    process.terminate()
                    process.join(5)
                    self.fail("offload child did not reach its crash point")
                self.assertEqual(process.exitcode, 86)
                self.assertEqual(self.manager.state(self.key), "EVICTING")
                self.assertTrue(self.manager._marker_path(self.key).is_file())
                self.assertTrue(self.store.object_exists(self.key))

                self.manager.recover(self.key)

                self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
                self.assertEqual(self.local_contents(), original)
                self.assertFalse(self.manager._marker_path(self.key).exists())
                self.assertFalse(self.store.object_exists(self.key))

    def test_staged_offload_recovers_after_crash_at_journal_and_marker_transitions(self):
        original = self.local_contents()
        journal = Path(self.temp.name) / "journal" / "tier.sqlite"
        snapshot_id = "33345678-1234-1234-1234-123456789abc"
        for boundary in ("EVICTING", "marker_written", "REMOTE_ONLY"):
            with self.subTest(boundary=boundary):
                self.reset_fixture()
                self.manager.record_access(self.key, when=100)
                self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
                manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
                process = multiprocessing.get_context("fork").Process(
                    target=_offload_crash_at_transition,
                    args=(self.root, self.remote, journal, snapshot_id, manifest_hash, boundary),
                )
                process.start()
                process.join(30)
                if process.is_alive():
                    process.terminate()
                    process.join(5)
                    self.fail("offload child did not reach its crash point")
                self.assertEqual(process.exitcode, 86)
                self.assertEqual(self.manager.state(self.key), "REMOTE_ONLY" if boundary == "REMOTE_ONLY" else "EVICTING")
                self.assertEqual(self.manager._marker_path(self.key).exists(), boundary != "EVICTING")
                self.assertTrue(self.store.object_exists(self.key))

                self.manager.recover(self.key)

                self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
                self.assertEqual(self.local_contents(), original)
                self.assertFalse(self.manager._marker_path(self.key).exists())
                self.assertFalse(self.store.object_exists(self.key))

    def test_stale_stage_recovery_deletes_only_unmarked_remote_duplicate(self):
        self.manager.record_access(self.key, when=100)
        snapshot_id = "42345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        snapshot_dir = self.manager._offload_snapshot_dir(snapshot_id)
        metadata_path = snapshot_dir / "snapshot.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["created_at"] = 100.0
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        metadata_path.chmod(0o600)

        cleaned = self.manager.cleanup_stale_offload_snapshots(max_age_seconds=100, now=201)
        self.assertEqual(cleaned, 1)
        self.assertFalse(snapshot_dir.exists())
        self.assertFalse(self.store.object_exists(self.key))
        self.assertTrue((self.root / "world/region/r.-2.5.mca").exists())
        self.assertEqual(len(manifest_hash), 64)

    def test_stale_stage_recovery_keeps_remote_bundle_when_marker_exists(self):
        self.manager.record_access(self.key, when=100)
        snapshot_id = "52345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        snapshot_dir = self.manager._offload_snapshot_dir(snapshot_id)
        metadata_path = snapshot_dir / "snapshot.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["created_at"] = 100.0
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        metadata_path.chmod(0o600)
        self.manager._write_remote_marker(self.key, manifest_hash)

        with self.assertRaisesRegex(TierError, "remote marker is present; retaining recovery copy"):
            self.manager.cleanup_stale_offload_snapshots(max_age_seconds=100, now=201)
        self.assertTrue(snapshot_dir.is_dir())
        self.assertTrue(self.store.object_exists(self.key))
        self.assertTrue((self.root / "world/.world-tier/remote/r.-2.5.json").exists())

    def test_abort_preserves_staged_copy_when_marked_remote_bundle_is_missing(self):
        self.manager.record_access(self.key, when=100)
        snapshot_id = "62345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        snapshot_dir = self.manager._offload_snapshot_dir(snapshot_id)
        self.manager._write_remote_marker(self.key, manifest_hash)
        self.store.delete(self.key, expected_manifest_hash=manifest_hash)
        (self.root / "world/entities/r.-2.5.mca").unlink()

        with self.assertRaisesRegex(TierError, "remote marker is present; retaining recovery copy"):
            self.manager.abort_offload_snapshot(self.key, snapshot_id, manifest_hash)

        self.assertTrue(snapshot_dir.is_dir())
        self.assertTrue(self.manager._marker_path(self.key).is_file())
        self.assertFalse(self.store.object_exists(self.key))

    def test_abort_preserves_staged_copy_when_marked_remote_bundle_is_corrupt(self):
        self.manager.record_access(self.key, when=100)
        snapshot_id = "72345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = self.manager.publish_offload_snapshot(self.key, snapshot_id)
        snapshot_dir = self.manager._offload_snapshot_dir(snapshot_id)
        self.manager._write_remote_marker(self.key, manifest_hash)
        (self.store._object_path(self.key) / "region/r.-2.5.mca").write_bytes(b"corrupt")
        (self.root / "world/entities/r.-2.5.mca").unlink()

        with self.assertRaisesRegex(TierError, "remote marker is present; retaining recovery copy"):
            self.manager.abort_offload_snapshot(self.key, snapshot_id, manifest_hash)

        self.assertTrue(snapshot_dir.is_dir())
        self.assertTrue(self.manager._marker_path(self.key).is_file())
        self.assertTrue(self.store.object_exists(self.key))

    def test_abort_preserves_staged_copy_when_unmarked_region_is_incomplete(self):
        self.manager.record_access(self.key, when=100)
        snapshot_id = "82345678-1234-1234-1234-123456789abc"
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        snapshot_dir = self.manager._offload_snapshot_dir(snapshot_id)
        (self.root / "world/entities/r.-2.5.mca").unlink()

        with self.assertRaisesRegex(TierError, "local bundle does not match snapshot; retaining recovery copies"):
            self.manager.abort_offload_snapshot(self.key, snapshot_id)

        self.assertTrue(snapshot_dir.is_dir())
        self.assertFalse(self.store.object_exists(self.key))

    def test_stale_offload_cleanup_preserves_stage_with_unreadable_identity(self):
        snapshot_id = "92345678-1234-1234-1234-123456789abc"
        self.manager.record_access(self.key, when=100)
        self.manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        snapshot_dir = self.manager._offload_snapshot_dir(snapshot_id)
        (snapshot_dir / "snapshot.json").write_text("not json", encoding="utf-8")
        os.utime(snapshot_dir, (100, 100))

        with self.assertRaisesRegex(TierError, "no valid region identity; retaining copy"):
            self.manager.cleanup_stale_offload_snapshots(max_age_seconds=100, now=201)

        self.assertTrue(snapshot_dir.is_dir())

    def test_stale_restore_stage_cleanup_keeps_recent_and_unknown_directories(self):
        stage_root = self.root / ".world-tier-stage"
        stale = stage_root / "restore-stale"
        recent = stage_root / "restore-current"
        other = stage_root / "unrelated"
        for directory in (stale, recent, other):
            directory.mkdir(parents=True, exist_ok=True)
            (directory / "partial-region.mca").write_bytes(b"partial")
        os.utime(stale, (100, 100))
        os.utime(recent, (150, 150))
        os.utime(other, (50, 50))

        cleaned = self.manager.cleanup_stale_restore_stages(max_age_seconds=100, now=201)

        self.assertEqual(cleaned, 1)
        self.assertFalse(stale.exists())
        self.assertTrue(recent.is_dir())
        self.assertTrue(other.is_dir())

    def test_stale_restore_stage_cleanup_rejects_symlinks(self):
        stage_root = self.root / ".world-tier-stage"
        stage_root.mkdir()
        target = Path(self.temp.name) / "outside-stage"
        target.mkdir()
        (target / "kept.mca").write_bytes(b"preserve")
        (stage_root / "restore-symlink").symlink_to(target, target_is_directory=True)

        with self.assertRaisesRegex(TierError, "unsafe staged restore path"):
            self.manager.cleanup_stale_restore_stages(max_age_seconds=100, now=201)

        self.assertEqual((target / "kept.mca").read_bytes(), b"preserve")

    def test_paper_restore_can_recover_from_marker_after_journal_loss(self):
        original = self.local_contents()
        self.manager.offload(self.key)
        marker = json.loads((self.root / "world/.world-tier/remote/r.-2.5.json").read_text(encoding="utf-8"))
        new_manager = TierManager(
            self.root,
            Path(self.temp.name) / "replacement-journal.sqlite",
            self.store,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )
        new_manager.restore(self.key, expected_manifest_hash=marker["manifest_sha256"])
        self.assertEqual(self.local_contents(), original)
        self.assertFalse((self.root / "world/.world-tier/remote/r.-2.5.json").exists())

    def test_catalog_seeds_existing_files_as_new_until_tracking_age_passes(self):
        self.assertEqual(self.manager.catalog_local_regions(when=100), 1)
        self.assertEqual(self.manager.cold_regions(500, now=599), [])
        self.assertEqual(self.manager.cold_regions(500, now=600), [self.key])

    def test_catalog_can_use_verified_atime_as_conservative_initial_history(self):
        for path in RegionBundle(self.root, self.key).files().values():
            os.utime(path, (100, 990))
        self.assertEqual(self.manager.catalog_local_regions(trust_atime=True), 1)
        self.assertEqual(self.manager.cold_regions(500, now=1000), [self.key])

    def test_catalog_imports_durable_paper_access_timestamp(self):
        self.manager._write_access_marker(self.key, 900)
        self.assertEqual(self.manager.catalog_local_regions(when=1000), 1)
        self.assertEqual(self.manager.cold_regions(200, now=1000), [])
        self.assertEqual(self.manager.cold_regions(99, now=1000), [self.key])

    def test_corrupt_access_marker_fails_closed(self):
        marker = self.manager._access_marker_path(self.key)
        marker.parent.mkdir(parents=True)
        marker.write_text("not-a-timestamp\n", encoding="ascii")
        with self.assertRaisesRegex(TierError, "invalid region access marker"):
            self.manager.catalog_local_regions(when=1000)

    def test_budget_plan_selects_oldest_cold_bundles_until_target(self):
        newer_key = RegionKey("overworld", 1, 0)
        newer_region = self.root / "world/region/r.1.0.mca"
        newer_region.write_bytes(b"newer region bytes")
        self.manager.record_access(self.key, when=100)
        self.manager.record_access(newer_key, when=500)
        old_size = self.manager.local_region_size(self.key)
        total_size = old_size + self.manager.local_region_size(newer_key)

        plan = self.manager.plan_local_budget(
            target_bytes=total_size - old_size,
            age_seconds=100,
            now=1000,
        )

        self.assertEqual(plan["current_bytes"], total_size)
        self.assertEqual(plan["planned_bytes"], old_size)
        self.assertGreater(plan["planned_remote_bytes"], plan["planned_bytes"])
        self.assertEqual(plan["unmet_bytes"], 0)
        self.assertEqual([item["key"] for item in plan["selected"]], [self.key])

    def test_budget_plan_respects_measured_remote_headroom(self):
        self.manager.record_access(self.key, when=100)
        remote_size = self.manager.local_region_remote_size(self.key)

        blocked = self.manager.plan_local_budget(
            0, age_seconds=100, now=1000, remote_available_bytes=remote_size - 1
        )
        self.assertEqual(blocked["selected"], [])
        self.assertEqual(blocked["planned_remote_bytes"], 0)
        self.assertEqual(blocked["unmet_bytes"], blocked["current_bytes"])

        fitting = self.manager.plan_local_budget(
            0, age_seconds=100, now=1000, remote_available_bytes=remote_size
        )
        self.assertEqual([item["key"] for item in fitting["selected"]], [self.key])
        self.assertEqual(fitting["planned_remote_bytes"], remote_size)

    def test_budget_plan_can_limit_result_to_one_bundle_per_cycle(self):
        newer_key = RegionKey("overworld", 1, 0)
        newer_region = self.root / "world/region/r.1.0.mca"
        newer_region.write_bytes(b"newer region bytes")
        self.manager.record_access(self.key, when=100)
        self.manager.record_access(newer_key, when=500)

        plan = self.manager.plan_local_budget(
            target_bytes=0,
            age_seconds=100,
            now=1000,
            max_selected=1,
        )

        self.assertEqual([item["key"] for item in plan["selected"]], [self.key])
        self.assertEqual(plan["planned_bytes"], self.manager.local_region_size(self.key))
        self.assertGreater(plan["unmet_bytes"], 0)

    def test_budget_plan_leaves_target_unmet_when_only_region_is_hot_or_protected(self):
        size = self.manager.local_region_size(self.key)
        self.manager.record_access(self.key, when=950)
        hot_plan = self.manager.plan_local_budget(0, age_seconds=100, now=1000)
        self.assertEqual(hot_plan["selected"], [])
        self.assertEqual(hot_plan["unmet_bytes"], size)

        protected_plan = self.manager.plan_local_budget(
            0, age_seconds=100, protected_regions={self.key.name}, now=2000
        )
        self.assertEqual(protected_plan["selected"], [])
        self.assertEqual(protected_plan["unmet_bytes"], size)

    def test_busy_region_is_never_evicted(self):
        self.lease.allow = False
        with self.assertRaisesRegex(TierError, "busy"):
            self.manager.offload(self.key)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertTrue((self.root / "world/region/r.-2.5.mca").exists())
        self.assertEqual(self.store.usage(), 0)

    def test_quota_rejection_keeps_local_bundle(self):
        tiny_store = DirectoryObjectStore(Path(self.temp.name) / "tiny", max_bytes=1)
        manager = TierManager(
            self.root,
            Path(self.temp.name) / "tiny.sqlite",
            tiny_store,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )
        with self.assertRaisesRegex(TierError, "quota"):
            manager.offload(self.key)
        self.assertTrue((self.root / "world/region/r.-2.5.mca").exists())
        self.assertEqual(manager.state(self.key), "LOCAL_ONLY")

    def test_restore_respects_local_free_space_reserve(self):
        manager = TierManager(
            self.root,
            Path(self.temp.name) / "reserve.sqlite",
            self.store,
            self.lease.acquire,
            local_free_reserve_bytes=2**80,
        )
        manager.offload(self.key)
        with self.assertRaisesRegex(TierError, "insufficient local free space"):
            manager.restore(self.key)
        self.assertEqual(manager.state(self.key), "REMOTE_ONLY")
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())

    def test_restore_cleans_partial_stage_and_retries_after_enospc(self):
        self.manager.offload(self.key)
        marker = self.root / "world/.world-tier/remote/r.-2.5.json"

        def fail_during_copy(source, destination, length=1024 * 1024):
            destination.write(source.read(5))
            raise OSError(errno.ENOSPC, "fixture disk full")

        with patch("fiesta_world_tier.store.shutil.copyfileobj", side_effect=fail_during_copy):
            with self.assertRaisesRegex(OSError, "fixture disk full"):
                self.manager.restore(self.key)

        self.assertEqual(self.manager.state(self.key), "RESTORING")
        self.assertEqual(json.loads(marker.read_text())["state"], "RESTORING")
        self.assertTrue(self.store.object_exists(self.key))
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())
        self.assertEqual(list((self.root / ".world-tier-stage").iterdir()), [])

        self.manager.recover(self.key)

        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertEqual(self.local_contents()["region/r.-2.5.mca"], b"terrain region bytes")
        self.assertFalse(marker.exists())
        self.assertFalse(self.store.object_exists(self.key))

    def test_restore_recovers_when_enospc_interrupts_member_publication(self):
        original = self.local_contents()
        self.manager.offload(self.key)
        marker = self.root / "world/.world-tier/remote/r.-2.5.json"
        stage_root = (self.root / ".world-tier-stage").resolve()
        replace = os.replace
        staged_moves = 0

        def fail_on_second_stage_move(source, destination):
            nonlocal staged_moves
            source_path = Path(source)
            if source_path.resolve().is_relative_to(stage_root):
                staged_moves += 1
                if staged_moves == 2:
                    raise OSError(errno.ENOSPC, "fixture directory full")
            return replace(source, destination)

        with patch("fiesta_world_tier.store.os.replace", side_effect=fail_on_second_stage_move):
            with self.assertRaisesRegex(OSError, "fixture directory full"):
                self.manager.restore(self.key)

        self.assertEqual(staged_moves, 2)
        self.assertEqual(self.manager.state(self.key), "RESTORING")
        self.assertEqual(json.loads(marker.read_text())["state"], "RESTORING")
        self.assertTrue(self.store.object_exists(self.key))
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())
        self.assertTrue((self.root / "world/entities/c.-64.160.mcc").is_file())
        self.assertFalse((self.root / "world/entities/r.-2.5.mca").exists())
        self.assertEqual(list(stage_root.iterdir()), [])

        self.manager.recover(self.key)

        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertEqual(self.local_contents(), original)
        self.assertFalse(marker.exists())
        self.assertFalse(self.store.object_exists(self.key))

    def test_restore_recovers_after_crash_at_every_member_publication(self):
        original = self.local_contents()
        journal = Path(self.temp.name) / "journal" / "tier.sqlite"
        marker = self.root / "world/.world-tier/remote/r.-2.5.json"
        self.manager.offload(self.key)
        member_count = len(self.store.read_manifest(self.key)["files"])

        for stop_after in range(1, member_count + 1):
            with self.subTest(published_members=stop_after):
                if stop_after > 1:
                    self.manager.offload(self.key)
                process = multiprocessing.get_context("fork").Process(
                    target=_restore_crash_at_member_publish,
                    args=(self.root, self.remote, journal, stop_after),
                )
                process.start()
                process.join(30)
                if process.is_alive():
                    process.terminate()
                    process.join(5)
                    self.fail("restore child did not reach its crash point")
                self.assertEqual(process.exitcode, 86)
                self.assertEqual(self.manager.state(self.key), "RESTORING")
                self.assertEqual(json.loads(marker.read_text())["state"], "RESTORING")
                self.assertTrue(self.store.object_exists(self.key))

                self.manager.recover(self.key)

                self.assertEqual(self.local_contents(), original)
                self.assertFalse(marker.exists())
                self.assertFalse(self.store.object_exists(self.key))

    def test_restore_cleanup_recovers_after_crash_at_each_boundary(self):
        original = self.local_contents()
        journal = Path(self.temp.name) / "journal" / "tier.sqlite"
        marker = self.manager._marker_path(self.key)

        for boundary in ("marker_removed", "cached", "unpinned", "partial_delete", "manifest_removed", "remote_deleted"):
            with self.subTest(boundary=boundary):
                self.reset_fixture()
                self.manager.offload(self.key)
                process = multiprocessing.get_context("fork").Process(
                    target=_restore_crash_at_cleanup_boundary,
                    args=(self.root, self.remote, journal, boundary),
                )
                process.start()
                process.join(30)
                if process.is_alive():
                    process.terminate()
                    process.join(5)
                    self.fail("restore child did not reach its cleanup crash point")
                self.assertEqual(process.exitcode, 86)
                self.assertEqual(self.local_contents(), original)
                self.assertFalse(marker.exists())
                digest = self.manager.stored_manifest_hash(self.key)
                if boundary in ("marker_removed", "cached"):
                    with self.assertRaisesRegex(TierError, "pinned"):
                        self.store.delete(self.key, expected_manifest_hash=digest)

                self.manager.recover(self.key)

                self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
                self.assertEqual(self.local_contents(), original)
                self.assertFalse(marker.exists())
                self.assertFalse(self.store.object_exists(self.key))

    def test_cached_cleanup_preserves_remote_copy_when_local_bundle_changed(self):
        original = self.local_contents()
        journal = Path(self.temp.name) / "journal" / "tier.sqlite"
        marker = self.manager._marker_path(self.key)
        self.manager.offload(self.key)
        process = multiprocessing.get_context("fork").Process(
            target=_restore_crash_at_cleanup_boundary,
            args=(self.root, self.remote, journal, "cached"),
        )
        process.start()
        process.join(30)
        self.assertEqual(process.exitcode, 86)

        changed = b"newer local terrain"
        (self.root / "world/region/r.-2.5.mca").write_bytes(changed)
        self.manager.recover(self.key)

        self.assertEqual(self.manager.state(self.key), "CACHED")
        self.assertEqual((self.root / "world/region/r.-2.5.mca").read_bytes(), changed)
        self.assertTrue(self.store.object_exists(self.key))
        self.assertFalse(marker.exists())
        self.assertNotEqual(self.local_contents(), original)

    def test_cached_cleanup_preserves_unlisted_remote_data_and_manifest(self):
        self.manager.offload(self.key)
        object_path = self.store._object_path(self.key)
        manifest = self.store._manifest_path(self.key)
        extra = object_path / "unexpected.dat"
        extra.write_bytes(b"preserve")

        with self.assertRaisesRegex(TierError, "unlisted"):
            self.manager.restore(self.key)

        self.manager.recover(self.key)

        self.assertEqual(self.manager.state(self.key), "CACHED")
        self.assertTrue(manifest.is_file())
        self.assertEqual(extra.read_bytes(), b"preserve")
        self.assertTrue((object_path / "region" / "r.-2.5.mca").is_file())
        with self.assertRaisesRegex(TierError, "requires recovery before offload"):
            self.manager.offload(self.key)
        with self.assertRaisesRegex(TierError, "requires recovery before offload"):
            self.manager.snapshot_offload(
                self.key,
                "11111111-1111-1111-1111-111111111111",
                age_seconds=1,
            )
        self.assertNotIn(self.key, self.manager.cold_regions(age_seconds=0, now=9_999_999_999))

    def test_manifest_change_during_fetch_never_publishes_local_data(self):
        store = MutatingManifestStore(Path(self.temp.name) / "mutating", max_bytes=10_000_000)
        manager = TierManager(
            self.root,
            Path(self.temp.name) / "mutating.sqlite",
            store,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )
        manager.offload(self.key)
        with self.assertRaisesRegex(TierError, "remote manifest changed during restore"):
            manager.restore(self.key)
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())
        self.assertGreater(store.usage(), 0)

    def test_failed_upload_keeps_local_bundle(self):
        broken = BrokenStore(Path(self.temp.name) / "broken", max_bytes=1000)
        manager = TierManager(
            self.root,
            Path(self.temp.name) / "broken.sqlite",
            broken,
            self.lease.acquire,
            local_free_reserve_bytes=0,
        )
        with self.assertRaisesRegex(OSError, "interrupted"):
            manager.offload(self.key)
        self.assertTrue((self.root / "world/region/r.-2.5.mca").exists())
        self.assertEqual(manager.state(self.key), "LOCAL_ONLY")

    def test_remote_corruption_fails_closed_without_publishing_local_files(self):
        self.manager.offload(self.key)
        remote_region = self.store._object_path(self.key) / "region/r.-2.5.mca"
        remote_region.write_bytes(b"X" * len(b"terrain region bytes"))
        with self.assertRaisesRegex(TierError, "checksum mismatch|verification failed"):
            self.manager.restore(self.key)
        self.assertEqual(self.manager.state(self.key), "RESTORING")
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())

    def test_journal_manifest_hash_detects_manifest_tampering(self):
        self.manager.offload(self.key)
        manifest_path = self.store._manifest_path(self.key)
        manifest_path.write_text("{}\n", encoding="utf-8")
        with self.assertRaisesRegex(TierError, "manifest checksum mismatch"):
            self.manager.restore(self.key)
        self.assertFalse((self.root / "world/region/r.-2.5.mca").exists())

    def test_corrupt_existing_remote_object_never_replaces_a_good_local_copy(self):
        self.manager.offload(self.key)
        remote_region = self.store._object_path(self.key) / "region/r.-2.5.mca"
        remote_region.write_bytes(b"X" * len(b"terrain region bytes"))
        self.create_bundle()
        self.manager._set_state(self.key, "LOCAL_ONLY")

        with self.assertRaisesRegex(TierError, "checksum mismatch"):
            self.manager.offload(self.key)
        self.assertEqual(self.local_contents()["region/r.-2.5.mca"], b"terrain region bytes")

    def test_interrupted_eviction_is_healed_from_verified_remote_bundle(self):
        original = self.local_contents()
        self.manager.offload(self.key)
        self.manager._set_state(self.key, "EVICTING")
        marker = self.manager._marker_path(self.key)
        marker_payload = json.loads(marker.read_text(encoding="utf-8"))
        marker_payload["state"] = "EVICTING"
        marker.write_text(json.dumps(marker_payload), encoding="utf-8")
        (self.root / "world/region/r.-2.5.mca").write_bytes(b"partial local fragment")
        self.manager.recover(self.key)
        self.assertEqual(self.manager.state(self.key), "LOCAL_ONLY")
        self.assertEqual(self.local_contents(), original)

    def test_bundle_rejects_symlink_members(self):
        path = self.root / "world/entities/r.-2.5.mca"
        path.unlink()
        outside = Path(self.temp.name) / "outside.mca"
        outside.write_bytes(b"outside")
        path.symlink_to(outside)
        with self.assertRaisesRegex(TierError, "regular region file"):
            RegionBundle(self.root, self.key).files()

    def test_bundle_rejects_symlink_sidecars_in_each_component(self):
        outside = Path(self.temp.name) / "outside.mcc"
        outside.write_bytes(b"outside")
        for component in ("region", "entities", "poi"):
            path = self.root / "world" / component / "c.-64.160.mcc"
            path.unlink()
            path.symlink_to(outside)
            with self.subTest(component=component):
                with self.assertRaisesRegex(TierError, "regular external chunk file"):
                    RegionBundle(self.root, self.key).files()
            path.unlink()
            path.write_bytes(b"external chunk data")

    def test_invalid_dimension_rejected(self):
        with self.assertRaises(ValueError):
            RegionKey("../outside", 0, 0)


if __name__ == "__main__":
    unittest.main()
