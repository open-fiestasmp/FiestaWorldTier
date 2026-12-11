import os
import pwd
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path, PurePosixPath
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fiesta_world_tier.openssh_store import OpenSSHConfig, OpenSSHObjectStore
from fiesta_world_tier.store import (
    ObjectPinnedError,
    RegionBundle,
    RegionKey,
    TierError,
    TierManager,
)


class OpenSSHLiveStoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.environ.get("FIESTA_REQUIRE_SSHD_TEST") != "1":
            raise unittest.SkipTest("set FIESTA_REQUIRE_SSHD_TEST=1 to run the loopback SSH test")
        sshd = shutil.which("sshd")
        if sshd is None:
            raise RuntimeError("sshd is required for the loopback SSH test")
        cls.sshd = sshd

        cls.username = pwd.getpwuid(os.geteuid()).pw_name
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9._-]*", cls.username):
            raise RuntimeError("current user name is not safe for the temporary sshd config")
        cls.root = Path(tempfile.mkdtemp(prefix=".fiesta-ssh-store-test-", dir=Path.home()))
        cls.daemon_log = cls.root / "sshd.log"
        cls.daemon = None
        cls.original_home = os.environ.get("HOME")
        try:
            cls.host_key = cls.root / "host_key"
            cls.identity_file = cls.root / "client_key"
            cls.authorized_keys = cls.root / "authorized_keys"
            cls.known_hosts = cls.root / "known_hosts"
            cls.sshd_config = cls.root / "sshd_config"
            subprocess.run(
                ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(cls.host_key)],
                check=True,
                capture_output=True,
                text=True,
            )
            subprocess.run(
                ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(cls.identity_file)],
                check=True,
                capture_output=True,
                text=True,
            )
            cls.authorized_keys.write_text(
                cls.identity_file.with_suffix(".pub").read_text(encoding="ascii"),
                encoding="ascii",
            )
            cls.authorized_keys.chmod(0o600)

            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                cls.port = probe.getsockname()[1]
            host_public = cls.host_key.with_suffix(".pub").read_text(encoding="ascii").split()
            cls.known_hosts.write_text(
                f"[127.0.0.1]:{cls.port} {host_public[0]} {host_public[1]}\n",
                encoding="ascii",
            )
            cls.sshd_config.write_text(
                "\n".join((
                    f"Port {cls.port}",
                    "ListenAddress 127.0.0.1",
                    f"HostKey {cls.host_key}",
                    f"PidFile {cls.root / 'sshd.pid'}",
                    f"AuthorizedKeysFile {cls.authorized_keys}",
                    "PasswordAuthentication no",
                    "KbdInteractiveAuthentication no",
                    "PubkeyAuthentication yes",
                    "PermitRootLogin no",
                    "PermitUserRC no",
                    "AllowTcpForwarding no",
                    "AllowAgentForwarding no",
                    "X11Forwarding no",
                    "UsePAM no",
                    "StrictModes no",
                    f"AllowUsers {cls.username}",
                    "Subsystem sftp internal-sftp",
                    "LogLevel ERROR",
                    "",
                )),
                encoding="utf-8",
            )
            check = subprocess.run(
                [sshd, "-t", "-f", str(cls.sshd_config)],
                check=False,
                capture_output=True,
                text=True,
            )
            if check.returncode != 0:
                raise RuntimeError(f"temporary sshd config is invalid: {check.stderr.strip()}")

            cls._start_daemon()

            ssh_home = cls.root / "ssh-home"
            ssh_config_dir = ssh_home / ".ssh"
            ssh_config_dir.mkdir(parents=True, mode=0o700)
            (ssh_config_dir / "config").write_text(
                "Host *\n"
                "    HostName 127.0.0.1\n"
                "    ProxyCommand none\n"
                "    ProxyJump none\n"
                "    CanonicalizeHostname no\n",
                encoding="ascii",
            )
            os.environ["HOME"] = str(ssh_home)
        except BaseException:
            cls._stop_daemon()
            cls._restore_home()
            shutil.rmtree(cls.root)
            raise

    @classmethod
    def tearDownClass(cls):
        cls._stop_daemon()
        cls._restore_home()
        if hasattr(cls, "root"):
            shutil.rmtree(cls.root)

    @classmethod
    def _restore_home(cls):
        original_home = getattr(cls, "original_home", None)
        if original_home is None:
            os.environ.pop("HOME", None)
        else:
            os.environ["HOME"] = original_home

    @classmethod
    def _stop_daemon(cls):
        daemon = getattr(cls, "daemon", None)
        if daemon is not None and daemon.poll() is None:
            daemon.terminate()
            try:
                daemon.wait(timeout=3)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait(timeout=3)
        log_file = getattr(cls, "_daemon_log_file", None)
        if log_file is not None and not log_file.closed:
            log_file.close()

    @classmethod
    def _start_daemon(cls):
        cls._daemon_log_file = cls.daemon_log.open("a", encoding="utf-8")
        cls.daemon = subprocess.Popen(
            [cls.sshd, "-D", "-e", "-f", str(cls.sshd_config)],
            stdout=subprocess.DEVNULL,
            stderr=cls._daemon_log_file,
            text=True,
        )
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if cls.daemon.poll() is not None:
                cls._daemon_log_file.flush()
                raise RuntimeError(f"temporary sshd exited: {cls.daemon_log.read_text(encoding='utf-8')}")
            try:
                with socket.create_connection(("127.0.0.1", cls.port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("temporary sshd did not bind to loopback")

    def _new_store(self):
        store_root = PurePosixPath(str(self.root / "remote-store"))
        config = OpenSSHConfig(
            host="127.0.0.1",
            username=self.username,
            port=self.port,
            identity_file=self.identity_file,
            known_hosts=self.known_hosts,
            remote_root=store_root,
            max_bytes=8 * 1024 * 1024,
            minimum_free_bytes=0,
            timeout_seconds=10,
            lock_timeout_seconds=2,
        )
        return OpenSSHObjectStore(config)

    def test_real_ssh_sftp_round_trip_lock_and_remote_pin(self):
        first = self._new_store()
        second = self._new_store()
        key = RegionKey("overworld", -3, 7)
        source = self.root / "bundle"
        original = {
            "region/r.-3.7.mca": b"terrain" * 900,
            "entities/r.-3.7.mca": b"entities" * 300,
            "poi/r.-3.7.mca": b"poi" * 200,
            "region/c.-96.224.mcc": b"oversized terrain" * 400,
        }
        files = {}
        for member, data in original.items():
            path = source / member
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            files[member] = path

        manifest, digest = first.publish(key, files)
        restored = self.root / "restored"
        first.fetch(key, restored, expected_manifest=manifest, expected_manifest_hash=digest)
        self.assertEqual(
            {member: (restored / member).read_bytes() for member in original},
            original,
        )

        first.pin_object(key, digest, "a" * 32)
        with self.assertRaises(ObjectPinnedError):
            second.delete(key, expected_manifest_hash=digest)

        with first.eviction_guard():
            with self.assertRaisesRegex(TierError, "writer lock"):
                second.delete(key, expected_manifest_hash=digest)
            self.assertTrue(first.object_exists(key))

        first.unpin_object(key, digest, "a" * 32)
        second.delete(key, expected_manifest_hash=digest, expected_manifest=manifest)
        self.assertFalse(first.object_exists(key))

    def test_real_ssh_remote_pin_racing_delete_preserves_the_winner(self):
        first = self._new_store()
        second = self._new_store()
        owner = "b" * 32

        for index in range(10):
            key = RegionKey("overworld", -10 - index, 20 + index)
            region = self.root / f"race-{index}" / f"r.{key.x}.{key.z}.mca"
            region.parent.mkdir(parents=True, exist_ok=True)
            region.write_bytes(b"race terrain" * 256)
            _, digest = first.publish(key, {f"region/r.{key.x}.{key.z}.mca": region})
            start = threading.Barrier(3)

            def pin():
                start.wait(timeout=5)
                try:
                    first.pin_object(key, digest, owner)
                except TierError as exc:
                    if str(exc) == f"remote manifest unavailable or corrupt for {key.name}":
                        return "deleted"
                    if str(exc) == "remote writer lock is busy; inspect it before retrying":
                        return "busy"
                    raise
                return "pinned"

            def delete():
                start.wait(timeout=5)
                try:
                    second.delete(key, expected_manifest_hash=digest)
                except ObjectPinnedError:
                    return "blocked"
                except TierError as exc:
                    if str(exc) == "remote writer lock is already present; inspect it before cleanup":
                        return "busy"
                    raise
                return "deleted"

            with ThreadPoolExecutor(max_workers=2) as workers:
                pin_result = workers.submit(pin)
                delete_result = workers.submit(delete)
                start.wait(timeout=5)
                pin_state = pin_result.result(timeout=15)
                delete_state = delete_result.result(timeout=15)

            try:
                if pin_state == "pinned":
                    self.assertIn(delete_state, ("blocked", "busy"))
                    self.assertTrue(first.object_exists(key))
                elif pin_state == "deleted":
                    self.assertEqual(delete_state, "deleted")
                    self.assertFalse(first.object_exists(key))
                else:
                    self.assertEqual(pin_state, "busy")
                    self.assertEqual(delete_state, "deleted")
                    self.assertFalse(first.object_exists(key))
                self.assertFalse(first._exists(first.lock_path))
            finally:
                if pin_state == "pinned":
                    first.unpin_object(key, digest, owner)
                    first.delete(key, expected_manifest_hash=digest)

    def test_abort_preserves_remote_bundle_pinned_between_unpin_and_delete(self):
        store = self._new_store()
        other = self._new_store()
        server_root = self.root / "abort-race-server"
        key = RegionKey("overworld", -4, 8)
        original = {
            "region/r.-4.8.mca": b"terrain" * 256,
            "entities/r.-4.8.mca": b"entities" * 128,
            "poi/r.-4.8.mca": b"poi" * 96,
            "region/c.-128.256.mcc": b"oversized terrain" * 64,
        }
        for member, content in original.items():
            path = server_root / "world" / member
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)

        manager = TierManager(
            server_root,
            self.root / "abort-race.sqlite",
            store,
            lambda _key: nullcontext(True),
            local_free_reserve_bytes=0,
        )
        manager.record_access(key, when=100)
        snapshot_id = "52345678-1234-1234-1234-123456789abc"
        manager.snapshot_offload(key, snapshot_id, age_seconds=1)
        digest = manager.publish_offload_snapshot(key, snapshot_id)
        store.pin_object(key, digest, manager.owner_id)

        owner = "c" * 32
        unpinned = threading.Event()
        continue_abort = threading.Event()
        failures = []
        original_unpin = store.unpin_object

        def pause_after_unpin(*args, **kwargs):
            original_unpin(*args, **kwargs)
            unpinned.set()
            if not continue_abort.wait(timeout=10):
                raise TimeoutError("abort did not resume after the competing pin")

        def abort():
            try:
                manager.abort_offload_snapshot(key, snapshot_id, digest)
            except Exception as exc:
                failures.append(exc)

        with patch.object(store, "unpin_object", side_effect=pause_after_unpin):
            worker = threading.Thread(target=abort, daemon=True)
            worker.start()
            try:
                self.assertTrue(unpinned.wait(timeout=10))
                other.pin_object(key, digest, owner)
            finally:
                continue_abort.set()
                worker.join(timeout=15)

        self.assertFalse(worker.is_alive())
        self.assertEqual(failures, [])
        self.assertEqual(
            {member: (server_root / "world" / member).read_bytes() for member in original},
            original,
        )
        pin = Path(str(store._object_path(key) / f".fiesta-pin-{owner}"))
        self.assertEqual(pin.read_text(encoding="ascii").strip(), digest)
        self.assertTrue(store.object_exists(key))
        with self.assertRaises(ObjectPinnedError):
            store.delete(key, expected_manifest_hash=digest)

        other.unpin_object(key, digest, owner)
        store.delete(key, expected_manifest_hash=digest)
        self.assertFalse(store.object_exists(key))

    def test_tier_restore_recovers_over_ssh_without_deleting_remote_bundle_early(self):
        store = self._new_store()
        other = self._new_store()
        server_root = self.root / "server"
        key = RegionKey("overworld", -3, 7)
        original = {
            "region/r.-3.7.mca": b"terrain" * 900,
            "entities/r.-3.7.mca": b"entities" * 300,
            "poi/r.-3.7.mca": b"poi" * 200,
            "region/c.-96.224.mcc": b"oversized terrain" * 400,
        }
        for member, data in original.items():
            path = server_root / "world" / member
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)

        manager = TierManager(
            server_root,
            self.root / "journal" / "tier.sqlite",
            store,
            lambda _key: nullcontext(True),
            local_free_reserve_bytes=0,
        )
        manager.offload(key)
        digest = manager.stored_manifest_hash(key)
        marker = server_root / "world/.world-tier/remote/r.-3.7.json"
        self.assertEqual(manager.state(key), "REMOTE_ONLY")
        self.assertFalse((server_root / "world/region/r.-3.7.mca").exists())
        self.assertTrue(marker.is_file())
        with self.assertRaises(ObjectPinnedError):
            other.delete(key, expected_manifest_hash=digest)

        replace = os.replace
        published = 0
        stage_root = (server_root / ".world-tier-stage").resolve()

        def fail_after_first_restore_member(source, destination):
            nonlocal published
            source_path = Path(source)
            if source_path.resolve().is_relative_to(stage_root):
                replace(source, destination)
                published += 1
                if published == 1:
                    raise OSError("simulated interruption after publishing one member")
                return
            replace(source, destination)

        with patch("fiesta_world_tier.store.os.replace", side_effect=fail_after_first_restore_member):
            with self.assertRaisesRegex(OSError, "after publishing one member"):
                manager.restore(key)

        self.assertEqual(published, 1)
        self.assertEqual(manager.state(key), "RESTORING")
        self.assertTrue(marker.is_file())
        self.assertTrue(store.object_exists(key))
        self.assertFalse((server_root / "world/region/r.-3.7.mca").exists())
        with self.assertRaises(ObjectPinnedError):
            other.delete(key, expected_manifest_hash=digest)

        manager.recover(key)

        self.assertEqual(manager.state(key), "LOCAL_ONLY")
        self.assertEqual(
            {member: path.read_bytes() for member, path in RegionBundle(server_root, key).files().items()},
            original,
        )
        self.assertFalse(marker.exists())
        self.assertFalse(store.object_exists(key))

    def test_tier_restore_survives_ssh_outage_and_recovers(self):
        store = self._new_store()
        server_root = self.root / "server"
        key = RegionKey("overworld", -3, 7)
        original = {
            "region/r.-3.7.mca": b"terrain" * 900,
            "entities/r.-3.7.mca": b"entities" * 300,
            "poi/r.-3.7.mca": b"poi" * 200,
            "region/c.-96.224.mcc": b"oversized terrain" * 400,
        }
        for member, data in original.items():
            path = server_root / "world" / member
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)

        manager = TierManager(
            server_root,
            self.root / "journal" / "tier.sqlite",
            store,
            lambda _key: nullcontext(True),
            local_free_reserve_bytes=0,
        )
        manager.offload(key)
        marker = server_root / "world/.world-tier/remote/r.-3.7.json"
        self.assertEqual(manager.state(key), "REMOTE_ONLY")

        self.__class__._stop_daemon()
        try:
            with self.assertRaises(TierError):
                manager.restore(key)
            self.assertEqual(manager.state(key), "REMOTE_ONLY")
            self.assertTrue(marker.is_file())
            remote_object = self.root / "remote-store" / "objects" / key.dimension / f"r.{key.x}.{key.z}"
            self.assertTrue(remote_object.is_dir())
            self.assertFalse((server_root / "world/region/r.-3.7.mca").exists())
        finally:
            self.__class__._start_daemon()

        manager.recover(key)

        self.assertEqual(manager.state(key), "LOCAL_ONLY")
        self.assertEqual(
            {member: path.read_bytes() for member, path in RegionBundle(server_root, key).files().items()},
            original,
        )
        self.assertFalse(marker.exists())
        self.assertFalse(store.object_exists(key))


if __name__ == "__main__":
    unittest.main()
