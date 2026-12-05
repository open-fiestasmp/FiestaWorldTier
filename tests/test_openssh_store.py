from __future__ import annotations

import errno
import hashlib
import json
import multiprocessing
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fiesta_world_tier import OpenSSHConfig, OpenSSHObjectStore, RegionKey, TierError, TierManager
from fiesta_world_tier.openssh_store import (
    OpenSSHTransport,
    TransientSFTPError,
    TransientSSHError,
)
from fiesta_world_tier.store import RegionBundle


class FakeOpenSSH:
    """Small local SFTP/SSH fixture; it never contacts a network host."""

    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir()
        self.path("/home/fiesta").mkdir(parents=True)
        self.available_bytes = 1_000_000_000_000
        self.sftp_batches: list[str] = []
        self.ssh_commands: list[str] = []
        self.stream_calls: list[tuple[list[str], list[tuple[Path, int | None]]]] = []

    def path(self, remote: str) -> Path:
        value = PurePosixPath(remote)
        if not value.is_absolute() or ".." in value.parts:
            raise AssertionError(f"unsafe test path: {remote}")
        return self.root.joinpath(*value.parts[1:])

    @staticmethod
    def result(code: int = 0, output: str = "", error: str = "") -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess([], code, output, error)

    def run_ssh(self, command: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
        self.ssh_commands.append(command)
        output = ""
        if command.startswith("python3 -c "):
            args = shlex.split(command)
            args[3] = str(self.path(args[3]))
            result = subprocess.run(args, capture_output=True, text=True)
            return self.result(result.returncode, result.stdout, result.stderr)
        if command.startswith("if [ -L ") and "df -B1 --output=avail -- " in command:
            match = re.match(r"if \[ -L (.*?) \];", command)
            fallback = re.search(r"else df -B1 --output=avail -- (.*?); fi$", command)
            if match is None or fallback is None:
                raise AssertionError("unexpected filesystem space query")
            remote_root = shlex.split(match.group(1))[0]
            root = self.path(remote_root)
            if root.is_symlink():
                return self.result(2, error="remote path is a symlink")
            if root.exists() and not root.is_dir():
                return self.result(3, error="remote path is not a directory")
            home = self.path(shlex.split(fallback.group(1))[0])
            if not home.exists():
                return self.result(1, error="remote home is missing")
            return self.result(output=f"Avail\n{self.available_bytes}\n")
        if command.startswith("set -eu; "):
            assignments = {}
            for part in command.split("; "):
                if part.startswith(("lock_path=", "lock_owner=", "object_path=", "manifest_path=")):
                    name, value = part.split("=", 1)
                    assignments[name] = shlex.split(value)[0]
            lock_remote = assignments["lock_path"]
            lock_owner = assignments["lock_owner"]
            object_remote = assignments["object_path"]
            manifest_remote = assignments["manifest_path"]
            digest_match = re.search(r"!= ([0-9a-f]{64})", command)
            digest = digest_match.group(1) if digest_match is not None else None
            lock_path = self.path(lock_remote)
            if lock_path.exists():
                return self.result(73, error="writer lock exists")
            lock_path.mkdir()
            (lock_path / ".owner").write_text(lock_owner + "\n", encoding="ascii")
            try:
                object_path = self.path(object_remote)
                manifest_path = self.path(manifest_remote)
                if object_path.is_symlink():
                    return self.result(72, error="remote object path is a symlink")
                if not object_path.exists():
                    return self.result()
                if not object_path.is_dir() or manifest_path.is_symlink():
                    return self.result(72, error="unsafe remote cleanup path")
                remote_root = PurePosixPath(object_remote).parents[2]
                legacy_root = self.path(str(remote_root / ".pins"))
                legacy_dimension = legacy_root / object_path.parent.name
                legacy_pin = legacy_dimension / (object_path.name + ".json")
                if (legacy_root.is_symlink() or (legacy_root.exists() and not legacy_root.is_dir())
                        or legacy_dimension.is_symlink()
                        or (legacy_dimension.exists() and not legacy_dimension.is_dir())):
                    return self.result(72, error="unsafe legacy pin path")
                if legacy_pin.exists() or legacy_pin.is_symlink():
                    return self.result(74, error="legacy pin")
                if any(child.name.startswith(".fiesta-pin") for child in object_path.iterdir()):
                    return self.result(74, error="pinned")
                if manifest_path.exists():
                    if digest is None:
                        return self.result(72, error="manifest appeared during cleanup")
                    encoded = manifest_path.read_bytes()
                    if hashlib.sha256(encoded).hexdigest() != digest:
                        return self.result(71, error="FIESTA_TIER_MANIFEST_MISMATCH")
                    manifest = json.loads(encoded)
                    expected_files = set(manifest["files"])
                    for entry in object_path.rglob("*"):
                        relative = entry.relative_to(object_path).as_posix()
                        if entry.is_symlink():
                            return self.result(72, error="remote bundle contains a symlink")
                        if entry.is_dir():
                            if relative not in {"region", "entities", "poi"}:
                                return self.result(72, error="unlisted remote bundle directory")
                        elif entry.is_file():
                            if relative != "manifest.json" and relative not in expected_files:
                                return self.result(72, error="unlisted remote bundle file")
                        else:
                            return self.result(72, error="unsupported remote bundle entry")
                    for member in sorted(manifest["files"]):
                        self.path(str(PurePosixPath(object_remote) / member)).unlink(missing_ok=True)
                    directories = sorted(
                        {
                            PurePosixPath(member).parent
                            for member in manifest["files"]
                            if PurePosixPath(member).parent != PurePosixPath(".")
                        },
                        key=lambda path: len(path.parts),
                        reverse=True,
                    )
                    for directory in directories:
                        path = self.path(str(PurePosixPath(object_remote) / directory))
                        if path.is_symlink():
                            return self.result(72, error="remote bundle directory is a symlink")
                        if path.exists():
                            path.rmdir()
                    if any(child.name != "manifest.json" for child in object_path.iterdir()):
                        return self.result(72, error="unlisted remote object files")
                    manifest_path.unlink()
                object_path.rmdir()
                return self.result()
            except OSError as exc:
                return self.result(1, error=str(exc))
            finally:
                if lock_path.exists():
                    owner_path = lock_path / ".owner"
                    if owner_path.is_file() and owner_path.read_text(encoding="ascii") == lock_owner + "\n":
                        owner_path.unlink()
                    if lock_path.exists():
                        lock_path.rmdir()
        exists_match = re.fullmatch(
            r"if \[ -L (.*?) \]; then exit 2; elif \[ -e (.*?) \]; then exit 0; else exit 1; fi",
            command,
        )
        if exists_match:
            symlink_path = self.path(shlex.split(exists_match.group(1))[0])
            target_path = self.path(shlex.split(exists_match.group(2))[0])
            if symlink_path.is_symlink():
                return self.result(2, error="remote path is a symlink")
            return self.result(0 if target_path.exists() else 1)
        if command.startswith("if [ -L "):
            checked = [shlex.split(value)[0] for value in re.findall(r"\[ -L (.*?) \]", command)]
            for remote in checked:
                path = self.path(remote)
                if path.is_symlink():
                    return self.result(2, error="remote storage path is a symlink")
                if path.exists() and not path.is_dir():
                    return self.result(3, error="remote storage path is not a directory")
            measured = re.findall(r"elif \[ -d (.*?) \]; then du -sb -- (.*?)\;", command)
            for checked_path, measured_path in measured:
                remote = shlex.split(measured_path)[0]
                if remote != shlex.split(checked_path)[0]:
                    raise AssertionError("usage check and measurement paths differ")
                path = self.path(remote)
                if path.is_dir():
                    total = sum(item.stat().st_size for item in path.rglob("*") if item.is_file())
                    output += f"{total}\t{remote}\n"
            return self.result(0, output=output)
        try:
            for part in command.split(" && "):
                args = shlex.split(part)
                if not args:
                    continue
                if args[0] == "umask":
                    continue
                if args[0] == "mkdir":
                    recursive = "-p" in args
                    paths = [arg for arg in args[1:] if arg != "-p" and arg != "--"]
                    for value in paths:
                        path = self.path(value)
                        if recursive:
                            path.mkdir(parents=True, exist_ok=True)
                        else:
                            path.mkdir()
                elif args[0] == "chmod":
                    for value in args[2:]:
                        if value != "--":
                            self.path(value).chmod(int(args[1], 8))
                elif args[0] == "du":
                    for value in args[3:]:
                        path = self.path(value)
                        if not path.exists():
                            raise FileNotFoundError(value)
                        total = sum(item.stat().st_size for item in path.rglob("*") if item.is_file())
                        output += f"{total}\t{value}\n"
                elif args[0] == "test":
                    if "--" in args:
                        raise AssertionError("shell test builtin does not accept -- here")
                    candidate = self.path(args[-1])
                    exists = candidate.is_dir() if "-d" in args else candidate.exists()
                    return self.result(0 if exists else 1)
                elif args[0] == "cat":
                    output += self.path(args[-1]).read_text(encoding="utf-8")
                elif args[0] == "head":
                    limit = int(args[2])
                    output += self.path(args[-1]).read_bytes()[:limit].decode("utf-8")
                elif args[0] == "rmdir":
                    self.path(args[-1]).rmdir()
                elif args[0] == "sync":
                    continue
                elif args[0] == "rm":
                    candidate = self.path(args[-1])
                    if "-rf" in args:
                        shutil.rmtree(candidate, ignore_errors=True)
                    else:
                        candidate.unlink()
                else:
                    raise AssertionError(f"unsupported SSH fixture command: {args[0]}")
        except FileExistsError as exc:
            result = self.result(1, error=str(exc))
        except Exception as exc:
            result = self.result(2, error=str(exc))
        else:
            result = self.result(0, output=output)
        if check and result.returncode:
            raise TierError("fixture SSH command failed")
        return result

    def run_sftp(self, batch: str) -> subprocess.CompletedProcess[str]:
        self.sftp_batches.append(batch)
        try:
            for line in batch.splitlines():
                args = shlex.split(line)
                command = args[0]
                if command == "mkdir":
                    self.path(args[1]).mkdir()
                elif command == "put":
                    local = Path(args[-2])
                    remote = self.path(args[-1])
                    remote.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(local, remote)
                elif command == "get":
                    remote = self.path(args[-2])
                    local = Path(args[-1])
                    local.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(remote, local)
                elif command == "rename":
                    old, new = self.path(args[1]), self.path(args[2])
                    if new.exists():
                        raise FileExistsError(new)
                    new.parent.mkdir(parents=True, exist_ok=True)
                    os.rename(old, new)
                elif command == "rm":
                    self.path(args[1]).unlink()
                elif command == "rmdir":
                    self.path(args[1]).rmdir()
                else:
                    raise AssertionError(f"unsupported SFTP fixture command: {command}")
        except Exception as exc:
            raise TierError("fixture SFTP command failed") from exc
        return self.result()

    def stream_remote_files(
        self, remote_paths: list[str], targets: list[tuple[Path, int | None]]
    ) -> None:
        self.stream_calls.append((list(remote_paths), list(targets)))
        payload = b"".join(self.path(remote).read_bytes() for remote in remote_paths)
        offset = 0
        for target, size in targets:
            if size is None:
                chunk = payload[offset:]
                offset = len(payload)
            else:
                chunk = payload[offset:offset + size]
                offset += len(chunk)
                if len(chunk) != size:
                    raise TierError("fixture stream was truncated")
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as output:
                output.write(chunk)
        if offset != len(payload):
            raise TierError("fixture stream returned trailing bytes")


class CorruptingOpenSSH(FakeOpenSSH):
    def run_sftp(self, batch: str) -> subprocess.CompletedProcess[str]:
        result = super().run_sftp(batch)
        for line in batch.splitlines():
            args = shlex.split(line)
            if args and args[0] == "put" and args[-1].endswith("r.-2.5.mca"):
                self.path(args[-1]).write_bytes(b"corrupted during transport")
                break
        return result


class InterruptingUploadOpenSSH(FakeOpenSSH):
    def run_sftp(self, batch: str) -> subprocess.CompletedProcess[str]:
        partial = []
        for line in batch.splitlines():
            partial.append(line)
            if shlex.split(line)[0] == "put":
                super().run_sftp("\n".join(partial) + "\n")
                raise TransientSFTPError("simulated disconnect after partial upload")
        return super().run_sftp(batch)


class TimedOutUploadOpenSSH(FakeOpenSSH):
    def run_sftp(self, batch: str) -> subprocess.CompletedProcess[str]:
        partial = []
        for line in batch.splitlines():
            partial.append(line)
            if shlex.split(line)[0] == "put":
                super().run_sftp("\n".join(partial) + "\n")
                raise TransientSFTPError("simulated SFTP operation timeout", retryable=False)
        return super().run_sftp(batch)


class MidFileDisconnectOpenSSH(FakeOpenSSH):
    def __init__(self, root: Path):
        super().__init__(root)
        self.partial_bytes = 0
        self.interrupted_file_bytes = 0

    def run_sftp(self, batch: str) -> subprocess.CompletedProcess[str]:
        self.sftp_batches.append(batch)
        for line in batch.splitlines():
            args = shlex.split(line)
            if args[0] == "mkdir":
                self.path(args[1]).mkdir()
                continue
            if args[0] != "put":
                raise AssertionError(f"unexpected fixture SFTP command before disconnect: {args[0]}")
            local = Path(args[-2])
            remote = self.path(args[-1])
            remote.parent.mkdir(parents=True, exist_ok=True)
            contents = local.read_bytes()
            self.interrupted_file_bytes = len(contents)
            self.partial_bytes = max(1, len(contents) // 2)
            remote.write_bytes(contents[:self.partial_bytes])
            raise TransientSFTPError("simulated SFTP disconnect mid-file")
        raise AssertionError("fixture SFTP batch did not start an upload")


class DisconnectingOpenSSH(FakeOpenSSH):
    def __init__(self, root: Path, get_disconnects: int, retryable: bool = True):
        super().__init__(root)
        self.get_disconnects = get_disconnects
        self.fail_fetch = False
        self.retryable = retryable
        self.partial_stream_bytes = 0
        self.interrupted_member_bytes = 0

    def stream_remote_files(
        self, remote_paths: list[str], targets: list[tuple[Path, int | None]]
    ) -> None:
        if self.fail_fetch and self.get_disconnects:
            self.stream_calls.append((list(remote_paths), list(targets)))
            self.get_disconnects -= 1
            source = self.path(remote_paths[0]).read_bytes()
            target, _size = targets[0]
            self.interrupted_member_bytes = len(source)
            self.partial_stream_bytes = max(1, len(source) // 2)
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as output:
                output.write(source[:self.partial_stream_bytes])
            raise TransientSSHError(
                "simulated SSH disconnect during partial stream", retryable=self.retryable
            )
        super().stream_remote_files(remote_paths, targets)


class BlockingPublishOpenSSH(FakeOpenSSH):
    def __init__(self, root: Path):
        super().__init__(root)
        self.block_upload = False
        self.upload_started = threading.Event()
        self.release_upload = threading.Event()
        self.lock_contended = threading.Event()

    def run_ssh(self, command: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
        if command.startswith("python3 -c ") and "os.mkdir(lock,0o700)" in command:
            lock = shlex.split(command)[3]
            if self.path(lock).is_dir():
                self.lock_contended.set()
        return super().run_ssh(command, check=check)

    def run_sftp(self, batch: str) -> subprocess.CompletedProcess[str]:
        if self.block_upload and batch.startswith("mkdir ") and ".staging/" in batch:
            self.block_upload = False
            self.upload_started.set()
            if not self.release_upload.wait(timeout=5):
                raise TimeoutError("test did not release blocked publish")
        return super().run_sftp(batch)


class OpenSSHStoreTests(unittest.TestCase):
    def test_publish_stage_sync_failure_does_not_publish(self):
        files = self.create_bundle()
        originals = {member: path.read_bytes() for member, path in files.items()}
        with patch.object(self.store, "_sync_remote_stage", side_effect=TierError("sync failed")):
            with self.assertRaisesRegex(TierError, "sync failed"):
                self.store.publish(self.key, files)
        self.assertFalse(self.store.object_exists(self.key))
        self.assertEqual({member: path.read_bytes() for member, path in files.items()}, originals)

    def test_publish_parent_sync_failure_retains_published_and_local_data(self):
        files = self.create_bundle()
        originals = {member: path.read_bytes() for member, path in files.items()}
        sync_dir = self.store._sync_remote_directory

        def fail_after_rename(path):
            if path == self.store._object_path(self.key).parent:
                raise TierError("parent sync failed")
            sync_dir(path)

        with patch.object(self.store, "_sync_remote_directory", side_effect=fail_after_rename):
            with self.assertRaisesRegex(TierError, "parent sync failed"):
                self.store.publish(self.key, files)
        self.assertTrue(self.store.object_exists(self.key))
        self.assertEqual({member: path.read_bytes() for member, path in files.items()}, originals)
        self.store.publish(self.key, files)

    def test_staged_pin_acknowledgement_loss_keeps_local_and_retries(self):
        server = self.root / "pin-ack-server"
        original = {}
        for member, source in self.create_bundle().items():
            target = server / "world" / member
            target.parent.mkdir(parents=True, exist_ok=True)
            original[member] = source.read_bytes()
            target.write_bytes(original[member])
        @contextmanager
        def lease(_key):
            yield True
        manager = TierManager(server, self.root / "pin-ack.sqlite", self.store, lease,
                              local_free_reserve_bytes=0)
        manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = manager.publish_offload_snapshot(self.key, snapshot_id)
        pin = self.store.pin_object
        def pin_then_disconnect(*args, **kwargs):
            pin(*args, **kwargs)
            raise TierError("fixture lost pin acknowledgement")
        with patch.object(self.store, "pin_object", side_effect=pin_then_disconnect):
            with self.assertRaisesRegex(TierError, "lost pin acknowledgement"):
                manager.finalize_offload_snapshot(self.key, snapshot_id, digest, age_seconds=1)
        self.assertEqual(manager.state(self.key), "LOCAL_ONLY")
        for member, content in original.items():
            self.assertEqual((server / "world" / member).read_bytes(), content)
        other = OpenSSHObjectStore(self.config, self.transport)
        with self.assertRaises(TierError):
            other.delete(self.key)
        manager.finalize_offload_snapshot(self.key, snapshot_id, digest, age_seconds=1)
        manager.restore(self.key)
        for member, content in original.items():
            self.assertEqual((server / "world" / member).read_bytes(), content)

    def test_remote_pin_operations_reject_unsafe_owner_ids(self):
        _manifest, digest = self.store.publish(self.key, self.create_bundle())
        for owner in ("", "../escape", "a" * 31, "A" * 32, "a" * 33, "a" * 31 + "/"):
            with self.subTest(owner=owner):
                with self.assertRaisesRegex(TierError, "invalid pin identity"):
                    self.store.pin_object(self.key, digest, owner)
                with self.assertRaisesRegex(TierError, "invalid pin identity"):
                    self.store.unpin_object(self.key, digest, owner)
        self.assertFalse(list(self.transport.path(str(self.store._object_path(self.key))).glob(".fiesta-pin*")))

    def test_two_servers_keep_shared_remote_bundle_until_both_restore(self):
        files = self.create_bundle()
        originals = {member: source.read_bytes() for member, source in files.items()}
        managers = []
        for name in ("first", "second"):
            server = self.root / name
            for member, content in originals.items():
                target = server / "world" / member
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(content)
            @contextmanager
            def lease(_key):
                yield True
            managers.append(TierManager(server, self.root / (name + ".sqlite"),
                                        OpenSSHObjectStore(self.config, self.transport), lease,
                                        local_free_reserve_bytes=0))
        first, second = managers
        first.offload(self.key)
        second.offload(self.key)
        second.restore(self.key)
        self.assertEqual(second.state(self.key), "LOCAL_ONLY")
        self.assertTrue(self.store.object_exists(self.key))
        first.restore(self.key)
        self.assertEqual(first.state(self.key), "LOCAL_ONLY")
        for member, content in originals.items():
            self.assertEqual((first.server_root / "world" / member).read_bytes(), content)
            self.assertEqual((second.server_root / "world" / member).read_bytes(), content)
        self.assertFalse(self.store.object_exists(self.key))

    def test_staged_eviction_pin_blocks_second_store_delete(self):
        server = self.root / "pin-eviction-server"
        for member, source in self.create_bundle().items():
            target = server / "world" / member
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(source.read_bytes())
        @contextmanager
        def lease(_key):
            yield True
        manager = TierManager(server, self.root / "pin-eviction.sqlite", self.store, lease,
                              local_free_reserve_bytes=0)
        manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = manager.publish_offload_snapshot(self.key, snapshot_id)
        manifest = self.store.read_manifest(self.key)
        manager.finalize_offload_snapshot(self.key, snapshot_id, digest, age_seconds=1)
        self.assertEqual(manager.state(self.key), "REMOTE_ONLY")
        other = OpenSSHObjectStore(self.config, self.transport)
        with self.assertRaises(TierError):
            other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)
        self.assertTrue(other.object_exists(self.key))

    def test_remote_pin_refuses_delete_from_second_store(self):
        manifest, digest = self.store.publish(self.key, self.create_bundle())
        self.store.pin_object(self.key, digest, "a" * 32)
        self.store.pin_object(self.key, digest, "a" * 32)
        other = OpenSSHObjectStore(self.config, self.transport)
        with self.assertRaises(TierError):
            other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)
        self.assertTrue(other.object_exists(self.key))
        self.assertEqual(other.read_manifest(self.key), manifest)
        other.unpin_object(self.key, digest, "b" * 32)
        with self.assertRaises(TierError):
            other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)

    def test_remote_pin_rejects_existing_and_wrong_hash(self):
        _manifest, digest = self.store.publish(self.key, self.create_bundle())
        with self.assertRaisesRegex(TierError, "manifest changed"):
            self.store.pin_object(self.key, "0" * 64, "a" * 32)
        pin = self.transport.path(str(self.store._object_path(self.key) / (".fiesta-pin-" + "a" * 32)))
        pin.write_bytes(b"partial")
        with self.assertRaises(TierError):
            self.store.pin_object(self.key, digest, "a" * 32)
        with self.assertRaises(TierError):
            self.store.delete(self.key)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        identity = self.root / "id_ed25519"
        identity.write_text("fixture key path only", encoding="utf-8")
        identity.chmod(0o600)
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("fixture host key pin\n", encoding="utf-8")
        control_path = self.root / "control-%C"
        self.config = OpenSSHConfig(
            host="example.invalid",
            username="fiesta",
            port=22,
            identity_file=identity,
            known_hosts=known_hosts,
            remote_root=PurePosixPath("/home/fiesta/.local/share/fiesta-world-tier"),
            max_bytes=1_000_000,
            control_path=control_path,
        )
        self.transport = FakeOpenSSH(self.root / "remote")
        self.store = OpenSSHObjectStore(self.config, self.transport)
        self.key = RegionKey("overworld", -2, 5)
        self.source = self.root / "server"
        self.create_bundle()

    def tearDown(self):
        self.temp.cleanup()

    def create_bundle(self) -> dict[str, Path]:
        files: dict[str, Path] = {}
        for member, content in (
            ("region/r.-2.5.mca", b"terrain data"),
            ("entities/r.-2.5.mca", b"entity data"),
            ("poi/r.-2.5.mca", b"poi data"),
            ("region/c.-64.160.mcc", b"oversized chunk data"),
            ("entities/c.-64.160.mcc", b"oversized entity data"),
            ("poi/c.-64.160.mcc", b"oversized poi data"),
        ):
            path = self.source / member
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            files[member] = path
        return files

    def test_remote_owner_pin_blocks_other_store_cleanup_until_unpinned(self):
        files = self.create_bundle()
        _manifest, digest = self.store.publish(self.key, files)
        owner = "a" * 32
        self.store.pin_object(self.key, digest, owner)
        other = OpenSSHObjectStore(self.config, self.transport)
        pin_path = self.transport.path(str(self.store._object_path(self.key) / f".fiesta-pin-{owner}"))

        self.assertEqual(pin_path.read_text(encoding="ascii").strip(), digest)
        with self.assertRaisesRegex(TierError, "pinned"):
            other.delete(self.key, expected_manifest_hash=digest)
        self.assertTrue(self.store.object_exists(self.key))

        self.store.unpin_object(self.key, digest, owner)
        self.assertFalse(pin_path.exists())
        other.delete(self.key, expected_manifest_hash=digest)
        self.assertFalse(self.store.object_exists(self.key))

    def test_remote_pin_racing_delete_preserves_the_pinned_object(self):
        _manifest, digest = self.store.publish(self.key, self.create_bundle())
        pin_started = threading.Event()
        allow_pin = threading.Event()
        delete_saw_lock = threading.Event()

        class InterleavingOpenSSH(FakeOpenSSH):
            def __init__(self, existing):
                self.__dict__.update(existing.__dict__)

            def run_ssh(self, command, *, check=True):
                if command.startswith("python3 -c ") and ".fiesta-pin-" in command:
                    pin_started.set()
                    if not allow_pin.wait(5):
                        raise TimeoutError("fixture did not release pin creation")
                if command.startswith("set -eu; ") and remote_lock.exists():
                    delete_saw_lock.set()
                return super().run_ssh(command, check=check)

        transport = InterleavingOpenSSH(self.transport)
        pinning_store = OpenSSHObjectStore(self.config, transport)
        deleting_store = OpenSSHObjectStore(self.config, transport)
        remote_lock = transport.path(str(pinning_store.lock_path))
        pin_path = transport.path(str(
            pinning_store._object_path(self.key) / (".fiesta-pin-" + "a" * 32)
        ))

        with ThreadPoolExecutor(max_workers=2) as pool:
            pin_future = pool.submit(pinning_store.pin_object, self.key, digest, "a" * 32)
            self.assertTrue(pin_started.wait(5))
            delete_future = pool.submit(
                deleting_store.delete, self.key, expected_manifest_hash=digest
            )
            try:
                self.assertTrue(delete_saw_lock.wait(5))
            finally:
                allow_pin.set()
            pin_future.result(timeout=5)
            with self.assertRaises(TierError):
                delete_future.result(timeout=5)

        with self.assertRaisesRegex(TierError, "pinned"):
            deleting_store.delete(self.key, expected_manifest_hash=digest)
        self.assertTrue(pin_path.is_file())
        self.assertTrue(pinning_store.object_exists(self.key))

    def test_legacy_remote_pin_blocks_cleanup(self):
        _manifest, digest = self.store.publish(self.key, self.create_bundle())
        legacy_pin = self.transport.path(str(
            self.store.root / ".pins" / self.key.dimension / f"r.{self.key.x}.{self.key.z}.json"
        ))
        legacy_pin.parent.mkdir(parents=True)
        legacy_pin.write_text(json.dumps({"format": 1, "manifest_sha256": digest}), encoding="utf-8")

        with self.assertRaisesRegex(TierError, "pinned"):
            self.store.delete(self.key, expected_manifest_hash=digest)

        self.assertTrue(self.store.object_exists(self.key))

    def test_eviction_guard_retains_remote_lock_across_fetch_and_releases_it(self):
        files = self.create_bundle()
        manifest, digest = self.store.publish(self.key, files)
        other = OpenSSHObjectStore(self.config, self.transport)
        lock = self.transport.path(str(self.store.lock_path))
        with self.store.eviction_guard():
            self.assertTrue(lock.is_dir())
            self.store.fetch(self.key, self.root / "verify", expected_manifest=manifest,
                             expected_manifest_hash=digest)
            self.assertTrue(lock.is_dir())
            with self.assertRaisesRegex(TierError, "writer lock is already present"):
                other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)
            self.assertTrue(self.store.object_exists(self.key))
        self.assertFalse(lock.exists())
        other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)
        self.assertFalse(self.store.object_exists(self.key))

    def test_eviction_guard_releases_remote_lock_after_exception(self):
        self.store._ensure_root()
        lock = self.transport.path(str(self.store.lock_path))
        with self.assertRaisesRegex(RuntimeError, "fixture"):
            with self.store.eviction_guard():
                self.assertTrue(lock.is_dir())
                raise RuntimeError("fixture")
        self.assertFalse(lock.exists())

    def test_remote_eviction_lock_is_retained_on_process_crash(self):
        self.store._ensure_root()
        lock = self.transport.path(str(self.store.lock_path))

        def crash():
            with self.store.eviction_guard():
                os._exit(86)

        process = multiprocessing.get_context("fork").Process(target=crash)
        process.start()
        process.join(5)
        if process.is_alive():
            process.terminate()
            process.join(2)
            self.fail("child did not reach lock crash point")
        self.assertEqual(process.exitcode, 86)
        self.assertTrue(lock.is_dir())
        owner = lock / ".owner"
        self.assertTrue(owner.is_file())
        self.assertRegex(owner.read_text(encoding="ascii"), r"\A[0-9a-f]{32}\n\Z")

    def test_staged_finalize_holds_remote_lock_through_local_eviction(self):
        server = self.root / "world-server"
        for member, source in self.create_bundle().items():
            target = server / "world" / member
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(source.read_bytes())

        @contextmanager
        def lease(_key):
            yield True

        manager = TierManager(server, self.root / "staged-lock.sqlite", self.store, lease,
                              local_free_reserve_bytes=0)
        manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = manager.publish_offload_snapshot(self.key, snapshot_id)
        manifest = self.store.read_manifest(self.key)
        other = OpenSSHObjectStore(self.config, self.transport)
        transitions = []
        original = manager._set_state

        def check_lock(key, state, *args, **kwargs):
            if state in ("EVICTING", "REMOTE_ONLY"):
                with self.assertRaisesRegex(TierError, "writer lock is already present"):
                    other.delete(key, expected_manifest_hash=digest, expected_manifest=manifest)
                transitions.append(state)
            return original(key, state, *args, **kwargs)

        with patch.object(manager, "_set_state", side_effect=check_lock):
            manager.finalize_offload_snapshot(self.key, snapshot_id, digest, age_seconds=1)
        self.assertEqual(transitions, ["EVICTING", "REMOTE_ONLY"])
        self.assertEqual(manager.state(self.key), "REMOTE_ONLY")
        self.assertTrue(self.store.object_exists(self.key))

    def test_remote_only_object_cannot_be_deleted_after_staged_finalization(self):
        # Protection must continue until the complete bundle is restored locally.
        server = self.root / "post-finalize-server"
        for member, source in self.create_bundle().items():
            target = server / "world" / member
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(source.read_bytes())

        @contextmanager
        def lease(_key):
            yield True

        manager = TierManager(server, self.root / "post-finalize.sqlite", self.store, lease,
                              local_free_reserve_bytes=0)
        manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = manager.publish_offload_snapshot(self.key, snapshot_id)
        manifest = self.store.read_manifest(self.key)
        manager.finalize_offload_snapshot(self.key, snapshot_id, digest, age_seconds=1)

        self.assertEqual(manager.state(self.key), "REMOTE_ONLY")
        self.assertFalse((server / "world" / "region" / f"r.{self.key.x}.{self.key.z}.mca").exists())
        other = OpenSSHObjectStore(self.config, self.transport)
        with self.assertRaises(TierError):
            other.delete(self.key, expected_manifest_hash=digest, expected_manifest=manifest)
        self.assertTrue(self.store.object_exists(self.key))
        manager.restore(self.key)
        self.assertTrue((server / "world" / "region" / f"r.{self.key.x}.{self.key.z}.mca").exists())

    def test_busy_remote_lock_fails_finalize_before_local_eviction(self):
        server = self.root / "busy-server"
        original = {}
        for member, source in self.create_bundle().items():
            target = server / "world" / member
            target.parent.mkdir(parents=True, exist_ok=True)
            original[member] = source.read_bytes()
            target.write_bytes(original[member])

        @contextmanager
        def lease(_key):
            yield True

        manager = TierManager(server, self.root / "busy.sqlite", self.store, lease,
                              local_free_reserve_bytes=0)
        manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        digest = manager.publish_offload_snapshot(self.key, snapshot_id)
        self.transport.path(str(self.store.lock_path)).mkdir()
        with patch("fiesta_world_tier.openssh_store.time.monotonic", side_effect=[0, 31]):
            with self.assertRaisesRegex(TierError, "writer lock is busy"):
                manager.finalize_offload_snapshot(self.key, snapshot_id, digest, age_seconds=1)
        self.assertEqual({m: (server / "world" / m).read_bytes() for m in original}, original)
        self.assertEqual(manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(manager._marker_path(self.key).exists())

    def test_remote_bundle_round_trip_and_cleanup(self):
        files = self.create_bundle()
        generation, digest = self.store.publish(self.key, files)
        self.assertEqual(self.store.manifest_hash(self.key), digest)
        self.assertEqual(self.store.verify(self.key), generation)
        self.assertGreater(self.store.usage(), 0)

        restored = self.root / "restored"
        self.assertEqual(self.store.fetch(self.key, restored), generation)
        for member, source in files.items():
            self.assertEqual((restored / member).read_bytes(), source.read_bytes())

        self.transport.sftp_batches.clear()
        self.store.delete(self.key)
        self.assertEqual(self.transport.sftp_batches, [])
        self.assertEqual(self.store.usage(), 0)

    def test_publish_manifest_uses_bundle_member_name(self):
        files = self.create_bundle()
        member = "entities/r.-2.5.mca"
        renamed_source = self.root / "renamed-entity-source.tmp"
        renamed_source.write_bytes(files[member].read_bytes())
        files[member] = renamed_source

        manifest, digest = self.store.publish(self.key, files)

        self.assertEqual(manifest["files"][member]["name"], "r.-2.5.mca")
        self.assertEqual(self.store.verify(self.key), manifest)
        restored = self.root / "renamed-source-restore"
        self.assertEqual(
            self.store.fetch(self.key, restored, expected_manifest=manifest, expected_manifest_hash=digest),
            manifest,
        )
        self.assertEqual((restored / member).read_bytes(), renamed_source.read_bytes())

    def test_verified_fetch_batches_bundle_and_manifest_recheck(self):
        files = self.create_bundle()
        generation, digest = self.store.publish(self.key, files)
        manifest, manifest_hash = self.store.read_manifest_with_hash(self.key)
        self.assertEqual(manifest, generation)
        self.assertEqual(manifest_hash, digest)

        self.transport.sftp_batches.clear()
        destination = self.root / "verified-fetch"
        self.assertEqual(
            self.store.fetch(
                self.key,
                destination,
                expected_manifest=manifest,
                expected_manifest_hash=digest,
            ),
            generation,
        )
        self.assertEqual(len(self.transport.stream_calls), 1)
        self.assertTrue(self.transport.stream_calls[0][0][-1].endswith("manifest.json"))
        for member, source in files.items():
            self.assertEqual((destination / member).read_bytes(), source.read_bytes())

    def test_manifest_read_uses_ssh_stdout_instead_of_a_separate_sftp_transfer(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        self.transport.sftp_batches.clear()
        self.transport.ssh_commands.clear()

        manifest, manifest_hash = self.store.read_manifest_with_hash(self.key)

        self.assertEqual(manifest, generation)
        self.assertEqual(manifest_hash, digest)
        self.assertEqual(self.transport.sftp_batches, [])
        self.assertTrue(self.transport.ssh_commands[-1].startswith("head -c "))

    def test_fetch_retries_once_after_transient_disconnect_in_private_staging(self):
        transport = DisconnectingOpenSSH(self.root / "retry-remote", get_disconnects=1)
        store = OpenSSHObjectStore(self.config, transport)
        generation, digest = store.publish(self.key, self.create_bundle())
        manifest, _ = store.read_manifest_with_hash(self.key)
        transport.fail_fetch = True
        transport.sftp_batches.clear()

        destination = self.root / "retry-fetch"
        self.assertEqual(
            store.fetch(
                self.key,
                destination,
                expected_manifest=manifest,
                expected_manifest_hash=digest,
            ),
            generation,
        )
        self.assertEqual(len(transport.stream_calls), 2)
        self.assertGreater(transport.partial_stream_bytes, 0)
        self.assertLess(transport.partial_stream_bytes, transport.interrupted_member_bytes)
        self.assertEqual(list(destination.glob(".fiesta-fetch-*")), [])
        for member, source in self.create_bundle().items():
            self.assertEqual((destination / member).read_bytes(), source.read_bytes())
        self.assertTrue(store._exists(store._object_path(self.key)))

    def test_fetch_keeps_destination_empty_after_repeated_transient_disconnect(self):
        transport = DisconnectingOpenSSH(self.root / "retry-twice-remote", get_disconnects=2)
        store = OpenSSHObjectStore(self.config, transport)
        store.publish(self.key, self.create_bundle())
        manifest, digest = store.read_manifest_with_hash(self.key)
        transport.fail_fetch = True
        destination = self.root / "retry-twice-fetch"

        with self.assertRaisesRegex(TransientSSHError, "simulated SSH disconnect"):
            store.fetch(
                self.key,
                destination,
                expected_manifest=manifest,
                expected_manifest_hash=digest,
            )

        self.assertEqual(list(destination.iterdir()), [])
        self.assertGreater(transport.partial_stream_bytes, 0)
        self.assertLess(transport.partial_stream_bytes, transport.interrupted_member_bytes)
        self.assertTrue(store._exists(store._object_path(self.key)))

    def test_fetch_does_not_retry_nonretryable_transport_timeout(self):
        transport = DisconnectingOpenSSH(
            self.root / "timeout-remote", get_disconnects=1, retryable=False
        )
        store = OpenSSHObjectStore(self.config, transport)
        store.publish(self.key, self.create_bundle())
        manifest, digest = store.read_manifest_with_hash(self.key)
        transport.fail_fetch = True
        transport.sftp_batches.clear()
        destination = self.root / "timeout-fetch"

        with self.assertRaisesRegex(TransientSSHError, "simulated SSH disconnect"):
            store.fetch(
                self.key,
                destination,
                expected_manifest=manifest,
                expected_manifest_hash=digest,
            )

        self.assertEqual(
            len(transport.stream_calls),
            1,
        )
        self.assertEqual(list(destination.iterdir()), [])
        self.assertGreater(transport.partial_stream_bytes, 0)
        self.assertLess(transport.partial_stream_bytes, transport.interrupted_member_bytes)
        self.assertTrue(store._exists(store._object_path(self.key)))

    def test_cleanup_refuses_a_manifest_changed_after_restore(self):
        files = self.create_bundle()
        _generation, digest = self.store.publish(self.key, files)
        manifest_path = self.transport.path(str(self.store._manifest_path(self.key)))
        manifest_path.write_bytes(manifest_path.read_bytes() + b" ")

        with self.assertRaisesRegex(TierError, "manifest changed before cleanup"):
            self.store.delete(self.key, expected_manifest_hash=digest)
        self.assertTrue(self.transport.path(str(self.store._object_path(self.key) / "region/r.-2.5.mca")).is_file())

    def test_cleanup_with_known_manifest_uses_one_hash_guarded_remote_command(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        self.transport.ssh_commands.clear()
        completed = subprocess.CompletedProcess([], 0, "", "")
        with patch.object(self.transport, "run_ssh", return_value=completed) as run:
            self.store.delete(
                self.key,
                expected_manifest_hash=digest,
                expected_manifest=generation,
            )
        self.assertEqual(run.call_count, 1)
        command = run.call_args.args[0]
        self.assertIn("mkdir --", command)
        self.assertIn("sha256sum --", command)
        self.assertIn(digest, command)
        self.assertIn("trap cleanup EXIT", command)
        self.assertIn("rmdir --", command)
        self.assertEqual(self.transport.ssh_commands, [])
        result = subprocess.run(
            ["sh", "-n", "-c", command],
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_cleanup_resumes_after_a_bundle_member_was_already_removed(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        object_path = self.transport.path(str(self.store._object_path(self.key)))
        member = sorted(generation["files"])[0]
        (object_path / member).unlink()

        self.store.delete(
            self.key,
            expected_manifest_hash=digest,
            expected_manifest=generation,
        )

        self.assertFalse(self.store.object_exists(self.key))

    def test_cleanup_resumes_after_remote_shell_hangup_during_member_removal(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        fake_object_path = self.transport.path(str(self.store._object_path(self.key)))
        local_root = self.root / "shell-store"
        object_relative = self.store._object_path(self.key).relative_to(self.store.root)
        local_object_path = local_root / Path(*object_relative.parts)
        local_object_path.parent.mkdir(parents=True)
        shutil.copytree(fake_object_path, local_object_path)

        remote_root = PurePosixPath(str(local_root))
        self.store.root = remote_root
        self.store.objects = remote_root / "objects"
        self.store.staging = remote_root / ".staging"
        self.store.pins = remote_root / ".pins"
        self.store.lock_path = remote_root / ".writer-lock"

        shim = self.root / "bin"
        shim.mkdir()
        marker = self.root / "hangup-sent"
        rm = shim / "rm"
        rm.write_text(
            "#!/bin/sh\n"
            "/bin/rm \"$@\" || exit $?\n"
            "if [ ! -e \"$FIXTURE_HUP_SENTINEL\" ]; then\n"
            "  : > \"$FIXTURE_HUP_SENTINEL\"\n"
            "  kill -HUP \"$PPID\"\n"
            "fi\n",
            encoding="utf-8",
        )
        rm.chmod(0o700)

        def run_local_shell(command, *, check=True, env=None):
            return subprocess.run(
                ["sh", "-c", command],
                text=True,
                capture_output=True,
                check=False,
                env=env,
            )

        interrupted_env = os.environ.copy()
        interrupted_env["PATH"] = f"{shim}:{interrupted_env['PATH']}"
        interrupted_env["FIXTURE_HUP_SENTINEL"] = str(marker)
        with patch.object(
            self.transport,
            "run_ssh",
            side_effect=lambda command, *, check=True: run_local_shell(
                command, check=check, env=interrupted_env
            ),
        ):
            with self.assertRaisesRegex(TierError, "cleanup failed"):
                self.store.delete(
                    self.key,
                    expected_manifest_hash=digest,
                    expected_manifest=generation,
                )

        self.assertTrue(marker.is_file())
        self.assertTrue((local_object_path / "manifest.json").is_file())
        self.assertFalse(Path(self.store.lock_path).exists())
        self.assertLess(
            len(list(local_object_path.rglob("*.mca")))
            + len(list(local_object_path.rglob("*.mcc"))),
            len(generation["files"]),
        )

        resumed = OpenSSHObjectStore(self.config, self.transport)
        resumed.root = remote_root
        resumed.objects = remote_root / "objects"
        resumed.staging = remote_root / ".staging"
        resumed.pins = remote_root / ".pins"
        resumed.lock_path = remote_root / ".writer-lock"
        resume_env = os.environ.copy()
        with patch.object(
            self.transport,
            "run_ssh",
            side_effect=lambda command, *, check=True: run_local_shell(
                command, check=check, env=resume_env
            ),
        ):
            resumed.delete(
                self.key,
                expected_manifest_hash=digest,
                expected_manifest=generation,
            )

        self.assertFalse(local_object_path.exists())
        self.assertFalse(Path(resumed.lock_path).exists())

    def test_cleanup_removes_empty_object_left_after_manifest_unlink(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        object_path = self.transport.path(str(self.store._object_path(self.key)))
        for member in sorted(generation["files"]):
            (object_path / member).unlink()
        for component in ("region", "entities", "poi"):
            directory = object_path / component
            if directory.exists():
                directory.rmdir()
        (object_path / "manifest.json").unlink()

        self.store.delete(self.key, expected_manifest_hash=digest)

        self.assertFalse(self.store.object_exists(self.key))

    def test_cleanup_preserves_data_when_the_remote_manifest_is_corrupt(self):
        object_path = self.transport.path(str(self.store._object_path(self.key)))
        object_path.mkdir(parents=True)
        manifest_path = object_path / "manifest.json"
        manifest_path.write_bytes(b"not-json")
        terrain = object_path / "region" / f"r.{self.key.x}.{self.key.z}.mca"
        terrain.parent.mkdir()
        terrain.write_bytes(b"preserve")

        with self.assertRaisesRegex(TierError, "unavailable or corrupt"):
            self.store.delete(
                self.key,
                expected_manifest_hash=hashlib.sha256(b"not-json").hexdigest(),
            )

        self.assertEqual(terrain.read_bytes(), b"preserve")
        self.assertEqual(manifest_path.read_bytes(), b"not-json")

    def test_cleanup_preserves_unlisted_remote_files(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        object_path = self.transport.path(str(self.store._object_path(self.key)))
        extra = object_path / "unexpected.dat"
        extra.write_bytes(b"preserve")

        with self.assertRaisesRegex(TierError, "cleanup failed"):
            self.store.delete(
                self.key,
                expected_manifest_hash=digest,
                expected_manifest=generation,
            )

        self.assertEqual(extra.read_bytes(), b"preserve")
        self.assertTrue(object_path.is_dir())
        self.assertTrue((object_path / "manifest.json").is_file())
        self.assertTrue((object_path / "region" / f"r.{self.key.x}.{self.key.z}.mca").is_file())

    def test_cleanup_known_manifest_refuses_remote_hash_mismatch(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        completed = subprocess.CompletedProcess(
            [], 71, "", "FIESTA_TIER_MANIFEST_MISMATCH"
        )
        with patch.object(self.transport, "run_ssh", return_value=completed):
            with self.assertRaisesRegex(TierError, "manifest changed before cleanup"):
                self.store.delete(
                    self.key,
                    expected_manifest_hash=digest,
                    expected_manifest=generation,
                )

    def test_cleanup_known_manifest_keeps_remote_data_when_hash_changes(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        manifest_path = self.transport.path(str(self.store._manifest_path(self.key)))
        manifest_path.write_bytes(manifest_path.read_bytes() + b" ")
        with self.assertRaisesRegex(TierError, "manifest changed before cleanup"):
            self.store.delete(
                self.key,
                expected_manifest_hash=digest,
                expected_manifest=generation,
            )
        self.assertTrue(self.store.object_exists(self.key))
        self.assertTrue(self.transport.path(str(self.store._object_path(self.key) / "region/r.-2.5.mca")).is_file())
        self.assertFalse(self.transport.path(str(self.store.lock_path)).exists())

    def test_cleanup_known_manifest_does_not_remove_an_existing_writer_lock(self):
        generation, digest = self.store.publish(self.key, self.create_bundle())
        lock_path = self.transport.path(str(self.store.lock_path))
        lock_path.mkdir()
        with self.assertRaisesRegex(TierError, "writer lock is already present"):
            self.store.delete(
                self.key,
                expected_manifest_hash=digest,
                expected_manifest=generation,
            )
        self.assertTrue(lock_path.is_dir())
        self.assertTrue(self.store.object_exists(self.key))

    def test_remote_writer_lock_retries_if_lock_disappears_between_checks(self):
        lock = shlex.quote(str(self.store.lock_path))
        test_command = f"test -d {lock}"
        claim_calls = 0

        def run(command, *, check=True):
            nonlocal claim_calls
            if command == test_command:
                return self.transport.result(1)
            if command.startswith("python3 -c "):
                args = shlex.split(command)
                if "os.mkdir(lock,0o700)" in args[2]:
                    claim_calls += 1
                    if claim_calls == 1:
                        return self.transport.result(73)
                    self.transport.path(str(self.store.lock_path)).parent.mkdir(parents=True, exist_ok=True)
                args[3] = str(self.transport.path(args[3]))
                result = subprocess.run(args, capture_output=True, text=True)
                return self.transport.result(result.returncode, result.stdout, result.stderr)
            raise AssertionError(f"unexpected SSH command: {command}")

        with patch.object(self.store, "_ssh", side_effect=run):
            with self.store._remote_writer_lock():
                pass

        self.assertEqual(claim_calls, 2)
        self.assertFalse(self.transport.path(str(self.store.lock_path)).exists())

    def test_remote_writer_lock_cannot_release_a_newer_owner(self):
        self.store._ensure_root()
        lock = self.transport.path(str(self.store.lock_path))
        lock.mkdir()
        (lock / ".owner").write_text("newer-owner\n", encoding="ascii")

        with self.assertRaisesRegex(TierError, "ownership changed"):
            self.store._release_remote_writer_lock("older-owner")

        self.assertTrue(lock.is_dir())
        self.assertEqual((lock / ".owner").read_text(encoding="ascii"), "newer-owner\n")

    def test_usage_snapshot_is_advisory_and_does_not_create_remote_directories(self):
        self.assertEqual(self.store.usage_snapshot(), 0)
        self.assertFalse(self.transport.path(str(self.store.objects)).exists())
        self.assertFalse(self.transport.path(str(self.store.staging)).exists())

        files = self.create_bundle()
        self.store.publish(self.key, files)
        expected = self.store.usage()
        self.assertEqual(self.store.usage_snapshot(), expected)

    def test_available_snapshot_uses_existing_home_without_creating_tier_root(self):
        self.assertEqual(self.store.available_snapshot(), self.transport.available_bytes)
        self.assertFalse(self.transport.path(str(self.store.root)).exists())
        self.assertFalse(self.transport.path(str(self.store.objects)).exists())
        self.assertFalse(self.transport.path(str(self.store.staging)).exists())

    def test_usage_snapshot_rejects_a_symlinked_remote_root(self):
        remote_root = self.transport.path(str(self.store.root))
        remote_root.parent.mkdir(parents=True, exist_ok=True)
        remote_root.symlink_to(self.root)
        with self.assertRaisesRegex(TierError, "remote SSH operation failed"):
            self.store.usage_snapshot()

    def test_local_remote_size_matches_published_bundle_and_manifest(self):
        server = self.root / "size-server"
        for member, content in self.create_bundle().items():
            relative = Path(member)
            destination = server / "world" / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(content.read_bytes())

        @contextmanager
        def lease(_key):
            yield True

        manager = TierManager(server, self.root / "size.sqlite", self.store, lease)
        local_files = RegionBundle(server, self.key).files()
        expected_size = manager.local_region_remote_size(self.key)
        generation, _digest = self.store.publish(self.key, local_files)
        manifest, encoded = self.store._manifest(self.key)
        actual_size = sum(info["size"] for info in manifest["files"].values()) + len(encoded)
        self.assertEqual(generation, manifest)
        self.assertEqual(expected_size, actual_size)
        self.store.delete(self.key)

    def test_missing_remote_object_is_reported_as_absent(self):
        self.assertFalse(self.store._exists(self.store._object_path(self.key)))

    def test_sftp_uses_its_uppercase_port_option(self):
        transport = OpenSSHTransport(self.config)
        completed = subprocess.CompletedProcess([], 0, "", "")
        with patch("fiesta_world_tier.openssh_store.subprocess.run", return_value=completed) as run:
            transport.run_sftp("pwd\n")
        arguments = run.call_args.args[0]
        self.assertEqual(arguments[:5], ["sftp", "-b", "-", "-P", str(self.config.port)])
        self.assertIn("-R", arguments)
        self.assertIn("128", arguments)
        self.assertNotIn("-B", arguments)

    def test_sftp_request_window_can_be_configured(self):
        config = OpenSSHConfig(**{**self.config.__dict__, "sftp_max_requests": 64})
        transport = OpenSSHTransport(config)
        completed = subprocess.CompletedProcess([], 0, "", "")
        with patch("fiesta_world_tier.openssh_store.subprocess.run", return_value=completed) as run:
            transport.run_sftp("pwd\n")
        arguments = run.call_args.args[0]
        self.assertEqual(arguments[arguments.index("-R") + 1], "64")

    def test_sftp_uses_tuned_buffer_for_downloads_but_keeps_upload_default(self):
        transport = OpenSSHTransport(self.config)
        completed = subprocess.CompletedProcess([], 0, "", "")
        with patch("fiesta_world_tier.openssh_store.subprocess.run", return_value=completed) as run:
            transport.run_sftp('get "remote/file" "/tmp/file"\n')
            download_args = run.call_args.args[0]
            transport.run_sftp('put "/tmp/file" "remote/file"\n')
            upload_args = run.call_args.args[0]
            transport.run_sftp('get "remote/a" "/tmp/a"\nput "/tmp/b" "remote/b"\n')
            mixed_args = run.call_args.args[0]
        self.assertIn("-B", download_args)
        self.assertIn("262144", download_args)
        self.assertNotIn("-B", upload_args)
        self.assertNotIn("-B", mixed_args)
        for arguments in (download_args, upload_args, mixed_args):
            self.assertIn("-R", arguments)
            self.assertIn("128", arguments)

    def test_ssh_stream_splits_exact_file_lengths_and_manifest_trailer(self):
        fake_bin = self.root / "fake-bin"
        fake_bin.mkdir()
        fake_ssh = fake_bin / "ssh"
        fake_ssh.write_text(
            "#!/usr/bin/env python3\n"
            "import os, sys, time\n"
            "mode = os.environ.get('FIESTA_TEST_SSH_MODE', 'normal')\n"
            "if mode == 'timeout': time.sleep(2)\n"
            "elif mode == 'large': sys.stdout.buffer.write(b'x' * (1024 * 1024 + 1))\n"
            "elif mode == 'truncated': sys.stdout.buffer.write(b'abc')\n"
            "else: sys.stdout.buffer.write(b'abc{}')\n"
            "if mode == 'disconnect': print('ssh: connect to host 127.0.0.1 port 22: Connection refused', file=sys.stderr)\n"
            "sys.stdout.buffer.flush()\n"
            "sys.exit(255 if mode == 'disconnect' else 0)\n",
            encoding="utf-8",
        )
        fake_ssh.chmod(0o755)
        transport = OpenSSHTransport(self.config)
        empty = self.root / "stream-empty"
        region = self.root / "stream-region"
        manifest = self.root / "stream-manifest"
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}"}):
            transport.stream_remote_files(
                ["/remote/empty", "/remote/region", "/remote/manifest"],
                [(empty, 0), (region, 3), (manifest, None)],
            )
        self.assertEqual(empty.read_bytes(), b"")
        self.assertEqual(region.read_bytes(), b"abc")
        self.assertEqual(manifest.read_bytes(), b"{}")

    def test_ssh_stream_rejects_truncated_and_oversized_responses(self):
        fake_bin = self.root / "stream-error-bin"
        fake_bin.mkdir()
        fake_ssh = fake_bin / "ssh"
        fake_ssh.write_text(
            "#!/usr/bin/env python3\n"
            "import os, sys\n"
            "mode = os.environ.get('FIESTA_TEST_SSH_MODE')\n"
            "if mode == 'large': sys.stdout.buffer.write(b'x' * (1024 * 1024 + 1))\n"
            "else: sys.stdout.buffer.write(b'abc')\n"
            "if mode == 'disconnect': print('ssh: connect to host 127.0.0.1 port 22: Connection refused', file=sys.stderr)\n"
            "if mode == 'auth': print('Permission denied (publickey).', file=sys.stderr)\n"
            "sys.stdout.buffer.flush()\n"
            "sys.exit(255 if mode in ('disconnect', 'auth') else 0)\n",
            encoding="utf-8",
        )
        fake_ssh.chmod(0o755)
        transport = OpenSSHTransport(self.config)
        output = self.root / "stream-error-output"
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}", "FIESTA_TEST_SSH_MODE": "truncated"}):
            with self.assertRaisesRegex(TierError, "ended before a declared file"):
                transport.stream_remote_files(["/remote/a", "/remote/manifest"], [(output, 4), (self.root / "trailer", None)])
        self.assertEqual(output.read_bytes(), b"abc")
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}", "FIESTA_TEST_SSH_MODE": "large"}):
            with self.assertRaisesRegex(TierError, "exceeds the 1 MiB stream limit"):
                transport.stream_remote_files(["/remote/manifest"], [(self.root / "large-trailer", None)])
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}", "FIESTA_TEST_SSH_MODE": "disconnect"}):
            with self.assertRaisesRegex(TransientSSHError, "disconnected"):
                transport.stream_remote_files(["/remote/manifest"], [(self.root / "disconnected", None)])
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}", "FIESTA_TEST_SSH_MODE": "auth"}):
            with self.assertRaisesRegex(TierError, "exit 255") as raised:
                transport.stream_remote_files(["/remote/manifest"], [(self.root / "auth-failure", None)])
            self.assertNotIsInstance(raised.exception, TransientSSHError)

    def test_ssh_stream_preserves_local_enospc_when_partial_file_close_fails(self):
        fake_bin = self.root / "stream-enospc-bin"
        fake_bin.mkdir()
        fake_ssh = fake_bin / "ssh"
        fake_ssh.write_text(
            "#!/usr/bin/env python3\nimport sys\nsys.stdout.buffer.write(b'abc')\nsys.stdout.buffer.flush()\n",
            encoding="utf-8",
        )
        fake_ssh.chmod(0o755)
        output = self.root / "stream-enospc-output"
        original_open = Path.open

        class FullDiskSink:
            def __init__(self):
                self.close_called = False

            def write(self, _data):
                raise OSError(errno.ENOSPC, "No space left on device")

            def close(self):
                self.close_called = True
                raise OSError(errno.ENOSPC, "No space left on device")

        sink = FullDiskSink()

        def open_output(path, *args, **kwargs):
            if path == output:
                return sink
            return original_open(path, *args, **kwargs)

        transport = OpenSSHTransport(self.config)
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}"}):
            with patch.object(Path, "open", new=open_output):
                with self.assertRaisesRegex(TierError, "local disk is full while staging") as raised:
                    transport.stream_remote_files(["/remote/a"], [(output, 4)])
        self.assertIsInstance(raised.exception.__cause__, OSError)
        self.assertEqual(raised.exception.__cause__.errno, errno.ENOSPC)
        self.assertTrue(sink.close_called)

    def test_ssh_stream_timeout_is_not_retried(self):
        fake_bin = self.root / "stream-timeout-bin"
        fake_bin.mkdir()
        fake_ssh = fake_bin / "ssh"
        fake_ssh.write_text(
            "#!/usr/bin/env python3\nimport time\ntime.sleep(2)\n",
            encoding="utf-8",
        )
        fake_ssh.chmod(0o755)
        config = OpenSSHConfig(**{**self.config.__dict__, "timeout_seconds": 1})
        transport = OpenSSHTransport(config)
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}"}):
            with self.assertRaisesRegex(TransientSSHError, "timed out") as raised:
                transport.stream_remote_files(["/remote/manifest"], [(self.root / "timeout", None)])
        self.assertFalse(raised.exception.retryable)

    def test_sftp_process_timeout_is_not_retried(self):
        fake_bin = self.root / "sftp-timeout-bin"
        fake_bin.mkdir()
        fake_sftp = fake_bin / "sftp"
        fake_sftp.write_text(
            "#!/usr/bin/env python3\nimport time\ntime.sleep(2)\n",
            encoding="utf-8",
        )
        fake_sftp.chmod(0o755)
        config = OpenSSHConfig(**{**self.config.__dict__, "timeout_seconds": 1})
        transport = OpenSSHTransport(config)
        with patch.dict(os.environ, {"PATH": f"{fake_bin}:{os.environ['PATH']}"}):
            with self.assertRaisesRegex(TransientSFTPError, "timed out") as raised:
                transport.run_sftp("pwd\n")
        self.assertFalse(raised.exception.retryable)

    def test_config_rejects_unsupported_sftp_buffer_sizes(self):
        for value in (32767, 262145, True):
            with self.subTest(value=value):
                config = OpenSSHConfig(**{**self.config.__dict__, "sftp_download_buffer_size_bytes": value})
                with self.assertRaisesRegex(ValueError, "SFTP download buffer size"):
                    config.validate()

    def test_config_rejects_unsupported_sftp_request_windows(self):
        for value in (0, 129, True, 1.5):
            with self.subTest(value=value):
                config = OpenSSHConfig(**{**self.config.__dict__, "sftp_max_requests": value})
                with self.assertRaisesRegex(ValueError, "SFTP request window"):
                    config.validate()

    def test_transport_enables_private_connection_multiplexing(self):
        transport = OpenSSHTransport(self.config)
        completed = subprocess.CompletedProcess([], 0, "", "")
        with patch("fiesta_world_tier.openssh_store.subprocess.run", return_value=completed) as run:
            transport.run_ssh("true")
        arguments = run.call_args.args[0]
        self.assertIn("ControlMaster=auto", arguments)
        self.assertIn("ControlPersist=30", arguments)
        self.assertIn(f"ControlPath={self.config.control_path}", arguments)

    def test_ssh_transport_disconnect_is_retryable(self):
        transport = OpenSSHTransport(self.config)
        for diagnostic in (
            "connection refused",
            "Could not resolve hostname luna: Temporary failure in name resolution",
        ):
            with self.subTest(diagnostic=diagnostic):
                completed = subprocess.CompletedProcess([], 255, "", diagnostic)
                with patch("fiesta_world_tier.openssh_store.subprocess.run", return_value=completed):
                    with self.assertRaisesRegex(TransientSSHError, "transport disconnected") as raised:
                        transport.run_ssh("true")
                self.assertTrue(raised.exception.retryable)

    def test_ssh_authentication_and_host_key_errors_are_not_retryable(self):
        transport = OpenSSHTransport(self.config)
        for diagnostic in ("Permission denied (publickey).", "Host key verification failed."):
            with self.subTest(diagnostic=diagnostic):
                completed = subprocess.CompletedProcess([], 255, "", diagnostic)
                with patch("fiesta_world_tier.openssh_store.subprocess.run", return_value=completed):
                    with self.assertRaisesRegex(TierError, "exit 255") as raised:
                        transport.run_ssh("true")
                self.assertNotIsInstance(raised.exception, TransientSSHError)

    def test_manifest_read_preserves_retryable_transport_failure(self):
        with patch.object(self.transport, "run_ssh", side_effect=TransientSSHError("disconnected")):
            with self.assertRaisesRegex(TransientSSHError, "disconnected") as raised:
                self.store.read_manifest(self.key)
        self.assertTrue(raised.exception.retryable)

    def test_transport_enables_optional_ssh_compression_for_ssh_and_sftp(self):
        config = OpenSSHConfig(**{**self.config.__dict__, "compression": True})
        transport = OpenSSHTransport(config)
        completed = subprocess.CompletedProcess([], 0, "", "")
        with patch("fiesta_world_tier.openssh_store.subprocess.run", return_value=completed) as run:
            transport.run_ssh("true")
            transport.run_sftp("pwd\n")
        self.assertEqual(run.call_count, 2)
        for call in run.call_args_list:
            self.assertIn("Compression=yes", call.args[0])

    def test_config_rejects_non_boolean_compression(self):
        with self.assertRaisesRegex(ValueError, "compression must be a boolean"):
            OpenSSHConfig(**{**self.config.__dict__, "compression": 1}).validate()

    def test_journaled_manager_can_offload_and_restore_over_sftp_fixture(self):
        server = self.root / "world-server"
        key_root = server / "world"
        for member, content in (
            ("region/r.-2.5.mca", b"terrain data"),
            ("entities/r.-2.5.mca", b"entity data"),
            ("poi/r.-2.5.mca", b"poi data"),
            ("region/c.-64.160.mcc", b"oversized chunk data"),
            ("entities/c.-64.160.mcc", b"oversized entity data"),
            ("poi/c.-64.160.mcc", b"oversized poi data"),
        ):
            path = key_root / member
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)

        @contextmanager
        def lease(_key):
            yield True

        manager = TierManager(
            server,
            self.root / "journal.sqlite",
            self.store,
            lease,
            local_free_reserve_bytes=0,
        )
        original = {
            member: (key_root / member).read_bytes()
            for member in (
                "region/r.-2.5.mca",
                "entities/r.-2.5.mca",
                "poi/r.-2.5.mca",
                "region/c.-64.160.mcc",
                "entities/c.-64.160.mcc",
                "poi/c.-64.160.mcc",
            )
        }
        manager.offload(self.key)
        self.assertEqual(manager.state(self.key), "REMOTE_ONLY")
        self.assertFalse((key_root / "region/r.-2.5.mca").exists())

        manager.restore(self.key)
        self.assertEqual(manager.state(self.key), "LOCAL_ONLY")
        self.assertEqual(
            {member: (key_root / member).read_bytes() for member in original},
            original,
        )
        self.assertEqual(self.store.usage(), 0)

    def test_staged_finalize_rechecks_remote_sftp_contents(self):
        server = self.root / "world-server"
        key_root = server / "world"
        original = {}
        for member, source in self.create_bundle().items():
            target = key_root / member
            target.parent.mkdir(parents=True, exist_ok=True)
            original[member] = source.read_bytes()
            target.write_bytes(original[member])

        @contextmanager
        def lease(_key):
            yield True

        manager = TierManager(server, self.root / "staged.sqlite", self.store, lease,
                              local_free_reserve_bytes=0)
        manager.record_access(self.key, when=100)
        snapshot_id = "12345678-1234-1234-1234-123456789abc"
        manager.snapshot_offload(self.key, snapshot_id, age_seconds=1)
        manifest_hash = manager.publish_offload_snapshot(self.key, snapshot_id)
        member = "poi/c.-64.160.mcc"
        remote_member = self.transport.path(str(self.store._object_path(self.key) / member))
        content = remote_member.read_bytes()
        remote_member.write_bytes(bytes([content[0] ^ 1]) + content[1:])
        with self.assertRaisesRegex(TierError, "checksum|verification"):
            manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual({m: (key_root / m).read_bytes() for m in original}, original)
        self.assertEqual(manager.state(self.key), "LOCAL_ONLY")
        self.assertFalse(manager._marker_path(self.key).exists())

        remote_member.write_bytes(content)
        manager.finalize_offload_snapshot(self.key, snapshot_id, manifest_hash, age_seconds=1)
        self.assertEqual(manager.state(self.key), "REMOTE_ONLY")
        manager.restore(self.key)
        self.assertEqual({m: (key_root / m).read_bytes() for m in original}, original)

    def test_quota_rejection_leaves_no_remote_object(self):
        tiny_config = OpenSSHConfig(
            **{**self.config.__dict__, "max_bytes": 1}
        )
        store = OpenSSHObjectStore(tiny_config, self.transport)
        with self.assertRaisesRegex(TierError, "quota"):
            store.publish(self.key, self.create_bundle())
        self.assertFalse(store._exists(store._object_path(self.key)))

    def test_staging_usage_counts_toward_remote_quota(self):
        config = OpenSSHConfig(**{**self.config.__dict__, "max_bytes": 1_000_000})
        transport = FakeOpenSSH(self.root / "staging-quota-remote")
        store = OpenSSHObjectStore(config, transport)
        files = self.create_bundle()
        store._ensure_root()

        staged_file = transport.path(str(store.staging / "interrupted-upload" / "region.mca"))
        staged_file.parent.mkdir(parents=True)
        staged_file.write_bytes(b"x" * (config.max_bytes - 1))

        with self.assertRaisesRegex(TierError, "quota"):
            store.publish(self.key, files)

        self.assertEqual(staged_file.stat().st_size, config.max_bytes - 1)
        self.assertFalse(store._exists(store._object_path(self.key)))
        self.assertTrue(all(path.is_file() for path in files.values()))

    def test_concurrent_publishers_serialize_remote_quota_checks(self):
        transport = BlockingPublishOpenSSH(self.root / "concurrent-quota-remote")
        base_store = OpenSSHObjectStore(self.config, transport)
        base_files = self.create_bundle()
        base_store.publish(self.key, base_files)
        base_usage = base_store.usage()

        config = OpenSSHConfig(**{**self.config.__dict__, "max_bytes": base_usage * 2})
        stores = [OpenSSHObjectStore(config, transport), OpenSSHObjectStore(config, transport)]
        keys = [RegionKey("overworld", -2, 6), RegionKey("overworld", -2, 7)]
        bundles = []
        for key in keys:
            files = {}
            for member, source in base_files.items():
                updated = member.replace("r.-2.5", f"r.{key.x}.{key.z}")
                updated = updated.replace("c.-64.160", f"c.{key.x * 32}.{key.z * 32}")
                destination = self.root / f"source-{key.z}" / updated
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, destination)
                files[updated] = destination
            bundles.append(files)

        start = threading.Barrier(2)

        def publish(store, key, files):
            start.wait(timeout=3)
            return store.publish(key, files)

        transport.block_upload = True
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [
                executor.submit(publish, store, key, files)
                for store, key, files in zip(stores, keys, bundles)
            ]
            try:
                self.assertTrue(transport.upload_started.wait(timeout=3))
                self.assertTrue(transport.lock_contended.wait(timeout=3))
            finally:
                transport.release_upload.set()

            successes = []
            failures = []
            for key, future in zip(keys, futures):
                try:
                    future.result(timeout=10)
                    successes.append(key)
                except TierError as exc:
                    failures.append(exc)

        self.assertEqual(len(successes), 1)
        self.assertEqual(len(failures), 1)
        self.assertIn("quota", str(failures[0]))
        self.assertTrue(all(path.is_file() for files in bundles for path in files.values()))
        self.assertFalse(transport.path(str(base_store.lock_path)).exists())
        self.assertEqual(list(transport.path(str(base_store.staging)).iterdir()), [])
        self.assertEqual(base_store.usage(), config.max_bytes)
        for key in keys:
            self.assertEqual(base_store.object_exists(key), key in successes)

    def test_free_space_reserve_rejection_leaves_local_bundle_and_no_remote_object(self):
        config = OpenSSHConfig(**{**self.config.__dict__, "minimum_free_bytes": 1_000_000})
        transport = FakeOpenSSH(self.root / "reserve-remote")
        transport.available_bytes = 1_000_000
        store = OpenSSHObjectStore(config, transport)
        files = self.create_bundle()

        with self.assertRaisesRegex(TierError, "free-space reserve"):
            store.publish(self.key, files)

        self.assertFalse(store._exists(store._object_path(self.key)))
        self.assertEqual(list(transport.path(str(store.staging)).iterdir()), [])
        self.assertFalse(transport.path(str(store.lock_path)).exists())
        self.assertTrue(all(path.is_file() for path in files.values()))

    def test_free_space_reserve_allows_publish_with_headroom(self):
        config = OpenSSHConfig(**{**self.config.__dict__, "minimum_free_bytes": 100})
        transport = FakeOpenSSH(self.root / "reserve-boundary-remote")
        store = OpenSSHObjectStore(config, transport)
        files = self.create_bundle()
        transport.available_bytes = 100 + sum(path.stat().st_size for path in files.values()) + 1024

        store.publish(self.key, files)

        self.assertTrue(store.object_exists(self.key))

    def test_corrupt_remote_member_fails_checksum_verification(self):
        files = self.create_bundle()
        self.store.publish(self.key, files)
        remote = self.transport.path(str(self.store._object_path(self.key) / "region/r.-2.5.mca"))
        remote.write_bytes(b"corrupt data")
        with self.assertRaisesRegex(TierError, "download verification failed"):
            self.store.verify(self.key)

    def test_upload_is_verified_before_remote_publication(self):
        corrupting_transport = CorruptingOpenSSH(self.root / "corrupt-remote")
        store = OpenSSHObjectStore(self.config, corrupting_transport)
        with self.assertRaisesRegex(TierError, "remote upload verification failed"):
            store.publish(self.key, self.create_bundle())
        self.assertFalse(store._exists(store._object_path(self.key)))

    def test_interrupted_upload_cleans_staging_and_keeps_local_bundle(self):
        transport = InterruptingUploadOpenSSH(self.root / "interrupted-remote")
        store = OpenSSHObjectStore(self.config, transport)
        files = self.create_bundle()

        with self.assertRaisesRegex(TransientSFTPError, "partial upload"):
            store.publish(self.key, files)

        self.assertFalse(store.object_exists(self.key))
        self.assertEqual(list(transport.path(str(store.staging)).iterdir()), [])
        self.assertFalse(transport.path(str(store.lock_path)).exists())
        self.assertEqual(store.usage(), 0)
        self.assertTrue(all(path.is_file() for path in files.values()))

    def test_timed_out_upload_cleans_staging_and_keeps_local_bundle(self):
        transport = TimedOutUploadOpenSSH(self.root / "timed-out-remote")
        store = OpenSSHObjectStore(self.config, transport)
        files = self.create_bundle()

        with self.assertRaisesRegex(TransientSFTPError, "operation timeout") as raised:
            store.publish(self.key, files)

        self.assertFalse(raised.exception.retryable)
        self.assertFalse(store.object_exists(self.key))
        self.assertEqual(list(transport.path(str(store.staging)).iterdir()), [])
        self.assertFalse(transport.path(str(store.lock_path)).exists())
        self.assertEqual(store.usage(), 0)
        self.assertTrue(all(path.is_file() for path in files.values()))

    def test_mid_file_disconnect_cleans_partial_upload_and_keeps_local_bundle(self):
        transport = MidFileDisconnectOpenSSH(self.root / "mid-file-disconnect-remote")
        store = OpenSSHObjectStore(self.config, transport)
        files = self.create_bundle()

        with self.assertRaisesRegex(TransientSFTPError, "mid-file"):
            store.publish(self.key, files)

        self.assertGreater(transport.partial_bytes, 0)
        self.assertLess(transport.partial_bytes, transport.interrupted_file_bytes)
        self.assertFalse(store.object_exists(self.key))
        self.assertEqual(list(transport.path(str(store.staging)).iterdir()), [])
        self.assertFalse(transport.path(str(store.lock_path)).exists())
        self.assertEqual(store.usage(), 0)
        self.assertTrue(all(path.is_file() for path in files.values()))

    def test_config_rejects_unsafe_roots_and_insecure_identity_permissions(self):
        with self.assertRaisesRegex(ValueError, "beneath the SSH user's home"):
            OpenSSHConfig(**{**self.config.__dict__, "remote_root": PurePosixPath("/")}).validate()
        with self.assertRaisesRegex(ValueError, "simple path components"):
            OpenSSHConfig(**{**self.config.__dict__, "remote_root": PurePosixPath("/home/fiesta/../etc")}).validate()
        with self.assertRaisesRegex(ValueError, "beneath the SSH user's home"):
            OpenSSHConfig(**{**self.config.__dict__, "remote_root": PurePosixPath("/etc/world-tier")}).validate()
        self.config.identity_file.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "permissions"):
            self.config.validate()

    def test_config_rejects_invalid_minimum_free_bytes(self):
        for value in (-1, True, 1.5):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "minimum_free_bytes"):
                OpenSSHConfig(**{**self.config.__dict__, "minimum_free_bytes": value}).validate()

    def test_config_rejects_insecure_control_socket_directory(self):
        directory = self.root / "shared"
        directory.mkdir(mode=0o755)
        control_path = directory / "control-%C"
        with self.assertRaisesRegex(ValueError, "control_path parent permissions"):
            OpenSSHConfig(**{**self.config.__dict__, "control_path": control_path}).validate()

    def test_config_rejects_control_socket_paths_that_exceed_unix_socket_limit(self):
        directory = self.root / ("long-control-path-" * 4)
        directory.mkdir(mode=0o700)
        control_path = directory / "control-%C"
        with self.assertRaisesRegex(ValueError, "too long for a Unix socket"):
            OpenSSHConfig(**{**self.config.__dict__, "control_path": control_path}).validate()


if __name__ == "__main__":
    unittest.main()
