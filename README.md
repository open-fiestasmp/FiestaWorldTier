# Fiesta World Tier

Experimental, fail-closed region-file tiering for a Paper-based Minecraft world.

This repository is a lab prototype. It is **not ready for a live world** and does
not modify Fiesta's server. A plugin alone cannot safely move live `.mca` files:
the server owns region-file handles and performs chunk reads and writes inside
its storage layer. Production use requires a Paper storage integration that can
lock a whole region bundle, wait for pending saves, restore a cold bundle before
opening it, and stop rather than generate a replacement if restore fails.

The prototype models the durable transfer state machine and tests it against
disposable worlds and a local object-store fixture. It includes an optional
OpenSSH adapter that requires a pinned host key and a restricted-permission
identity file. Uploads use SFTP; verified restores stream over SSH. Automated
transport tests use a local fake, including an interrupted or timed-out SFTP
upload that must remove staging data and leave the local bundle intact. A disposable
Luna SFTP run also interrupted the bundle after its first member; staging was
empty afterward, no object was published, the writer lock was released, and
the local source was unchanged. A separate disposable publisher process was
forced to exit after one member had been staged. Its stage and writer lock
remained and no object was published; after confirming process exit, the test
removed only its unique stage and lock, then a fresh publish, verification,
and guarded delete succeeded. This checks manual recovery after a publisher
process exit, not automated stale-lock cleanup, a real SFTP mid-file disconnect,
or a Paper process crash during offload. After the batched
transport change, a disposable Paper 1.21.11 server restored a synthetic
spawn-region bundle from Luna after `/forceload add` requested the marked
chunk. The restored region SHA-256 matched the original, the durable marker
cleared, and the remote test object was consumed; the unique test root was
then removed. This test used an
isolated world and did not touch Fiesta world data. Player-facing restore
latency, outage recovery, concurrent player movement, and production-scale
transfers still need testing. The project never scans, copies, or deletes the
live Fiesta world.

An earlier isolated integration exercised Paper's idle scheduler, leased
offload API, Luna SFTP storage, and demand restore with a synthetic 8 KiB
region. Its `generate=false` callback took 27.379 seconds and returned `null`
because the region contained no actual chunk. The checksum matched and the
marker cleared, but that run only proved marker-driven file restoration. Its
callback timing remains unexplained and is not a player-latency measurement.
The disposable run used a zero-byte free-space reserve; no Fiesta data moved.

A later disposable Paper 1.21.11 runtime test used saved chunks and a local
directory-object-store fixture. During an 8-second staged upload, Paper loaded
an existing diamond-block chunk; final validation canceled eviction, leaving
the local region intact with no marker or published remote object. The maximum
observed tick gap was 71 ms. A separate saved gold-block chunk completed
offload and demand restore; Paper returned the existing chunk, the marker
cleared, the local region was present, and the fixture's remote copy was
removed. This validates staged Paper access and saved-chunk restore against a
local fixture. A later disposable run exercised both paths against Luna's
actual SFTP endpoint: saved-region restore passed, but took about 8.5 seconds.
No player session was connected. Crash/outage recovery, player-facing latency,
and production-scale transfers remain open.

A disposable Paper 1.21.11 run then exercised both paths against a dedicated,
temporary object root on the actual Luna host. With SSH connection
multiplexing enabled, the concurrent-access case uploaded a 1.19 MiB region,
then canceled eviction and removed the remote duplicate after the chunk was
used; the local region remained and the maximum tick gap was 61 ms. A separate
651 KiB saved region offloaded and restored with its gold block intact, marker
cleared, and remote usage back to zero. Publish took 17.1 seconds and restore
8.5 seconds. Without multiplexing, the same saved-region cycle took 41.0
seconds to publish and 29.8 seconds to restore. This is a real Luna transport
test, but still an internal chunk request rather than a player session; 8.5
seconds is too slow to call seamless. Test roots were removed and no Fiesta
world data was transferred. Keep automatic eviction disabled until further
latency and recovery work passes.

A follow-up changed tiny manifest reads from SFTP downloads to stdout over the
same pinned SSH connection. A real Luna smoke test with another synthetic
8 KiB bundle measured 0.50 seconds for the manifest read, 5.40 seconds for the
verified fetch, and 4.43 seconds for hash-guarded remote deletion. A second
pass moved hash-guarded cleanup from SFTP to one SSH command under the remote
writer lock; the real Luna smoke test then measured 0.50 seconds for the
manifest read, 5.45 seconds for verified fetch, and 2.02 seconds for deletion.
Both SHA-256 checks passed and both unique test roots were removed. These
store stages total 7.97 seconds. A post-optimization Paper probe took
27.379 seconds end to end and returned no chunk object because the fixture
region contained no chunk. The gap between store-stage and Paper callback
timings remains unexplained and needs investigation before player-facing use.

A direct Luna SFTP benchmark downloaded the same 651 KiB synthetic region
twice with each buffer setting. The default 32 KiB buffer took 5.12 and 4.07
seconds; a 256 KiB buffer took 3.67 and 3.57 seconds. The adapter now uses the
tested 256 KiB buffer for download-only SFTP batches
(`sftp_download_buffer_size_bytes`). Uploads retain OpenSSH's 32 KiB default: a
real Luna probe rejected 256 KiB writes as an oversized packet. The download
benchmark improved by about 21%; the full Paper restore cycle still needs a
repeat with the larger download buffer.

The adapter sets OpenSSH's SFTP request window to 128 for every batch. OpenSSH
defaults to 64 and notes that a larger window can improve transfer speed while
using more memory. In one Luna comparison, a 2 MiB synthetic file with a 32
KiB packet buffer took 7.06 seconds to upload and 11.19 seconds to download at
64 requests; at 128 it took 4.64 seconds and 4.85 seconds. Both downloads
matched the source checksum.

A separate 4.38 MiB six-file bundle took 43.92 seconds to publish and verify
with the default request window. After the change, another bundle of the same
size took 36.17 seconds; upload time was similar (14.02 versus 14.39 seconds),
while SFTP readback fell from 22.11 to 14.38 seconds. Fetch took 7.08 seconds
in the first run and 2.30 in the second, but fetch streams over SSH, so the
SFTP tuning does not explain that difference. Both guarded deletes returned
remote usage to zero. These were single disposable probes, not Paper
player-latency measurements. The earlier 180-second publish timeout remains
unexplained.

A 17.3 MB synthetic six-file bundle also passed publish, readback verification,
SSH fetch, checksum checks, and guarded deletion with a 180-second operation
timeout. Publish took 51.42 seconds and fetch took 4.11 seconds; the unique
test root was removed afterward. This still does not explain the earlier
timeout or measure a Paper player session.

With the larger download buffer and hash-guarded single-command cleanup, a
disposable 651 KiB store restore sequence took 0.50 seconds for the manifest,
6.00 seconds for fetch, and 0.57 seconds for remote cleanup (7.07 seconds
total). The checksum matched and remote usage returned to zero. This measured
the storage API, not a Paper callback or connected player; the live player
latency gate remains open.

The OpenSSH adapter enforces a configured application byte cap across its
objects and staging directories; this is not an OS-level filesystem quota.
The example sets `remote.max_bytes` to 80,000,000,000 bytes. That value counts
only tier objects and staging under `remote_root`; it does not cap proxy,
queue, logs, or other files in the same account. Treat it as a sample for a host
with enough verified free space, not as an 80 GB total account limit. On a
shared host, set it below the remaining Fiesta budget after measuring the
non-tier footprint and reserving space for the host and its other users. Keep
tiering disabled if that budget or an enforceable quota cannot be verified.
`remote.minimum_free_bytes` adds a free-space floor: the planner subtracts that
reserve, and each publish checks it again while holding the store's writer
lock. The check protects against Fiesta's own concurrent uploads, but other
users of the filesystem can still consume space between the check and write.
If omitted, the floor defaults to 40 GiB. It cannot limit other users of the
filesystem, so use an OS-enforced quota as the hard cap where supported. The
example uses the default 40 GiB free-space reserve. The
companion Paper 1.21.11 patch provides
marked demand restore, per-region I/O leases, and an experimental
`offloadRegion(...)` API that copies a bundle under a short Paper lease, uploads
the independent copy without the lease, then reacquires the lease to verify
the source and evict it. Before deletion it downloads and checks the remote
bundle again while holding the lease. This needs temporary disk space and can
delay access to the region for the duration of the download. A later change
to the remote files can still invalidate that verification. Cooperating store
operations hold the remote writer lock throughout verification and local
eviction. Each server places a durable, owner-specific pin on a bundle before
evicting local files. Restore removes only that server's pin after it has
published and verified a local copy. Cleanup refuses to remove an object while
any owner pin remains, and malformed pins fail closed. The owner identity is
persisted in the local journal and bound to the machine and server root, so
copying a journal to a different server root requires manual recovery. A crash
can leave an extra pin; that retains remote storage rather than allowing
another server to delete a bundle still in use. All Fiesta writers sharing a
remote root must use the pin protocol. External filesystem changes, old
writers that ignore pins, and later corruption are still outside its
protection. Production eviction remains disabled.

An interrupted process can leave the SSH writer lock behind. Because recovery
also needs that lock, clear a confirmed stale lock before recovering marked
regions; do not infer that a lock is stale from its age alone.

### Recovering a stale remote writer lock

The writer lock is a directory under the configured remote root with a private
`.owner` marker. The marker identifies the lock generation; its timestamp does
not prove that the owning process stopped.

1. Stop Fiesta world-tier operations and confirm their processes have exited.
   On a shared host, confirm with its owner that no Fiesta transfer is still
   running. Do not kill another user's process.
2. Connect using the private config's pinned `known_hosts` file and keep strict
   host-key checking enabled. Inspect only `<remote_root>/.writer-lock`.
3. If every transfer process is confirmed stopped, remove only the exact
   `.owner` marker inside the stale lock, then remove the now-empty lock with
   `rmdir`. If the marker is not a regular file or the transfer state is
   uncertain, stop and preserve it. Never use recursive deletion on the lock,
   staging, or object paths.
4. Run `recover-region` for each region whose journal or marker is in
   `EVICTING`, `REMOTE_ONLY`, or `RESTORING`, using the matching dimension root
   and coordinates. Confirm each command reports `LOCAL` and that its terrain
   file is present before considering any later offload.

If recovery fails, leave the remote bundle, pins, and staging data intact and
investigate before retrying. A stale lock is a manual recovery case; automatic
lock breaking is intentionally not implemented because another user's active
transfer must never be interrupted.

Each tier journal now has its own durable pin for every remote-only bundle.
The pin records the manifest hash; its owner ID is stored in the journal and
bound to that machine and server root. Cleanup holds the shared writer lock and
refuses to remove an object while any owner pin remains. A restore releases
only its own pin after the local files, marker, and journal state are durable.
Objects with a pin from the earlier `.pins/` layout remain undeletable until
that legacy pin is explicitly resolved; the owner-pin change does not treat an
old recovery record as disposable.
The local and OpenSSH fixtures cover two owners sharing an object, interrupted
pin operations, and a restore paused after fetch. These tests do not verify
Luna's filesystem durability or protect against non-cooperating filesystem
writes. Production eviction remains disabled.
The CLI requires proof of Paper's cross-process lock
for both lease-bound phases; Java/Python lock interoperation was verified on
Linux. Staged copies need temporary local disk space, and the planner now
cleans abandoned stage records after seven days while preserving any marked
remote-only bundle.
The companion Paper patch includes an opt-in scheduler with idle-only default
and an online mode that checks up to eight candidates against Paper's region
lease. If a player enters the candidate while its snapshot uploads, the final
lease, access-age, and source checks cancel eviction and preserve the local
region. The staged path passes Python lifecycle tests and a Paper compile. A
disposable concurrent-access and saved-chunk restore test passed with a local
directory-object-store fixture. A separate disposable Luna test also passed
concurrent access, saved-chunk offload, and restore. Online mode is not
installed or tested on Fiesta. Crash/outage recovery and player-facing latency
still need testing before any production offload.

After the verified-fetch batching change, a separate 1,048,607-byte synthetic
region bundle passed publish, manifest/hash read, verified fetch, and guarded
delete against Luna with SSH multiplexing enabled. Measured times were 26.6 s,
3.1 s, 9.4 s, and 9.0 s respectively; the unique remote test directory was
removed and usage returned to zero. A later disposable Paper 1.21.11
`/forceload add` test exercised the patched restore hook with a synthetic spawn
region; its checksum matched, the marker cleared, and the unique remote root was
removed. One earlier multiplexed store attempt timed out while later complete
transfers passed, so retry and outage behavior still need testing. Player-facing
restore latency remains an open requirement.

A cold-region fetch now retries once after a transient SSH disconnect (exit
code 255). Each attempt streams into a private temporary directory and
publishes files only after the bundle and manifest verify. Local timeouts and
other errors are not retried; a failed restore leaves the recovery marker and
remote bundle for a later attempt.

After this change, a real 1,048,607-byte synthetic Luna transfer completed in
20.14 seconds for publish and 6.18 seconds for verified fetch. The restored
SHA-256 matched, the remote object was deleted, and the unique test root was
removed. This was a clean transfer with no retry needed.

One later multiplexed publish timed out after 180 seconds and left no object;
that failure's cause is still unknown. Two bounded 1.16 MiB SFTP round trips
then completed against fresh 5 MB test roots. Publish took 23.2 seconds, made
up of a 7.9-second upload batch, 7.9-second remote readback verification, and
1.8-second staged rename. Verified fetch, hash checks, and deletion also passed.
The second run deliberately used a local source filename that differed from
its bundle path; the manifest now records the bundle member name and the
round-trip passed. Both test roots were removed. These successful retries do
not prove the earlier timeout is fixed or establish a production latency
target.

### Streamed restore measurement

A disposable 4 MiB transfer benchmark on Luna measured warmed median times of
4.291 seconds for SFTP and 1.365 seconds for `ssh cat`. The object store now
streams concatenated bundle members over the pinned SSH connection, splits
them using manifest-declared byte lengths, limits the trailing manifest to
1 MiB, and retains per-file SHA-256 checks and private staging. SFTP remains
the upload path because Luna rejected larger SFTP write packets.

On 2026-11-19, the updated object-store fetch restored and verified a disposable
4,390,912-byte three-file bundle from Luna in 2.437 seconds. All checksums
matched; the disposable remote object was deleted and usage returned from 0 to
0 bytes. This measures the storage API only, not a Paper callback or connected
player. The player-facing restore latency gate remains open.

## Safety requirements

- Tier complete region bundles, not individual chunk NBT records. A bundle
  consists of the same `r.x.z.mca` in the dimension's `region`, `entities`, and
  `poi` directories when those files exist, plus matching `.mcc` sidecars in
  each of those component directories.
- Mark a region cold only when all of its chunks have been unused for the
  configured age, no chunk is loaded, and no save or region-file operation is
  in flight.
- Upload and verify a complete immutable bundle before removing any local file.
- Restore and verify a complete bundle before Paper is allowed to open it. A
  failed or partial restore must block that region; it must never look like a
  new empty region.
- Bound world-tier objects with an application byte cap and enforce a separate
  server-side quota where available. Keep credentials outside this repository
  and transfer only region data over SSH.
- Keep the remote copy until a verified local restore is complete. Recover
  interrupted transactions from the journal before accepting chunk I/O.

## Prototype

`src/fiesta_world_tier/` contains the manifest, local fixture store, pinned
OpenSSH/SFTP store, journal, access catalog, marker lifecycle, and restore and
offload commands. Paper writes a durable region-level touch timestamp under
`<dimension-root>/.world-tier/access/` when shared region I/O begins. The first
touch and later touches at the write interval are atomically published and
synced; an unreadable access marker disables cold selection for that dimension.

The catalog seeds existing local regions as hot when no history exists. Only
trust filesystem atime after verifying that the mount updates it reliably.
`--trust-atime` applies to one `catalog` command; setting
`trust_filesystem_atime: true` in the private config makes `catalog`,
`candidates`, and the automatic scheduler's `plan` use verified atime history.
The default is false. Candidate listing applies the configured
`cold_age_days` (default 30) and excludes entries in `protected_regions`, for example
`["overworld/r.0.0", "nether/r.3.-2"]`:

```sh
fiesta-world-tier catalog --config /etc/fiesta-world-tier/config.json
fiesta-world-tier candidates --config /etc/fiesta-world-tier/config.json
fiesta-world-tier plan --config /etc/fiesta-world-tier/config.json
fiesta-world-tier storage --config /etc/fiesta-world-tier/config.json
fiesta-world-tier audit-journal --config /etc/fiesta-world-tier/config.json
fiesta-world-tier region-state --config /etc/fiesta-world-tier/config.json --dimension-key minecraft:overworld --dimension-root /srv/fiesta/world --region-x 0 --region-z 0
fiesta-world-tier recover-region --config /etc/fiesta-world-tier/config.json --dimension-key minecraft:overworld --dimension-root /srv/fiesta/world --region-x 0 --region-z 0
```

Paper's optional journal lookup uses `region-state` before treating a missing
region as new. The command is read-only and reports `REMOTE`,
`TRACKED_MISSING`, `LOCAL`, or `UNTRACKED`. For a `CACHED` journal row with
local terrain, it reports `LOCAL` without reconciling or deleting the remote
copy. Use `audit-journal` to see the journal state.
`recover-region` restores journaled remote state, rejects missing terrain that
the journal records as local, and leaves truly untracked regions available for
normal generation. Enable the Paper lookup property before the first offload.
The journal must remain available and backed up with the world-tier config.

`audit-journal` reads the SQLite journal in read-only mode and scans marker
directories for all three dimensions. It reports non-local journal rows,
markers, markerless remote states, marker/journal state mismatches, and markers
without a matching remote journal state. `tier_state_clear` means only that it
found no non-local journal rows or markers. The command does not contact the
remote store, check running transfer processes, verify local bundle hashes, or
prove a rollback is safe by itself.

### Rolling back the Paper integration

Do not start an unpatched Paper binary while any region may be remote-only. An
unpatched server cannot interpret world-tier markers and could create new
terrain where a restore should happen.

1. Keep players out, disable the opt-in scheduler by removing both
   `fiesta.worldTier.schedulerIntervalSeconds` and
   `fiesta.worldTier.schedulerTargetBytes` from Paper's startup properties, and
   stop Paper cleanly. Confirm no tier transfer process remains. On a shared
   remote host, confirm no Fiesta transfer is still running before touching its
   writer lock.
2. Make and verify an independent recovery copy that includes the saved world
   files, world-tier journal and config, staging data, and remote bundles.
   Preserve the current and previous server binaries. Do not run stale-stage
   cleanup or manually delete remote data as part of a binary rollback.
3. Run `audit-journal` after Paper and tier transfers have stopped. If it finds
   `UPLOADING` rows, use `recover-region` to return them to `LOCAL_ONLY`; this
   does not remove local files. For `EVICTING`, `REMOTE_ONLY`, or `RESTORING`
   rows without markers, use `recover-region` while the patched integration and
   remote store are available. If the audit finds a marker without a matching
   remote journal state, use `restore` for that marker; `recover-region` does
   not recover a marker-only region. Stop and investigate any marker/journal
   state mismatch. If recovery cannot complete, keep the server offline and
   retain its marker, journal, and remote bundle.
4. A `CACHED` row means the local bundle has been restored. `recover-region`
   checks the local files against the remote manifest and may remove the remote
   duplicate only after that match succeeds. Run it only after step 2's
   independent recovery copy is verified. If the audit still reports any
   non-local state or marker, stop and investigate rather than forcing a
   rollback.
5. Only proceed when the audit reports clear, no transfer remains, and the
   independent stopped-server recovery copy is verified. Switch to the
   previous known-good binary without deleting the patched binary or tier
   data, then start under the access gate and inspect startup and world-load
   logs before reopening.

This is an operator gate, not evidence that a live rollback has been run. Test
the full sequence on a disposable copy first. `restore` and `recover-region`
can remove a verified redundant remote copy, so preserve the independent
recovery copy before using either command during rollback.

The budget planner selects oldest cold local bundles until the configured
`local_world_data_budget_bytes` is approached. It reports selected bundle
sizes, unmet amount, and an advisory snapshot of Luna's current
objects/staging usage; it constrains its candidate plan by reported quota
headroom but does not start a live-region offload. Before measuring quota it
removes offload stages older than seven days, deleting a matching remote
duplicate only when no remote-only marker exists and the complete local bundle
remains. The snapshot is unlocked and can race another writer; each actual
upload rechecks exact quota under the remote writer lock. Planning initializes local access
metadata and reports whether verified filesystem atime was trusted. Each
actual offload still requires Paper's
region lease, a healthy tracker, and an old access timestamp. The companion
Paper patch includes an opt-in scheduler that can try multiple candidates per
pass; online mode is gated by a JVM property and rechecks Paper's lease before
each transfer. The staged path copies the bundle during a lease, releases the
lease for network upload, then rechecks cold age and file identity under a new
lease. A player can use that region during upload; if it changed or was
accessed, eviction is canceled. Player-facing latency still needs a Paper
integration measurement. The scheduler is not installed on Fiesta. Use
`--max-selected 1` for a bounded one-region plan. Run the unit tests
with:

`storage` reports the apparent size of Oracle's three world directories, Luna's
dedicated tier objects and staging directories, the combined byte count, and
the configured remote quota/headroom. It does not write to either side. Luna's
measurement is an unlocked advisory snapshot and may race an upload or restore;
do not use it alone as a hard quota check. It is a reporting command, not a
5-second Chunky guard integration.

```sh
python3 -m unittest discover -s tests -v
```

The OpenSSH adapter requires Python 3.10 or later and the local `ssh` and
`sftp` clients. Its remote account must have a pinned host key, a private key
readable only by its owner, and permission to run `cat`, `du`, `mkdir`,
`chmod`, `test`, `rmdir`, and `rm` within a dedicated directory under that
account's home. It does not use `sudo`. Keep the host, identity path, known-hosts path,
control socket, and runtime configuration outside this repository. When
enabled, SSH connection multiplexing uses a `%C` socket path in a private
directory (mode `0700`) to avoid a new network handshake for every metadata
operation.

The optional loopback integration test starts a temporary `sshd` bound only to
`127.0.0.1`, creates temporary host/client keys, and removes its test directory
afterward. It exercises real SSH/SFTP publication, fetch, writer-lock
exclusion, pin protection, and deletion. A second case runs a disposable full
offload, interrupts restore after one local member is published, and verifies
recovery keeps the remote object pinned until the local bundle is complete. A
third stops the test SSH daemon during restore, verifies no empty terrain is
created, then restarts it and recovers the saved bundle. It does not connect to
Luna or use world data. Run it with:

```sh
FIESTA_REQUIRE_SSHD_TEST=1 python3 -m unittest discover -s tests -p 'test_openssh_live.py' -v
```

## Restore space-failure fixture

The local suite injects `ENOSPC` after a partial member download and while the
second staged member is being published. In both cases the region stays marked
for restore, the verified remote bundle remains available, and the temporary
restore directory is removed. A retry then restores and verifies the original
bundle.

On 2026-11-24, a separate disposable test used a 32 MiB `tmpfs` and Luna's real
OpenSSH/SFTP store with a three-file synthetic bundle. The test filled the local
filesystem after the restore space check. The restore reported local `ENOSPC`,
kept its marker and remote object, and removed the partial stage. After the
filler was removed, recovery restored all three files with matching SHA-256
hashes, cleared the marker, and returned remote usage to zero. The unique Luna
test root was removed. This does not test a Luna OS-level quota or the patched
Paper/player path. No Fiesta world data was used.

On 2026-11-25, two independent store instances concurrently published
synthetic region bundles to a new Luna test root. Each bundle included a
1.5 MiB `.mcc` sidecar. Both remote objects verified and restored with matching
SHA-256 hashes. A 1 KiB application cap rejected another publish, and changing
one byte in a remote sidecar caused verification to fail. Guarded deletion,
republish, verification, and final cleanup all passed; remote usage returned to
zero and the test root was removed. That run used separate SSH connections:
concurrent publication took 103 seconds, and the full test took 275 seconds.
With the same two-bundle workload and SSH multiplexing through a private
control socket, publication took 52.7 seconds; verification and fetch finished
at 64.1 seconds, and guarded cleanup finished at 66.2 seconds. This suggests
connection reuse helps, though these are single synthetic runs. They do not
measure player cold-load latency. The application cap and free-space floor are
not an OS-enforced Luna quota. No Fiesta world data was used.

## Proposed production design

See [DESIGN.md](DESIGN.md), the
[automatic hot/cold tiering roadmap](docs/automatic-tiering-roadmap.md), and
the companion [Paper storage integration notes](docs/paper-storage-integration.md).
No files from production should be offloaded until crash recovery, concurrent
reads/writes, player movement during upload, remote outage, quota exhaustion,
and rollback all pass on disposable copies.
