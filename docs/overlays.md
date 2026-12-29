# Writable SQLite overlays

Use a separate `.lbo` per worktree, command, or hypothesis. The ordinary SQLite pager sees a 4 KiB database and a rollback journal. The overlay owns every write. Remote mounts need only LIST, GET and Range GET. Preview publication and live reconciliation are separate operations with their own credentials.

## Try it offline

Use the CLI and adapters from the same checkout. Both source types require a 4096-byte SQLite page size. Keep databases, overlays, changesets and reports out of version control.

```sh
sqlite3 example.sqlite3 "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER); INSERT INTO items VALUES(1,20)"
litebucket overlay create --from example.sqlite3 --out try.lbo
export DATABASE_URL="litebucket://local?overlay=$PWD/try.lbo"
litebucket overlay checkpoint try.lbo --name start
litebucket sql --rw 'UPDATE items SET qty=qty-2 WHERE id=1'
litebucket overlay diff try.lbo --changeset-out reserve.lbcs \
  --validate-sql 'SELECT count(*) FROM items WHERE qty < 0'
litebucket overlay fork try.lbo --checkpoint start --out alternative.lbo
litebucket overlay materialize try.lbo --out result.sqlite3
litebucket overlay rewind try.lbo --name start
litebucket overlay verify try.lbo
litebucket overlay gc try.lbo
unset DATABASE_URL
litebucket speculate inspect reserve.lbcs
litebucket speculate apply reserve.lbcs --to example.sqlite3
```

The top-level `materialize` and `push-overlay` commands are aliases for `overlay materialize` and `overlay push`. Rewind and reset preserve named checkpoints. Reset returns to the pin. Fork copies the selected live dirty pages into an independent file. GC rewrites reachable views and atomically replaces the file. Close all SQLite handles before any of these operations. The file has one exclusive owner across processes. The first write after reopen also syncs the preceding generation in case the prior owner died during publication. Identical SQLite URIs inside a process share the pager backend. Use separate overlays for parallel processes.

## Worktrees and incident reproduction

```sh
litebucket worktree attach --from prod/main
eval "$(litebucket worktree env)"
litebucket worktree status
litebucket sql 'SELECT count(*) FROM items'
litebucket worktree diff
litebucket worktree push --to previews/pr-42 --ttl 24h
litebucket worktree reset
litebucket worktree detach
unset DATABASE_URL LITEBUCKET_SPECULATIVE

litebucket repro --from prod/main --at 2026-12-23T12:59:59Z \
  --sha "$(git rev-parse HEAD)" --out incident.lbo -- \
  litebucket sql --rw 'UPDATE items SET qty=0 WHERE id=1'
```

**If the app runs v0.7.x or older, update it before you use `worktree push` or `overlay push`.** Its cleanup doesn't know about these previews. It deletes files that a preview needs as soon as the app's own database doesn't need them any more, and then nobody can read the preview. A `branch` isn't affected.

Worktree state lives in the per-worktree Git directory, keyed by branch or detached HEAD. Detach preserves the old file. Evaluate only output from a trusted checkout. Unset the worktree environment before using live maintenance commands, even with an explicit prefix. Repro records the SHA as provenance and never changes your checkout. Choose `--txid` or `--at` for a remote pin. Repro writes the retained overlay path, Git metadata and logical diff to standard output as JSON. Relative times such as `--at=-5m` resolve once. Local time travel uses the last retained main checkpoint at or before that time. A bare local database has no historical timeline until you use `litebucket init` and `litebucket checkpoint`.

## Run an application and review its changes

```sh
litebucket speculate --from prod/main --overlay job.lbo \
  --validate-sql 'SELECT count(*) FROM items WHERE qty < 0' \
  --changeset-out job.lbcs --report-md job.md --report-html job.html -- \
  bin/rails runner 'ReserveInventory.call'
litebucket speculate inspect job.lbcs
litebucket speculate apply job.lbcs --to prod/main

litebucket impact --from prod/main \
  --validate-sql 'SELECT count(*) FROM items WHERE qty < 0' \
  --explain-sql 'SELECT id FROM items WHERE qty=0' \
  --format json --out impact.json --report-md impact.md --report-html impact.html -- \
  litebucket sql --rw 'CREATE INDEX items_qty ON items(qty)'
```

Validators return zero violations. Use a count, or rows whose first column describes a violation. Failed checks remain in the report and block apply. A new scan, lost indexed search, temporary sort or failed plan is a review signal. EXPLAIN does not benchmark query duration. `--apply-if-clean` opts into live reconciliation after success. Never give an untrusted child production credentials. Prefer separate read-only rehearsal and authorized apply processes.

**Side effects require application cooperation.** The child inherits `DATABASE_URL` and `LITEBUCKET_SPECULATIVE=1`. It must open that URL through the registered LiteBucket adapter, queue effects in `_litebucket_outbox` in the same transaction, and disable dispatch during speculation. The local repository dispatcher refuses to run while the speculative flag is set. Use stable business idempotency keys. After merge a dispatcher can claim pending rows. Live reconciliation accepts new tables, guarded table drops, simple single-column additions and index changes. Other schema edits appear in the report with an apply blocker. This mechanism cannot intercept arbitrary HTTP calls, other database connections, filesystem writes or payment SDKs. Run untrusted code with egress blocked and without access to live files or writable credentials.

## Programming interfaces

`litebucket_vfs::OverlaySession::create(path, OverlayOptions { source, ..Default::default() })` and `open(path)` expose `conn()`, `base_conn()`, `stats()`, `materialize()` and `push()`. Use `diff_overlay`, `freeze_overlay` and `apply_overlay_changeset` for logical operations. `SpeculativeRunner::new(session)` consumes the handle and releases the file lock before starting a command. Use `OverlaySession::store(path)` for offline save states. Source is a local filename or a canonical `litebucket://prefix`.

After registering the named SQLite VFS, open `file:prod/main?vfs=litebucket&overlay=/absolute/path/db.lbo` with SQLite URI handling enabled. Add `&overlay_create=1&txid=42` for first open. For an offline base use `file:local?vfs=litebucket&overlay=/absolute/path/db.lbo&overlay_create=1&base=/absolute/path/db.sqlite3`. Use paths without whitespace or URI delimiters. The adapter form starts with `litebucket://`. Standard SQLite needs the VFS registered in its own process.

```python
from contextlib import closing
from litebucket import OverlaySession

trial = OverlaySession.create("python.lbo", "example.sqlite3")
trial.checkpoint("before")
with closing(trial.connect()) as db, db:
    db.execute("UPDATE items SET qty=qty-1 WHERE id=1")
print(trial.diff())
trial.rewind("before")
```

Node uses `OverlaySession.create(file, source)`, `session.connect()` and `new SpeculativeRunner(session).run(command, ...args)`. Ruby exposes `LiteBucket::OverlaySession.create(file, source)`, `session.open` and `LiteBucket::SpeculativeRunner.new(session).run(command, *args)`. Rails and Laravel Rust can consume the worktree URL. Use a single SQLite process per writable overlay.

## Data integrity and storage costs

* The VFS checks the uncommitted spill buffer, committed local frames and then the pinned base. The remote handle wraps the object store with a read-only capability. Missing pinned objects fail closed. Local overlays cannot register production retention pins with read-only IAM. Retain PITR history for their lifetime.
* A private direct-mapped NVMe ring shares immutable remote pages between processes. The same L2 slot checks verify object, offset, CRC and optional AEAD. A collision is a miss. Set `LITEBUCKET_DISK_CACHE_DIR` to a persistent private directory and `LITEBUCKET_DISK_CACHE_MB` for the remote ring (512 by default). Use the same directory and key across processes.
* A moving local database needs one WAL-consistent SQLite online backup per file generation. The shared fixed-slot image lives in `images/` under the configured directory or the user's LiteBucket state directory. Keep it with the overlays. First creation reads the whole local database and needs space for the image and possible transaction spill. Siblings reuse it even on ext4. Manage old images only after all referring overlays have been retired.
* The v1 header records source, identity, txid, database checksum, dimensions and metadata. Each page transaction appends a descriptor and CRC32C-protected pages, syncs, then publishes a new pair of sector-separated roots. The previous pair remains intact. Metadata-only commands fit inside each new root, so the log and root copies sync together. A missing final metadata record can be rebuilt from either copy before the next write. Readers ignore uncommitted suffixes. Explicit verify checks historical frames too. On Unix the store enforces owner-only mode 0600, no symlinks and single-link ownership. `LITEBUCKET_ENCRYPTION_KEY` protects overlay records and images with AES-256-GCM. Materialized databases, reports and JSON changesets contain plaintext data. Keep them private.
* A chunked remote pin starts with the manifest checksum and adjusts it for changed tail pages. Older unchunked histories may require reading all pages to establish a checksum. Diff work includes B-tree structure, changed leaves and affected row ranges. Ambiguous overflow ownership, unsupported keys and schema changes may require broader scans. Explicit validators and application code may read the whole database.
* Push requires a retained chunked remote base. It reserves an unused disjoint destination, pins immutable chunks under `_litebucket_overlay_pins/`, copies any retained incremental tail server-side and uploads one standard LTX delta plus metadata. The preview URL works with the ordinary Cloud VFS. Upgrade all GC and destructive-operation clients first and allow them to list/read the auxiliary pin namespace. Older collectors cannot protect those references. Use `gc-branches` to retire expired previews. Publishing needs permission to write the preview and auxiliary pins.
* A SHA-256 digest detects changes to a review. Authenticate the digest independently before trusting an external changeset. Apply binds source and target identity, takes a SQLite write transaction, compares reviewed values with the moving target, checks schema and validators, and commits the outbox and replay marker together. Conflicts, unreviewed writes from triggers or cascades, unsupported DDL and duplicate apply fail closed.

## MCP

Use `litebucket mcp --stdio --root ./storage --allow-db acme --profile sandbox`. All tools take a local database identifier and a simple overlay name. Observer tools are `overlay_status`, `overlay_diff` and `overlay_changeset_inspect`. Sandbox adds `overlay_create`, `overlay_checkpoint`, `overlay_rewind`, `overlay_fork` and `speculate` (budgeted SQL only). Operator adds `overlay_changeset_apply`. Inspection and apply use the returned `sha256`, scoped to the database and overlay. The apply approval token policy is enforced. Under restricted table policies only overlay status is available.

## Reproduce the measurements

Run `scripts/test-overlay-rustfs.sh` on Linux for an isolated, checksum-pinned RustFS server and a cold mount, four parallel writers, a three-row diff, checkpoint, rewind, preview publication and fresh open. The script also runs time-travel reproduction and a Python job against the Cloud VFS, then checks successful reconciliation and conflict rollback. It uses disposable credentials. The ordinary workspace suite includes HTTP fixture, simulator, local WAL and corruption tests.

### Measured example

A Linux Takt worker ran the unoptimized Rust test against loopback RustFS 1.1.0 with a fresh 64 MiB disk ring. The source held 20,000 indexed rows and a separate table of 20,000 3,000-byte blobs. The preview test changed three rows then opened the published prefix in a new Cloud VFS handle. This is a local storage and protocol measurement. It excludes WAN latency, adapter startup and application boot.

| Measurement | Result |
| --- | ---: |
| Source SQLite bytes | 82,325,504 |
| Cold overlay creation | 38.11 ms |
| Overlay bytes after three updates, before checkpoints | 36,932 |
| Diff after writes, one untouched table skipped | 17.69 ms |
| Preview bytes uploaded including metadata | 20,520 |
| Four separate Git checkout overlays after conflicting migrations | 28,726–45,138 bytes each |
| Checkpoint, median / p95 of 30 | 1.32 / 3.42 ms |
| Reset, median / p95 of 30 | 1.07 / 3.79 ms |
| Rewind, median / p95 of 30 | 1.49 / 4.18 ms |

Save states append one small record on a fresh sector and share an in-memory page map. The first subsequent write may copy that map. Each operation waits for the log and both root sectors to sync. Storage latency determines the floor. This worker did not meet the sub-millisecond target. The store test `save_states_are_metadata_only` uses a synthetic 10 GiB pin and three page frames, yielding a 32,837-byte file before checkpoints. It measures metadata costs only. On a second host using an ext4 volume the synthetic test measured medians of 5.52 ms for checkpoint, 5.28 ms for reset and 5.37 ms for rewind.

A repeat RustFS run on another worker took 33.64 ms to mount and 39.20 ms to diff. Checkpoint, reset and rewind medians were 1.07, 1.09 and 1.17 ms respectively. The four writers and three-row review downloaded 55,872 bytes after the initial mount. The overlay and upload byte counts matched the first run. A third run after the batch GC integration measured 128.82 ms for creation, 32.65 ms for the diff and 1.65 / 1.58 / 1.55 ms for the three save-state medians. A cold mount can exceed 100 ms even on loopback.

A preview reserves its manifest with a conditional write. A reader arriving before the final conditional replacement fails closed. A collector announces candidate chunks before checking for late pins. A publisher checks for those announcements and missing chunks after installing pins. An interrupted publication can leave reservations and pins. Run `gc-branches` after TTL expiry. If a collector dies, a stale `snapshots/.retiring/` record blocks publication of its listed chunks until the operator confirms the collector has stopped and retires the stale record.

### Multi-GB scale proof (2.04 GiB, 131 × 16 MiB chunks)

Run `LITEBUCKET_SCALE_GB=2 scripts/bench-overlay-scale-rustfs.sh` to benchmark a release build against loopback RustFS 1.1.0 with a tight **16 MiB shared L2 disk ring** and **32 MiB L1 RAM cache**. The source holds a 200,000-row (~330 MiB) indexed `records` table alongside ~1.7 GiB of `archive_blobs` across 131 dense 16 MiB chunks:

| Measurement (2.04 GiB DB, 131 chunks) | Result |
| --- | ---: |
| Source SQLite bytes | 2,190,213,120 (2.04 GiB) |
| Cold overlay mount (1 GET, `34.3 KiB` downloaded) | 56.7 ms |
| First cold indexed point query (`records.id = 150000`) | 14.2 ms |
| Overlay file size after 3 edits in 330 MiB `records` table | 36,940 B (36.1 KiB) |
| O(dirty) `diff_overlay` (B-tree rowid narrowing + 1.7 GiB table skipped) | 14.0 ms (`28.7 KiB` downloaded) |
| `freeze_overlay` w/ 330 MiB unindexed `--validate-sql` scan (adaptive readahead) | 7.89 s (down from 171.2 s with `readahead=1`) |
| Delta `push-overlay` preview upload | 116.3 ms (`86.0 KiB` uploaded) |
| Checkpoint / rewind on 2.04 GiB overlay | 3.91 ms / 3.97 ms |
| 4 concurrent worktrees × 400 cold reads under 16 MiB L2 eviction | 2.73 s (0 PUT/DELETE to source) |
| Live moving-prod 3-way column merge (incl. 330 MiB invariant scan) | 2.63 s |

Remote overlay mounts use LiteBucket's adaptive sequential readahead (`1 → 8 → 32 → 128 → 256` pages with async HTTP/2 pipelining): random point lookups and O(dirty) diffs fetch single 4 KiB pages, while full-table invariant scans or `materialize` ramp into pipelined chunk Range GETs (~22× faster than single-page fetching).
