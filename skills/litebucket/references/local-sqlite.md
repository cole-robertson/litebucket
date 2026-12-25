# Native Local SQLite Branching (`LocalBranchRepo` / `BranchRepository`)

Use native local branching whenever your SQLite database lives on persistent NVMe/EBS/local disk (VPS, Kamal, desktop, CI, edge) and you want zero-sidecar snapshots, branches, diffs, immutable changesets, and merges with **zero S3 credentials required**.

## Architecture & Guarantees
- **Stock SQLite on `main`:** Production keeps using ordinary `sqlite3` / Rails / Drizzle / `rusqlite` directly on `<app.sqlite3>` with zero VFS indirection.
- **WAL-consistent snapshots:** Attempts OS zero-copy CoW reflinks (`FICLONE` on Linux Btrfs/XFS, `clonefile` on macOS APFS) after clean `PRAGMA wal_checkpoint(TRUNCATE)` outside a transaction, automatically falling back to SQLite's online `Backup` API under active readers or ext4.
- **Fail-closed durability:** Durable checkpoints `fsync` both the temp snapshot file and parent directory (on both reflink and backup paths) and persist streaming 64 KiB SHA-256 digests (`O(1)` memory) in `.litebucket/<db>/catalog.sqlite3`.
- **Zero-TOCTOU dirty-table skipping:** Before snapshotting target for B-tree interior-spine untouched-table hints, `merge` anchors `target_conn` and captures `PRAGMA data_version`, `PRAGMA schema_version`, and raw SQLite header bytes `24..28` / `40..44`, re-verifying inside `BEGIN IMMEDIATE` and falling back to full logical planning on any concurrent write.
- **Relational integrity:** `PRAGMA foreign_keys = ON` is enabled *outside* `BEGIN IMMEDIATE`, `PRAGMA defer_foreign_keys = ON` inside, and a foreign key check of the rows the merge writes + user `validate_sql` run before `COMMIT`. Add `--check-all-foreign-keys` to also refuse violations the target already had. Virtual tables (e.g. FTS5) fail closed on modification to prevent shadow-table corruption.
- **Live S3 replication coexistence:** Merges commit via standard SQLite `BEGIN IMMEDIATE ... COMMIT`, so an active `WalReplicator` streams merged frames to S3/R2 seamlessly with zero file swaps and zero split-brain.

## CLI Quick Reference
```sh
litebucket init app.sqlite3
litebucket checkpoint app.sqlite3 --name before-migration
litebucket branch app.sqlite3 --to billing-preview --ttl 24h
litebucket sql app.sqlite3 --branch billing-preview --rw "UPDATE tariffs SET rate = 7500"
litebucket diff app.sqlite3 --from main --to billing-preview --rows
litebucket verify app.sqlite3 --target main
litebucket gc-branches app.sqlite3
```
