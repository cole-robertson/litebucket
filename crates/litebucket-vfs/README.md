# litebucket-vfs

Pure-Rust SQLite VFS and incremental local-WAL replicator backed directly by S3, Cloudflare R2, and Laravel Cloud Object Storage. No proxy, no sidecar, no FUSE.

Part of [LiteBucket](https://litebucket.dev).

## Highlights

- **Standard `litebucket://<prefix>` URLs + Explicit `WalReplicatorPool`**: zero mode flags or platform heuristics — use `litebucket://` URLs for Cloud VFS or `WalReplicatorPool` for persistent local-disk WAL replication (with a cold-start anti-clobber guard refusing to overwrite populated remote DBs with tiny/empty local files).
- **Scan-Resistant S3-FIFO Shared L1 Cache & Two-Phase `WarmupMode::Auto`**: one unified 4-knob model (`ram_cache_mb`, `disk_cache_mb`, `warmup=auto|full|hotlist|off`, `hotlist`). Backed by S3-FIFO (`Small 10%` / `Main 90%` / `Ghost`) + `RwLock` + 2-bit atomic hit counters so concurrent readers scale across cores without mutex stalls and large scans never evict hot B-tree roots or other tenants' working sets. `WarmupMode::Auto` uses only *free* L1 headroom, runs two-phase priority warmup (`hot_page_ranges` first, then bulk pages with zero duplicates), and populates `hot_page_ranges` right on `litebucket push`.
- **O(delta) 10+ GB Cold Opens, 1-RTT LZ4 Inline Boots & Lazy 4 KB Range GETs**: compacted DBs `<= 256 KB` logical (`<= 64 KB` LZ4-compressed, plaintext or AES-256-GCM encrypted) boot in **1 single RTT** directly from `manifest.json`; multi-GB DBs open in O(delta) time and use cold-page-fault singleflight deduplication, 4-stream bidirectional readahead (forward & `ORDER BY ... DESC` + multi-cursor `JOIN`s), and pipelined HTTP/2 lookahead.
- **Cold-Path Observability & Guardrails**: Prometheus S3/R2 Range GET latency histograms (`litebucket_s3_range_get_duration_ms_*`), singleflight coalescing counters, hotlist warmup gauges, and rate-limited `tracing::warn!` alerts on random cold page-miss scatter storms.
- **O(delta) Incremental WAL Replication (Disk Mode)**: persistent SQLite WAL read-mark, lossless controlled `TRUNCATE` checkpoints, dynamic multi-tenant directory discovery (symlink-safe), `VolumeLock` (`flock` + `0600` + `O_NOFOLLOW`), wall-clock 5-minute L1 & 1-hour L2 immutable rollups, and zero-RPO `SIGTERM` final drain.
- **S3 Conditional CAS Fencing (`If-None-Match: *`)**: prevents split-brain writes across rolling deploys and ephemeral containers.
- **Per-Page AES-256-GCM Encryption (LTX2 AAD)**: CSPRNG 96-bit nonces per page, LTX2 AAD binding `(min_txid, max_txid, pgno, page_size, is_snapshot)`, 600,000-iteration PBKDF2-HMAC-SHA256 `pass:` KDF, encrypted `/tmp` dirty-page spills (`0600` + `O_NOFOLLOW`), per-tenant HKDF-SHA256 key derivation (`tenant_key_id`), and key rotation (`rekey`): with both keys set, old and new pages can be read, and only the writes have to stop while it runs.
- **Self-Verifying L2 NVMe Page Cache**, **Point-in-Time Recovery (PITR)** ([how far back](https://github.com/cole-robertson/litebucket#standalone-cli-litebucket)), zero-download `CopyObject` cloning, and [deleting a database for good](https://github.com/cole-robertson/litebucket#delete-a-database-for-good).

## Several Processes, One Database

**Turn on the write lease (`opts.write_lease = true`) in every process that writes,** if any of them uses it, or if anything compacts the database (`compact_every_txids`, `litebucket compact`, a Ruby or Laravel process). It's off by default in Rust. Otherwise commits can be lost, or a process can very rarely read a wrong page, without an error. [What exactly happens](https://github.com/cole-robertson/litebucket/blob/main/docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease)

**`SyncMode::Batched` says OK from memory** and uploads a moment later. **If the process dies during a fault of the bucket, commits that said OK can be lost: with the write lease, up to about 10 seconds of them, and without it, everything since the fault began.** If you can't accept that, use `SyncMode::Strict`. While another process writes to the same database, too, each commit is uploaded before it says OK, so it takes as long as an upload.

## License

MIT
