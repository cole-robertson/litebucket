# litebucket-vfs

Pure-Rust SQLite VFS and incremental local-WAL replicator backed directly by S3, Cloudflare R2, and Laravel Cloud Object Storage. No proxy, no sidecar, no FUSE.

Part of [LiteBucket](https://litebucket.dev).

## Highlights

- **Standard `litebucket://<prefix>` URLs + Explicit `WalReplicatorPool`**: zero mode flags or platform heuristics — use `litebucket://` URLs for Cloud VFS or `WalReplicatorPool` for persistent local-disk WAL replication (with a cold-start anti-clobber guard refusing to overwrite populated remote DBs with tiny/empty local files).
- **Lazy 4 KB HTTP Range GETs (Cloud VFS)**: cold-boot a multi-gigabyte SQLite database in milliseconds by fetching only the pages your query touches.
- **O(delta) Incremental WAL Replication (Disk Mode)**: persistent SQLite WAL read-mark, lossless controlled `TRUNCATE` checkpoints, dynamic multi-tenant directory discovery (symlink-safe), `VolumeLock` (`flock` + `0600` + `O_NOFOLLOW`), wall-clock 5-minute L1 & 1-hour L2 immutable rollups, 7-day PITR retention, and zero-RPO `SIGTERM` final drain.
- **S3 Conditional CAS Fencing (`If-None-Match: *`)**: prevents split-brain writes across rolling deploys and ephemeral containers.
- **Per-Page AES-256-GCM Encryption (LTX2 AAD)**: CSPRNG 96-bit nonces per page, LTX2 AAD binding `(min_txid, max_txid, pgno, page_size, is_snapshot)`, 600,000-iteration PBKDF2-HMAC-SHA256 `pass:` KDF, encrypted `/tmp` dirty-page spills (`0600` + `O_NOFOLLOW`), per-tenant HKDF-SHA256 key derivation (`tenant_key_id`), and zero-downtime key rotation (`rekey`).
- **Self-Verifying L2 NVMe Page Cache**, **Point-in-Time Recovery (PITR)**, zero-download `CopyObject` cloning, and GDPR prefix shredding.

## License

MIT
