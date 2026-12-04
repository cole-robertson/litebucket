# litebucket-vfs

Pure-Rust SQLite VFS backed directly by S3, Cloudflare R2, and Laravel Cloud Object Storage. No proxy, no sidecar, no persistent disk required.

Part of [LiteBucket](https://litebucket.dev).

## Highlights

- **Lazy 4 KB HTTP Range GETs**: cold-boot a multi-gigabyte SQLite database in milliseconds by fetching only the pages your query touches.
- **S3 Conditional CAS Fencing (`If-None-Match: *`)**: prevents split-brain writes across rolling deploys and ephemeral containers.
- **Per-Page AES-256-GCM Encryption**: CSPRNG 96-bit nonces per page, per-tenant HKDF-SHA256 key derivation (`tenant_key_id`), and zero-downtime key rotation (`rekey`).
- **Self-Verifying L2 NVMe Page Cache**: optional ephemeral or persistent local SSD cache with inline CRC32 + key-hash verification.
- **Point-in-Time Recovery (PITR)**, zero-download `CopyObject` cloning, and GDPR prefix shredding.

## License

MIT
