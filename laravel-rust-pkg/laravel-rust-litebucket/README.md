# laravel-rust-litebucket

First-class `laravel-rust` integration for **LiteBucket** — durable SQLite on S3, Cloudflare R2, and Laravel Cloud Object Storage with 1-line setup.

Docs: [https://litebucket.dev](https://litebucket.dev)

## Quick Start (1 Line)

```rust,ignore
use laravel_rust_litebucket::WithLiteBucket;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(...)
    .run();
```

Set your bucket credentials (automatically discovered from Laravel Cloud Object Storage `FILESYSTEM_*` / `AWS_*` or `LITEBUCKET_*`) and `LITEBUCKET_VFS=1`.

## Pair with `laravel-tenanted` (Durable Multi-Tenant SQLite)

```rust,ignore
use laravel_rust_litebucket::{
    WithLiteBucket, s3_discover_tenants, s3_shred_tenant, s3_tenant_exists,
    tenanted_database_url,
};
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_litebucket()
    .with_tenancy_using(|t| {
        t.database(tenanted_database_url("tenants/{tenant}/main"))
            .check_exists(s3_tenant_exists("tenants/{tenant}/main"))
            .discover_tenants(s3_discover_tenants("tenants/"))
            .on_delete(s3_shred_tenant("tenants/{tenant}/main"));
    })
    .with_routing(...)
    .run();
```

## Included Artisan Commands

- `sqlite:doctor` — verify bucket access, 412 CAS fencing, Range GETs, and RTT
- `sqlite:status` — live lease & LTX chain status (supports `--tenant-key-id`)
- `sqlite:inspect` — bucket health, chunks, size, PITR window, encryption
- `sqlite:verify` — `PRAGMA integrity_check` + full CRC64 LTX chain verification
- `sqlite:compact` — compact LTX history into snapshot chunks & GC old frames
- `sqlite:history` — list restorable PITR transactions & timestamps
- `sqlite:pitr` — read-only time-travel query at `--txid` or `--at "10m ago"`
- `sqlite:restore` — non-destructive in-place PITR rollback (`head + 1`)
- `sqlite:rekey` — zero-downtime AES-256-GCM key rotation (including `--tenant-key-id`)
- `sqlite:clone` — zero-download S3 `CopyObject` or redacted SQL clone
- `sqlite:shred` — permanently delete a prefix (GDPR offboarding)

## License

MIT
