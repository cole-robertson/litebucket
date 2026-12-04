# LiteBucket

**Durable SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage.**

No Postgres server. No sidecar. No proxy. No FUSE. No persistent disk required.

- **Docs:** [https://litebucket.dev](https://litebucket.dev)
- **Live Durable Demo (Laravel Cloud + R2):** [https://demo.litebucket.dev](https://demo.litebucket.dev)
- **Multi-Tenant Partner:** [laravel-tenanted](https://tenanted.dev)

## 1-Line `laravel-rust` Quick Start

```rust,ignore
use laravel_rust_litebucket::WithLiteBucket;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(...)
    .run();
```

Set `LITEBUCKET_VFS=1` and attach an S3 / Cloudflare R2 / Laravel Cloud Object Storage bucket (`FILESYSTEM_*`, `AWS_*`, or `LITEBUCKET_*` environment variables are discovered automatically).

## Pair with `laravel-tenanted` (Durable Database-per-Tenant SQLite)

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

## Why LiteBucket vs Litestream, LiteFS, and Turso?

| Capability | LiteBucket | Litestream | LiteFS | Turso / libSQL |
| --- | --- | --- | --- | --- |
| Zero sidecar / zero proxy | **Yes (in-process VFS)** | No (Go daemon) | No (FUSE + Consul) | Managed server |
| Works on unprivileged ephemeral containers (Laravel Cloud, Fly, Cloud Run) | **Yes** | Full restore on cold boot | No (`CAP_SYS_ADMIN`) | Yes |
| Cold boot on multi-GB DB | **2 RTTs (lazy 4 KB Range GETs)** | Downloads entire DB | Replicates stream | Remote RTT / sync |
| Multi-node split-brain fencing | **S3 `If-None-Match: *` (412 CAS)** | None | Consul lease | Server primary |
| Client-side per-page AES-256-GCM + per-tenant HKDF | **Built-in** | No | No | Vendor-managed |
| Storage cost | **Your own S3/R2 bucket ($0.015/GB, $0 egress on R2)** | Your bucket | Local volume | Per-row billing |

## Crates

| Crate | Version | Description |
| --- | --- | --- |
| [`laravel-rust-litebucket`](https://crates.io/crates/laravel-rust-litebucket) | `0.1.2` | 1-line `.with_litebucket()`, S3 `laravel-tenanted` hooks, `WriteForwardingMiddleware`, Prometheus `/metrics`, and 11 `sqlite:*` Artisan commands |
| [`litebucket`](https://crates.io/crates/litebucket) | `0.1.0` | CLI (`doctor`, `push`, `pull`, `inspect`, `history`, `sql --at=-10m`, `restore`, `rekey`, `clone`, `shred`) |
| [`litebucket-vfs`](https://crates.io/crates/litebucket-vfs) | `0.1.1` | Pure-Rust SQLite VFS with lazy 4 KB Range GETs, AES-256-GCM per-page encryption, S3 CAS fencing, self-verifying L2 NVMe cache, and PITR |
| [`litebucket-cas`](https://crates.io/crates/litebucket-cas) | `0.1.0` | Pure-Rust AWS SigV4 S3/R2 client with `If-None-Match` / `If-Match` CAS and fenced leases |
| [`litebucket-handoff`](https://crates.io/crates/litebucket-handoff) | `0.1.0` | Primary/standby handoff controller for rolling container deploys |

## License

MIT
