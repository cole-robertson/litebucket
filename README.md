# LiteBucket

**Durable SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage.**

No Postgres server. No sidecar. No proxy. No persistent disk required.

- **Docs:** [https://litebucket.dev](https://litebucket.dev)
- **Live Durable Demo:** [https://demo.litebucket.dev](https://demo.litebucket.dev)
- **Multi-Tenant Partner:** [laravel-tenanted](https://tenanted.dev)

## 1-Line `laravel-rust` Quick Start

```rust,ignore
use laravel_rust_litebucket::WithLiteBucket;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(...)
    .run();
```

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

## Crates

| Crate | Description |
| --- | --- |
| [`litebucket`](https://crates.io/crates/litebucket) | CLI (`litebucket doctor`, `push`, `pull`, `inspect`, `sql`, `rekey`, `clone`, `shred`) & zero-downtime launcher |
| [`litebucket-vfs`](https://crates.io/crates/litebucket-vfs) | Pure-Rust SQLite VFS with lazy 4 KB Range GETs, AES-256-GCM per-page encryption, S3 CAS fencing, self-verifying L2 NVMe cache, and PITR |
| [`litebucket-cas`](https://crates.io/crates/litebucket-cas) | Pure-Rust AWS SigV4 S3/R2 client with `If-None-Match` / `If-Match` CAS and fenced leases |
| [`litebucket-handoff`](https://crates.io/crates/litebucket-handoff) | Primary/standby handoff controller for rolling container deploys |
| [`laravel-rust-litebucket`](https://crates.io/crates/laravel-rust-litebucket) | 1-line `.with_litebucket()`, S3 `laravel-tenanted` hooks, `WriteForwardingMiddleware`, and 9 `sqlite:*` Artisan commands |

## License

MIT
