# LiteBucket

**Durable SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage.**

No Postgres server. No sidecar. No proxy. No FUSE. No persistent disk required.

- **Docs:** [https://litebucket.dev](https://litebucket.dev) ([`llms.txt`](https://litebucket.dev/llms.txt) · [`llms-full.txt`](https://litebucket.dev/llms-full.txt))
- **Live Demos (Laravel Cloud + R2):**
  - **Laravel for Rust + `laravel-tenanted`:** [demo.litebucket.dev](https://demo.litebucket.dev) ([source](https://github.com/cole-robertson/litebucket-laravel-demo))
  - **Ruby on Rails 8 + Inertia:** [litebucket-rails-demo](https://litebucket-rails-demo-production-4vmbpk.laravel.cloud) ([source](https://github.com/cole-robertson/litebucket-rails-demo))
- **Multi-Tenant Partner:** [laravel-tenanted](https://tenanted.dev)

## 1-Line `laravel-rust` Quick Start

```rust,ignore
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(...)
    .run();
```

Set `LITEBUCKET_VFS=1` and attach an S3 / Cloudflare R2 / Laravel Cloud Object Storage bucket (`FILESYSTEM_*`, `AWS_*`, or `LITEBUCKET_*` environment variables are discovered automatically — zero manual S3 credentials on Laravel Cloud).

## Pair with `laravel-tenanted` (1-Line Durable Multi-Tenant SQLite)

```rust,ignore
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_litebucket()
    .with_tenancy_using(|t| {
        t.litebucket() // or t.litebucket_from_env() to keep local SQLite in dev & tests
            .subdomain("example.com");
    })
    .with_routing(...)
    .run();
```

`t.litebucket()` automatically wires the `sqlx-sqlite`-compatible LiteBucket URL (`tenants/{tenant}/main`), per-tenant HKDF AES-256-GCM encryption (`tenant_key_id`), `check_exists`, `discover_tenants`, and GDPR `on_delete` shred hooks.

## Agent Skill & LLM Docs

`laravel-litebucket` bundles version-matched Markdown documentation directly inside the crate (`docs/llms.txt` + `docs/guide.md`, matching `laravel-rust`) and ships an installable coding-agent skill:

```sh
npx skills@latest add cole-robertson/litebucket --skill laravel-litebucket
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
| [`laravel-litebucket`](https://crates.io/crates/laravel-litebucket) | `0.2.1` | 1-line `.with_litebucket()` & `t.litebucket()`, Laravel Cloud R2 auto-discovery, `WriteForwardingMiddleware`, Prometheus `/metrics`, 11 `sqlite:*` Artisan commands, and bundled agent docs |
| [`litebucket`](https://crates.io/crates/litebucket) | `0.1.0` | Standalone ops CLI (`doctor`, `push`, `pull`, `inspect`, `history`, `sql --at=-10m`, `restore`, `rekey`, `clone`, `shred`) |
| [`litebucket-vfs`](https://crates.io/crates/litebucket-vfs) | `0.1.1` | Pure-Rust SQLite VFS with lazy 4 KB Range GETs, AES-256-GCM per-page encryption, S3 CAS fencing, self-verifying L2 NVMe cache, and PITR |
| [`litebucket-cas`](https://crates.io/crates/litebucket-cas) | `0.1.0` | Pure-Rust AWS SigV4 S3/R2 client with `If-None-Match` / `If-Match` CAS and fenced leases |
| [`litebucket-handoff`](https://crates.io/crates/litebucket-handoff) | `0.1.0` | Primary/standby handoff controller for rolling container deploys |

## License

MIT
