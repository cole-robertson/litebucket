# LiteBucket

**Durable SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage.**

No Postgres server. No sidecar. No proxy. No FUSE. No persistent disk required.

- **Docs:** [https://litebucket.dev](https://litebucket.dev) ([`llms.txt`](https://litebucket.dev/llms.txt) · [`llms-full.txt`](https://litebucket.dev/llms-full.txt))
- **Live Demos (Laravel Cloud + Cloudflare R2):**
  - **Laravel for Rust + `laravel-tenanted`:** [demo.litebucket.dev](https://demo.litebucket.dev) ([source](https://github.com/cole-robertson/litebucket-laravel-demo))
  - **Ruby on Rails 8 + Inertia (live RubyGems `0.2.3`, 0 local SQLite files):** [litebucket-rails-demo](https://litebucket-rails-demo-production-4vmbpk.laravel.cloud) ([source](https://github.com/cole-robertson/litebucket-rails-demo))
- **RubyGems:** [`litebucket`](https://rubygems.org/gems/litebucket) (precompiled native gems for Linux `x86_64`/`aarch64` and macOS `arm64`/`x86_64`)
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

## Ruby on Rails 8+ (`bundle add litebucket`)

Prebuilt native `liblitebucket.so` / `.dylib` binaries (~1.7 MB, thin LTO) ship inside platform gems on RubyGems.org — no Rust toolchain, no custom Dockerfile, no sidecar:

```bash
bundle add litebucket
```

```yaml
# config/database.yml
production:
  primary:
    <<: *default
    database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>
  queue:
    <<: *default
    database: <%= LiteBucket.queue_database_uri_from_env %>
```

```ruby
# config/puma.rb — automatic before_fork & parallel SIGTERM drain barrier
plugin :litebucket

# config/routes.rb — Prometheus /metrics & draining-aware readiness check
mount LiteBucket::MetricsEndpoint => "/metrics"
get "/ready" => ->(_env) { LiteBucket.draining? ? [503, {}, ["draining"]] : [200, {}, ["ok"]] }
```

## Standalone CLI (`litebucket`)

Install prebuilt binaries (Linux x86_64/ARM64 & macOS) in ~2 seconds:

```bash
curl -fsSL https://raw.githubusercontent.com/cole-robertson/litebucket/main/scripts/install.sh | sh
```

Or build from source: `cargo install litebucket`.

For stock local-NVMe SQLite deployments (VPS / Kamal / Docker) with zero VFS in the hot path, `litebucket replicate` replaces Litestream in one static binary — auto-restoring on empty disk, holding a persistent SQLite read-mark, tail-seeking O(delta) WAL frames, running lossless controlled TRUNCATE checkpoints + periodic S3 compaction/PITR GC, supervising your app (`--exec` / `-- <cmd...>`), and draining final WAL frames on `SIGTERM` (RPO = 0):

```bash
litebucket replicate --db /data/app.sqlite3 --prefix prod/app -- ./your-app
# Or replicate an entire multi-tenant directory in parallel (up to 8 workers, HKDF keys):
litebucket replicate --tenants-dir /data/tenants --prefix-root tenants --per-tenant-key -- ./your-app
```

## Horizontal Scaling & Deployment Safety

- **Zero overhead on single-replica setups:** write forwarding, cold-tenant probing, and `_lb_txid` read-your-writes cookies stay completely inert when `LITEBUCKET_ADVERTISE_ADDR` is unset.
- **Multi-replica write forwarding + signed `_lb_txid` read-your-writes:** set `LITEBUCKET_ADVERTISE_ADDR` on each replica and `WriteForwardingMiddleware` runs reads locally at L1 RAM speed (~1 µs), forwards mutations to the active lease holder over HTTP/2 keep-alive, probes cold multi-tenant owners via a 3 s RAM cache, stamps HMAC-signed `_lb_txid` cookies so follow-up reads on *any* replica see fresh writes without sticky sessions, and fails over with zero 502s if a primary pod is `SIGKILL`ed.
- **Parallel `SIGTERM` drain + `is_draining()` write barrier:** drains up to 16 open tenant databases + leases in parallel over HTTP/2 and promotes late in-flight batched commits to synchronous flushes.
- **Deterministic Simulation & Mutation Testing:** verified in CI across 300 6-world DST seeds and 13/13 fault-injection mutants, plus live 2-process RustFS multi-replica E2E tests.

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
| Cold boot on small / multi-GB DB | **1–2 RTTs (inline chunk + lazy 4 KB Range GETs)** | Downloads entire DB | Replicates stream | Remote RTT / sync |
| Multi-node split-brain fencing | **S3 `If-None-Match: *` (412 CAS)** | None | Consul lease | Server primary |
| Client-side per-page AES-256-GCM + per-tenant HKDF | **Built-in** | No | No | Vendor-managed |
| Storage cost | **Your own S3/R2 bucket ($0.015/GB, $0 egress on R2)** | Your bucket | Local volume | Per-row billing |

## Crates & Packages

| Package | Version | Description |
| --- | --- | --- |
| [`laravel-litebucket`](https://crates.io/crates/laravel-litebucket) | `0.2.11` | 1-line `.with_litebucket()` & `t.litebucket()`, Laravel Cloud R2 auto-discovery, `WriteForwardingMiddleware` with signed `_lb_txid` RYW, Prometheus `/metrics`, 12 `sqlite:*` Artisan commands, and bundled agent docs |
| [`litebucket` (RubyGem)](https://rubygems.org/gems/litebucket) | `0.2.3` | Zero-sidecar Rails 8+ Railtie, Puma plugin, prebuilt native `.so`/`.dylib` across 4 platforms, `WriteForwardingMiddleware`, `DurableCommits`, `MetricsEndpoint`, and Rake tasks |
| [`litebucket` (CLI)](https://crates.io/crates/litebucket) | `0.1.4` | Standalone ops CLI (`doctor`, `push`, `pull`, `inspect`, `history`, `sql --at=-10m`, `restore`, `rekey`, `clone`, `shred`) |
| [`litebucket-vfs`](https://crates.io/crates/litebucket-vfs) | `0.1.10` | Pure-Rust SQLite VFS with 1-RTT inline boot, lazy 4 KB Range GETs, AES-256-GCM per-page encryption, S3 CAS fencing, self-verifying L2 NVMe cache, parallel `SIGTERM` drain, and PITR |
| [`litebucket-cas`](https://crates.io/crates/litebucket-cas) | `0.1.4` | Pure-Rust HTTP/2 AWS SigV4 S3/R2 client with `If-None-Match` / `If-Match` CAS and fenced leases |
| [`litebucket-handoff`](https://crates.io/crates/litebucket-handoff) | `0.1.2` | Primary/standby handoff controller for rolling container deploys |

## License

MIT
