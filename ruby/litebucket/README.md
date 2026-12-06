# `litebucket` (Ruby Gem + Rails Railtie)

Zero-sidecar Rails 8+ integration for S3, Cloudflare R2, and Laravel Cloud Object Storage SQLite (`liblitebucket.so` VFS) — Ruby 3.2–4.0+, x86_64 & ARM64 (`aarch64-linux`).

- **Docs:** [litebucket.dev](https://litebucket.dev)
- **Live Rails 8 Demo (Laravel Cloud ARM64 + R2):** [litebucket-rails-demo](https://litebucket-rails-demo-production-4vmbpk.laravel.cloud) ([source](https://github.com/cole-robertson/litebucket-rails-demo))

## Install

```ruby
gem "litebucket"
# Note: on Laravel Cloud with an attached R2 bucket, add `gem "aws-sdk-s3", require: false`
# to satisfy the platform's attached-bucket check with zero runtime memory overhead.
```

The built-in `Railtie` automatically:
1. Registers `liblitebucket.so` in `before_configuration` (before `db:prepare` / `db:migrate` and ActiveRecord pool boot).
2. Prepends `LiteBucket::WriteForwardingMiddleware` whenever `LITEBUCKET_ADVERTISE_ADDR` is set (horizontal multi-replica scaling with deterministic read-your-writes, HMAC-SHA256 loop protection, and SSRF validation).
3. Loads `bin/rails litebucket:*` operational Rake tasks and flushes staged writes + releases distributed write leases cleanly on `at_exit`.

## `config/database.yml` (1 Line — Including Rails 8 Solid\* DBs)

```yaml
production:
  primary:
    <<: *default
    database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>
  queue:
    <<: *default
    database: <%= LiteBucket.queue_database_uri_from_env %>
    migrations_paths: db/queue_migrate
  cable:
    <<: *default
    database: <%= LiteBucket.cable_database_uri_from_env %>
    migrations_paths: db/cable_migrate
```

For **multi-tenant Rails** (`activerecord-tenanted`):

```yaml
production:
  adapter: sqlite3
  tenanted: true
  database: <%= LiteBucket.tenanted_database_uri_from_env("tenants/%{tenant}/main") %>
```

## On-Demand `RPO = 0` Durability on Critical Writes & Models

```ruby
# Per-operation barrier (1 RTT, keeps write lease hot, skips flush on rollback):
LiteBucket.with_durable_commit do
  order.update!(paid_at: Time.current)
  LedgerEntry.create!(order: order, amount_cents: order.total_cents)
end

# Or model-level concern:
class Order < ApplicationRecord
  include LiteBucket::DurableCommits
end
```

## Built-In Puma Plugin (`config/puma.rb`)

```ruby
plugin :litebucket
```

Automatically flushes staged writes, releases distributed write leases, and clears ActiveRecord pools in `before_fork` (safe for `WEB_CONCURRENCY > 1`) and drains cleanly on worker/server shutdown (`SIGTERM`).

## Built-In Rake Tasks & Prometheus `/metrics`

```bash
bin/rails litebucket:doctor   # verifies R2/S3 credentials, If-None-Match 412, If-Match CAS, Range 206 & RTT
bin/rails litebucket:status   # loaded binary, PRAGMA integrity_check, write owner, Prometheus metrics
bin/rails litebucket:verify   # PRAGMA integrity_check
bin/rails litebucket:compact  # snapshot compaction + LTX GC
bin/rails litebucket:flush    # flush all staged writes & release write leases
bin/rails litebucket:replicate # Gear 1 Litestream-parity WAL replicator (no Rails boot)
bin/rails 'litebucket:shred[tenants/acme/main]' CONFIRM=1
```

## Gear 1 — Local-NVMe WAL Replicator (Kamal / VPS Litestream Replacement)

For persistent-disk VPS/Kamal apps (`activerecord-tenanted`, Falcon, Solid Queue) where you want stock local WAL SQLite in the hot path AND LiteBucket's `If-None-Match: *` S3/R2 replication without a separate Go binary, `liblitebucket.so` exposes `WalReplicatorPool` directly with zero GVL blocking:

```ruby
# Run in a Falcon/Kamal child process (or `bin/rails litebucket:replicate` — no Rails boot!):
LiteBucket.replicate(
  dbs: [{ path: "storage/production.sqlite3", prefix: "v2/primary" }],
  tenants_dir: "storage/tenants",      # dynamically discovers new orgs with zero restart
  prefix_root: "v2/tenants",
  per_tenant_key: true,                # optional HKDF per-tenant AES-256-GCM
  lock_file: "storage/litebucket.lock" # exclusive flock for zero-overlap Kamal deploys
)
```

Or via environment variables:

```bash
LITEBUCKET_REPLICATE_DBS="storage/production.sqlite3=v2/primary" \
LITEBUCKET_TENANTS_DIR="storage/tenants" \
LITEBUCKET_TENANTS_PREFIX="v2/tenants" \
LITEBUCKET_LOCK_FILE="storage/litebucket.lock" \
  bin/rails litebucket:replicate
```

Mount Prometheus metrics in 1 line in `config/routes.rb`:

```ruby
mount LiteBucket::MetricsEndpoint => "/metrics"
# Or protected by Bearer token:
# mount LiteBucket::MetricsEndpoint.new(token: ENV["METRICS_TOKEN"]) => "/metrics"
```

## Tenant Lifecycle & Diagnostics Helpers

```ruby
LiteBucket.doctor                                  # live S3/R2 CAS + Range self-test Hash
LiteBucket.last_error                              # actionable last VFS open/read error string
LiteBucket.prefix_exists?("tenants/acme/main")     # 1-RTT existence check + Wave 1 prefetch
LiteBucket.tenant_exists?("acme")                  # sanitized `tenants/%{tenant}/main` variant
LiteBucket.shred_tenant!("acme")                   # GDPR-shred all LTX/snapshot/manifest objects
LiteBucket.flush!                                  # flush active connection (keeps write lease hot)
LiteBucket.flush_all!                              # shutdown flush + immediate write-lease release
LiteBucket.prometheus_metrics                      # Prometheus exposition text
```
