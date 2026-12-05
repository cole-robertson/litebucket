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

The built-in `Railtie` registers `liblitebucket.so` in `before_configuration` (before `db:prepare` / `db:migrate` and ActiveRecord pool boot) and flushes staged writes + releases distributed write leases cleanly on `at_exit`.

## `config/database.yml` (1 Line)

```yaml
production:
  <<: *default
  database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>
```

`LiteBucket.database_uri_from_env` automatically:
- Discovers `LITEBUCKET_BUCKET`, `FILESYSTEM_BUCKET`, `AWS_BUCKET`, or `S3_BUCKET` (falling back to `"storage/production.sqlite3"` during `rails assets:precompile` and local dev).
- Honors `LITEBUCKET_SYNC_MODE` (default `batched`), `LITEBUCKET_FLUSH_MS` (`100`), `LITEBUCKET_DISK_CACHE_MB` (`64`), `LITEBUCKET_COMPACT_EVERY` (`16`), `LITEBUCKET_RETAIN_TXIDS` (`32`), `LITEBUCKET_RETAIN_HOURS`, and `LITEBUCKET_DISK_CACHE_PERSISTENT`.

For **multi-tenant Rails** (`activerecord-tenanted`):

```yaml
production:
  adapter: sqlite3
  tenanted: true
  database: <%= LiteBucket.tenanted_database_uri_from_env("tenants/%{tenant}/main") %>
```

## On-Demand `RPO = 0` Barrier on Critical Writes

```ruby
LiteBucket.with_durable_commit do
  order.update!(paid_at: Time.current)
  LedgerEntry.create!(order: order, amount_cents: order.total_cents)
end
# Guaranteed persisted to R2/S3 in 1 RTT before this line returns!
# Skips flushing automatically if the transaction rolls back (e.g., ActiveRecord::Rollback).
```

## Tenant Lifecycle & Operations Helpers

```ruby
LiteBucket.prefix_exists?("tenants/acme/main")     # 1-RTT existence check + Wave 1 prefetch!
LiteBucket.tenant_exists?("acme")                  # sanitized `tenants/%{tenant}/main` variant
LiteBucket.shred_tenant!("acme")                   # GDPR-shred all LTX/snapshot/manifest objects
LiteBucket.flush!                                  # flush active connection (keeps write lease hot)
LiteBucket.flush_all!                              # shutdown flush + immediate write-lease release
LiteBucket.prometheus_metrics                      # Prometheus exposition text for GET /metrics
```

## Clustered Puma (`WEB_CONCURRENCY > 1`)

If running Puma with `preload_app!` and multiple forked workers, flush and disconnect ActiveRecord pools before `fork()` so child workers never inherit pre-fork background threads:

```ruby
# config/puma.rb
before_fork do
  LiteBucket.before_fork!
end
```
