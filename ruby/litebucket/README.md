# litebucket (Ruby & Rails)

Durable SQLite on S3 & Cloudflare R2 — **3 env vars**, zero Dockerfile compilation, zero external sidecar images, with `If-None-Match: *` split-brain fencing, wall-clock 5-minute / 1-hour PITR rollup, dynamic multi-tenant discovery, and optional client-side AES-256-GCM encryption.

## Local overlays

An existing SQLite file works offline. For a remote source, pass `"litebucket://prod/main"` with read-only credentials. Use the block form to close the database before changing save states.

```ruby
require "litebucket"

run = LiteBucket::OverlaySession.create("agent.lbo", "app.sqlite3")
run.checkpoint("before")
run.open { |db| db.execute("CREATE TABLE experiment (id INTEGER PRIMARY KEY)") }
p run.diff
run.rewind("before")
LiteBucket::SpeculativeRunner.new(run).run("bin/rails", "runner", "Jobs.rebuild")
```

The Railtie reads the injected `DATABASE_URL` for the primary SQLite connection. Configure secondary databases separately. When `LITEBUCKET_SPECULATIVE=1`, queue effects with `LiteBucket.defer_side_effect` in the transaction. The runner does not intercept network calls.

## 3 Required Env Vars

```bash
LITEBUCKET_BUCKET=my-app-backups          # also reads AWS_BUCKET or LITESTREAM_REPLICA_BUCKET
AWS_ACCESS_KEY_ID=...                     # also reads LITESTREAM_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=...                 # also reads LITESTREAM_SECRET_ACCESS_KEY
```

*(Using Cloudflare R2 or MinIO? Add `AWS_ENDPOINT_URL=https://<account>.r2.cloudflarestorage.com`. Already using `AWS_*` for SES/uploads/another account? Use `LITEBUCKET_ACCESS_KEY_ID`, `LITEBUCKET_SECRET_ACCESS_KEY`, `LITEBUCKET_ENDPOINT`, `LITEBUCKET_REGION` — `LITEBUCKET_*` always takes precedence over `AWS_*`. Want client-side encryption? Add `LITEBUCKET_ENCRYPTION_KEY`. Retention defaults to 7 days — override with `LITEBUCKET_RETAIN_HOURS`.)*

---

## Single Server / Kamal VPS (Persistent Disk)

Drop-in Litestream replacement with zero Rails code changes, dynamic `storage/tenants/*.sqlite3` discovery (no reboot when onboarding new tenants), and `flock` zero-overlap Kamal deploy handoff.

1. Add the gem (keeps `web` and `job` untouched):

```ruby
# Gemfile
gem "litebucket", require: false
```

2. Add the replicator role in `config/deploy.yml`:

```yaml
volumes:
  - "app_storage:/rails/storage"

servers:
  web:
    hosts: [your-server-ip]
  replicator:
    hosts: [your-server-ip]
    cmd: bundle exec litebucket-replicate
```

That's it — `bundle exec litebucket-replicate` boots with zero Rails overhead (~32 MiB RAM), replicates `/rails/storage/production.sqlite3` + `/rails/storage/tenants/*.sqlite3` every 1s with 5m L1 / 1h L2 wall-clock PITR and 7-day retention, and drains cleanly on `SIGTERM`.

---

## Ephemeral / Multi-Pod Cloud (No Persistent Disk)

When deploying to ephemeral containers without a persistent volume (Laravel Cloud, Fly, Cloud Run, Render, DigitalOcean App Platform, Kubernetes), set `DATABASE_URL=litebucket://myapp/primary` (or use `LiteBucket.database_uri_from_env` in `config/database.yml` `production:`) so LiteBucket mounts its native SQLite VFS directly in-process via the Rails Railtie (and fails fast if bucket credentials are missing):

1. Add the gem:

```ruby
# Gemfile
gem "litebucket"
```

2. Point `config/database.yml` to LiteBucket:

```yaml
production:
  adapter: sqlite3
  database: <%= LiteBucket.database_uri_from_env("app/primary", fallback: "storage/production.sqlite3") %>
```

Both modes read and write the **exact same S3 LTX1 bucket format**, so you can restore, inspect, or move between a VPS and ephemeral cloud with zero migration.

## Puma Clusters and Other Forking Servers

```ruby
# config/puma.rb
preload_app!
plugin :litebucket
```

Before Puma forks, the plugin uploads staged commits, gives the write lease back and closes ActiveRecord's connections. Other servers can call `LiteBucket.before_fork!` themselves.

A worker is safe without it too. It starts with nothing open: the parent uploads its own staged commits, and a connection from before the fork raises an error in the worker instead of writing. Open a new one there, as ActiveRecord does by itself.

## Restore & Inspect

```bash
litebucket inspect --prefix litebucket/production
litebucket pull    --prefix litebucket/production -o restored.sqlite3
litebucket pull    --prefix litebucket/production --at=-30m -o before-mistake.sqlite3
litebucket verify  --prefix litebucket/production
```
