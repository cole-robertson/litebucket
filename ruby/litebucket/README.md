# litebucket (Ruby & Rails)

Durable SQLite on S3 & Cloudflare R2 — **3 env vars**, zero Dockerfile compilation, zero external sidecar images, with `If-None-Match: *` split-brain fencing, wall-clock 5-minute / 1-hour PITR rollup, dynamic multi-tenant discovery, and optional client-side AES-256-GCM encryption.

**Known problem on a Mac: the gem can't open a cloud database or an overlay there** (`no such vfs: litebucket`). Develop with a local SQLite file. Local branches and the replicator work.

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

*(Using Cloudflare R2 or MinIO? Add `AWS_ENDPOINT_URL=https://<account>.r2.cloudflarestorage.com`. Already using `AWS_*` for SES/uploads/another account? Use `LITEBUCKET_ACCESS_KEY_ID`, `LITEBUCKET_SECRET_ACCESS_KEY`, `LITEBUCKET_ENDPOINT`, `LITEBUCKET_REGION` — `LITEBUCKET_*` always takes precedence over `AWS_*`. Want client-side encryption? Add `LITEBUCKET_ENCRYPTION_KEY`. Commits stay in the bucket for 7 days — override with `LITEBUCKET_RETAIN_HOURS`. How far back a restore reaches: see "Known problem" below.)*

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

That's it — `bundle exec litebucket-replicate` boots with zero Rails overhead (~32 MiB RAM), replicates `/rails/storage/production.sqlite3` + `/rails/storage/tenants/*.sqlite3` every 1s with 5m L1 / 1h L2 rollups, and drains cleanly on `SIGTERM`.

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

**Batched mode, the gem's default, answers before the commit is in the bucket.** If the process is killed, or paused for more than a few seconds while another one takes over, its last commits can be lost. Your app only hears of it when it flushes. For writes that must not be lost, use `LiteBucket.with_durable_commit { … }` or `sync: :strict`. **With `sync: :strict` and several threads or connections in one process, set `LITEBUCKET_SHARED_POOL=1` too** (or `shared: true`): without it, commits nearly stand still.

If `with_durable_commit` raises an error during an outage of the bucket, the row is still there and gets uploaded later. Don't simply write it again: look first whether it's there, or use a unique key. `LiteBucket::LostCommitError` means that another process took over and the commit is gone; look there too, because in rare cases it isn't. Look and write in one transaction that starts with `BEGIN IMMEDIATE`, and if it fails, start again with the look: very rarely, the lost commit only arrives after you have looked, and the row would then be there twice.

In Rails, that is one `transaction` block that looks and writes. If it fails, run the whole block again:

```ruby
Order.transaction do
  Order.find_by(uuid: uuid) || Order.create!(uuid: uuid, total: 42)
end
```

Rails 8 starts it with `BEGIN IMMEDIATE` by itself. With Rails 7.1 and 7.2, add `default_transaction_mode: immediate` to `config/database.yml`. It has to be the outermost `transaction`: one inside another only joins it. `with_durable_commit` opens this transaction for you: put the look and the write into its block.

**Ruby without Rails:** stop your own threads that write, and wait for them, before the process ends. A thread that is waiting for a locked database when the process stops can keep it from ending, with `sqlite3` older than 2.10.2 also without LiteBucket.

## Restore & Inspect

```bash
litebucket inspect --prefix litebucket/production
litebucket pull    --prefix litebucket/production -o restored.sqlite3
litebucket pull    --prefix litebucket/production --at=-10m -o before-mistake.sqlite3
litebucket verify  --prefix litebucket/production
```

On a new cloud branch, `verify` can report a fault that isn't one (`snapshot watermark LTX txid … was erroneously deleted by GC`): check the branch with `litebucket pull --prefix <branch> -o copy.sqlite3` instead.

> **Known problem: a restore usually reaches back only to the last compaction.** `replicate` compacts after 64 uploads, the Cloud VFS after 16 commits. In a test of 12 days with the default 7 days of retention, a database with a write every two minutes could go back 1.5 hours at most, and one with a write every hour 32 hours at most. Older points are still listed, but restoring them stops with an error; none gave wrong data. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. The newest state is not affected. If you need older states, keep regular copies made with `litebucket pull`, and check them.
