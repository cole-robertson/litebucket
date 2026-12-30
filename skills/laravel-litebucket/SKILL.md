---
name: laravel-litebucket
description: Integrates LiteBucket durable SQLite on S3, Cloudflare R2, and Laravel Cloud Object Storage into Laravel for Rust apps using laravel-litebucket. Use when configuring S3/R2 SQLite VFS, Laravel Cloud auto-setup, pairing with laravel-tenanted (t.litebucket()), per-tenant HKDF encryption, PITR, clones, write forwarding, Prometheus metrics, or sqlite:* Artisan commands.
---

# Laravel LiteBucket (`laravel-litebucket`)

`laravel-litebucket` runs SQLite **directly on S3, Cloudflare R2, and Laravel Cloud Object Storage** in-process via a Rust SQLite VFS — no Litestream sidecar, no FUSE mount, no Consul, no proxy, and no Postgres bill.

## 1. Consult the Installed Crate Docs First

The `laravel-litebucket` crate bundles version-matched Markdown documentation inside the package. Locate it via:

```sh
scripts/docs-path.sh
```

(Or if installed under `.agents/skills/laravel-litebucket/`, run `.agents/skills/laravel-litebucket/scripts/docs-path.sh`.)

If the crate is not yet in `Cargo.toml`, fetch `https://litebucket.dev/llms.txt` (index) or `https://litebucket.dev/llms-full.txt` (complete reference).

## 2. Critical Rules & Pitfalls to Avoid

1. **Always use the crate name `laravel-litebucket`** (NOT the deprecated `laravel-rust-litebucket`):
   ```sh
   cargo add laravel-litebucket
   ```
   Import via `use laravel_litebucket::prelude::*;`.
2. **NEVER construct raw `sqlite://` URLs with custom query params (`?prefix=...&sync=...`):**
   - `sqlx-sqlite 0.9+` strictly whitelists only `?mode`, `?cache`, `?immutable`, and `?vfs` and **rejects unknown query params**.
   - Always use `laravel_litebucket::database_url("app/main")`, `database_url_strict("central/main")`, `tenanted_database_url("tenants/{tenant}/main")`, or `t.litebucket()` / `t.litebucket_from_env()`. These emit RFC 3986 matrix parameters (`sqlite://tenants/{tenant}/main;prefix=...;tenant_key_id={tenant}?mode=rwc&vfs=litebucket`) parsed cleanly by both `sqlx-sqlite` and `litebucket-vfs`.
3. **Laravel Cloud Object Storage auto-setup requires ZERO manual S3 credentials:**
   - When a Laravel Cloud Object Storage (R2) bucket is attached to an environment, Laravel Cloud injects `FILESYSTEM_ENDPOINT`, `FILESYSTEM_BUCKET`, `FILESYSTEM_ACCESS_KEY_ID`, `FILESYSTEM_SECRET_ACCESS_KEY`, and `FILESYSTEM_REGION`.
   - `litebucket-cas` auto-discovers `FILESYSTEM_*` (as well as `LITEBUCKET_*`, `S3_*`, `AWS_*`). Only ask the user to set `LITEBUCKET_VFS=1` and `LITEBUCKET_ENCRYPTION_KEY=pass:...` (or 64-hex key).
4. **Always use hybrid durability for central + tenant databases:**
   - Use `database_url_strict("central/main")` for central auth/org/billing DBs (every commit is durable in S3/R2 before returning — zero RPO).
   - Use `t.litebucket()` or `t.litebucket_from_env()` for tenant DBs (Batched sub-ms writes, per-tenant HKDF AES-256-GCM encryption via `tenant_key_id={tenant}`, existence check, discovery, and `tenant:delete`, which deletes the tenant's database from the bucket).
   - Use `t.litebucket_from_env()` when you want local SQLite during `cargo test` and local dev, and R2 automatically whenever `LITEBUCKET_VFS=1` is set.
5. **PITR timestamp syntax:**
   - Relative offsets use `-10m`, `-2h`, `-7d` (NOT `"10m ago"`).
   - With clap CLI/Artisan flags, always write `--at=-10m` (with `=`) so clap does not parse `-10m` as a short flag.
6. **Critical writes in Batched mode:**
   - Up to about 10 seconds of confirmed commits can be lost if the process dies during a fault of the bucket. Where that can't be accepted, use `SyncMode::Strict`.
   - Wrap high-value writes (e.g., payments/signups/org creation) in `laravel_litebucket::with_durable_commit("tenants/acme/main", || async { ... }).await?` for immediate RPO = 0 bucket durability **without releasing the active write lease**. **Not `flush_prefix("...")` or `flush_staged_dbs()`.** They wait for the bucket on the thread that calls them, so in an async function, put them into `tokio::task::spawn_blocking`. Otherwise, a few such requests hold up the whole app while the bucket doesn't answer. In a debug build (`cargo run` without `--release`), they can panic there, and then commits that had said OK are lost.
   - **NEVER call `flush_all_open_dbs()` inside HTTP handlers** — `flush_all_open_dbs()` is for graceful `SIGTERM` shutdown and releases `write_lock.json` on every open DB, forcing 2–4 extra S3 RTTs on the next write.
7. **Strict multi-writer retries:**
   - Wrap contended writes that may run twice (never `n = n + 1`: in rare cases the first try was saved all the same) in `laravel_litebucket::with_retry(3, || async { ... }).await?` to retry transient `SQLITE_BUSY` / HTTP `412` lease/CAS conflicts (non-transient errors like `UNIQUE constraint failed` are never retried).
8. **Metrics & stats endpoints:**
   - Return `Cache-Control: no-store` on `/api/litebucket-stats` and `/metrics` so CDNs (like Cloudflare) never cache live telemetry.

## 3. Canonical Setup Patterns

### Single-database app (1 line)
```rust
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(|routing, _| {
        routing.web(routes::web::routes).health("/up");
    })
    .run();
```

### Multi-tenant SaaS on Laravel Cloud (1 line tenancy + strict central DB)
```rust
// src/config/database.rs
let central_url = if env.get::<String>("LITEBUCKET_VFS").as_deref() == Ok("1") {
    laravel_litebucket::database_url_strict("central/main")
} else {
    "sqlite://storage/database/central.sqlite3?mode=rwc".to_owned()
};

// src/app.rs
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::db::migrations!(fn migrations = "database/migrations");

laravel::Application::configure()
    .with_litebucket()
    .with_migrations(migrations())
    .with_tenancy_using(|t| {
        t.litebucket_from_env()
            .central_connection("central")
            .auto_create(false);
    })
    .with_routing(|routing, _| {
        routing.web(routes::web::routes).health("/up");
    })
    .run();
```

### Custom builder tuning
```rust
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket_using(|b| {
        b.sync_mode(SyncMode::Batched)
            .disk_cache_mb(64)
            .write_lease(true)
            .compact_every(16);
    })
    .with_routing(...)
    .run();
```

## 4. Built-in Artisan Commands (`cargo run -- <cmd>`)

- `sqlite:doctor` — verify bucket access, 412 CAS fencing, Range 206 GETs, and RTT
- `sqlite:status [--prefix p] [--tenant-key-id t]` — live write-lease & LTX chain status
- `sqlite:inspect [--prefix p]` — chunks, size, PITR window, encryption
- `sqlite:verify [--prefix p]` — `PRAGMA integrity_check` + CRC64 LTX chain verification. On a new cloud branch, it can report a fault that isn't one (`snapshot watermark LTX txid … was erroneously deleted by GC`): check the branch with `sqlite:pull --prefix <branch> -o copy.sqlite3` instead.
- `sqlite:compact [--prefix p] [--retain 32]` — compact frames into snapshot chunks & GC
- `sqlite:history [--prefix p] [--limit 20]` — list restorable PITR transactions
- `sqlite:pitr --at=-10m --sql "SELECT ..."` (or `--txid N`) — read-only time-travel query
- `sqlite:restore --at=-10m` (or `--txid N`) — non-destructive restore at `head + 1`
- `sqlite:rekey [--prefix p] [--tenant-key-id t]` — Re-encrypts under a new key. **Two deploys come before it, in this order:** add the new key as `LITEBUCKET_PREVIOUS_ENCRYPTION_KEY`, then swap the two. Otherwise the old processes can't read anything any more. Stop the app's writes while this runs, and remove the old key only once `sqlite:verify` was fine with only the new one ([every step](https://litebucket.dev/#key-rotation))
- `sqlite:clone --from a --to b [--redact scrub.sql]` — zero-download S3 `CopyObject` or redacted clone
- `sqlite:shred --prefix p --yes` (and `tenant:delete`) — delete a database from the bucket. Its branches below that name go as well, and so do clones and copies made from one of them, without an error. If other databases lie below it, nothing is deleted, and the error names them (up to v0.8.2, they're deleted, too): with `--with-databases-below`, they go as well. Close the database in every process first, or it can come back with all of its rows. Old versions that the bucket keeps, and copies, stay: [more](https://github.com/cole-robertson/litebucket#delete-a-database-for-good).

## 5. Verification Checklist

Before finishing any LiteBucket integration:
1. Run `cargo test` and `cargo clippy --all-targets -- -D warnings`.
2. Verify bucket connectivity & conditional-PUT fencing: `cargo run -- sqlite:doctor`.
3. Confirm `sqlite:verify` reports `integrity_check = ok` against live storage.
