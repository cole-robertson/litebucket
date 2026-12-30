# laravel-litebucket

First-class `laravel-rust` integration for **LiteBucket** — durable SQLite on S3, Cloudflare R2, and Laravel Cloud Object Storage with 1-line setup via standard `DATABASE_URL=litebucket://<prefix>`.

Docs: [https://litebucket.dev](https://litebucket.dev) · Live R2 Demo: [https://demo.litebucket.dev](https://demo.litebucket.dev) ([source](https://github.com/cole-robertson/litebucket-laravel-demo))

## Quick Start (1 Line)

```rust,ignore
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(...)
    .run();
```

Choose your database the standard way — **zero mode flags**:

- **Local dev & tests:** `DATABASE_URL=sqlite://storage/dev.sqlite3` — plain local SQLite with production WAL pragmas (never touches S3, even if `AWS_BUCKET` is set for file uploads).
- **Ephemeral cloud (Laravel Cloud, Fly, Cloud Run, K8s):** set **`DATABASE_URL=litebucket://prod/main`** (optional `?sync=strict`). Fails fast at boot if bucket credentials are missing. On Laravel Cloud, attach an Object Storage bucket (`LARAVEL_CLOUD_DISK_CONFIG` / `FILESYSTEM_*` auto-discovered; use `LITEBUCKET_DISK` to select a non-default bucket) for **0** manual S3 vars; elsewhere set `LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (or `LITEBUCKET_ACCESS_KEY_ID` / `LITEBUCKET_SECRET_ACCESS_KEY` if `AWS_*` is used for other AWS services).
- **Persistent VPS / Kamal / Fly Volume:** keep `DATABASE_URL=sqlite:///data/production.sqlite3` and run `litebucket replicate /data -- ./your-app` (Litestream precedent). Behind `migrate &&` or in a start script, write `exec litebucket …`, or the newest rows can be missing in the bucket after a stop. In a systemd unit, set `KillMode=mixed`, or your app gets `SIGTERM` twice. [Why](https://github.com/cole-robertson/litebucket/blob/main/README.md#sigterm-has-to-reach-litebucket)

**After a transaction that failed, load its models again, or run the whole block again.** A model that you use after the block still has its new values. The same update on it again says OK and writes nothing, because Laravel compares it with the model in memory. That is so after any rollback, also with a local SQLite file.

**Don't set `PRAGMA locking_mode = EXCLUSIVE` on a database in the bucket.** Such a connection never sees what other servers write. After their first commit, or if the answer to one of its own uploads gets lost, each `COMMIT` says `database is locked`, also if you have only one server. `PRAGMA locking_mode = NORMAL` and one query get it out.

## Writable overlays

`with_litebucket()` recognizes `DATABASE_URL=litebucket://local?overlay=/tmp/agent.lbo` for an existing local overlay. A remote pin can use `litebucket://prod/main?overlay=/tmp/agent.lbo&overlay_create=1&txid=42` with read-only base credentials. The provider disables write forwarding for the selected overlay.

```rust
use laravel_litebucket::prelude::*;
use std::process::Command;

fn run_job() -> Result<(), Box<dyn std::error::Error>> {
    let db = OverlaySession::create("agent.lbo", OverlayOptions {
        source: "app.sqlite3".into(),
        ..Default::default()
    })?;
    let status = SpeculativeRunner::new(db).run(Command::new("artisan").arg("rebuild"))?;
    if !status.success() {
        return Err("speculative job failed".into());
    }
    Ok(())
}
```

The child must honor `DATABASE_URL` and queue external effects with `record_deferred_side_effect` when `LITEBUCKET_SPECULATIVE=1`. The runner does not intercept network calls.

## RAM-First Performance, Virtual CoW Branching & Sub-RTT Standby Push (`0.5.3`)

Tune caching and cold-pod warmup with one 4-knob API (`.ram_cache_mb(128)`, `.disk_cache_mb(0)`, `.warmup(WarmupMode::Auto)`, `.hotlist(true)` — or `LITEBUCKET_RAM_CACHE_MB`, `LITEBUCKET_DISK_CACHE_MB`, `LITEBUCKET_WARMUP`, `LITEBUCKET_HOTLIST`). Out of the box you get 1-RTT LZ4 inline boots (`<= 256 KB` logical, plaintext or encrypted), 1-RTT B-tree spine & hot-set `.lbp` `boot_pack` hydration on multi-chunk DBs (`81 ms` cold boot + first indexed query on a 10 MB DB at 40 ms WAN RTT), whole-DB cumulative XOR rolling `db_checksum` integrity verification, causal session bookmarks (`encode_bookmark` / `decode_bookmark` / `catch_up_to_bookmark`), cold-page-fault singleflight deduplication, non-evicting free-L1 headroom warmup, 4-stream bidirectional readahead (`ORDER BY ... DESC` + `JOIN`s) with pipelined HTTP/2 lookahead, conditional `304 Not Modified` manifest polling, and Prometheus Range GET latency histograms (`metrics_prometheus()`).

## Pair with `laravel-tenanted` (1 Line)

```rust,ignore
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_litebucket()
    .with_tenancy_using(|t| {
        t.litebucket()
            .subdomain("example.com");
    })
    .with_routing(...)
    .run();
```

`t.litebucket()` automatically wires the `sqlx-sqlite`-compatible LiteBucket URL (`tenants/{tenant}/main`), per-tenant HKDF AES-256-GCM encryption (`tenant_key_id`), `check_exists`, `discover_tenants`, and an `on_delete` hook that deletes the tenant's database. [What to do first, and what stays](https://github.com/cole-robertson/litebucket#delete-a-database-for-good).

Need local SQLite in dev/tests and R2 in production? Use `t.litebucket_from_env()` (activates Cloud VFS when `DATABASE_URL=litebucket://...` or `DB_CONNECTION=litebucket` is set). Need a custom prefix? Use `t.litebucket_prefix("orgs")`.

## Included Artisan Commands

- `sqlite:doctor` — verify bucket access, 412 CAS fencing, Range GETs, and RTT
- `sqlite:status` — live lease & LTX chain status (supports `--tenant-key-id`)
- `sqlite:inspect` — bucket health, chunks, size, PITR window, encryption
- `sqlite:verify` — Full multi-row `PRAGMA integrity_check` + CRC64 LTX chain + cumulative whole-DB rolling `db_checksum` verification
- `sqlite:repair` — Self-healing index/freelist repair (`REINDEX;` + optional `VACUUM; REINDEX;`) under write lease
- `sqlite:compact` — compact LTX history into snapshot chunks & GC old frames
- `sqlite:history` — list restorable PITR transactions & timestamps
- `sqlite:pitr` — read-only time-travel query at `--txid` or `--at=-10m`
- `sqlite:restore` — non-destructive in-place PITR rollback (`head + 1`)
- `sqlite:pull` — download a consistent local `.sqlite3` copy (live or PITR `--at` / `--txid`)
- `sqlite:rekey` — Re-encrypts under a new key. **Two deploys come before it, in this order:** add the new key as `LITEBUCKET_PREVIOUS_ENCRYPTION_KEY`, then swap the two. Otherwise the old processes can't read anything any more. Stop the app's writes while this runs, and remove the old key only once `sqlite:verify` was fine with only the new one ([every step](https://litebucket.dev/#key-rotation)) (also takes `--tenant-key-id`)
- `sqlite:clone` — zero-download S3 `CopyObject` or redacted SQL clone
- `sqlite:branch` — instant 1-PUT virtual CoW database branch (0 chunk copies, fail-closed parent GC pins; `--copy` to materialize via `CopyObject`, `--at`/`--txid` for PITR)
- `sqlite:shred` — delete a database from the bucket, with its older states. Its branches below that name go as well, and so do clones and copies made from one of them, without an error. If other databases lie below it, nothing is deleted, and the error names them (up to v0.8.2, they're deleted, too): with `--with-databases-below`, they go as well. Close the database in every process first, or it can come back with all of its rows. Old versions that the bucket keeps, and copies, stay: [more](https://github.com/cole-robertson/litebucket#delete-a-database-for-good).

## Agent Skill & LLM Docs

`laravel-litebucket` ships version-matched Markdown docs inside the crate (`docs/llms.txt` & `docs/guide.md`, just like `laravel-rust`) and an installable agent skill:

```sh
npx skills@latest add cole-robertson/litebucket --skill laravel-litebucket
```

Or point your coding agent at **[`https://litebucket.dev/llms.txt`](https://litebucket.dev/llms.txt)** ([`llms-full.txt`](https://litebucket.dev/llms-full.txt)).

## License

MIT
