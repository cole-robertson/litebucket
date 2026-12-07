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
- **Ephemeral cloud (Laravel Cloud, Fly, Cloud Run, K8s):** set **`DATABASE_URL=litebucket://prod/main`** (optional `?sync=strict`). Fails fast at boot if bucket credentials are missing. On Laravel Cloud, attach an Object Storage bucket for **0** manual S3 vars; elsewhere set `LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (or `LITEBUCKET_ACCESS_KEY_ID` / `LITEBUCKET_SECRET_ACCESS_KEY` if `AWS_*` is used for other AWS services).
- **Persistent VPS / Kamal / Fly Volume:** keep `DATABASE_URL=sqlite:///data/production.sqlite3` and run `litebucket replicate /data -- ./your-app` (Litestream precedent).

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

`t.litebucket()` automatically wires the `sqlx-sqlite`-compatible LiteBucket URL (`tenants/{tenant}/main`), per-tenant HKDF AES-256-GCM encryption (`tenant_key_id`), `check_exists`, `discover_tenants`, and GDPR `on_delete` shred hooks.

Need local SQLite in dev/tests and R2 in production? Use `t.litebucket_from_env()` (activates Cloud VFS when `DATABASE_URL=litebucket://...` or `DB_CONNECTION=litebucket` is set). Need a custom prefix? Use `t.litebucket_prefix("orgs")`.

## Included Artisan Commands

- `sqlite:doctor` — verify bucket access, 412 CAS fencing, Range GETs, and RTT
- `sqlite:status` — live lease & LTX chain status (supports `--tenant-key-id`)
- `sqlite:inspect` — bucket health, chunks, size, PITR window, encryption
- `sqlite:verify` — `PRAGMA integrity_check` + full CRC64 LTX chain verification
- `sqlite:compact` — compact LTX history into snapshot chunks & GC old frames
- `sqlite:history` — list restorable PITR transactions & timestamps
- `sqlite:pitr` — read-only time-travel query at `--txid` or `--at=-10m`
- `sqlite:restore` — non-destructive in-place PITR rollback (`head + 1`)
- `sqlite:rekey` — zero-downtime AES-256-GCM key rotation (including `--tenant-key-id`)
- `sqlite:clone` — zero-download S3 `CopyObject` or redacted SQL clone
- `sqlite:shred` — permanently delete a prefix (GDPR offboarding)

## Agent Skill & LLM Docs

`laravel-litebucket` ships version-matched Markdown docs inside the crate (`docs/llms.txt` & `docs/guide.md`, just like `laravel-rust`) and an installable agent skill:

```sh
npx skills@latest add cole-robertson/litebucket --skill laravel-litebucket
```

Or point your coding agent at **[`https://litebucket.dev/llms.txt`](https://litebucket.dev/llms.txt)** ([`llms-full.txt`](https://litebucket.dev/llms-full.txt)).

## License

MIT
