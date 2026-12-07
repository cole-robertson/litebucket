# laravel-litebucket

First-class `laravel-rust` integration for **LiteBucket** — durable SQLite on S3, Cloudflare R2, and Laravel Cloud Object Storage with 1-line setup and automatic Disk/Cloud mode detection.

Docs: [https://litebucket.dev](https://litebucket.dev) · Live R2 Demo: [https://demo.litebucket.dev](https://demo.litebucket.dev) ([source](https://github.com/cole-robertson/litebucket-laravel-demo))

## Quick Start (1 Line)

```rust,ignore
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(...)
    .run();
```

Set your 3 AWS S3 environment variables (`LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` — plus `AWS_ENDPOINT_URL` for Cloudflare R2/MinIO, or attach a Laravel Cloud Object Storage bucket for **0** manual S3 vars):

- **Ephemeral clouds** (Laravel Cloud, Fly, Cloud Run, Render, Railway, ECS, K8s): `LITEBUCKET_MODE=auto` activates the in-process **Cloud VFS** automatically (or override anywhere with `LITEBUCKET_MODE=cloud|disk|off`).
- **Persistent VPS / Kamal servers**: `LITEBUCKET_MODE=auto` keeps local NVMe SQLite in WAL mode and runs an in-process background `WalReplicatorPool` (`flock` handoff, 5m/1h PITR rollups, 7-day retention, `SIGTERM` zero-RPO drain).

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

Need local SQLite in dev/tests and R2 in production? Use `t.litebucket_from_env()` (activates Cloud VFS automatically on ephemeral clouds with a bucket attached or when `LITEBUCKET_MODE=cloud`). Need a custom prefix? Use `t.litebucket_prefix("orgs")`.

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
