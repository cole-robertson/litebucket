# Laravel LiteBucket — Complete Reference

`laravel-litebucket` integrates **LiteBucket** (durable SQLite on S3, Cloudflare R2, and Laravel Cloud Object Storage) into `laravel-rust 0.3` with zero sidecars, zero FUSE mounts, zero mode flags, and zero database server — configured via standard `DATABASE_URL=litebucket://<prefix>` (ephemeral cloud VFS) or `litebucket replicate` (persistent VPS disk).

---

## 1. Quick Start (1 Line)

```rust
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(|routing, _| {
        routing.web(routes::web::routes).health("/up");
    })
    .run();
```

Or tune explicitly with `LiteBucketBuilder`:

```rust
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket_using(|b| {
        b.sync_mode(SyncMode::Batched)
            .ram_cache_mb(128)
            .warmup(WarmupMode::Auto)
            .write_lease(true)
            .compact_every(16);
    })
    .with_routing(...)
    .run();
```

### Standard Configuration: `DATABASE_URL` (Cloud) + `litebucket replicate` (VPS)

LiteBucket uses zero custom mode flags and never guesses between persistent disk and ephemeral cloud:

- **Local dev & tests (`DATABASE_URL=sqlite://storage/dev.sqlite3`):** plain local SQLite with production WAL pragmas — never touches S3 even if `AWS_BUCKET` is set for file uploads.
- **Ephemeral cloud VFS (`DATABASE_URL=litebucket://prod/main` or `DB_CONNECTION=litebucket`):** translates `litebucket://<prefix>[?sync=strict&...]` into a `sqlx-sqlite`-compatible VFS URI, registers `"litebucket"` as the process-default VFS, sets the default prefix for `sqlite:*` Artisan commands, and **fails fast at boot** if bucket credentials are missing.
- **Persistent VPS / Kamal / Fly Volume:** keep `DATABASE_URL=sqlite:///data/production.sqlite3` and run `litebucket replicate /data -- ./your-app` (O(delta) WAL streaming, `flock` handoff, 5m/1h rollups, cold-start empty-DB anti-clobber guard, `SIGTERM` zero-RPO final drain). Behind `migrate &&` or in a start script, write `exec litebucket …`, or the newest rows can be missing in the bucket after a stop. In a systemd unit, set `KillMode=mixed`, or your app gets `SIGTERM` twice. [Why](https://github.com/cole-robertson/litebucket/blob/main/README.md#sigterm-has-to-reach-litebucket)

### `LiteBucketBuilder` Methods

| Method | Default | Purpose |
|---|---|---|
| `sync_mode(SyncMode)` | `Batched` | `Batched` (~1 ms local commits, immediate Condvar flush) or `Strict` (durable in bucket before `COMMIT` returns). With `Batched`, up to about 10 seconds of confirmed commits can be lost if the process dies during a fault of the bucket. Env: `LITEBUCKET_SYNC_MODE`. |
| `write_lease(bool)` | `true` | Fenced single-writer lease in `write_lock.json`. Env: `LITEBUCKET_WRITE_LEASE`. |
| `ram_cache_mb(usize)` | `64` | Process-wide shared L1 RAM page cache budget across all open DBs/tenants (`0` disables). Env: `LITEBUCKET_RAM_CACHE_MB`. |
| `disk_cache_mb(usize)` | `0` (cloud) / `64` (VPS) | Process-wide shared L2 NVMe CRC32C-verified page cache budget across all open DBs, auto-clamped by `statvfs` free-space headroom (`0` disables). Env: `LITEBUCKET_DISK_CACHE_MB`. |
| `warmup(WarmupMode)` | `WarmupMode::Auto` | `Auto` (uses only *free* L1 headroom — full DB when it fits in free L1, else manifest `hot_page_ranges`, never evicting live pages from other DBs/tenants), `Full`, `Hotlist`, or `Off`. Env: `LITEBUCKET_WARMUP`. |
| `hotlist(bool)` | `true` | Persist page 1 + hottest L1 working-set pages (priority) + B-tree interior `hot_page_ranges` into `manifest.json` on compaction & graceful shutdown. Env: `LITEBUCKET_HOTLIST`. |
| `refresh_interval_ms(u64)` | `500` | Reader catch-up poll interval. Env: `LITEBUCKET_REFRESH_MS`. |
| `compact_every(u64)` | `16` | Auto-compact LTX history into snapshot chunks every N txids (`0` disables). Env: `LITEBUCKET_COMPACT_EVERY`. |
| `shared_pool(bool)` | `true` | Share L1/L2 caches across pooled connections in one process. |
| `default_vfs(bool)` | `DATABASE_URL=litebucket://...` | Force process-default VFS on/off. |
| `write_forwarding(bool)` | env (`LITEBUCKET_ADVERTISE_ADDR`) | Enable/disable `WriteForwardingMiddleware`. |
| `write_forwarding_prefix(prefix)` | `LITEBUCKET_PREFIX` | Scope write forwarding to one prefix. |
| `without_shutdown_flush()` | flush on | Disable `SIGTERM` drain / `flush_all_open_dbs` listener. |

### Caching, Warmup, Boot Packs, Readahead & Sizing Tiers (`0.5.3`)

LiteBucket uses one unified RAM-first model (`ram_cache_mb`, `disk_cache_mb`, `warmup`, `hotlist`), paired with automatic cold-path optimizations (zero extra config):

- **Scan-resistant S3-FIFO shared L1 (`RwLock` + 2-bit atomic hit counters):** large scans churn only the 10% probationary queue so 90% of hot B-tree roots, indexes, and other tenants' working sets survive intact, concurrent warm readers scale lock-free across cores (`1.12M–1.25M QPS` across 16 threads), and `manifest.json`'s `hot_page_ranges` never gets polluted by a pre-shutdown scan.
- **1-RTT B-tree spine & hot-set `.lbp` `boot_pack`:** compaction writes a single LZ4-compressed (and AES-256-GCM encrypted when enabled) `snapshots/boot-{txid}-{uniq}.lbp` pack of page 1 + B-tree interior spine + top S3-FIFO working-set pages. On multi-chunk cold boot, Wave 2 hydrates the entire spine in 1 single GET (respecting `WarmupMode::Auto` free L1 headroom), cutting 10 MB cold boot + first indexed query to **`81.2 ms`** at 40 ms WAN RTT with 0 Range GETs.
- **Whole-DB cumulative XOR rolling `db_checksum`:** every snapshot chunk and `manifest.json` carries a SplitMix64-mixed cumulative XOR page checksum. `litebucket verify` and `sqlite:verify` check it, and the checksum of each commit after the snapshot. `pull` only checks it if the newest state is the snapshot itself.
- **Two-phase priority warmup + instant `push` hotlists + O(delta) multi-GB opens:** `litebucket push` populates B-tree interior `hot_page_ranges` immediately, full-DB warmups fetch `hot_page_ranges` first into S3-FIFO `Main` before bulk streaming (zero duplicate Range GETs), and 10+ GB DBs with uncompacted delta LTX frames open in O(delta) time.
- **Cold-open & cold-page-fault singleflight deduplication:** concurrent requests faulting on the same uncached page coalesce onto a single S3/R2 Range GET (`litebucket_singleflight_coalesced_total`).
- **4-stream bidirectional readahead + pipelined HTTP/2 lookahead:** coalesces both forward scans and `ORDER BY ... DESC` backward scans across up to 4 concurrent cursors (`JOIN`s), with async HTTP/2 lookahead for confirmed active scans (`205.6 ms` 4 MB cold full scan at 40 ms WAN RTT).
- **LZ4-compressed 1-RTT inline manifests (`<= 256 KB` logical):** small compacted databases (plaintext or AES-256-GCM encrypted) boot straight from `manifest.json` in 1 RTT (`42.0 ms` at 40 ms WAN RTT) with zero Range GETs.
- **Conditional `If-None-Match` (`304 Not Modified`) polling:** unchanged manifest/lease polls return 0 bytes.

| Workload tier | Recommended config | Cold-pod behavior |
|---|---|---|
| **Multi-tenant SaaS** (100s–50,000+ tenant DBs, TB total in R2) | Cloud VFS defaults (`ram_cache_mb=64`, `disk_cache_mb=0`, `warmup=auto`) | 1-RTT LZ4 inline boot for `<=256 KB` DBs (~70–90 ms WAN), bounded shared L1 across tenants, zero cross-tenant warmup thrashing, 0 `/tmp` bloat. |
| **Single / few DBs ≤ 500 MB** (e.g. `flex-1gb` pod) | Cloud VFS `ram_cache_mb` ≥ DB size (`128–512`), `disk_cache_mb=0`, `warmup=auto` | Parallel HTTP/2 full-DB stream straight into L1 RAM (<1 s cold start, >99% L1 hit rate). |
| **Large DBs (1 GB – 50 GB+ indexed OLTP)** on ephemeral pods | Cloud VFS `ram_cache_mb=256–1024`, `disk_cache_mb=0`, `warmup=auto` | 16 MB dense chunks (`<550 KB` PageIndex RAM even at 100 GB); `hot_page_ranges` warms active working set + B-tree into free L1; cold leaf miss = 1 × 4 KB Range GET (~20–40 ms). Avoid cold multi-GB full scans or `VACUUM` on diskless pods. |
| **10 GB – 100 GB+ monolithic DBs (scans, `VACUUM`) or heavy multi-writer OLTP** | **VPS / Kamal NVMe (`litebucket replicate /data -- ./app`)** or **Postgres** | Native local NVMe speed + 1 s O(delta) WAL replication + O(dirty-chunk) compaction; choose Postgres when concurrent multi-node write throughput exceeds single-primary SQLite. |

---

## 2. Laravel Cloud Object Storage Auto-Setup (Zero Postgres, Zero Disk)

1. Attach a **Laravel Cloud Object Storage (R2)** bucket to your environment. Laravel Cloud injects `LARAVEL_CLOUD_DISK_CONFIG` (or `FILESYSTEM_*`) automatically — `laravel-litebucket` discovers the attached bucket's endpoint, credentials, bucket name, and region with zero manual S3 credentials (use `LITEBUCKET_DISK=<name>` if multiple buckets are attached and you want a non-default one).
2. Set **`DATABASE_URL=litebucket://prod/main`** (plus an optional encryption key):
   ```dotenv
   DATABASE_URL=litebucket://prod/main
   LITEBUCKET_ENCRYPTION_KEY=hex:<64-char-random-hex>
   ```
3. Wire hybrid strict-central + batched-tenant storage:
   ```rust
   // src/config/database.rs
   let central_url = if laravel_litebucket::is_cloud_mode() {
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
   ```

---

## 3. Multi-Tenancy (`laravel-tenanted` + `laravel-litebucket`)

`LiteBucketTenancy` (included in `laravel_litebucket::prelude::*`, enabled by default via the `tenanted` feature) adds 1-line methods onto `laravel_tenanted::TenancyBuilder`:

| Method | Prefix | Behavior |
|---|---|---|
| `t.litebucket()` | `tenants/{tenant}/main` | Wires `sqlx-sqlite`-compatible URL with `tenant_key_id={tenant}`, `check_exists`, `discover_tenants`, and an `on_delete` hook that deletes the tenant's database ([what to do first, and what stays](https://github.com/cole-robertson/litebucket#delete-a-database-for-good)). |
| `t.litebucket_prefix("orgs")` | `orgs/{tenant}/main` | Same, under a custom root prefix. |
| `t.litebucket_template("apps/{tenant}/db")` | custom | Same, with explicit `{tenant}` template. |
| `t.litebucket_from_env()` | `tenants/{tenant}/main` | Activates Cloud VFS when `DATABASE_URL=litebucket://...` or `DB_CONNECTION=litebucket` (`is_cloud_mode()`); keeps local SQLite in dev/tests. |
| `t.litebucket_prefix_from_env("orgs")` | `orgs/{tenant}/main` | Env-gated custom prefix variant. |

### URL Format Note (`sqlx-sqlite 0.9+`)

Never pass custom `?prefix=` query parameters in `sqlite://` URLs (`sqlx-sqlite 0.9` rejects unknown query parameters). Always use `database_url`, `database_url_strict`, `tenanted_database_url`, or `t.litebucket()`, which emit RFC 3986 matrix parameters inside the path:
`sqlite://tenants/acme/main;prefix=tenants/acme/main;tenant_key_id=acme?mode=rwc&vfs=litebucket`.

### Migrating Many Tenant Databases on S3 / R2

- **Lazy on first touch (default):** Dormant tenants are never downloaded on deploy; the first request opens and migrates that tenant under a per-tenant lock with S3 conditional-PUT fencing preventing multi-pod races.
- **Eager rollout:** `cargo run -- tenant:migrate --all` discovers tenants via `s3_discover_tenants` and migrates sequentially within the `TENANT_MAX_OPEN` LRU memory cap. For 10,000+ tenants, fan out `MigrateTenantJob` across a queue and use expand-and-contract additive migrations for rolling deploys.

---

## 4. Encryption, LTX2 AAD & Per-Tenant HKDF

- `LITEBUCKET_ENCRYPTION_KEY`: 64-char hex (recommended, `openssl rand -hex 32`), 44-char base64 256-bit key, or `pass:<passphrase>` (stretched with **600,000 iterations** of PBKDF2-HMAC-SHA256).
- `LITEBUCKET_PREVIOUS_ENCRYPTION_KEY`: A second key, only for reading. For a rotation, first deploy the new key here, so that every process knows it, and swap the two with the next deploy: a process that doesn't know the key that others write with can't read anything any more. Then run `sqlite:rekey`. The old key is also needed for points in time from before the rotation.
- Every 4 KB page is encrypted with AES-256-GCM + CSPRNG 12-byte random nonce and **LTX2 AAD** binding `(min_txid, max_txid, pgno, page_size, is_snapshot)` before leaving the container. Plaintext downgrade frames are rejected whenever an encryption key is configured.
- Multi-tenant DBs derive unique per-tenant 256-bit keys via RFC 5869 HKDF-SHA256 (salt `litebucket-tenant-v1`, info `tenant:<id>`).
- Dirty-page spill files in `/tmp` are encrypted with AES-256-GCM and created with `0600` + `O_NOFOLLOW`; secret keys and SigV4 credentials are zeroized on drop.

---

## 5. S3 / R2 Environment Variable Lookup Order (3 Required for AWS S3)

For standard AWS S3, only **3 variables** are required (`LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`) — Endpoint defaults automatically to `https://s3.<region>.amazonaws.com` (virtual-hosted style, `us-east-1`). For Cloudflare R2 (`*.r2.cloudflarestorage.com` → path-style, `auto` region) or MinIO/Tigris/B2, set `LITEBUCKET_ENDPOINT` or `AWS_ENDPOINT_URL`. Public CDN vars (`AWS_URL`, `FILESYSTEM_URL`) are ignored, and AWS `301` redirects surface `x-amz-bucket-region`.

> **Isolated credential groups:** `LITEBUCKET_*` always takes strict precedence over `AWS_*`. Setting `LITEBUCKET_ACCESS_KEY_ID` + `LITEBUCKET_SECRET_ACCESS_KEY` (or `LITEBUCKET_ENDPOINT`) isolates LiteBucket from unrelated `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL`, `AWS_REGION`, and `AWS_USE_PATH_STYLE_ENDPOINT` vars used by SES, Bedrock, or user file uploads. Setting only one half of `LITEBUCKET_ACCESS_KEY_ID`/`LITEBUCKET_SECRET_ACCESS_KEY` fails fast, and `*_SESSION_TOKEN` is only read from the same namespace as the access key.

| Setting | Lookup order | Default |
|---|---|---|
| Bucket | `LITEBUCKET_BUCKET`, `S3_BUCKET`, `LITESTREAM_BUCKET`, `LITESTREAM_REPLICA_BUCKET`, `FILESYSTEM_BUCKET`, `AWS_BUCKET`, `LARAVEL_CLOUD_DISK_CONFIG` | required |
| Access key | `LITEBUCKET_ACCESS_KEY_ID`, `S3_ACCESS_KEY_ID`, `LITESTREAM_ACCESS_KEY_ID`, `FILESYSTEM_ACCESS_KEY_ID`, `AWS_ACCESS_KEY_ID`, `LARAVEL_CLOUD_DISK_CONFIG` | required |
| Secret key | `LITEBUCKET_SECRET_ACCESS_KEY`, `S3_SECRET_ACCESS_KEY`, `LITESTREAM_SECRET_ACCESS_KEY`, `FILESYSTEM_SECRET_ACCESS_KEY`, `AWS_SECRET_ACCESS_KEY`, `LARAVEL_CLOUD_DISK_CONFIG` | required |
| Session token | `LITEBUCKET_SESSION_TOKEN`, `S3_SESSION_TOKEN`, `LITESTREAM_SESSION_TOKEN`, `FILESYSTEM_SESSION_TOKEN`, `AWS_SESSION_TOKEN` | optional (matched to access key's namespace) |
| Endpoint | `LITEBUCKET_ENDPOINT`, `S3_ENDPOINT`, `LITESTREAM_ENDPOINT`, `LITESTREAM_REPLICA_ENDPOINT`, `FILESYSTEM_ENDPOINT`, `AWS_ENDPOINT`, `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL`, `LARAVEL_CLOUD_DISK_CONFIG` | `https://s3.<region>.amazonaws.com` (required when region=`auto`) |
| Region | `LITEBUCKET_REGION`, `S3_REGION`, `LITESTREAM_REGION`, `LITESTREAM_REPLICA_REGION`, `FILESYSTEM_REGION`, `AWS_REGION`, `AWS_DEFAULT_REGION`, `LARAVEL_CLOUD_DISK_CONFIG` | `auto` for R2 / Laravel Cloud, else `us-east-1` |
| Cloud disk selector | `LITEBUCKET_DISK`, `LITEBUCKET_CLOUD_DISK` | optional (`is_default: true` → `FILESYSTEM_DISK` → `"s3"` → first entry) |
| Path style | `LITEBUCKET_FORCE_PATH_STYLE`, `S3_FORCE_PATH_STYLE`, `FILESYSTEM_USE_PATH_STYLE_ENDPOINT`, `AWS_USE_PATH_STYLE_ENDPOINT` | on, except for non-dotted `*.amazonaws.com` |

---

## 6. Runtime Helpers, Scaling, PITR & Metrics

- `laravel_litebucket::with_durable_commit("tenants/acme/main", || async { ... }).await?` — run an async write and immediately flush staged frames for that prefix to S3/R2 (RPO = 0) while keeping the active write lease hot in RAM (skips flushing if the closure returns `Err`).
- `laravel_litebucket::flush_prefix("tenants/acme/main")` / `flush_staged_dbs()` — upload what waits, **without** releasing active write leases. **For something that must be saved before you answer, use `with_durable_commit` instead.** They wait for the bucket on the thread that calls them, so in an async function, put them into `tokio::task::spawn_blocking`. Otherwise, a few such requests hold up the whole app while the bucket doesn't answer. In a debug build (`cargo run` without `--release`), they can panic there, and then commits that had said OK are lost.
- `laravel_litebucket::flush_all_open_dbs()` — graceful shutdown / `SIGTERM` handoff: flushes all staged commits **and** releases distributed `write_lock.json` leases immediately. (Avoid calling this inside HTTP request handlers!) **Give the app 30 seconds to stop, not Docker's 10** (`--stop-timeout 30`, or `stop_grace_period: 30s` in Compose): if the bucket doesn't answer just then, an upload takes up to 30 seconds. In our tests with 10 seconds, up to 400 of 1,000 rows from the last 2.5 seconds were gone, and none with 30 if the bucket was back by then.
- **A local file in `ATTACH` or `VACUUM INTO` needs `file:` in front and `?vfs=unix`:** `ATTACH 'file:/data/import.db?vfs=unix' AS x`, `VACUUM INTO 'file:/data/copy.db?vfs=unix'`. Without them, a name that looks like a file is refused. **Up to v0.8.1, it isn't:** it opens a database in the bucket, or even your production database, and a `DELETE` meant for the file empties it. [How to attach files and other databases](https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md).
- `laravel_litebucket::with_retry(3, || async { ... }).await?` — retry transient `SQLITE_BUSY` / HTTP `412` contention in Strict mode. In rare cases the first try was saved all the same, so use it only for writes that may run twice.
- `laravel_litebucket::encode_bookmark(prefix, txid)` / `decode_bookmark(token)` / `catch_up_to_bookmark(prefix, token, timeout)` — opaque prefix-bound causal session bookmarks (`lb1:<prefix_hash>:<txid>`) for explicit read-your-writes consistency across API clients, workers, and read replicas. `catch_up_to_bookmark` waits for the bucket on the thread that calls it, too: in an async function, put it into `tokio::task::spawn_blocking`. Otherwise, it panics there in a debug build.
- `LITEBUCKET_ADVERTISE_ADDR=http://10.0.1.42:8080` — enables automatic `WriteForwardingMiddleware` with HTTP/2 multiplexing, HMAC-SHA256 loop protection, canonical SSRF peer validation (blocking metadata IPs, IPv4-mapped IPv6, userinfo, and path injection), **Primary→Standby commit push invalidations** (`POST /_litebucket/notify`, auto-discovered from `X-LiteBucket-Peer` or configured via `LITEBUCKET_STANDBY_PEERS`) with exponential backoff during quiet periods, and **deterministic read-your-writes** via HMAC-SHA256 `_lb_txid` cookies. **With more than one server, set it on each of them.** Without it, whoever has just saved something can get the next page from a server that doesn't know the change yet.
- `LITEBUCKET_STANDBY_IDLE_SECS=30` — pauses background standby polling for tenants idle longer than N seconds (`0` disables), cutting idle read-replica R2 `LIST` traffic by 95–99%.
- **How far back a point-in-time restore reaches:** through the whole retention period: `LITEBUCKET_RETAIN_HOURS` (7 days by default) with `replicate`, and the last 32 commits in the Cloud VFS unless you set more. Older commits are merged into one point per 5 minutes, and later into one per hour. `litebucket history` lists what is left. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. After an upgrade from v0.8.1 or older, the period fills up from then on: what the older version has deleted doesn't come back. If an older version writes to the bucket again, it shortens the period again. For states older than that, keep copies made with `litebucket pull`.
- `laravel_litebucket::metrics_prometheus()` — Prometheus exposition text (L1/L2 cache hits & misses, `litebucket_hotlist_pages_warmed`, `litebucket_singleflight_coalesced_total`, `litebucket_cold_scatter_warnings_total`, and `litebucket_s3_range_get_duration_ms_{bucket,sum,count}` latency histogram); a database that is busy at that moment, for example with a request to the bucket, has only `litebucket_database_busy 1`, and its other numbers are missing until the next time, so set an alert for it staying at 1, too; `all_open_dbs_stats()` — structured stats per open DB, waits for a busy one; `all_open_dbs_stats_within(limit)` — names it in `busy` instead. `litebucket_lost_commits_total` is how many batched commits said OK and were then lost because another process took over, and `litebucket_batched_fences_total` how often that happened: both should stay at 0. **But 0 doesn't prove that nothing was lost:** they don't know what a killed process had waiting, and with `flush_ms=0` (no background uploader) they miss commits that are lost when the last connection is closed during an outage. The number can be one too high if the answer to an upload got lost: look for the rows before you write them again. They show open databases only, and `litebucket_batched_fences_total` starts at 0 again each time a database is opened, while the number of lost commits goes on for as long as the process lives. `number_of_lost_commits(prefix)` also knows databases that were closed since. If one process uses the same prefix in two buckets, both show the same number. A rate-limited `tracing::warn!` also fires if `>= 50` uncoalesced 1-page cold misses hit S3 within 1 s.

---

## 7. Artisan Commands (`cargo run -- <command>`)

- `sqlite:doctor` — verify bucket access, 412 conditional PUT fencing, Range 206 GETs, RTT
- `sqlite:status [--prefix p] [--tenant-key-id t]` — live write-lease & LTX chain status
- `sqlite:inspect [--prefix p]` — chunks, logical size, PITR window, encryption
- `sqlite:verify [--prefix p]` — Full multi-row `PRAGMA integrity_check` + CRC64 LTX chain + cumulative whole-DB rolling `db_checksum` verification. On a new cloud branch, it can report a fault that isn't one (`snapshot watermark LTX txid … was erroneously deleted by GC`): check the branch with `sqlite:pull --prefix <branch> -o copy.sqlite3` instead.
- `sqlite:repair [--prefix p]` — Self-healing index/freelist repair (`REINDEX;` + optional `VACUUM; REINDEX;`) under cooperative write lease
- `sqlite:compact [--prefix p] [--retain 32]` — compact history into snapshot chunks & GC old frames
- `sqlite:history [--prefix p] [--limit 20]` — list restorable PITR transactions & timestamps
- `sqlite:pitr --at=-10m --sql "SELECT ..."` (or `--txid N`) — read-only time-travel query (always use `--at=-10m` with `=`)
- `sqlite:restore --at=-10m` (or `--txid N`) — non-destructive PITR restore committed at `head + 1`
- `sqlite:pull [--prefix p] [--at=-1h] -o out.sqlite3` — download a consistent local `.sqlite3` copy
- `sqlite:rekey [--prefix p] [--tenant-key-id t]` — Re-encrypts under a new key. **Two deploys come before it, in this order:** add the new key as `LITEBUCKET_PREVIOUS_ENCRYPTION_KEY`, then swap the two. Otherwise the old processes can't read anything any more. Stop the app's writes while this runs, and remove the old key only once `sqlite:verify` was fine with only the new one ([every step](https://litebucket.dev/#key-rotation))
- `sqlite:clone --from a --to b [--redact scrub.sql] [--force]` — zero-download S3 `CopyObject` or redacted clone. Clones that v0.8.0 or an older release made of a branch with a TTL still have that TTL, and `gc-branches` deletes them when it runs out. Read `litebucket gc-branches --dry-run` before every real run, and run `litebucket ttl --prefix <clone> --clear` on each clone you want to keep. Stop the apps that have it open first, and start them again afterwards: up to v0.8.0, an app that is running writes the old TTL back.
- `sqlite:branch --from a --to b [--copy] [--at=-10m | --txid N] [--force]` — instant 1-PUT virtual CoW branch (0 chunk copies, fail-closed parent GC pins) or `--copy`/PITR branch
- `sqlite:shred --prefix p --yes` — delete a database from the bucket. Its branches below that name go as well, and so do clones and copies made from one of them, without an error. If other databases lie below it, nothing is deleted, and the error names them (up to v0.8.2, they're deleted, too): with `--with-databases-below`, they go as well. An interrupted `sqlite:shred` leaves objects behind, and nothing else removes them. For a legal deletion, repeat `sqlite:shred` until it reports success. **If an app still has the database open, it can come back with all of its rows, without a message.** Old versions that the bucket keeps, and copies, stay: [more](https://github.com/cole-robertson/litebucket#delete-a-database-for-good). Stop every app that has the database open before you shred it, let `gc-branches` delete it, or replace it with `--force`, also with a nightly `push --force`. Start them again afterwards. A running app doesn't notice in time. It can write its old database back over the new one, or show rows of both databases in one answer, and `integrity_check` doesn't find all of that. **Before `litebucket merge`, `speculate apply`, `promote`, `restore` or `rekey` on a database in the bucket, stop the app or its writes, too.** Otherwise a commit that said OK shortly before or after it can be lost. An app with v0.8.0 or older could also write rows into the wrong table after a `restore`.
