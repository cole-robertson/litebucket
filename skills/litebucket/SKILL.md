---
name: litebucket
description: Integrates LiteBucket durable SQLite on S3, Cloudflare R2, and Laravel Cloud Object Storage across Rust (laravel-litebucket / litebucket-vfs), Ruby on Rails, Node.js 24 (node:sqlite + Drizzle + Express/Hono), Python 3 (sqlite3 + SQLAlchemy + FastAPI ASGI + AI Agent CoW Checkpointing), and the standalone CLI (Gear 1 WAL replication, AWS IAM ECS/EKS/EC2, verify --deep, import-litestream, Branch TTL, and 1-PUT Envelope KEK rotation).
---

# LiteBucket — Universal Agent Skill

LiteBucket runs **SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage** with **no Postgres server, no Litestream sidecar, no FUSE, and no proxy**.

## 1. Choose the Right Gear (Explicit, Zero Guesswork)

- **Gear 1 — Persistent VPS / Kamal / Fly Volume:** Keep native local NVMe SQLite (`DATABASE_URL=sqlite:///data/production.sqlite3`) and run `litebucket replicate /data -- ./your-app` (or `bundle exec litebucket-replicate` in Rails, or in-process `startReplicator` in Node/Python). Persists WAL position across restarts (1,976× fewer bytes), seeds restored DBs for incremental sync, runs lossless `BEGIN IMMEDIATE` + `PASSIVE` checkpoints, and exposes `--metrics-addr 127.0.0.1:9100` (`/metrics`, `/healthz`, `/ready`).
- **Gear 2 — Ephemeral Cloud Containers / Serverless / AI Agents:** Set `DATABASE_URL=litebucket://<prefix>` (or open via SDK). Uses the in-process Rust SQLite VFS with scan-resistant S3-FIFO L1 RAM cache, 1-RTT LZ4 inline / `boot_pack` cold boots, lazy 4 KB Range GETs, S3 `If-None-Match: *` split-brain fencing, and multi-replica write-forwarding middleware.

## 2. Bucket Credentials (Zero-Secret AWS IAM or 3 Env Vars)

- **AWS ECS/Fargate (Task Roles), EKS (IRSA Web Identity), or EC2 (IMDSv2):** Set **only `LITEBUCKET_BUCKET`** (and `LITEBUCKET_AWS_IMDS=1` on EC2). `litebucket-cas` automatically refreshes STS credentials 5 min before expiry and recovers from `403 ExpiredToken`.
- **AWS S3 static keys:** `LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (optional `AWS_REGION`, default `us-east-1`).
- **Cloudflare R2 / MinIO / Tigris:** Add `AWS_ENDPOINT_URL=https://<account>.r2.cloudflarestorage.com`.
- **Laravel Cloud:** Attach an Object Storage bucket (`FILESYSTEM_*` auto-discovered, **0** S3 env vars).
- **Isolate from other AWS services (SES/Bedrock):** Set `LITEBUCKET_ACCESS_KEY_ID` + `LITEBUCKET_SECRET_ACCESS_KEY` (and optional `LITEBUCKET_ENDPOINT`) so `AWS_*` never bleeds across.

## 3. Language Quickstarts

### Node.js 24+ (`npm install litebucket`)
```js
import { openDatabase, branch, diffPrefixes, promoteBranch, setBranchTtl, gcBranches } from 'litebucket';
import { createWriteForwardingMiddleware } from 'litebucket/middleware';
import { createDrizzleProxy, wrapBetterSqlite3, AgentStateBrancher } from 'litebucket/adapters';

const db = openDatabase('myapp/primary', { sync: 'strict', envelope: true });
// Git-for-SQLite: 1-PUT CoW branch -> row-level diff -> CAS promote or 3-way SQL merge -> reaper
const agent = new AgentStateBrancher('myapp/primary', { defaultTtlSeconds: 3600 });
const { prefix } = agent.fork('pr-42');
const diff = agent.diff(prefix, { includeRows: true });
agent.merge(prefix, { onConflict: 'fail', shredAfter: true }); // fast-forward CAS or ACID 3-way SQL merge
gcBranches('myapp/primary');
```

### Python 3.9+ (`pip install litebucket`)
```python
import litebucket
from litebucket.middleware import WriteForwardingMiddleware
from litebucket.adapters import sqlalchemy_creator, AgentCheckpointStore

conn = litebucket.connect("myapp/primary", sync="strict", envelope=True)
# AI Agent Git-for-SQLite: 1-PUT CoW sandbox -> row-level diff -> 3-way SQL merge (auto-shreds on error)
agent = AgentCheckpointStore("myapp/primary", default_ttl_seconds=3600)
with agent.branch_sandbox("tool-call-1", keep_on_success=True) as (sandbox_conn, branch_prefix):
    sandbox_conn.execute("UPDATE ...")
    sandbox_conn.commit()
diff = agent.diff(branch_prefix, include_rows=True)
agent.merge(branch_prefix, on_conflict="fail", shred_after=True)
```

### Ruby on Rails 8+ (`bundle add litebucket`)
- Persistent VPS/Kamal: `gem "litebucket", require: false` + `cmd: bundle exec litebucket-replicate`
- Ephemeral Cloud VFS: `database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>` + `plugin :litebucket` in `config/puma.rb`

### Rust (`laravel-litebucket` / `litebucket-vfs`)
- `laravel::Application::configure().with_litebucket().run()` + `t.litebucket()` for `laravel-tenanted`.

## 4. Production Operations CLI (`litebucket`)

```bash
# Verify bucket CAS & Range support
litebucket doctor

# Zero-disk streaming integrity verification (full or sampled)
litebucket verify --prefix prod/main --deep
litebucket verify --prefix prod/main --deep --sample-pages 64

# Migrate from Litestream v0.5+ (local dir or s3://prefix) into LiteBucket
litebucket import-litestream --from /var/backups/litestream --to prod/main

# Git-for-SQLite: 1-PUT CoW branch, row-level diff, TTL, CAS promote, 3-way SQL merge & reaper
litebucket branch --from prod/main --to preview/pr-42 --ttl 24h
litebucket diff --from prod/main --to preview/pr-42 --rows
litebucket ttl --prefix preview/pr-42 --ttl 48h
litebucket promote --from preview/pr-42 --to prod/main --expect-txid 42
litebucket merge --from agents/worker-b --to prod/main --on-conflict fail
litebucket gc-branches --prefix prod/main

# Interactive local Time Machine & Branching Playground UI (zero S3 creds with --memory)
litebucket playground --memory

# 1-PUT O(1) Envelope KEK rotation (0 chunks rewritten even at 100 GB!)
LITEBUCKET_PREVIOUS_ENCRYPTION_KEY=<old-kek> LITEBUCKET_ENCRYPTION_KEY=<new-kek> \
  litebucket rekey --prefix prod/main --envelope --kek-id kms-v2

# Gear 1 WAL replication with Prometheus /metrics, /healthz, /ready
litebucket replicate /data --metrics-addr 127.0.0.1:9100 --max-lag-secs 30 -- ./your-app
```

## 5. Key Rules & Gotchas
- **PITR timestamps:** Use `-10m`, `-2h`, `-7d`, or RFC3339 with `--at=-10m` (`=` required so CLI parsers don't treat `-10m` as a flag).
- **Never call `flush_all_open_dbs()` in HTTP handlers** — use `flush_prefix()` / `with_durable_commit()` so the write lease stays held.
- **For `sqlx-sqlite` (Rust):** Never construct raw `?prefix=` query strings; use `laravel_litebucket::database_url(...)` / `t.litebucket()`.
- **Full reference:** `https://litebucket.dev/llms.txt` and `https://litebucket.dev/llms-full.txt`.
