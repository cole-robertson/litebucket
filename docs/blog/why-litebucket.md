# Why We Built LiteBucket: Branchable, Durable SQLite — Local or Cloud

*TL;DR: We wanted Git-grade database branching — instant Copy-on-Write forks, row-level diffs, column-level 3-way SQL merges, post-merge SQL invariant checks, Data Pull Requests, time-travel SQL, and optional S3/R2 durability — directly on stock upstream SQLite in Rust, Ruby/Rails, Node.js 24, and Python 3, with zero database server, zero Litestream sidecar, and zero cloud lock-in.*

---

## The Problem With Every SQLite-in-the-Cloud Option Today

If you love SQLite for its zero-latency reads, trivial database-per-tenant isolation, and lack of a connection pooler, you eventually hit the same fork in the road when deploying to production:

1. **Sidecar WAL shippers (Litestream, `sqlite-js-stream`, `sqlite-rs-stream`)** solve crash backup on persistent VPS disks, and they do it well. But they still require a persistent local volume, still require downloading the full database before a cold container can serve a single query, don't provide distributed split-brain fencing when two containers accidentally overlap during a rolling deploy, and don't give you instant Copy-on-Write branching or zero-disk serverless reads.
2. **Managed distributed SQLite vendors (Turso / libSQL, Cloudflare D1)** solve zero-disk deploys, but at the cost of a managed database server, a proprietary SQLite fork or Workers runtime lock-in, and metered per-row-read / per-row-write pricing that gets unpredictable when you run thousands of tenants or AI agent evals.
3. **Serverless Postgres (Neon, Aurora, Supabase)** gives you awesome branching and PITR, but you are still paying for compute proxies, connection poolers, and per-project / per-compute overhead when your workload is 5,000 mostly-idle B2B customer databases or 500 ephemeral AI agent sandboxes.

In August 2024, AWS S3 (and Cloudflare R2, Tigris, MinIO, GCS) shipped **conditional writes (`If-None-Match: *` and `If-Match`)**. That single HTTP primitive quietly changed what is possible on raw object storage: **S3 itself can now act as an atomic Compare-And-Swap (CAS) consensus layer with zero coordinator server.**

We built **LiteBucket** around that primitive.

---

## One Logical Versioning Engine, Three Storage Backends

Early on, we noticed a split across SQLite deployments: teams running on laptops or persistent NVMe VPS disks didn't want to configure an S3 bucket just to branch a database, while teams running ephemeral cloud containers or distributed AI agent fleets needed zero-disk object storage.

So we decoupled **Logical Versioning & Branching** from **Storage & Durability** completely. Object storage (S3/R2) is an **optional durability and distribution backend**, never a prerequisite for branching:

### 1. Local Native SQLite (Zero S3 Credentials, Zero Custom VFS)
Point LiteBucket at any stock `.sqlite3` file on disk (`litebucket init ./app.sqlite3`, `LocalBranchRepo`, `LiteBucket::LocalRepo`):
- **OS Copy-on-Write Reflinks with Verified Online Backup Fallback:** Captures WAL-consistent snapshots via Linux `FICLONE` (Btrfs/XFS) or macOS `clonefile` (APFS) with **0 bytes copied**, falling back seamlessly to SQLite's online `Backup` API on ext4 or under active concurrent readers.
- **Sound B-Tree Interior-Spine Dirty-Table Skipping:** Compares raw 1 MiB page chunks and walks only B-tree interior spines (`0x05`/`0x02`) to skip untouched tables in O(changed tables) — verified against a randomized 20-seed brute-force fuzz oracle across composite PKs, `WITHOUT ROWID`, BLOBs, and DDL.
- **Column-Level 3-Way SQL Merge + Post-Merge SQL Invariants:** Disjoint column edits on the exact same primary key merge cleanly without false conflicts; overlapping column edits fail closed with per-conflict resolution overrides (`--resolve`) and optional `--validate-sql` violation queries executed inside `BEGIN IMMEDIATE` before `COMMIT`.
- **Data Pull Requests & Side-Effect Outbox:** Bind a PR to the reviewed branch fingerprint (`litebucket pr create/list/merge`) and record external actions (emails, webhooks, Stripe charges) in `_litebucket_outbox` so speculative branches never fire real-world side effects until merged to `main`.

### 2. Local Native + Optional S3/R2 WAL Replication (Persistent VPS / Kamal / Fly Volume)
Keep stock local SQLite on your VPS, Kamal host, or Fly volume (`DATABASE_URL=sqlite:///rails/storage/production.sqlite3`) and attach LiteBucket's WAL replicator (`bundle exec litebucket-replicate`, `litebucket replicate /data -- ./app`, Node `startReplicator()`, or Python `start_replicator()`):
- **Zero-Split-Brain Coexistence with Local Branching:** Because local 3-way merges commit via a normal SQLite `BEGIN IMMEDIATE ... COMMIT` directly onto the live native SQLite file (never swapping files under open connections), `WalReplicator` streams merged transactions straight to S3/R2 automatically!
- **Persisted WAL position + controlled `PASSIVE` checkpointing:** Survives process restarts with zero full re-upload, tail-seeks cleanly across WAL frames, and defers checkpointing whenever an external reader pins a snapshot.
- **Dynamic tenant discovery:** Drop a new `tenants/acme.sqlite3` file onto disk and replication starts automatically — zero config reload, zero reboot.
- **Zero-overlap rolling deploys & CAS fencing:** Exclusive `flock` + `O_NOFOLLOW` volume handoff with RPO = 0 drain on `SIGTERM`, and `PUT If-None-Match: *` on every `ltx/{txid:016x}.ltx` frame so stale writers fence cleanly on HTTP `412`.

### 3. Direct Cloud VFS (Zero-Disk Ephemeral Containers & Distributed Agent Fleets)
On ephemeral containers (Laravel Cloud, AWS ECS Fargate, Cloud Run, Railway, Render, Modal), set:

```dotenv
DATABASE_URL=litebucket://prod/main?sync=strict
LITEBUCKET_BUCKET=my-app-sqlite
```

(On AWS ECS/Fargate, EKS IRSA, or EC2 IMDSv2, you don't even need static keys — LiteBucket's native SigV4 credential refresher rotates short-lived IAM session tokens in the background and recovers transparently from `403 ExpiredToken`.)

There is **no local `.sqlite3` file** to persist, no sidecar, no FUSE mount, and no proxy. Stock upstream SQLite (`rusqlite`, `sqlx`, Rails `sqlite3`, Node 24's built-in `node:sqlite`, Python's stdlib `sqlite3`) talks directly to LiteBucket's Rust SQLite VFS:
- **Sub-millisecond warm reads (`0.06–0.28 ms` p95):** Served from a lock-free `RwLock`-backed shared L1 S3-FIFO RAM cache (plus an optional AES-256-GCM encrypted L2 disk ring cache). Concurrent readers never stall behind 180 ms S3 write PUTs or background compactions.
- **O(hot working set) cold boot on 10 MB – 10 GB DBs:** Small DBs (<= 256 KB) inline their LZ4 snapshot right inside `manifest.json` for a **1-RTT cold boot**. Large DBs include a **1-RTT B-tree spine boot pack** (Page 1 + interior B-tree pages + hot working set, up to 256 KiB compressed) and fetch any remaining cold pages lazily via **singleflight 4 KB HTTP Range GETs**.
- **1-PUT Zero-Copy Snapshot Branching + Ancestor GC Pins:** Branching writes a single `manifest.json` + a `{parent}/branches/{hash}.json` GC pin marker carrying the parent's `fork_manifest` — **0 snapshot chunks copied**, and parent compaction GC preserves both pinned chunks and `parent@fork_txid` so column-level 3-way merges always succeed even after dozens of parent compactions.
- **Multi-replica clustering without a database server:** Built-in HMAC-signed write-forwarding middleware (Rust/Laravel, Rails/Rack, Node HTTP/Express/Next, Python ASGI/FastAPI) routes writes to the current lease owner, attaches a `_lb_txid` read-your-writes cookie, and fails over cleanly with cooperative write-lease handoff.

Because local WAL replication and Direct Cloud VFS share the **exact same chunked LTX + `manifest.json` format**, you can point `litebucket sql --at=-10m`, `litebucket branch --ttl 24h`, or an ephemeral Cloud VFS worker directly at a database replicated from a Kamal VPS with zero conversion.

---

## Why We Didn't Use Litestream's Storage Format

We get asked this a lot: *"Why not just emit Litestream-compatible LTX files?"*

We *do* ship a zero-download/local importer (`litebucket import-litestream`) so teams can migrate off Litestream v0.5+ in one command. But Litestream's bucket layout was designed for **full-file sequential restore**, not **random-access cloud VFS, instant CoW branching, or S3 CAS consensus**. Specifically, LiteBucket's format unlocks five things Litestream's layout cannot represent natively:

1. **S3 Conditional-Write CAS Fencing (`If-None-Match: *`):** Every commit lands at a deterministic monotonic object key (`ltx/000000000000002a.ltx`) with `If-None-Match: *`. Two writers can never silently overwrite the same transaction ID.
2. **16 MB Immutable Page Chunks + Lazy 4 KB Range GETs:** Instead of one monolithic snapshot blob you must stream from byte 0 to restore, compacted state is partitioned into immutable content-addressed 16 MB chunks indexed by `manifest.json`. Compaction only rewrites dirty chunks; cold readers fetch exact 4 KB byte ranges on demand.
3. **1-RTT Inline & B-Tree Boot Packs:** `manifest.json` embeds an inline LZ4 snapshot for small DBs and points to a compressed B-tree spine boot pack for multi-GB DBs, eliminating the cold-start waterfall.
4. **Instant 1-PUT CoW Branching with Reference-Counted GC Pins:** Because chunks are immutable and prefix-scoped, creating a branch of a 50 GB database writes **one** `manifest.json` + one tiny `{parent}/branches/{hash}.json` GC pin marker — 0 bytes of data copied, ~50 ms latency, and parent compaction GC refuses to delete any chunk pinned by a live branch.
5. **Per-Page AES-256-GCM + 1-PUT Envelope KEK Rotation:** Every page is authenticated with prefix-, txid-, and pgno-bound AAD (blocking cross-tenant ciphertext splicing and downgrade attacks), and `manifest.json` supports an AES-256-GCM `wrapped_dek` so rotating a master KEK across a 100 GB database takes **1 S3 `If-Match` PUT and 0 chunk rewrites**.

---

## Git-for-SQLite Directly on S3 & R2

Once your database is immutable chunks + CAS manifests on S3, the killer workflow for **AI agents, PR previews, and safe production debugging** falls straight out of the architecture:

```bash
# 1. Fork a multi-GB production DB in 1 S3 PUT (~50 ms, 0 bytes copied) with a 2-hour TTL
litebucket branch --from prod/main --to previews/pr-142 --ttl 2h

# 2. Run migrations, tests, or speculative AI agent tool calls on the isolated branch
litebucket sql --prefix previews/pr-142 --rw "INSERT INTO accounts VALUES (42, 'acme', 500)"

# 3. Inspect chunk sharing & exact row-level + / ~ / - deltas without downloading the DB
litebucket diff --from prod/main --to previews/pr-142 --rows

# 4. Extend TTL or clear it to promote a sandbox into a permanent DB (1-PUT CAS)
litebucket ttl --prefix previews/pr-142 --ttl 24h

# 5. Fast-forward CAS promote (0 downloads, --expect-txid fenced) OR ACID 3-way SQL merge
#    when parallel branches diverged from their immutable common ancestor (`base@fork_txid`)!
litebucket promote --from previews/pr-142 --to prod/main --expect-txid 1204
litebucket merge   --from agents/worker-b --to prod/main --on-conflict fail

# 6. Auto-reap abandoned expired branches & free parent GC pins (protects live grandchildren)
litebucket gc-branches --prefix prod/main

# 7. Launch the visual Time Machine & Branching Playground locally (zero bucket creds needed!)
litebucket playground --memory
```

> **Try it right in your browser:** Explore 1-PUT CoW branching, PITR time-travel scrubbing, row-level diffs, 3-way SQL merges, conflict resolution, and live S3/R2 wire telemetry in the [Interactive Playground](https://litebucket.dev/playground/) or read our [AI Agents overview](https://litebucket.dev/agents/).

And in **Python 3** or **Node.js 24**, parallel AI agents can fork, run speculative tool calls, diff row-by-row, and fast-forward promote or 3-way merge (or discard on error) in a few lines of zero-dependency code:

```python
import litebucket
from litebucket.adapters import AgentCheckpointStore

store = AgentCheckpointStore("prod/main", default_ttl_seconds=3600)
cp_a = store.save_checkpoint("agent-a")
cp_b = store.save_checkpoint("agent-b")

with store.open_branch(cp_a["prefix"]) as conn_a:
    conn_a.execute("UPDATE orders SET status = 'approved' WHERE id = ?", (99,))
    conn_a.commit()

with store.open_branch(cp_b["prefix"]) as conn_b:
    conn_b.execute("UPDATE orders SET status = 'shipped' WHERE id = ?", (100,))
    conn_b.commit()

diff = store.diff(cp_b["prefix"], include_rows=True)
store.merge(cp_a["prefix"], shred_after=True)                           # fast-forward CAS!
store.merge(cp_b["prefix"], on_conflict="fail", shred_after=True)       # ACID 3-way SQL merge!
```

```js
import { AgentStateBrancher } from 'litebucket/adapters';

const agent = new AgentStateBrancher('prod/main', { defaultTtlSeconds: 3600 });
const { prefix: brA } = agent.fork('worker-a');
const { prefix: brB } = agent.fork('worker-b');
// ... each worker runs SQL in its own isolated 1-PUT CoW branch ...
const diff = agent.diff(brB, { includeRows: true });
agent.merge(brA, { shredAfter: true });                         // zero-download CAS promote
agent.merge(brB, { onConflict: 'fail', shredAfter: true });     // 3-way SQL merge via base@fork_txid
```

---

## Performance & Honest Physics

We believe systems software earns trust by being upfront about physics, not hiding behind cherry-picked benchmarks.

| Workload | Gear 1 (Local NVMe + WAL) | Gear 2 Cloud VFS (`sync=batched`) | Gear 2 Cloud VFS (`sync=strict`) |
|---|---|---|---|
| **Warm reads** | ~10–50 µs (native SQLite) | **0.06–0.28 ms p95** (lock-free shared L1 RAM) | **0.06–0.28 ms p95** (lock-free shared L1 RAM) |
| **Cold boot (10 MB – 10 GB)** | Instant (local disk) | **O(hot set)** via 1-RTT boot pack + 4 KB Range GETs | **O(hot set)** via 1-RTT boot pack + 4 KB Range GETs |
| **Write latency** | ~50–200 µs local; async 1 s S3 flush | **Sub-ms local commit** + group-committed S3 flush | **2 S3 round trips (~80–360 ms at 40–180 ms each)**, **RPO = 0** ([limits](https://github.com/cole-robertson/litebucket/blob/main/docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease)) |
| **Instant CoW branch** | **1 S3 PUT (~50 ms)** | **1 S3 PUT (~50 ms)** | **1 S3 PUT (~50 ms)** |
| **Master KEK rotation** | **1 S3 PUT** (`rekey --envelope`) | **1 S3 PUT** (`rekey --envelope`) | **1 S3 PUT** (`rekey --envelope`) |
| **Idle cost (1,000 DBs)** | Disk + R2 storage (~$0.015/GB/mo) | **$0 compute** (pure object storage) | **$0 compute** (pure object storage) |

### Where LiteBucket Is Unbeatable
- **Database-per-tenant B2B SaaS** (100 to 100,000+ isolated customer DBs — per-tenant HKDF encryption, per-tenant PITR, instant customer-repro branches, 1-command GDPR `shred`, $0 idle compute).
- **AI agent state, checkpoints, evals, and speculative tool sandboxes** (1-PUT CoW fork + `--ttl` + `diff` + CAS `promote` + auto-reaper).
- **Ephemeral containers & scale-to-zero apps** (Rails 8, Laravel Rust, Node.js 24 + Drizzle, Python + SQLAlchemy/Django on ECS Fargate, Cloud Run, Railway, Render, Laravel Cloud — zero managed Postgres bill, zero RDS NAT gateway tax).
- **Zero-cost PR preview environments & staging clones** (`branch --ttl 48h` + `gc-branches`).

### Where You Should NOT Use It
- **High-contention single-database write firehoses** (>500–1,000 independent strict commits/sec into one shared DB): SQLite is single-writer per DB, and strict S3 PUTs obey the speed of light (~40–180 ms RTT). (Use `sync=batched` for group commit, shard per tenant, or use Postgres/CockroachDB for high-contention single-DB OLTP.)
- **Active-active multi-region concurrent writes to the exact same database file.**
- **Cross-tenant TB-scale OLAP joins** inside one SQL query (export/stream to DuckDB or Parquet for warehouse analytics).

---

## Hardening Like a Real Storage Engine: 9-World DST + 19 Mutants

A storage engine on object storage lives or dies on failure modes that never happen in happy-path unit tests:
- An S3 `PUT If-None-Match: *` returns HTTP `503 ServiceUnavailable` *after* the bytes already landed in S3 (ambiguous 503). If you naively retry `txid`, you get `412 PreconditionFailed` and falsely fence yourself; if you advance `txid`, you skip a frame. LiteBucket verifies the landed object's **CRC64 checksum** before deciding whether it won or lost the race.
- A process gets frozen by an OS `SIGSTOP` or GC pause, its write lease expires, a rival takes over, and the zombie wakes up holding stale pages in SQLite's `PCache` — even with the exact same 4-byte SQLite File Change Counter! LiteBucket injects a synthetic monotonic `pager_reset_gen` token on SQLite's 16-byte `dbFileVers` probe *and* enforces a commit-time monotonicity barrier before uploading a single byte.
- A background refresh completes while a pooled connection already holds `SQLITE_LOCK_RESERVED` and is upgrading to `EXCLUSIVE` — our own stress suite caught this exact `RESERVED -> EXCLUSIVE` self-deadlock under 180 ms simulated R2 latency and eliminated it permanently.

Inspired by FoundationDB and TigerBeetle, LiteBucket ships **`litebucket-sim`**: a **9-world Deterministic Simulation Testing (DST)** harness covering VFS fencing, lease handoff, multi-tenant isolation, batched crash recovery, chunked large-DB compaction, pooled chaos, virtual CoW branching, and Gear 1 WAL replication — paired with **19 active fault-injection mutants** (deliberately sabotaging CAS fencing, cache invalidation, branch pin protection, checksums, etc.) that CI must kill on every pull request.

Every PR runs **450+ deterministic simulation seeds + 19/19 mutant kills**, OS-level `SIGKILL`/`SIGSTOP` multiprocess chaos tests, and end-to-end tests across **Rust, Ruby/Rails, Node.js 24, and Python 3**.

---

## Try It in 60 Seconds

- **CLI (Linux & macOS):** `curl -fsSL https://raw.githubusercontent.com/cole-robertson/litebucket/main/scripts/install.sh | sh`
- **Rust / Laravel Rust:** `cargo add laravel-litebucket` (or `cargo add litebucket-vfs`)
- **Ruby / Rails 8+:** `bundle add litebucket`
- **Node.js 24+ (`node:sqlite` + Drizzle):** not on npm yet. Download `litebucket-<version>.tgz` and the `litebucket-node-…` file for your platform from the [latest release](https://github.com/cole-robertson/litebucket/releases/latest), then `npm install ./litebucket-*.tgz`
- **Python 3 (`sqlite3` + SQLAlchemy / Django):** not on PyPI yet. Download the wheel for your platform from the [latest release](https://github.com/cole-robertson/litebucket/releases/latest), then `pip install ./litebucket-*.whl`

Full docs, benchmarks, and agent skill (`skills/litebucket/SKILL.md`) live at **[litebucket.dev](https://litebucket.dev)** and **[github.com/cole-robertson/litebucket](https://github.com/cole-robertson/litebucket)**.
