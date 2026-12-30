---
name: litebucket
description: Integrates LiteBucket branchable, durable SQLite — local native branching (zero S3 credentials, CoW reflinks, column-level 3-way SQL merge, SQL invariants, Data Pull Requests, branch contexts) AND optional S3/R2 durability (in-process WAL replication or zero-disk Cloud VFS with 1-PUT CoW branching, AWS IAM ECS/EKS/EC2, verify --deep, import-litestream, and 1-PUT Envelope KEK rotation) across Rust, Ruby/Rails, Node.js 24, Python 3, and CLI.
---

# LiteBucket — Universal Agent Skill

**Branchable, durable SQLite. Local or cloud.**

LiteBucket turns stock upstream SQLite into a **branchable, versioned database** with **no Postgres server, no Litestream sidecar, no FUSE, and no proxy**. Object storage (S3/R2) is an **optional durability & distribution backend** — NOT a prerequisite for branching!

## Writable overlays for agents

- Start with `litebucket worktree attach --from prod/main` and `eval "$(litebucket worktree env)"`, or `litebucket overlay create --from ./app.sqlite3 --out task.lbo`. Use read-only remote credentials. Never strip the overlay query from the application URL.
- Close connections before `litebucket overlay checkpoint task.lbo --name before`, `overlay rewind task.lbo --name before` or `overlay fork task.lbo --checkpoint before --out next.lbo`.
- For incidents use `litebucket repro --from prod/main --at=-5m --out incident.lbo -- <command>`. For migration plans use `litebucket impact --from prod/main --explain-sql "SELECT * FROM items WHERE qty=0" --format md -- <command>`.
- Freeze with `litebucket speculate --from prod/main --validate-sql "SELECT count(*) FROM items WHERE qty<0" --changeset-out job.lbcs -- <command>`. Check the child exit status, review `litebucket speculate inspect job.lbcs`, verify the approved digest, and apply only when authorized with `litebucket speculate apply job.lbcs --to prod/main`.
- Confirm the application consumes DATABASE_URL, defers effects with idempotency keys and disables dispatch. Block egress and separate apply credentials. An overlay cannot intercept HTTP or direct file writes. Protect reports like production data. See [storage costs, retention and adapters](../../docs/overlays.md).

## 1. Choose Your Storage Backend (One Logical Versioning Engine)

- **Local Native SQLite (Zero S3 Credentials Required):** Branch any stock `.sqlite3` file locally with OS CoW reflinks (`FICLONE` / `clonefile`, verified fallback to SQLite online backup), B-tree dirty-table skipped `diff --rows`, **column-level 3-way SQL merge**, post-merge **SQL invariant checks**, **Data Pull Requests**, transactional `_litebucket_outbox` side-effect deferral, and TTL branch GC.
- **Local Native + Optional S3/R2 WAL Replication (`litebucket replicate`):** Attach continuous incremental WAL replication to the exact same local `.sqlite3` file on a persistent VPS / Kamal / Fly volume (`bundle exec litebucket-replicate` or `litebucket replicate /data -- ./your-app`). Local 3-way merges commit via `BEGIN IMMEDIATE ... COMMIT` directly on the live file, so WAL replication streams merged transactions automatically with zero split-brain.
- **Direct Cloud VFS (`DATABASE_URL=litebucket://<prefix>`):** Zero-disk ephemeral containers & distributed agent fleets reading/writing directly on S3/R2 via the in-process Rust SQLite VFS (scan-resistant S3-FIFO L1 RAM cache, 1-RTT LZ4 inline / `boot_pack` cold boots, lazy 4 KB Range GETs, `If-None-Match: *` CAS fencing, 1-PUT zero-copy snapshot branching, and multi-replica write-forwarding middleware).

## 2. Bucket Credentials (Only Needed for S3/R2 Replication or Cloud VFS)

- **Local branching (`litebucket init ./app.sqlite3`, `LocalBranchRepo`, `LocalRepo`):** **0** env vars, **0** cloud credentials!
- **AWS ECS/Fargate (Task Roles), EKS (IRSA Web Identity), or EC2 (IMDSv2):** Set **only `LITEBUCKET_BUCKET`** (and `LITEBUCKET_AWS_IMDS=1` on EC2).
- **AWS S3 static keys:** `LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (optional `AWS_REGION`, default `us-east-1`).
- **Cloudflare R2 / MinIO / Tigris:** Add `AWS_ENDPOINT_URL=https://<account>.r2.cloudflarestorage.com`.
- **Laravel Cloud:** Attach an Object Storage bucket (`FILESYSTEM_*` auto-discovered, **0** S3 env vars).
- **Isolate from other AWS services (SES/Bedrock):** Set `LITEBUCKET_ACCESS_KEY_ID` + `LITEBUCKET_SECRET_ACCESS_KEY` (and optional `LITEBUCKET_ENDPOINT`).

## 3. Language Quickstarts (Local Native & Cloud VFS)

### Node.js 24+

**Not on npm yet, so don't run `npm install` with the bare name.** Download `litebucket-<version>.tgz` and the `litebucket-node-…` file for the platform from the [latest release](https://github.com/cole-robertson/litebucket/releases/latest), then `npm install ./litebucket-*.tgz`.

```js
import { LocalBranchRepo, openDatabase } from 'litebucket';
import { withBranch, openScopedDatabase, deferSideEffect, AgentStateBrancher } from 'litebucket/adapters';

// 1. Local Native Branching (ZERO S3 credentials!)
const { repo } = LocalBranchRepo.init('./app.sqlite3');
repo.branch('agent-a', { ttlSeconds: 3600 });
await withBranch('agent-a', async () => {
  const db = openScopedDatabase(repo);
  db.exec("UPDATE deals SET stage = 'won' WHERE id = 1");
  deferSideEffect(db, 'send_receipt', { dealId: 1 }); // deferred until merge!
  db.close();
});
const pr = repo.createPr('agent-a', { title: 'Close deal #1', author: 'sales-bot' });
repo.mergePr(pr.id, {
  granularity: 'column',
  validateSql: ['SELECT COUNT(*) FROM deals WHERE amount <= 0'],
  shredAfter: true,
});

// 2. Optional Cloud VFS (zero local disk on S3/R2)
const cloudDb = openDatabase('myapp/primary', { sync: 'strict', envelope: true });
const agent = new AgentStateBrancher('myapp/primary', { defaultTtlSeconds: 3600 });
const { prefix } = agent.fork('pr-42');
agent.merge(prefix, { granularity: 'column', onConflict: 'fail', shredAfter: true });
```

### Python 3.9+

**Not on PyPI yet, so don't run `pip install` with the bare name.** Download the wheel for the platform from the [latest release](https://github.com/cole-robertson/litebucket/releases/latest), then `pip install ./litebucket-*.whl`.

```python
import litebucket
from litebucket.adapters import branch_context, open_scoped_database, defer_side_effect, AgentCheckpointStore

# 1. Local Native Branching (ZERO S3 credentials!)
repo, _ = litebucket.LocalBranchRepo.init("./app.sqlite3")
repo.branch("agent-sales", ttl_seconds=3600)
with branch_context("agent-sales"):
    conn = open_scoped_database(repo)
    conn.execute("UPDATE deals SET stage = 'won' WHERE id = 1")
    defer_side_effect(conn, "notify_crm", {"deal_id": 1})
    conn.commit()
    conn.close()
pr = repo.create_pr("agent-sales", title="Close deal #1", author="sales-agent")
repo.merge_pr(pr["id"], granularity="column", validate_sql=["SELECT COUNT(*) FROM deals WHERE amount <= 0"], shred_after=True)

# 2. Optional Cloud VFS (zero local disk on S3/R2)
agent = AgentCheckpointStore("myapp/primary", default_ttl_seconds=3600)
with agent.branch_sandbox("tool-call-1", keep_on_success=True) as (sconn, branch_prefix):
    sconn.execute("UPDATE ...")
    sconn.commit()
agent.merge(branch_prefix, granularity="column", on_conflict="fail", shred_after=True)
```

### Ruby on Rails 8+ (`bundle add litebucket`)
- **Local Native Branching (0 S3 creds):** `repo, _ = LiteBucket::LocalRepo.init("storage/app.sqlite3")`, `LiteBucket.with_branch("agent-1") { repo.open { |db| ... } }`, `repo.create_pr(...)`, `repo.merge_pr(pr["id"], granularity: "column", validate_sql: [...])`
- **Optional S3/R2 WAL Replication (VPS/Kamal):** `gem "litebucket", require: false` + `cmd: bundle exec litebucket-replicate`
- **Direct Cloud VFS (Zero-disk):** `database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>`. Solid Queue then only works well in `async` mode inside a single Puma process, see the gem's README

### Rust (`laravel-litebucket` / `litebucket-vfs`)
- **Local Native + BranchScope:** `LocalBranchRepo::init("./app.sqlite3")`, `laravel_litebucket::with_branch("acme-pr-1", async { ... })`, `authorize_tenant_branch(...)`.
- **Cloud VFS + Multi-Tenancy:** `laravel::Application::configure().with_litebucket().run()` + `t.litebucket()` for `laravel-tenanted`.

## 4. Unified CLI (`litebucket`) — Local or Cloud

```bash
# LOCAL NATIVE BRANCHING (ZERO S3 credentials!)
litebucket init ./app.sqlite3
litebucket branch ./app.sqlite3 --to agent-pricing --ttl 1h
litebucket sql ./app.sqlite3 --branch agent-pricing --rw "UPDATE deals SET stage = 'won' WHERE id = 1"
litebucket diff ./app.sqlite3 --from main --to agent-pricing --rows
litebucket pr create ./app.sqlite3 --from agent-pricing --to main --title "Close deal #1"
litebucket pr merge ./app.sqlite3 --id pr-... --granularity column \
  --validate-sql "SELECT COUNT(*) FROM deals WHERE amount <= 0" --shred-after

# IMMUTABLE CHANGESETS, SURGICAL HISTORICAL RECOVERY, REVERT & VERIFY
litebucket changeset create ./app.sqlite3 --from agent-pricing --to main
litebucket changeset validate ./app.sqlite3 --id cs-... --validate-sql "SELECT COUNT(*) FROM deals WHERE amount <= 0"
litebucket changeset apply ./app.sqlite3 --id cs-...
litebucket verify ./app.sqlite3 --target main
litebucket recover ./app.sqlite3 --from-rev rev-... --table railcars   # surgical FK-aware recovery into repair branch + changeset
litebucket revert ./app.sqlite3 --from-rev rev-old --to-rev rev-bad
litebucket audit ./app.sqlite3 --limit 50
litebucket log ./app.sqlite3 --branch main
litebucket gc-branches ./app.sqlite3

# SCOPED SQLITE MCP SERVER (least-privilege profiles, SQLite C authorizer, tenant allowlist)
litebucket mcp --stdio --root ./storage --profile observer --allow-db acme
litebucket mcp --stdio --root ./storage --profile sandbox  --allow-db acme --actor support-agent
litebucket mcp --stdio --root ./storage --profile operator --allow-db acme --actor release-bot

# OPTIONAL S3/R2 WAL REPLICATION (coexists with local branching, zero split-brain!)
# SIGTERM has to reach it, or the newest rows are missing in the bucket after a stop: `exec litebucket …` behind `migrate &&` or in a start
# script, KillMode=mixed in a systemd unit (or the app gets it twice), STOPSIGNAL SIGTERM in an image of php:apache (up to v0.8.3 also of php-fpm or nginx). The same goes for `litebucket run`
litebucket replicate /data --metrics-addr 127.0.0.1:9100 --max-lag-secs 30 -- ./your-app

# CLOUD VFS BRANCHING, PITR, ENVELOPE REKEY & OPS
litebucket doctor
litebucket verify --prefix prod/main --deep   # a new cloud branch can fail with "snapshot watermark LTX … deleted by GC" although it is whole: check it with `litebucket pull`
litebucket import-litestream --from /var/backups/litestream --to prod/main
litebucket branch --from prod/main --to preview/pr-42 --ttl 24h
litebucket diff --from prod/main --to preview/pr-42 --rows
litebucket merge --from agents/worker-b --to prod/main --granularity column \
  --resolve 'tasks:{"id":1}=branch-wins' --validate-sql "SELECT COUNT(*) FROM accounts WHERE balance < 0"
litebucket promote --from preview/pr-42 --to prod/main --expect-txid 42
litebucket gc-branches --prefix prod/main
litebucket playground --memory
```

## 5. Progressive References
- [references/local-sqlite.md](references/local-sqlite.md) — Native local branching, fail-closed durable checkpoints, zero-TOCTOU dirty-table fencing, relational FK/generated-column/FTS5 semantics.
- [references/changesets-and-recovery.md](references/changesets-and-recovery.md) — Immutable changesets, Data PR adapters, surgical historical recovery (`recover` / `revert`), and `_litebucket_outbox` side-effect isolation.
- [references/mcp-and-security.md](references/mcp-and-security.md) — Scoped stdio MCP server, 4 capability profiles, SQLite C authorizer, and audit trail.

## 6. Key Rules & Gotchas
- **Cloud `clone` and `gc-branches`:** Clones that v0.8.0 or an older release made of a branch with a TTL still have that TTL, and `gc-branches` deletes them when it runs out. Read `litebucket gc-branches --dry-run` before every real run, and run `litebucket ttl --prefix <clone> --clear` on each clone you want to keep. Stop the apps that have it open first, and start them again afterwards: up to v0.8.0, an app that is running writes the old TTL back.
- **Cloud `shred`:** Its branches below that name go as well, and so do clones and copies made from one of them, without an error. If other databases lie below it, nothing is deleted, and the error names them (up to v0.8.2, they're deleted, too): with `--with-databases-below`, they go as well. An interrupted `shred` leaves objects behind, and nothing else removes them. For a legal deletion, repeat `shred` until it reports success. Close the database in every process first, or it can come back with all of its rows. Old versions that the bucket keeps, and copies, stay: [more](https://github.com/cole-robertson/litebucket#delete-a-database-for-good).
- **Before you delete or replace a cloud database:** Stop every app that has the database open before you `shred` it, let `gc-branches` delete it, or replace it with `--force`, also with a nightly `push --force`. Start them again afterwards. A running app doesn't notice in time. It can write its old database back over the new one, or show rows of both databases in one answer, and `integrity_check` doesn't find all of that. **The replicator counts too** (`litebucket replicate`, the gem's `litebucket-replicate`, or one that your app starts): if it runs while you `shred` its backup, it goes on and says OK, but the backup can't be restored any more. To get a good backup again **as long as the live database file is there**, stop it, run `shred` once more, and start it. **If that file is gone, don't run `shred` again:** it would delete the last copy. Try `litebucket pull` of v0.8.0 first (`cargo install litebucket --version 0.6.0 --root old`). **Before `litebucket merge`, `speculate apply`, `promote`, `restore` or `rekey` on a database in the bucket, stop the app or its writes, too.** Otherwise a commit that said OK shortly before or after it can be lost. An app with v0.8.0 or older could also write rows into the wrong table after a `restore`.
- **Build on primitives (`BranchRepository` / `LocalBranchRepo` + `changeset`):** Use immutable changesets when applications own custom approval models (billing adjustments, draft publications, remediation requests); `DataPullRequest` is an optional workflow adapter on top.
- **SQL invariant queries (`--validate-sql`):** Violation-detector semantics (like `PRAGMA foreign_key_check`) — returning 0 rows, `0`, or `NULL` **passes**; returning any non-zero integer or non-empty string rolls back the merge atomically inside `BEGIN IMMEDIATE` before `COMMIT`. Foreign keys (`PRAGMA foreign_keys = ON` + `PRAGMA foreign_key_check`) are enforced automatically on every merge.
- **PITR timestamps:** Use `-10m`, `-2h`, `-7d`, or RFC3339 with `--at=-10m` (`=` required so CLI parsers don't treat `-10m` as a flag).
- **Never call `flush_all_open_dbs()` in HTTP handlers** — use `with_durable_commit()`, so the write lease stays held. In Rust, `flush_prefix()` isn't for async handlers: it waits for the bucket on the thread that calls it.
- **Flush a cloud database only after the `COMMIT`,** never inside an open transaction: it can hang if another process has taken over.
- **All writers of a database must use the write lease** (Cloud VFS). Ruby and Laravel do by default; for Python, Node and Rust turn it on (`write_lease=True`, `writeLease: true`, or `LITEBUCKET_WRITE_LEASE=1`). Otherwise commits can be lost without an error. In strict mode with several connections in one process, set `LITEBUCKET_SHARED_POOL=1` too, or commits nearly stand still (Laravel does it by default). See `docs/CORRECTNESS.md`, section 3.
- **A local file in `ATTACH` or `VACUUM INTO` needs `file:` in front and `?vfs=unix`:** `ATTACH 'file:/data/import.db?vfs=unix' AS x`, `VACUUM INTO 'file:/data/copy.db?vfs=unix'`. Without them, a name that looks like a file is refused. **Up to v0.8.1, it isn't:** it opens a database in the bucket, or even your production database, and a `DELETE` meant for the file empties it. [How to attach files and other databases](https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md).
- **For `sqlx-sqlite` (Rust):** Never construct raw `?prefix=` query strings; use `laravel_litebucket::database_url(...)` / `t.litebucket()`.
- **Full reference:** `https://litebucket.dev/llms.txt` and `https://litebucket.dev/llms-full.txt`.
