# LiteBucket

**Branchable, durable SQLite. Local or cloud.**

Stock upstream SQLite with **Git-like branching, row-level diffs, column-level 3-way SQL merges, post-merge SQL invariant checks, and Data Pull Requests** — running **100% locally on any `.sqlite3` file with zero S3 credentials**, or backed by **optional S3 / Cloudflare R2 durability** (continuous WAL replication for persistent VPS disks, or zero-disk in-process Cloud VFS for ephemeral cloud containers and distributed agent fleets). No Postgres server. No Litestream sidecar. No FUSE. No proxy.

- **Docs, Playground & Blog:** [litebucket.dev](https://litebucket.dev) · **[Interactive Time Machine Playground](https://litebucket.dev/playground/)** · **[AI Agents](https://litebucket.dev/agents/)** · [Engineering Deep-Dive](https://litebucket.dev/blog/why-litebucket/) ([draft](docs/blog/why-litebucket.md)) · [`llms.txt`](https://litebucket.dev/llms.txt) · [`llms-full.txt`](https://litebucket.dev/llms-full.txt)
- **Live Demos (Laravel Cloud + Cloudflare R2):**
  - **Laravel for Rust + `laravel-tenanted`:** [demo.litebucket.dev](https://demo.litebucket.dev) ([source](https://github.com/cole-robertson/litebucket-laravel-demo))
  - **Ruby on Rails 8 + Inertia (0 local SQLite files):** [litebucket-rails-demo](https://litebucket-rails-demo-production-4vmbpk.laravel.cloud) ([source](https://github.com/cole-robertson/litebucket-rails-demo))
- **Packages (`v0.8.2`):** [crates.io](https://crates.io/crates/litebucket) (`0.6.2`) · [RubyGems](https://rubygems.org/gems/litebucket) (`0.6.2`) · [`laravel-litebucket`](https://crates.io/crates/laravel-litebucket) (`0.8.2`) · Node.js and Python (`0.6.2`): [files on the GitHub release](https://github.com/cole-robertson/litebucket/releases/latest), **not on npm or PyPI yet**
- **Multi-Tenant Partner:** [laravel-tenanted](https://tenanted.dev)

## Run a job against a writable production snapshot

[SQLite overlays and speculative execution](docs/overlays.md) give each agent or Git worktree a private page delta. Start with a local file or read-only access to a Cloud VFS prefix. Review the row, schema, plan and outbox changes before applying a frozen changeset.

```sh
litebucket speculate --from ./app.sqlite3 --changeset-out trial.lbcs \
  --validate-sql 'SELECT count(*) FROM deals WHERE amount < 0' \
  --report-md trial.md --report-html trial.html -- \
  litebucket sql --rw "UPDATE deals SET stage='won' WHERE id=1"
litebucket speculate inspect trial.lbcs
```

The child must use the LiteBucket URL and defer external effects through the transactional outbox. Run untrusted jobs without external network access or production write credentials.

## One Logical Versioning Engine, Three Storage Backends

Object storage (S3/R2) is an **optional durability and distribution backend**, never a prerequisite for branching:

1. **Local Native SQLite (Zero S3 Credentials, Zero Custom VFS):** Branch any local `.sqlite3` file with OS Copy-on-Write reflinks (`FICLONE` on Linux Btrfs/XFS, `clonefile` on macOS APFS — 0 bytes copied — with automatic WAL-consistent SQLite online backup fallback on ext4), B-tree interior-spine dirty-table skipping, **column-level 3-way SQL merges**, **SQL invariant checks**, **Data Pull Requests**, transactional `_litebucket_outbox` side-effect deferral, and TTL branch GC.
2. **Local Native + Optional S3/R2 WAL Replication (Persistent VPS / Kamal / Fly Volume):** Keep plain local SQLite (`DATABASE_URL=sqlite:///rails/storage/production.sqlite3`) and run `bundle exec litebucket-replicate` (Rails/Kamal) or `litebucket replicate /data -- ./your-app`. Because local 3-way merges commit atomically via `BEGIN IMMEDIATE ... COMMIT` onto the live SQLite file, WAL replication streams merged transactions straight to S3/R2 with zero file swaps and zero split-brain.
3. **Direct Cloud VFS (Ephemeral Cloud Containers & Distributed Agent Fleets):** Set **`DATABASE_URL=litebucket://prod/main`** (`?sync=strict`). Dev/tests stay on `DATABASE_URL=sqlite://storage/dev.sqlite3`; cloud prod activates the in-process Rust SQLite VFS with 1-PUT zero-copy snapshot branching (0 snapshot chunks copied), lazy 4 KB HTTP Range GETs, and the exact same column-level 3-way SQL merge engine.

```bash
# Try Git-for-SQLite locally right now — ZERO cloud accounts or S3 env vars required!
litebucket init ./app.sqlite3
litebucket branch ./app.sqlite3 --to billing-preview --ttl 1h
litebucket sql ./app.sqlite3 --branch billing-preview --rw "UPDATE deals SET stage = 'won', amount = 1500 WHERE id = 1"
litebucket diff ./app.sqlite3 --from main --to billing-preview --rows

# Freeze an immutable, content-addressed changeset (streaming SHA-256, zero post-review drift!)
litebucket changeset create   ./app.sqlite3 --from billing-preview --to main
litebucket changeset validate ./app.sqlite3 --id cs-... --validate-sql "SELECT COUNT(*) FROM deals WHERE amount <= 0"
litebucket changeset apply    ./app.sqlite3 --id cs-...

# Surgical historical recovery (restores deleted rows + FK parents while preserving later writes!)
litebucket verify  ./app.sqlite3 --target rev-...
litebucket recover ./app.sqlite3 --from-rev rev-... --table railcars

# Scoped SQLite MCP server (least-privilege profiles, SQLite C authorizer, tenant allowlist)
litebucket mcp --stdio --root ./storage --profile sandbox --allow-db acme
```

### 3 Bucket Env Vars or Zero-Secret AWS IAM (Zero Conflict with Other AWS Services)

For AWS S3, set 3 variables — or **just `LITEBUCKET_BUCKET`** on AWS ECS/Fargate (Task Roles), EKS (IRSA Web Identity), or EC2 (IMDSv2) with automatic background credential rotation and `403 ExpiredToken` recovery. Add `AWS_ENDPOINT_URL` for Cloudflare R2 / MinIO; on Laravel Cloud, attach an Object Storage bucket and set **0** S3 variables:

```dotenv
LITEBUCKET_BUCKET=my-app-sqlite
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
# Optional: AWS_ENDPOINT_URL (R2/MinIO), AWS_REGION (default us-east-1),
#           LITEBUCKET_ENCRYPTION_KEY, LITEBUCKET_RETAIN_HOURS (default 168 = 7d, see "How far back a restore reaches" below)
```

**If the bucket isn't there,** an app creates it at its first start, and so do `litebucket push`, `replicate`, `run` and `doctor`. A line on stderr says so, because the name can have a typo. Commands that only read, such as `pull` and `verify`, end with an error and create nothing. **Up to v0.8.3, nearly every command created it, without a word.** So if a backup looks empty, check the bucket's name first.

**A typo in one of our variables** gets a line on stderr when your app or the program starts: if the value makes no sense, such as `LITEBUCKET_RETAIN_HOURS=30d`, or if the name is close to a real one, such as `LITEBUCKET_SYNC`. For yes you can write `1`, `true`, `yes` or `on`, and for no `0`, `false`, `no` or `off`. **Up to v0.8.3, nobody said anything, and `LITEBUCKET_WRITE_LEASE=on` turned the write lease off.**

> **How S3 vs. R2 works & isolating from other AWS services:** No provider flag is needed — omit the endpoint for AWS S3 (defaults to `https://s3.<region>.amazonaws.com`, virtual-hosted style, `us-east-1`), or set an endpoint for Cloudflare R2 (`https://<account>.r2.cloudflarestorage.com`, path-style, `auto` region) / MinIO / Tigris / B2. Public CDN vars (`AWS_URL`, `FILESYSTEM_URL`) are ignored. If your app already uses `AWS_*` for SES, Bedrock, or user file uploads, setting `LITEBUCKET_BUCKET` separates the bucket, and setting `LITEBUCKET_ACCESS_KEY_ID` + `LITEBUCKET_SECRET_ACCESS_KEY` (or `LITEBUCKET_ENDPOINT`) isolates LiteBucket into its own credential group so `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL`, `AWS_REGION`, and `AWS_USE_PATH_STYLE_ENDPOINT` never bleed across.

## Ruby on Rails 8+ (`bundle add litebucket`)

Prebuilt native `liblitebucket.so` / `.dylib` binaries (~1.7 MB, thin LTO) ship inside platform gems on RubyGems.org — no Rust toolchain, no custom Dockerfile, no Litestream binary.

### Persistent VPS / Kamal (Zero-Script WAL Replication)

Keep stock local NVMe SQLite in `web` and `job` (`require: false`) and run the built-in `bundle exec litebucket-replicate` executable as a Kamal role:

```ruby
# Gemfile
gem "litebucket", "~> 0.6.2", require: false
```

```yaml
# config/deploy.yml
servers:
  web:
    - 192.168.0.1
  replicator:
    hosts:
      - 192.168.0.1
    cmd: bundle exec litebucket-replicate
```

`bundle exec litebucket-replicate` automatically discovers `/rails/storage/production.sqlite3` + dynamic `/rails/storage/tenants/*.sqlite3` (zero reboot on new tenants), coordinates zero-overlap Kamal rolling deploys via `/rails/storage/litebucket.lock` (`flock` + `O_NOFOLLOW`), streams O(delta) WAL frames every 1 s with `If-None-Match: *` split-brain fencing, rolls up immutable 5-minute L1 and 1-hour L2 frames, and guarantees RPO = 0 on `SIGTERM`.

**Moving to a new server? Stop the old one first, and let the app on the new one fetch the backup before it creates its databases.** Otherwise `db:prepare` creates empty ones there, and they can replace your backup: [all steps, and the lines for `bin/docker-entrypoint`](ruby/litebucket/README.md#moving-to-a-new-server).

### Ephemeral Cloud Containers (Zero-Disk VFS Mode)

```yaml
# config/database.yml
production:
  primary:
    <<: *default
    database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>
  cache:
    <<: *default
    database: <%= LiteBucket.cache_database_uri_from_env("myapp/cache") %>
    migrations_paths: db/cache_migrate
  queue:
    <<: *default
    database: <%= LiteBucket.queue_database_uri_from_env("myapp/queue") %>
    migrations_paths: db/queue_migrate
  cable:
    <<: *default
    database: <%= LiteBucket.cable_database_uri_from_env("myapp/cable") %>
    migrations_paths: db/cable_migrate
```

Set `DATABASE_URL=litebucket://myapp/primary` as well: without it, an app whose bucket name is missing starts without a message and writes to files inside the container.

**Solid Queue with its database in the bucket has to run inside the web server, in a single Puma process.** As Rails generates it, also with `bin/jobs`, several processes share that database and keep waiting for each other: 2.2 orders a second with one job each in our tests, and 68 inside Puma. [What to change, and what to watch out for](ruby/litebucket/README.md#solid-queue-with-its-database-in-the-bucket).

```ruby
# config/routes.rb — Prometheus /metrics & draining-aware readiness check
# /metrics is open to everyone unless you set LITEBUCKET_METRICS_TOKEN
mount LiteBucket::MetricsEndpoint => "/metrics"
get "/ready" => ->(_env) { LiteBucket.draining? ? [503, {}, ["draining"]] : [200, {}, ["ok"]] }
```

`/metrics` doesn't wait for a database that is busy, for example with a request to the bucket. Such a database has only `litebucket_database_busy 1`: its other numbers are missing until the next time, and the database is still there. So set an alert for `litebucket_database_busy` staying at 1, too. An alert on one of the other numbers says nothing while that number is missing.

**To hear that nothing gets into the bucket any more, set an alert for `litebucket_unflushed_age_ms` above 30000.** In batched mode, that's the age of the oldest commit that said OK and isn't in the bucket yet, and `litebucket_unsaved_commits` says how many there are. If the process is killed then, they are lost. A line on stderr says so, too, after 10 seconds. **Up to v0.8.3, there is no such line, and the age also grows in a healthy bucket if the app writes without a pause.** So there, the alert also has to ask whether `litebucket_flushes_total` stands still.

One wait is left in Ruby: while a `SELECT` or a strict `COMMIT` waits for the bucket, the `sqlite3` gem lets no other thread of the process run, and `/metrics` answers only after that.

## 1-Line `laravel-rust` Quick Start

```rust,ignore
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket()
    .with_routing(...)
    .run();
```

Set **`DATABASE_URL=litebucket://prod/main`** (or `DATABASE_URL=litebucket://prod/main?sync=strict`) in production to activate the in-process Cloud VFS (fails fast at boot if bucket credentials are missing; CLI & Artisan commands automatically pick up the prefix too). Keep `DATABASE_URL=sqlite://storage/dev.sqlite3` in local dev/tests, or run `litebucket replicate /data -- ./your-app` on a persistent VPS.

## Pair with `laravel-tenanted` (1-Line Durable Multi-Tenant SQLite)

```rust,ignore
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_litebucket()
    .with_tenancy_using(|t| {
        t.litebucket() // or t.litebucket_from_env() to keep local SQLite in dev & tests
            .subdomain("example.com");
    })
    .with_routing(...)
    .run();
```

`t.litebucket()` wires the `sqlx-sqlite`-compatible LiteBucket URL (`tenants/{tenant}/main`), per-tenant HKDF AES-256-GCM encryption (`tenant_key_id`), `check_exists`, `discover_tenants`, and an `on_delete` hook that deletes the tenant's database. [What to do first, and what stays](#delete-a-database-for-good).

## Node.js 24+ (`node:sqlite`) & Python 3 (`sqlite3`)

LiteBucket ships first-class native bindings for **Node.js 24+** (`node/litebucket`, dual-load N-API + SQLite VFS) and **Python 3** (`python/litebucket`, zero-dep `ctypes` + stdlib `sqlite3`) — supporting **offline Local Native Branching (`LocalBranchRepo` + async branch contexts + Data PRs + `_litebucket_outbox`)**, Direct Cloud VFS, instant 1-PUT CoW branching, in-process WAL replication, and multi-replica write-forwarding middleware:

```js
// Node.js 24+ — Local Native Branching (ZERO S3 creds!) + AsyncLocalStorage BranchContext
import { LocalBranchRepo } from "litebucket";
import { withBranch, openScopedDatabase, deferSideEffect } from "litebucket/adapters";

const { repo } = LocalBranchRepo.init("./app.sqlite3");
repo.branch("agent-pricing", { ttlSeconds: 3600 });
await withBranch("agent-pricing", async () => {
  const db = openScopedDatabase(repo);
  db.exec("UPDATE deals SET stage = 'won', amount = 1500 WHERE id = 1");
  deferSideEffect(db, "send_receipt", { dealId: 1 }); // deferred until merge!
  db.close();
});
const pr = repo.createPr("agent-pricing", { title: "Close deal #1", author: "sales-bot" });
repo.mergePr(pr.id, {
  granularity: "column",
  validateSql: ["SELECT COUNT(*) FROM deals WHERE amount <= 0"],
  shredAfter: true,
});
```

```python
# Python 3 — Local Native Branching (ZERO S3 creds!) + contextvars branch_context
import litebucket
from litebucket.adapters import branch_context, open_scoped_database, defer_side_effect

repo, _ = litebucket.LocalBranchRepo.init("./app.sqlite3")
repo.branch("agent-sales", ttl_seconds=3600)
with branch_context("agent-sales"):
    conn = open_scoped_database(repo)
    conn.execute("UPDATE deals SET stage = 'won', amount = 1500 WHERE id = 1")
    defer_side_effect(conn, "notify_crm", {"deal_id": 1})
    conn.commit()
    conn.close()
pr = repo.create_pr("agent-sales", title="Close deal #1", author="sales-agent")
repo.merge_pr(pr["id"], granularity="column", validate_sql=["SELECT COUNT(*) FROM deals WHERE amount <= 0"], shred_after=True)
```

### If `changeset apply` is stopped

The change goes live near the beginning, in one transaction. After that, `apply` writes a copy of the database, and at 1 GB that takes most of its time. **As soon as stderr says `It's live`, it is, whatever comes after that:** also if `apply` is killed then, or if the copy fails on a full disk. `pr merge`, `merge` and `revert` print the same line. The packages for Ruby, Python and Node don't.

Without that line, it isn't sure that nothing has happened: `apply` can be killed right before it. **So a program that ends one of these commands after a time limit has to ask,** once the command has ended, before it says "nothing was changed", discards the change, or proposes it again. Otherwise it can be done twice:

```bash
litebucket changeset inspect ./app.sqlite3 --id cs-...
```

| `status` | Is the change live? |
|---|---|
| `applied` | It went live. A `revert` or a `restore` since then can have taken it back. `status_from` is `live database` if `apply` is still writing its copy, or was stopped there |
| `open` | No |
| `applying` | No, and it can't go live by itself. An `apply` was stopped before that |
| `closed` | No, and it never will be: somebody has closed it |
| `unknown`, and exit code 3 | Nobody knows, and `status_from` says why: an `apply` is still running or was stopped in the middle of its commit, the live database can't be read, or the lock of an `apply` belongs to somebody else, root for example. Everything else about the changeset is there as always |

It waits up to 2 seconds for an answer. `changeset list` and `pr list` do the same, with exit code 0. With `--status`, they leave out what is `unknown` and name it on stderr. For a pull request, `merged` is what `applied` is here. In Ruby, Python and Node, `get_changeset` raises an error for `unknown`.

**Don't run `apply` again just to find out.** If the change isn't live yet, that makes it live. If that's what you want, run the same `changeset apply` once more, or the same `pr merge`. Neither does a change twice, also if the other one has done it.

**`merge` has no id.** Run the same command with `--dry-run`: that writes nothing, and it counts 0 rows if the change is live. If its `mode` is `conflict`, look at the rows yourself.

**`revert` notes in the database that it was done,** in the same transaction. So you can send the same `revert` once more:

| Since it was done | `mode` | Exit code | What it does |
|---|---|---|---|
| nobody has touched the rows | `already_reverted` | 0 | nothing |
| somebody has set a row to the change again | `set_again` | 2 | nothing. They have meant it. With `--again`, it takes that back as well |
| somebody has set a row to something else | `conflict` | 2 | nothing, as with any conflict |

`reverted_before_at_ms` in the answer says when it was done, also with `--dry-run`. The note is in a table of its own, `_litebucket_reverted_changes`, with the two revisions and the `changeset_id`. `apply`'s table stays as it is: the changeset is still in `_litebucket_applied_changesets`, because it went live once.

**An older `litebucket` on the same database** writes no note and doesn't look for one. After its `revert`, there's no `reverted_before_at_ms`, and `--dry-run` counts 0 rows if it's done. If it gets the same `revert` a second time, it also takes back what somebody has set again since. Its `diff` lists the table. Apart from that, each works on what the other one has done.

**Both tables are in your app's database, so your tools see them.** Rails writes them into `schema.rb` or `structure.sql`, and that does no harm. To leave them out there, put this into an initializer:

```ruby
ActiveRecord::SchemaDumper.ignore_tables << /\A_litebucket_/
```

If another tool compares the database with its own schema (Prisma, Atlas or Django's `inspectdb`, for example), tell it to leave out the tables whose names begin with `_litebucket_`. Don't let it delete them: `apply` looks there whether a change is live.

**If a change isn't meant to go live any more, close it.** Until then, its changeset keeps up to two full copies of the database:

```bash
litebucket changeset close ./app.sqlite3 --id cs-...
```

Nobody can apply it after that, and a pull request for it is closed, too. `reclaimed_bytes` says how much space came free. A copy that a branch or another changeset still needs stays. When you've deleted that branch, run `close` once more. `close` refuses a change that is live, or could be, and so its copies stay: `revert` needs them, and after `--no-copy` they are the only way back. It writes to the live database once, without changing anything there, so that a commit that was killed can't go live later. Nothing is closed by itself.

**Older versions,** whose answer has no `status_from`, say `applying` or `open` for a change that is live. There, ask the live database itself, in one `BEGIN IMMEDIATE` transaction:
1. If there's a table `_litebucket_applied_changesets`, look for the changeset's id in its column `changeset_id`. If the changeset has a pull request, look for `pr:` and the id of that, too. If one of them is there, the change went live.
2. Write something in any case, also if there's no such table. `PRAGMA user_version = 7` is enough, with the number that it has already.
3. `COMMIT`. Only now a "no" is final: without a write, a commit that was killed can still go live after a restart.

**If you go back to an older version,** that one can refuse a second `apply` with `advanced since exact changeset review`, although the change is live. The table `_litebucket_applied_changesets` tells the truth, so look there first.

### `changeset apply` without the copy

`changeset apply --no-copy` leaves out the copy that `apply` writes once the change is live. In Ruby and Python that's `no_copy`, in Node `noCopy`. The change itself is as safe as with it.

- **You give up the way back to the moment right after the change.** `new_target_rev_id` is `null`, `log` doesn't have that moment, and `diff` and `restore --rev` can't use it. `restore --expect-head` doesn't notice that something was applied.
- **`revert` can still take back the change itself,** with the changeset's own two revisions. `changeset inspect` names them. They are there until the branch is deleted and `gc-branches` has run, with or without `--no-copy`. **After that, nobody can take the change back.** `gc-branches` says how many live changes that happens to, and names them in `without_a_way_back`. Look at `litebucket gc-branches ./app.sqlite3 --dry-run` first.
- **If `apply` is killed in the middle,** the change is live completely or not at all, and `changeset inspect` says which, as without the option.

```bash
litebucket revert ./app.sqlite3 --from-rev <base_rev_id> --to-rev <source_rev_id>
```

### Going back to a revision

```bash
litebucket log ./app.sqlite3
litebucket restore ./app.sqlite3 --rev <rev_id>
```

`restore` replaces the whole database. Before that it makes a copy of it, so you can go back. **As soon as stderr says `Restored`, it's done, whatever happens after that.** The same line has the command for the state before. Then `restore` counts which rows it has overwritten, for 10 seconds at most, and prints its JSON. If a program of yours ends it in that time, it has still worked.

**`restore` needs the database for itself. First stop everything that has it open:** your app, also if it's idle, and Litestream or `litebucket replicate`. Otherwise it waits for 10 seconds and ends with an error, and nothing has changed. If the database isn't in WAL mode, it works all the same, but with 1 GB the app gets `database is locked` for about half a minute. Start them again afterwards. A restore into a branch (`--to <branch>`) works while they run, and so does `revert`, which takes back a single change.

### Merging into a database with triggers

`merge`, `changeset apply`, `revert` and `recover` write exactly the rows that the branch changed. **Triggers on the target can refuse a row, but they write nothing**, and `ON DELETE CASCADE` deletes nothing: what they did on the branch is already in its rows.

| You see | Why | What to do |
|---|---|---|
| `merge rejected by a trigger on entries: the period is closed` | A trigger with `RAISE` checks the target as it is now, not as it was when the branch was made | Nothing was changed. Fix what the trigger asks for, or drop the change |
| `no such function: app_user` | A trigger on that table calls a function that only your app defines. LiteBucket can't ask it, so it refuses | Let the trigger read a table instead |
| `merge rejected by foreign key violation` | The target has rows that need one the branch deleted | Remove or move those rows first |
| `UNIQUE constraint failed: tasks.position` | Another row of the target has that value and keeps it. Or the table has a trigger, and rows of the branch have exchanged their values | Change the row of the target. If it's the trigger, merge without the exchange, and exchange the values on the target |
| `Too many rows of 'tasks' take over a value from each other` | A long list that somebody has sorted by hand was moved, and the table has a trigger. After 2 seconds the merge gives up, because nobody else can write meanwhile | Merge without the move, and move the list on the target |
| `a new row takes over a unique value of it, as with a new key` | The branch gave a row another key. In a column that only the target has, that row has a value of its own, and it would be gone | Change the key on the target, or copy that value over there after deleting the old row |

Two limits:

- **Tables are written in alphabetical order.** If a branch adds lines to a journal and then posts it, a trigger "lines only for a draft journal" refuses the merge, because `journals` is written before `lines`. Merge the lines first, and post afterwards.
- **A trigger can't see what another trigger wrote a moment before,** because those writes are left out.

### What a merge brings besides rows

`merge` and `pr` bring the branch's tables, rows, indexes, views, triggers and `user_version`. `diff`, `pr` and the merge's answer list every statement that this takes, as `schema_changes`.

- **If only the branch has changed one of them,** the target gets what the branch has. If only the target has, it stays.
- **If both have changed the same one in different ways,** the merge refuses. It has a statement for each side: run the one you want, and merge again.
- **`changeset create` refuses, and so does `changeset apply`:** a changeset only has rows and new tables. Use `merge` or `pr`, or run the statement on the target first.
- **If a statement can't run on the target,** the merge changes nothing and names it: a unique index over doubles, for example, or an index on a column that the target has renamed. `--dry-run` lists the statements, but doesn't try them.
- **SQLite takes a view or a trigger that names a missing column,** and so does the merge. It fails when it's used: a trigger stops every write to its table then. If the target has renamed or dropped a column, look at the new views and triggers in `schema_changes`.
- **`revert` takes back rows and new tables.** What was changed beside them stays. The answer lists it as `schema_not_reverted`, with the statements that undo it.
- **A dropped table takes its indexes and triggers with it, and a view that reads from it fails from then on.** If somebody has made one of them since, so that the change doesn't know it, the answer names it as `gone_with_tables`.
- **What `ANALYZE` has measured isn't brought.** Run it on the target after a large merge.
- **An index is built while the target is locked for writing.** For a large table, create the index on the target first: then the merge finds it there.

### Merging after a migration

Run the migration on both sides, then merge. The easiest way is to merge first and migrate afterwards.

**With Prisma, and every other tool that makes a table anew to change it, always merge first and migrate afterwards.** If a field gets another name, such a tool can write a new, empty column in the place of the old one. That looks exactly like a renamed column, so `merge` refuses all rows whose values differ there.

| Where the migration ran | What `merge` does |
|---|---|
| On both sides, with the same statements | After `ADD COLUMN` or one `RENAME COLUMN` it merges, see below. After anything else it refuses a table whose rows differ |
| Only on the target | After `ADD COLUMN` it merges, see below. After any other change to a table it refuses if the branch changed rows in it |
| Only on the branch, or different on the two sides | It refuses: `incompatible DDL change on table 'orders'`. Run the same migration on the target and merge again |

**After `ADD COLUMN` or one `RENAME COLUMN` on both sides:** the statements of a migration aren't stored. For the columns before the first new or renamed one, LiteBucket knows what a row had before, and merges as always. From there on it doesn't. If the two sides have different values there, or one side has deleted the row, nobody knows which side has changed it. That's a conflict of the kind `after_migration`, and the answer names the row and the columns. Decide with `--on-conflict branch-wins` or `target-wins` for all of them, or with `--resolve '<conflict_key>=branch-wins'` for one.

**After `ADD COLUMN` only on the target,** the branch doesn't know the new column. The same goes for `changeset apply`, `pr merge` and `revert`:
- A row that the branch only edits keeps what it has there. A row that comes back with `revert` gets the default.
- **A row that the branch deletes stays if it has something else than the default there,** because somebody has written it, or the migration has. That's a conflict, and the answer names the row, the column and the value. Make a new branch after the migration and delete the row there: then the change knows the column. Or decide it with `--on-conflict` or `--resolve`. A changeset has to get that when it's created: `apply` takes none of its own.
- **`branch-wins` deletes that value for good.** LiteBucket's copies are from before the migration, or from after the deletion. If somebody could still need the value, run `litebucket checkpoint <app.sqlite3>` first.
- `NULL` counts as nothing. If somebody sets the new column to `NULL` on purpose, nobody is asked when the row is deleted.
- Whatever is the same as the column's default counts as untouched, also if somebody has written it, or if the default was another one when the row came.
- If the default is the time of writing, like `CURRENT_DATE`, nobody can tell whether somebody has written it. Each of these rows is a conflict.
- A row that gets a new key on the branch is a deleted one and a new one here. What somebody has written into the new column doesn't move along, so that's a conflict, too. If the table has another unique column, neither side works then: make a new branch after the migration.
- `revert` also refuses if a column is gone or has a new name. It says which one, and which command shows the old values.
- `revert` takes back a new table only if it deletes every row in it itself. If your app has added more since, or a row stays with `target-wins`, it says how many, and nothing changes.

**When the whole table is refused:** nobody knows then which rows or columns belong together. The merge changes nothing, and the answer names the table with a `schema_conflict`. `--on-conflict` doesn't help, so make a new branch after the migration, and make the change there again. That's so if the rows of the two sides differ and
- a column was dropped, more than one has a new name, or the last one or the key has another definition,
- the table has no primary key, like a join table in Rails. That goes for `ADD COLUMN`, too, also if only the target ran it,
- the table is new on both sides or was changed on both, and another table is gone on both. It can be that one with a new name.

**The price of a new name:** after `RENAME COLUMN`, a merge is refused as soon as one side has changed a row in the renamed column or in one behind it, even if the other side hasn't touched that row.

**With `--granularity row`,** every row that both sides have changed is a conflict. After a migration on both sides there's one exception: if both have written the same value into a column, that doesn't count as a change, because it can come from the migration. The merge keeps both sides' other changes then. And what somebody has written into a column that only the target has is no conflict as long as the branch only edits the row: it stays there.

**What nobody can see:** the table looks as if nothing had happened, or only something harmless, and LiteBucket merges by the old values:
- columns at the end were dropped and added again with the same name, type, `NOT NULL` and default, also if their `COLLATE`, `CHECK` or `REFERENCES` is another one now,
- a table without a primary key was made anew with exactly the same definition, and so its rows have other numbers,
- a table was dropped, and another one with exactly the same definition got its name.

After such a migration, make a new branch before you change anything.

## Standalone CLI (`litebucket`)

Install prebuilt binaries (Linux `x86_64`/`aarch64` & macOS `arm64`/`x86_64`) in ~2 seconds:

```bash
curl -fsSL https://raw.githubusercontent.com/cole-robertson/litebucket/main/scripts/install.sh | sh
```

Or build from source: `cargo install litebucket`.

```bash
# Auto-discover storage/production.sqlite3 + storage/tenants/*.sqlite3 and replicate (every 1s)
# Expose Prometheus /metrics, /healthz, and /ready on :9100. The port opens once the first pass is through. After that, they never wait for an upload.
# /ready answers 200 once the first pass was good, and 503 if the last good one is more than 30 s ago, also because
# production.sqlite3 or a --db file was there and is gone. Don't restart the app only because of it, read the lines on stderr
# first: the newest rows may only be on this server. It also says 503 if production.sqlite3 or a --db file can't be uploaded, or
# if nobody can restore its backup any more. If only a customer in storage/tenants keeps failing, it stays at 200 as long as others are
# uploaded: set an alert for litebucket_wal_prefix_failing, which says 1 for that one, and for litebucket_wal_prefix_broken: nobody
# can restore that backup any more, although every upload succeeds. litebucket_wal_takeovers_total counts how often a smaller, new or
# older database has replaced a backup: stderr has the command that fetches the state before
# If a --db file isn't there, stderr says `NO BACKUP of '/the/whole/path'` after 10 seconds, and again every 5 minutes. That's no error, because an app
# may make its database later, and /ready stays at 200. If none of them has ever been there, replicate ends with 1. --once only says it, and ends with 0
litebucket replicate /rails/storage --metrics-addr 127.0.0.1:9100 --max-lag-secs 30

# A folder only means production.sqlite3 and the tenants in it. Solid Queue has a database of its own: without a backup, its jobs are lost with the server. So
# name each one. If you leave one out, stderr says so at every start, with the options for all of them. Beside --db, a folder has no effect
litebucket replicate --db /rails/storage/production.sqlite3=litebucket/production --db /rails/storage/production_queue.sqlite3=litebucket/production_queue \
  --tenants-dir /rails/storage/tenants --prefix-root litebucket/tenants --lock-file /rails/storage/litebucket.lock

# Supervise an app process with zero-RPO SIGTERM drain. On a new server, it fetches production.sqlite3 first
# and starts the app only then.
# Behind `migrate &&` or in a start script, write `exec litebucket …`. With systemd, or in an image of PHP: "SIGTERM has to reach litebucket" below
litebucket replicate /data -- ./your-app

# Run an app in Cloud VFS mode with fenced lease handoff (sets DATABASE_URL=litebucket://<prefix>). In a deploy, the new server
# waits until the old app has ended, then it runs MIGRATE_CMD if there is one, and then the app. After a crash, it waits until the old
# app's write lease is over, usually 5 s, or up to 20 s if that app is only slow, or a worker next to it goes on writing. The app gets that lease (LITEBUCKET_WRITE_LEASE=1),
# so don't turn it off with write_lease=0. After SIGTERM, the app has 9 s to end, and so has everything that it has started. Then the rest is killed.
# For that, SIGTERM has to reach litebucket: see below.
# A local file next to it needs file: and ?vfs=unix: ATTACH 'file:/data/import.db?vfs=unix' AS x, VACUUM INTO 'file:/data/copy.db?vfs=unix'.
# With v0.8.1 and older, never leave them out: ATTACH '/data/import.db' opens your production database there, and a DELETE empties it.
# More: https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md
# If the bucket can't be reached, the app goes on. If another server takes over meanwhile, commits that said OK in the last seconds before are lost.
# With LITEBUCKET_SYNC_MODE=strict, a COMMIT only says OK once it's in the bucket, so none is lost. Up to v0.8.3, `run` killed the app after 2.5 to 30 s
# without the bucket, also with a single server, and with it commits that had said OK.
# Several processes (`gunicorn -w 4`) take turns with the write lease, so each COMMIT is uploaded first: 2 rows a second in our test. Four threads in
# one process saved 66. Up to v0.8.3, four processes lost a third of what had said OK, also with a healthy bucket.
# With more than about 0.5 s per request to the bucket, each COMMIT is uploaded first, too: about 70 rows in 30 s instead of 515 in our test.
# Each database that the app has written to renews its write lease, also while nobody uses it: about 1.2 GET and 0.4 PUT a second. For an app with
# 100 databases, that's 124 and 43. In our test, it was ready after 22 s instead of 7, and with 0.3 s per request not even after 4 minutes
litebucket run -- ./your-app

# Zero-disk streaming integrity verification & Litestream v0.5+ migration
litebucket verify --prefix litebucket/production --deep
# (add --sample-pages 64 for a quick look at the stored bytes; a sample can't find a corrupt database)
# On a new cloud branch, verify can report "snapshot watermark LTX txid … was erroneously deleted by GC" although
# nothing is missing. Check the branch with `litebucket pull --prefix <branch> -o copy.sqlite3` instead.
litebucket import-litestream --from /path/to/litestream-replica --to litebucket/production

# Operations: Git-for-SQLite (branch/diff/ttl/promote/gc-branches), time-travel SQL, 1-PUT KEK rotation
litebucket doctor
litebucket inspect --prefix litebucket/production
litebucket sql --prefix litebucket/production --at=-10m "SELECT COUNT(*) FROM users"
litebucket branch --from litebucket/production --to litebucket/pr-42 --ttl 24h
litebucket diff --from litebucket/production --to litebucket/pr-42 --tables
litebucket ttl --prefix litebucket/pr-42 --ttl 48h
litebucket promote --from litebucket/pr-42 --to litebucket/production --expect-txid 42
litebucket gc-branches --prefix litebucket/production
litebucket pull --prefix litebucket/production --at=-10m -o restored.sqlite3
# A new main key, for a database that your app opens in the bucket itself. Don't run it on a backup that a replicator
# writes (`litebucket replicate`, or the gem's `litebucket-replicate`): afterwards, that backup can't be restored
LITEBUCKET_PREVIOUS_ENCRYPTION_KEY=$OLD_KEK LITEBUCKET_ENCRYPTION_KEY=$NEW_KEK \
  litebucket rekey --prefix prod/main --envelope --kek-id kms-v2
```

**Use WAL mode for every database that `replicate` backs up.** Once is enough, the file remembers it. It answers `wal`. If it says `database is locked`, the app was just writing, so run it again:

```bash
sqlite3 /data/app.sqlite3 "PRAGMA journal_mode = WAL"
```

Rails and `with_litebucket()` in Rust do that by themselves. Laravel for PHP doesn't: write `'journal_mode' => 'WAL'` instead of `null` under `sqlite` in `config/database.php`. **Without WAL mode,** SQLite lets nobody write while somebody reads, so the app waits a moment at each upload. And a database over 16 MB gets no new backup as long as the app writes without a pause.

**Customers without a backup:** in the bucket, the name of a customer can only have small letters, digits, `-` and `_`, 63 at most. So `storage/tenants/Acme.sqlite3` is in `litebucket/tenants/acme`, and `shop.example.com.sqlite3` has no place. Nor has a link, or the second one of two files with the same place, such as `Acme.sqlite3` next to `acme.sqlite3`. That one doesn't get the place by itself later either, also if the first file is deleted. If nobody needs that one's backup any more, the line says which note to delete, so that it can. For each such file, stderr says `NO BACKUP of …` with the reason, `--once` ends with 1, and `litebucket_wal_databases_left_out` in `/metrics` counts them. The same goes for a customer's folder that can't be read. If nobody can read `storage/tenants` itself, `/ready` says 503 as well. In a customer's folder, only one database is backed up. If there are more, stderr names them once, and `--once` still ends with 0, because that can be on purpose. Give each a place of its own, **and name everything else that's backed up now as well, with the place it has now.** Otherwise, the others lose their backup:

```bash
litebucket replicate --lock-file storage/litebucket.lock \
  --tenants-dir storage/tenants --prefix-root litebucket/tenants \
  --db storage/production.sqlite3=litebucket/production \
  --db storage/tenants/shop.example.com.sqlite3=litebucket/tenants/shop-example-com
```

> **For a report that reads for a minute or longer, fetch a copy and ask that one:** `litebucket pull --prefix litebucket/production -o report.sqlite3`. The app can go on writing. A query or a transaction that stays open while others commit and clean up can end with `interrupted`, because the old files that it needs are gone from the bucket. No row is wrong, and a read that is usually short works when you run it again. One that always takes longer fails each time. In our test, a pull of 200 MB took 17 seconds over 100 Mbit/s. If more than about 32 commits come in meanwhile, the pull itself can end with `not found`. Then set `LITEBUCKET_RETAIN_TXIDS=256` for the app that writes, or `retain_txids: 256` in Ruby's `database_uri`. [How soon it happens, and to whom](docs/CORRECTNESS.md#1-operation-by-operation-guarantees-matrix).

> **How far back a restore reaches:** through the whole retention period: `LITEBUCKET_RETAIN_HOURS` (7 days by default) with `replicate`, and the last 32 commits in the Cloud VFS unless you set more. Older commits are merged into one point per 5 minutes, and later into one per hour. `litebucket history` lists what is left. In batched mode, the time of a commit is the time of its upload, so `--at` with the moment right after a commit can give the state before it. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. After an upgrade from v0.8.1 or older, the period fills up from then on: what the older version has deleted doesn't come back. If an older version writes to the bucket again, it shortens the period again. For states older than that, keep copies made with `litebucket pull`.

> **Before you run `gc-branches`:** Clones that v0.8.0 or an older release made of a branch with a TTL still have that TTL, and `gc-branches` deletes them when it runs out. Read `litebucket gc-branches --dry-run` before every real run, and run `litebucket ttl --prefix <clone> --clear` on each clone you want to keep. Stop the apps that have it open first, and start them again afterwards: up to v0.8.0, an app that is running writes the old TTL back.

> **A branch in the bucket is a database with a prefix of its own.** `--branch`, `--rev`, `--sandbox`, `--allow-table` and, for `restore`, `--to` are only for a local file. **Up to v0.8.3, a command for the bucket passed over them without a word:** `litebucket shred --prefix app --branch work --yes` deleted all of `app`, `litebucket sql --branch work --rw "DELETE …"` deleted in the live database, and `litebucket restore --prefix app --txid 1 --to old` replaced `app`. A command is also for the bucket if it finds no local file and `DATABASE_URL`, `LITEBUCKET_PREFIX` or `S3_PREFIX` names a database. A word that nobody uses was passed over as well: `litebucket promote app.db --from work --to main` replaced `main` in the bucket, and `litebucket compact other/db` worked on the database from the environment. Newer versions end with an error, and nothing is done. After such a `restore` or `sql`, `litebucket history --prefix app` shows the commits, and `litebucket restore --prefix app --txid <the last one before it>` brings them back, as long as they're kept (7 days by default). After `shred`, there's no way back in the bucket.

> **Before you delete or replace a database:** Stop every app that has the database open before you `shred` it, let `gc-branches` delete it, or replace it with `--force`, also with a nightly `push --force`. Start them again afterwards. A running app doesn't notice in time. It can write its old database back over the new one, or show rows of both databases in one answer, and `integrity_check` doesn't find all of that. **The replicator counts too** (`litebucket replicate`, the gem's `litebucket-replicate`, or one that your app starts): if it runs while you `shred` its backup, it goes on and says OK, but the backup can't be restored any more. To get a good backup again **as long as the live database file is there**, stop it, run `shred` once more, and start it. **If that file is gone, don't run `shred` again:** it would delete the last copy. Try `litebucket pull` of v0.8.0 first (`cargo install litebucket --version 0.6.0 --root old`). **Before `litebucket merge`, `speculate apply`, `promote`, `restore` or `rekey` on a database in the bucket, stop the app or its writes, too.** Otherwise a commit that said OK shortly before or after it can be lost. An app with v0.8.0 or older could also write rows into the wrong table after a `restore`.

> **Before you put another file in the place of a local database,** for example yesterday's copy: stop everything that has it open, the app and `replicate`, too. Move the old file away together with its `-wal` and `-shm`, put the new one there, and start again:
>
> ```bash
> mkdir old && mv production.sqlite3 old/
> for file in production.sqlite3-*; do [ ! -e "$file" ] || mv "$file" old/; done
> mv yesterday.sqlite3 production.sqlite3
> ```
>
> Otherwise SQLite can play the old `-wal` into the new file. Then the database is damaged, or has rows of both, and `integrity_check` doesn't always find that. It isn't enough to stop only the app: while `replicate` reads the database, the old `-wal` stays there.
>
> **To copy a database, stop everything and take its `-wal` along, or let SQLite make the copy (`VACUUM INTO`).** Never copy the `.sqlite3` file alone: the newest rows can be only in the `-wal`, also after everything has stopped.

### SIGTERM has to reach litebucket

At a stop, `litebucket run` and `litebucket replicate` let your app end, and upload what is left. If they don't hear of the stop, they're killed together with your app. With `run`, rows that said OK can be lost then. With `replicate`, the newest ones are only on the server's disk until it starts again. Some things get in the way:

- **A shell in front of it.** Behind `migrate &&` and in a start script, write `exec`: `migrate && exec litebucket run -- ./your-app`. Without it, the shell gets the `SIGTERM` and doesn't pass it on. The same goes for a shell between `litebucket replicate` and your app: `litebucket replicate /data -- sh -c "migrate && exec ./your-app"`. Without that `exec`, the shell ends at once at a stop, and your app is cut off.
- **systemd.** Put `KillMode=mixed` into the unit. Without it, your app gets `SIGTERM` twice, from systemd and from `litebucket`. If it ends at once at the second one, as Node.js apps with `close-with-grace` do, `run` can lose rows that said OK.
- **An image that stops with another signal.** `php:apache` does that with `SIGWINCH`, and `litebucket` doesn't hear it. Put `STOPSIGNAL SIGTERM` into your Dockerfile, or `stop_signal: SIGTERM` into `compose.yaml`. **That has a price:** at `SIGTERM`, Apache cuts off the requests that are under way. Without that line, they're cut off as well, only 10 seconds later, when Docker kills everything.
- **The images of `php-fpm` and nginx stop with `SIGQUIT`,** and your app gets that one from `litebucket`, too. nginx finishes its requests then. `php-fpm` only does if you set `process_control_timeout`, for example to `8s`: by default it's 0, and they're cut off. If your app doesn't end at `SIGQUIT`, `litebucket replicate` goes on until everything is killed. **Up to v0.8.3, `litebucket` doesn't hear `SIGQUIT`,** so these images need the line from above as well.

### Is the database there?

**Opening a database that isn't in the bucket doesn't fail: you get a new, empty one, and the app writes on in it.** That's right for a new customer. For one that you already have, it hides a wrong name, a wrong prefix or deleted files. `mode=rw` and `mode=ro` don't change that, unlike with a file. So if each customer has a database of their own, ask before you open it:

| Where | Ask |
|---|---|
| Ruby | `LiteBucket.tenant_exists?("acme")` |
| Python | `litebucket.prefix_exists("tenants/acme/main")` |
| Node.js | `prefixExists("tenants/acme/main")` |
| `laravel-tenanted` | `t.litebucket()` wires `check_exists` for you |

- **Open it within three seconds, and the question costs no extra request:** the open uses its answer again.
- **An error isn't a no.** If the bucket can't be reached, the question raises an error.
- **Ask for customers that you already have.** In batched mode, the first commit of a new database says OK before it's in the bucket, so another process can still get a no for a moment.
- **It says whether there is a database,** not whether its newest commits are there.

### Putting the bucket back to an older state

**Within the retention period, you don't need this.** Stop everything that writes to the database, and let LiteBucket do it: the older state becomes the newest commit.

```bash
litebucket restore --prefix app/db --at=-2h
```

If that doesn't reach back far enough, you can put the files themselves back: from a copy of the bucket, or with your provider's restore. This is about databases that apps open in the bucket. With `replicate`, the app's data is in the local file, and an older bucket doesn't change it.

> **Stop every app first, put the bucket back, and only then start them again.** That includes workers, cron jobs, open consoles, and every `replicate`. An app that keeps running doesn't notice anything: its next `COMMIT` says OK, but lands behind a gap. As soon as the app restarts, nobody can open the database any more. Or the app's next cleanup writes its own, newer state back over the older one, and nobody says so.

**1. Look at the older state before you replace anything.** If this doesn't end with exit code 0, that copy is no good:

```bash
LITEBUCKET_BUCKET=my-bucket-copy litebucket verify --prefix app/db
```

**2. Stop all apps, and keep the newest state as a file.** You may still need it:

```bash
litebucket pull --prefix app/db -o newest.sqlite3
```

**3. Empty the folder, and copy the older state into it.** `rm` also deletes databases below this name, such as `app/db/eu`, so look with `--dryrun` first:

```bash
aws s3 rm s3://my-bucket/app/db/ --recursive
aws s3 sync s3://my-bucket-copy/app/db/ s3://my-bucket/app/db/
```

With your provider's restore, or with old versions of the files, the same goes: the whole folder to one and the same moment, with `manifest.json`, `ltx/` and `snapshots/`, and nothing in it that's newer.

**4. Check, and then start the apps:**

```bash
litebucket verify --prefix app/db
```

**If an app was still running, also if you notice it only afterwards:** stop every app, and do steps 3 and 4 once more. That helps in both cases, as your copy in the other bucket is still the same. What that app has written since then can be only in the app itself. If you need it, save it from inside the app before you stop it: `VACUUM INTO 'file:/data/newest.sqlite3?vfs=unix'`.

**Make such copies while no app writes, and under the same name in another bucket.** Files are replaced and deleted while they are copied. In our tests, about 3 of 10 copies made with `aws s3 sync` while an app was writing couldn't be restored, and twice `aws s3 sync` had ended without an error. And a copy under another name can't be opened there once there is a `manifest.json`: it names its files with the whole path. `litebucket pull` has neither problem: it can run next to an app at any time, and gives you one SQLite file.

### Delete a database for good

```bash
litebucket shred --prefix tenants/acme/main --yes
```

This deletes the files of one database from the bucket, with the older states that LiteBucket could restore. `shred_tenant!` and `shred_prefix!` in Ruby, `shred_prefix` in Python, `shredPrefix` in Node, and `sqlite:shred` and `tenant:delete` in Laravel for Rust do the same, and all of this counts for them, too.

- **Close the database first, in every process on every server, and make sure that nothing opens it again.** Otherwise it comes back: an app that still has it open can write all of the old rows into the bucket again. The deletion and the app's commits say OK, there is no message, and the database can be opened as before. If you aren't sure, restart the app everywhere, and run `shred` again.
- **Its branches go as well,** if they lie below that name, such as `tenants/acme/main/sandboxes/1`. **So do clones and copies (`branch --copy`) that were made from one of its branches,** also if they stand on their own. There's no error, and at most a line on stderr. Look in the bucket first, and copy what you want to keep to a name somewhere else: `litebucket clone --from tenants/acme/main/sandboxes/1 --to kept/1`.
- **If other databases lie below that name, nothing is deleted,** and the error names them. That goes for a clone or a copy of this database itself, too. **Up to v0.8.2, all of them are deleted, too, and nobody asks.** For example, the gem puts `queue`, `cache` and `cable` below `shop/production`. If they are meant to go as well, add `--with-databases-below` (in Laravel, too), `with_databases_below: true` in Ruby, `with_databases_below=True` in Python, or `{ withDatabasesBelow: true }` in Node.
- **If it breaks off, repeat it until it reports success.** An interrupted `shred` leaves objects behind, and nothing else removes them.
- **Restore points of its branches that build on it disappear, too.**

**If you have to prove that the data is gone,** run it once more after the app has restarted everywhere. It then has to report `"deleted_objects": 0`.

**It doesn't delete these. Look for them yourself:**

- **Old versions of the files, if your bucket keeps them** (versioning). Everything can be brought back from them. Delete them too, or let a lifecycle rule do it. In S3, `aws s3api list-object-versions --bucket <bucket> --prefix tenants/acme/main/` must not list anything any more. If the bucket has a retention lock, they stay until it runs out.
- **Copies under other names,** if those don't lie below that name: clones, branches made with `--copy`, files from `litebucket pull`, the backup that `litebucket replicate` makes of a local file, and backups or replicas of the whole bucket.
- **The servers' disk cache, if you use `disk_cache_persistent`.** Pages of the database stay in the files `l2-persist-*`. Stop the app on each server, delete them, and start it again.

### A backup that nobody can restore

`replicate` looks now and then whether everything that a restore needs is still in the bucket: at most once a minute, and only if it has uploaded something since. If a part is missing twice in a row, it says so on stderr every five minutes, and `litebucket_wal_prefix_broken` is 1 for that database in `/metrics`. New commits are still uploaded, but they don't repair the backup, and a restart usually doesn't either.

It only asks whether the files are there, not whether somebody can read them. It doesn't notice damaged files, a missing key, or a piece that is missing in the backup of a branch's parent. And if a database over 16 MB was uploaded as a whole and its `manifest.json` didn't arrive, it notices missing pieces only after the next cleanup. `litebucket verify` notices all of this.

**If a piece is damaged,** `litebucket verify` notices it, but only until a cleanup has merged that piece with others: after that, nobody can tell any more. `replicate` and apps clean up by themselves. So run `verify` regularly, not only before a restore.

> **The local file is the only complete copy at that moment.** Delete nothing before there is a second one. In a container without a volume, the file goes away when the container stops. Stop and deploy nothing there, and begin with "In a container without a volume" below.

**1. Check.** If this ends with exit code 0, the backup can be restored and the line was wrong. Then there is nothing to do. With `--per-tenant-key`, add `--tenant-key-id acme`, here and to every `verify` and `pull` below. Don't check with a restore instead: from a damaged piece without encryption, `pull` and a new server can restore wrong rows without an error.

```bash
litebucket verify --prefix app/db
```

**2. Stop `replicate`, and start it again with a new name for the backup.** It uploads the whole database there once, and deletes nothing. The app can keep running: what it writes in between is in the file, and goes up with the rest. Only the part after the `=` changes:

```bash
litebucket replicate --db /data/app.db=app/db-20261228
```

**Take a name that nothing has used,** for example with today's date. It must not lie below the old one, such as `app/db/new`.

**If you replicate a whole folder,** one variable gives every database in it a new name, `production.sqlite3` and all customers. Each of them is uploaded once as a whole. (Not with `LITEBUCKET_REPLICATE_DBS` for the gem: there, you name each database yourself, so change the names there.) For the program, and for the gem's `litebucket-replicate`:

```bash
LITEBUCKET_PREFIX_ROOT=litebucket-20261228 litebucket replicate /rails/storage
```

```bash
LITEBUCKET_PREFIX_ROOT=litebucket-20261228 bundle exec litebucket-replicate
```

With `--tenants-dir`, change `--prefix-root` instead. **It doesn't work for a single customer:** if you name one with `--db` next to the folder, that file is backed up under both names from then on, and the line about the broken one keeps coming.

**With Kamal,** put the variable under `env:` in `config/deploy.yml`, where all roles get it, and deploy. The new replicator waits until the old one has stopped. If `replicate` is an accessory, a deploy doesn't change it: change its `cmd:` and run `kamal accessory reboot <its name>`.

**3. Change the name everywhere else, too, or a new server comes up without your data.** A backup is only read when something goes wrong, so nobody notices the old name until then. If a piece is missing there, `replicate` ends with an error on an empty disk and fetches nothing, and the app can create an empty database. **If a piece is only damaged, it can restore old or wrong rows without an error, and `PRAGMA integrity_check` can say "ok".** So run `litebucket verify` on that name before you rely on a restored copy. Look for the old name in:

- the settings of every server that runs `replicate` for this database, also of one that is only started in an emergency: the command, `LITEBUCKET_PREFIX_ROOT` and `LITEBUCKET_REPLICATE_DBS`
- [the lines in `bin/docker-entrypoint`](ruby/litebucket/README.md#moving-to-a-new-server) that fetch the backup on a new server. There, the names stand in the lines themselves, so the variable isn't enough
- the command that fetches the customers' databases on a new server: `replicate` doesn't fetch those from a folder by itself
- your restore test, and each script or runbook with `pull`, `verify`, `history`, `sql` or `branch`
- alerts that name the backup

**4. Restore from the new name, and compare it with the live database.** Look for the newest row that your app shows, not only for exit code 0:

```bash
litebucket verify --prefix app/db-20261228
litebucket pull --prefix app/db-20261228 -o /tmp/check.db
```

**5. Keep the old name for as long as you may need its older states.** The new name only goes back to the restart. Every state from before the damage can still be fetched under the old name, and `history` lists them. **Take a commit from before the damage, and look at its rows.** With a later one, `pull` ends with an error if a piece is missing. If a piece is only damaged, it can end with exit code 0 and give you wrong rows. `--at` with a time after the damage ends with exit code 0 as well: it takes the last state that it can restore. A line on stderr says which one that is, so read it.

```bash
litebucket history --prefix app/db
litebucket pull --prefix app/db --txid 12 -o /tmp/older.db
```

Nobody cleans up there any more, so these states don't expire, and you pay for the storage until you delete them. **Do that only once step 4 was right, and after you've looked through step 3 again.** If `bin/docker-entrypoint` still asks for the old names then, it finds no backup on a new server, `db:prepare` creates empty databases, and `replicate` puts them in the place of your new backup.

```bash
litebucket shred --prefix app/db --yes
```

**`shred` also deletes the branches of this backup that lie below its name,** such as `app/db/preview`, and clones and copies (`branch --copy`) that were made from one of them. There's no error, and at most a line on stderr. So look in the bucket first: next to `ltx/`, `snapshots/` and `branches/`, no other folder may be listed.

```bash
aws s3 ls s3://my-bucket/app/db/
```

Copy what you want to keep to a name somewhere else, for example with `litebucket clone --from app/db/preview --to kept/preview`.

If other databases lie below its name, such as `app/db/eu`, or if a branch somewhere else still needs it, `shred` ends with an error and deletes nothing. **Don't add `--with-databases-below` then,** or those other databases are gone, too. **Up to v0.8.2, `shred` also deletes those other databases, and doesn't ask.**

**In a container without a volume,** don't stop anything yet. First make a copy under a new name. The log has this command with your names and paths, and everything can keep running:

```bash
litebucket safe-copy --db '/data/app.db=app/db-copy-20261228-1505'
litebucket verify --prefix app/db-copy-20261228-1505
```

Then put that name into your settings instead of the old one, also everywhere from step 3, and deploy. The new container fetches the copy, and from then on that name is its live backup. **What the app has written between that command and the stop is lost.** To lose less, make another copy under another name right before the deploy, and use that one.

- `safe-copy` only ever writes the first commit under a name that nothing has used, and never deletes anything, so it can't damage a copy, not even once a server uses it. If the backup is encrypted, the command in the log also has `--encrypted`: then it ends with an error if `LITEBUCKET_ENCRYPTION_KEY` is missing, instead of uploading in clear text.
- **Take the path that the app uses.** Under another name for the same file, such as a hard link, the newest rows are missing, and the command still says OK. A symbolic link is fine.
- **With a large database, the app can have to wait after the copy.** After 369 MB, an app that kept writing couldn't write for 14 to 34 seconds, and some of its writes failed with `database is locked`. No row was lost. The reason is that `replicate` then moves everything that has piled up in the `-wal` file into the database. If the database isn't in WAL mode, the copy can end with an error while the app writes. Then try again under another name.

**Without the `litebucket` program:** the Ruby gem and the Python and Node packages can do step 2 alone. In Python and Node, the new name is the `prefix` of that database in `dbs`. For all other steps, install the program (newer than v0.8.1: up to that version, `safe-copy` ends with "unknown subcommand" and uploads nothing) with the line at the top of this section. It reads the same `LITEBUCKET_*` and `AWS_*` variables. Don't use the gem's `litebucket-replicate --db` for a copy: that always uploads to `<prefix>/production`, so it writes into your main backup.

### A backup that stands still

`replicate` compares every few seconds what SQLite counts in the WAL with what it has uploaded. If something is still missing after three looks in a row, although no pass has failed, it uploads the whole database, and counts that in `litebucket_wal_standstills_total`. Right after a start, one look is enough, also with `--once`.

A whole upload is refused, also the very first one, if SQLite counts frames in the WAL that can't be read. It could mix old and new pages, or replace a better backup. Then, or if a whole upload doesn't help for long, every pass fails: `litebucket_wal_prefix_failing` is 1 for that database, `/ready` says 503, and `--once` ends with exit code 1. A line on stderr says so every five minutes, also from the packages. The app can keep running, but the newest rows are only on this server, and the WAL grows.

**Don't stop or restart anything yet,** also if `/ready` says 503. Don't restart only `replicate` either: that can cost the app rows. **First copy the database** with the command in the line. The copy goes next to the database, and needs clearly more free space than the database has: on a full disk, the app can't write either. If it fails, the command deletes what it has begun. In a container, run the command there, and check that this folder is a volume. **The copy is only good if it has the newest row that the app itself shows.**

Without the `sqlite3` program, let the app's own SQLite make the copy, with a new file name each time. A new process is fine, as long as the app keeps running and nobody has deleted the `-wal` or `-shm` file:

```bash
bin/rails runner "ActiveRecord::Base.connection.execute(%q(VACUUM INTO 'storage/copy-1'))"
python3 -c "import sqlite3; sqlite3.connect('production.sqlite3').execute(\"VACUUM INTO 'copy-1'\")"
```

**If the line says that somebody has deleted or replaced the `-wal` or `-shm` file,** don't open the database with another program, not even to look: it sees too few rows, and leaves a new `-shm` behind. Only the app's running process can make a good copy, with `VACUUM INTO 'copy-1'` on one of its connections. If it can't do that, stop nothing and open an issue.

What comes then depends on how `replicate` runs.

**`replicate` is a program of its own:**

1. Stop `replicate`. It has to go first here, because the WAL can't be read: as long as `replicate` has the database open, SQLite leaves the rows in the WAL.
2. Stop the app. SQLite puts every row into the file when the app closes it.
3. Start both again. `replicate` uploads the whole database. The copy was only for safety.

**`replicate` starts the app, or runs in it** (`replicate -- <your app>`, `start_replicator`): after a stop, all rows since the standstill began can be missing from the app's file. The copy has them.

1. Copy once more, as the last thing before the stop. What the app writes after that isn't in the copy.
2. Stop everything.
3. Move the database away together with its `-wal` and `-shm`, and put the newest copy in its place, with the names of your files:
   ```bash
   mkdir old && mv production.sqlite3 old/
   for file in production.sqlite3-*; do [ ! -e "$file" ] || mv "$file" old/; done
   mv copy-1767000000 production.sqlite3
   sqlite3 production.sqlite3 "PRAGMA journal_mode = WAL"
   ```
4. Start again. `replicate` uploads the whole database.

**Never put the copy next to the old `-wal`.** SQLite would write the old pages from there into it, and nobody would notice the mix.

Please tell us about it, whatever the reason was: https://github.com/cole-robertson/litebucket/issues

If the first upload after a start is refused, `replicate` holds nothing open, and the app is as well off as without it. As soon as SQLite has emptied the WAL, the upload is done.

## Caching, Warmup, Boot Packs & Verified WAN Performance (`v0.4.9`)

LiteBucket uses one unified **RAM-first** cache & warmup model:

- **`ram_cache_mb` / `LITEBUCKET_RAM_CACHE_MB`** (default `64`): process-wide scan-resistant **S3-FIFO** shared L1 RAM cache (`RwLock` + 2-bit atomic hit counters for lock-free concurrent warm reads; sequential scans churn only the 10% probationary queue so 90% of hot B-tree roots and other tenants' working sets survive intact).
- **`MALLOC_ARENA_MAX=2`, on Linux, set before the process starts, unless it uses jemalloc:** glibc's malloc keeps most of the memory that LiteBucket gives back. In our test, a Python app with 31 databases that were written to all the time had 1,000 MB instead of 300, and one with a single database 490 instead of 120. Commits were just as fast. The Dockerfile that Rails 8.1 generates switches jemalloc on by itself. That's for the app's process: `litebucket replicate`, `litebucket-replicate` and `start_replicator` set such a limit for their own by themselves, unless you have set one.
- **`disk_cache_mb` / `LITEBUCKET_DISK_CACHE_MB`** (default `0` on ephemeral cloud pods, `64` on persistent hosts): process-wide shared L2 NVMe ring, auto-clamped by `statvfs` free-space headroom. **If that disk hangs for more than a second,** all other databases of the process leave their pages out, so that nobody waits for it. A read transaction that then stays open for long can end with `interrupted`. Run it again.
- **`warmup=auto|full|hotlist|off` / `LITEBUCKET_WARMUP`** (default `auto`): only uses *free* L1 RAM headroom (never evicts live hot pages from other open DBs/tenants) — hydrates a compacted **1-RTT B-tree spine & hot-set `.lbp` `boot_pack`** (LZ4 + optional AES-256-GCM) in a single Wave 2 GET on multi-chunk cold opens, runs two-phase priority warmup when the DB fits in free headroom, and falls back to selective `hot_page_ranges` warmup for multi-GB DBs.
- **`hotlist=1|0` / `LITEBUCKET_HOTLIST`** (default `1`): persists page 1 + hottest S3-FIFO `Main` working-set pages (priority, immune to scan pollution) + B-tree interior pages into `manifest.json` (`hot_page_ranges` + `boot_pack_key`) on `litebucket push`, compaction, and graceful shutdown.
- **`LITEBUCKET_COMMIT_PUT_TIMEOUT_MS`** (default `5000`): how long a strict `COMMIT` waits for its upload before it sends it again, plus 1 s for each MiB. It sends it four times at most. After 30 s without any sign of the bucket, it fails, if the bucket answers with HTTP/1.1, as Amazon S3 and R2 do.

### Measured 40 ms WAN Benchmark (`examples/wan_bench.rs`, release)

| Workload | Measured (`v0.4.9`) | Network I/O |
| --- | --- | --- |
| **Small DB cold boot (144 KB LZ4 inline)** | **`42.0 ms`** (1.05 RTTs) | 1 GET, 0 Ranges, 10.4 KB |
| **10 MB DB cold boot + first indexed query (`boot_pack`)** | **`81.2 ms`** (2.03 RTTs) | 2 GETs, 0 Ranges, 28.3 KB |
| **4 MB cold full table scan (pipelined HTTP/2 readahead)** | **`205.6 ms`** | 7 Ranges, 4,012 KB, 0 dup bytes |
| **Strict 1-thread commits (10 txns, RPO = 0), measured with `v0.8.1`** | **`803 ms`** (`12.5 TPS`) | 2 round trips/commit, with or without the write lease ([limits](docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease)) |
| **Batched 8-thread commits + flush (200 txns)** | **`1,217.6 TPS`** (`164.3 ms`) | 2 S3 PUTs |
| **Multi-core warm L1 reads (16 threads)** | **`1.12M–1.25M QPS`** | 0 S3 misses (`833K QPS` 4-thread autocommit) |

| Workload tier | Recommended mode & config | Cold-pod / scaling behavior |
| --- | --- | --- |
| **Multi-tenant SaaS (100s–50,000+ tenant DBs, TB total in R2)** | Cloud VFS defaults (`ram_cache_mb=64`, `disk_cache_mb=0`, `warmup=auto`) | 1-RTT LZ4 inline boot for `<=256 KB` DBs (~70–90 ms WAN), bounded shared L1 across tenants, zero cross-tenant warmup thrashing, 0 `/tmp` bloat. |
| **Single / few DBs up to ~500 MB (e.g. `flex-1gb` pod)** | Cloud VFS with `ram_cache_mb` ≥ DB size (`128–512`), `disk_cache_mb=0`, `warmup=auto` | Parallel HTTP/2 full-DB stream straight into L1 RAM (<1 s cold start, >99% L1 hit rate). |
| **Large DBs (1 GB – 50 GB+ indexed OLTP) on ephemeral pods** | Cloud VFS with `ram_cache_mb=256–1024`, `disk_cache_mb=0`, `warmup=auto` | 16 MB dense chunks (`<550 KB` PageIndex RAM even at 100 GB); `hot_page_ranges` warms active working set + B-tree into L1; cold leaf miss = 1 × 4 KB Range GET (~20–40 ms). Avoid cold multi-GB table scans or `VACUUM` on diskless pods. |
| **10 GB – 100 GB+ monolithic DBs (scans, `VACUUM`) or heavy multi-writer OLTP** | **VPS / Kamal NVMe (`litebucket replicate /data -- ./app`)** or **Postgres** | Native local NVMe queries + 1 s O(delta) WAL streaming + O(dirty-chunk) compaction; choose Postgres when concurrent multi-node write throughput exceeds single-primary SQLite. |

## Security, Horizontal Scaling & Correctness

- **Defense-in-Depth Security (`v0.2.17+`):**
  - Per-page AES-256-GCM with CSPRNG 96-bit nonces and **LTX2 AAD** binding `(min_txid, max_txid, pgno, page_size, is_snapshot)`.
  - Per-tenant RFC 5869 HKDF-SHA256 key derivation (`tenant_key_id`), `pass:` stretched with **600,000 PBKDF2-HMAC-SHA256** iterations, encrypted `/tmp` dirty-page spill files (`0600` + `O_NOFOLLOW`), encryption-downgrade rejection, and zeroized secret buffers.
  - HMAC-SHA256 write-forwarding loop tokens & `_lb_txid` read-your-writes cookies, strict SSRF peer validation (`LITEBUCKET_ALLOWED_PEERS`, blocking metadata IPs / IPv4-mapped IPv6 / userinfo / path injection), and symlink-safe tenant discovery & `VolumeLock` (`0600` + `O_NOFOLLOW`).
- **Multi-Replica Write Forwarding, Sub-RTT Standby Push & 1-PUT Virtual CoW Branching:** set `LITEBUCKET_ADVERTISE_ADDR` and `WriteForwardingMiddleware` serves reads locally at L1 RAM speed (~1 µs), forwards writes to the active lease holder over HTTP/2 keep-alive, pushes debounced HMAC-signed `POST /_litebucket/notify` commit invalidations to standbys (auto-discovered via `X-LiteBucket-Peer` or configured via `LITEBUCKET_STANDBY_PEERS`) with exponential backoff during quiet periods, stamps HMAC-signed `_lb_txid` cookies so follow-up reads on *any* replica see fresh writes without sticky sessions, and runs a write itself if the leader can't be reached. For explicit cross-node/API causal consistency, use `encode_bookmark` / `catch_up_to_bookmark` (`S3SqliteDb::bookmark()` / `at_least_bookmark()`). Create instant O(1) preview/staging branches with `litebucket branch` / `sqlite:branch` (1-PUT virtual CoW with fail-closed parent GC pins and zero chunk copies; `--copy` to materialize via `CopyObject`).
- **Whole-DB Rolling Checksum, DST & Multi-Process Chaos Proof:** every snapshot chunk and `manifest.json` carries a non-linear SplitMix64-mixed cumulative XOR rolling `db_checksum`. `litebucket verify`, zero-disk streaming `litebucket verify --deep` and `sqlite:verify` check it, and the checksum of each commit after the snapshot. `pull` only checks it if the newest state is the snapshot itself. Verified across **9-world DST** (including `wal_replicator` crash/restart/concurrent-checkpoint worlds, `pooled_chaos` multi-process × multi-connection `Batched` + `VACUUM` + 412 fence overlap, and `virtual_branch` multi-level 1-PUT CoW branching + parent GC pin protection under S3 503 / ambiguous-PUT chaos), **19/19** fault-injection mutants, real multi-process OS `SIGKILL` + concurrent `VACUUM` TCP chaos tests, live 2-process RustFS/Node/Python multi-replica E2E tests, and live RustFS WAL-replication & RPO=0 `SIGTERM` drain proofs.

## Agent Skills & LLM Docs

LiteBucket ships version-matched LLM docs ([`llms.txt`](https://litebucket.dev/llms.txt) · [`llms-full.txt`](https://litebucket.dev/llms-full.txt)) and installable coding-agent skills (universal across Rust/Rails/Node/Python/CLI, plus Laravel for Rust):

```sh
npx skills@latest add cole-robertson/litebucket --skill litebucket
npx skills@latest add cole-robertson/litebucket --skill laravel-litebucket
```

## Why LiteBucket vs Litestream, LiteFS, and Turso?

| Capability | LiteBucket | Litestream | LiteFS | Turso / libSQL |
| --- | --- | --- | --- | --- |
| Zero sidecar / zero proxy | **Yes (in-process VFS or gem CLI)** | No (Go daemon) | No (FUSE + Consul) | Managed server |
| Persistent VPS **and** unprivileged ephemeral clouds | **Yes (`replicate` or `litebucket://`)** | Full restore on cold boot | No (`CAP_SYS_ADMIN`) | Yes |
| Cold boot on small / multi-GB DB | **1–2 RTTs (inline chunk + lazy 4 KB Range GETs)** | Downloads entire DB | Replicates stream | Remote RTT / sync |
| Multi-node split-brain fencing | **S3 `If-None-Match: *` (412 CAS)** | None | Consul lease | Server primary |
| Client-side per-page AES-256-GCM + per-tenant HKDF | **Built-in (LTX2 AAD)** | No | No | Vendor-managed |
| Dynamic multi-tenant directory discovery | **Built-in (zero restart)** | Config reload / 0.5 watch | Single dir | Separate DBs |
| Storage cost | **Your own S3/R2 bucket ($0.015/GB, $0 egress on R2)** | Your bucket | Local volume | Per-row billing |

## Crates & Packages

| Package | Version | Description |
| --- | --- | --- |
| [`laravel-litebucket`](https://crates.io/crates/laravel-litebucket) | `0.8.2` | 1-line `.with_litebucket()` (`DATABASE_URL=litebucket://<prefix>`) & `t.litebucket()` for `laravel-rust 0.4` & `laravel-tenanted 0.7`, writable `.lbo` overlays & worktree URLs, selective `"litebucket-router"` VFS (works with `rusqlite 0.43` without hijacking local SQLite), Laravel Cloud R2 auto-discovery, unified `ram_cache_mb`/`disk_cache_mb`/`warmup`/`hotlist` API, `WriteForwardingMiddleware` with Primary→Standby HMAC push invalidations (`/_litebucket/notify` + `LITEBUCKET_STANDBY_PEERS`), `_lb_txid` RYW & causal session bookmarks, Prometheus `/metrics`, 14 `sqlite:*` Artisan commands (including 1-PUT virtual CoW `sqlite:branch` & `sqlite:repair`), and bundled agent docs |
| [`litebucket` (RubyGem)](https://rubygems.org/gems/litebucket) | `0.6.2` | Prebuilt native `.so`/`.dylib` across 4 platforms (`litebucket-vfs 0.6.2` / `rusqlite 0.43`), `OverlaySession` & `SpeculativeRunner`, instant 1-PUT virtual CoW branching (`LiteBucket.branch` & `rails litebucket:branch[from,to]`), Primary→Standby HMAC push invalidations (`POST /_litebucket/notify`, `X-LiteBucket-Peer` auto-discovery & `LITEBUCKET_STANDBY_PEERS`, wire-compatible with Rust), built-in `bundle exec litebucket-replicate` for VPS/Kamal, `DATABASE_URL=litebucket://...` Rails 8+ Railtie, Puma plugin, `WriteForwardingMiddleware`, `DurableCommits`, `MetricsEndpoint`, and Rake tasks |
| [`litebucket` (Node.js)](node/litebucket) | `0.6.2` | Dual-load N-API + `node:sqlite` VFS addon for Node.js 24+ (Cloud VFS, writable `.lbo` `OverlaySession` & `SpeculativeRunner`, 1-PUT CoW branching with `--ttl`, `diff --rows`, CAS `promote`, logical SQL 3-way `merge` & `gcBranches`, Gear 1 in-process WAL replicator, Express/Node `http`/Hono `WriteForwardingMiddleware`, Drizzle `sqlite-proxy`, `better-sqlite3` compat shim, and `AgentStateBrancher`) |
| [`litebucket` (Python)](python/litebucket) | `0.6.2` | Zero-dependency `ctypes` + stdlib `sqlite3` package for Python 3.9+ (Cloud VFS, writable `.lbo` `OverlaySession` & `SpeculativeRunner`, 1-PUT CoW branching with `ttl_seconds`, `diff(include_rows=True)`, CAS `promote`, logical SQL 3-way `merge` & `gc_branches`, Gear 1 WAL replicator, FastAPI/Starlette ASGI `WriteForwardingMiddleware`, SQLAlchemy/Django adapters, and `AgentCheckpointStore`) |
| [`litebucket` (CLI)](https://crates.io/crates/litebucket) | `0.6.2` | Standalone ops, overlay, speculative execution, replication & playground CLI (`overlay`, `worktree`, `repro`, `speculate`, `impact`, `mcp`, `replicate --metrics-addr`, `run`, `init`, `doctor`, `verify --deep`, `import-litestream`, `repair`, `push`, `pull`, `inspect`, `history`, `sql --at=-10m`, `restore`, `rekey --envelope`, `clone`, `branch --ttl [--copy]`, `diff --rows`, `promote --expect-txid`, `merge --on-conflict`, `ttl`, `gc-branches`, `playground --memory`, `shred`) |
| [`litebucket-vfs`](https://crates.io/crates/litebucket-vfs) | `0.6.2` | Pure-Rust SQLite VFS (`rusqlite 0.43` / SQLite 3.49+) + crash-safe writable `.lbo` overlays (`OverlaySession`, `OverlayStore`, shared L2 ring, save-state `checkpoint`/`rewind`/`fork`, delta `push-overlay`, `diff_overlay`, `freeze_overlay`, `apply_overlay_changeset`, `SpeculativeRunner`) + selective `"litebucket-router"` OS-passthrough VFS + non-blocking async `WalReplicatorPool` with parallel chunk rebuild, lock-free `compact_and_gc()`, 1-PUT virtual CoW branching, ACID logical SQL 3-way merge, 1-PUT KEK/DEK envelope rotation, zero-disk `verify`, `superfly/ltx` Litestream importer, scan-resistant S3-FIFO L1 cache (1.1M+ QPS), 1-RTT LZ4 inline boot + `.lbp` `boot_pack`, and zero-RPO `SIGTERM` drain |
| [`litebucket-cas`](https://crates.io/crates/litebucket-cas) | `0.1.18` | Pure-Rust HTTP/2 AWS SigV4 S3/R2 client with batch `DeleteObjects`, zero-secret dynamic AWS IAM refresher (ECS Task Roles, EKS IRSA Web Identity, EC2 IMDSv2) & `403 ExpiredToken` recovery, conditional `If-None-Match` (`304 Not Modified`) polling, per-request commit timeout bounds, isolated `LITEBUCKET_*`/`S3_*`/`LITESTREAM_*`/`FILESYSTEM_*` credential groups, `LARAVEL_CLOUD_DISK_CONFIG` auto-discovery, `If-None-Match` / `If-Match` CAS, fenced leases, SSRF protection, and secret zeroization |
| [`litebucket-handoff`](https://crates.io/crates/litebucket-handoff) | `0.2.3` | Primary/standby handoff controller (`rusqlite 0.43`) for rolling container deploys |

## License

MIT
