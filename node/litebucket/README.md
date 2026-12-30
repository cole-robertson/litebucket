# LiteBucket for Node.js (`node:sqlite`)

Durable SQLite directly on S3 & Cloudflare R2 for **Node.js 24+** — zero sidecar process, zero proxy, zero FUSE.

Uses a single dual-load Rust native library (`litebucket-node`):
- Registers the `"litebucket"` VFS inside Node's built-in `node:sqlite` (`DatabaseSync#loadExtension`).
- Exposes N-API bindings sharing the exact same in-process VFS registry, S3-FIFO cache, write-forwarding state, CoW branching, Prometheus metrics, and Gear 1 WAL replicator.

## Cloud VFS Mode (Zero Local Disk)

```js
import { openDatabase, effectiveTxid, branch, prometheusMetrics } from 'litebucket';

// Uses LITEBUCKET_BUCKET + AWS_ACCESS_KEY_ID + AWS_SECRET_ACCESS_KEY (+ optional AWS_ENDPOINT_URL)
const db = openDatabase('myapp/primary', { sync: 'strict' });
db.exec('CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)');
db.prepare('INSERT INTO items (name) VALUES (?)').run('hello');

console.log('txid:', effectiveTxid('myapp/primary'));

// Instant 1-PUT virtual Copy-on-Write branch
branch('myapp/primary', 'myapp/pr-42');
```

**`sync: 'strict'`, the default, asks the bucket before every query,** so each one shows the newest commit. **Only while the bucket doesn't answer, it can be an older one:** then a query shows the last version that this process has seen, without an error or a message. If the bucket answers with errors such as a 503, that takes less than a second, and about two minutes if it's silent. With `shared=1`, old rows can still come for about 2.5 seconds after the outage, if the connections read without a pause. If a query needs a page from the bucket while it doesn't answer, it can end with `disk I/O error`, or in a transaction with `interrupted`. Nothing that has been saved is lost by that: run it again later, and if it was in a transaction, all of that. A commit on top of an older version is refused, except after a compaction without the write lease, see below.

Asking costs a LIST for each query: about 430,000 a day for an app with 5 queries a second, or roughly 65 dollars a month at 5 dollars a million. An app that nobody uses makes none. With `refresh_ms: 500`, it looks every 500 ms at most, about 145,000 times a day. Then an answer can be half a second old, and up to about 5 seconds in an app that is rarely used.

**`mergeBranch` and `promoteBranch` belong into a worker thread, a job of their own, or the command line, not into a request.** They run in the thread that calls them, so Node answers nobody else until they're done. If a server has the write lease of the target, they wait for it first: usually less than half a second, and 2 seconds at most. Then they throw, and nothing has changed, so you can call them again. **End your own transactions on the target first:** while one is open, the first call fails like that. A second one gets through, and then that transaction can't be saved any more: its `COMMIT` fails. After a server was killed, the first call can fail like that, and one a few seconds later works. While the bucket doesn't answer at all, a call can take longer than 2 seconds, up to the time limit of its requests.

**Don't set `PRAGMA locking_mode = EXCLUSIVE` on a database in the bucket.** Such a connection never sees what other servers write. After their first commit, or if the answer to one of its own uploads gets lost, each `COMMIT` says `database is locked`, also if you have only one server. `PRAGMA locking_mode = NORMAL` and one query get it out. For faster reads, use `refresh_ms: 500` as above, or set `LITEBUCKET_REFRESH_MS=500`.

**Does another process write to the same database?** Then all of them must use the write lease. Ruby and Laravel do by default, Node doesn't. This also goes for strict mode, if anything compacts the database (`compact_every`, `litebucket compact`). Otherwise commits can be lost without an error. [What exactly happens](https://github.com/cole-robertson/litebucket/blob/main/docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease)

```js
const db = openDatabase('myapp/primary', { writeLease: true }); // or LITEBUCKET_WRITE_LEASE=1
db.exec('PRAGMA busy_timeout = 5000'); // wait while another process hands the lease over
```

**With `sync: 'batched'`, an answer can be a little older than what another process has just written:** a query starts a look for new commits every 500 ms at most, and the next one has them. Another number goes into `refresh_ms`. With `refresh_ms: 0`, nobody looks, and a process that only reads never sees what the others write. **Up to v0.8.2, that's what `'batched'` does without `refresh_ms`,** so write `refresh_ms: 500` there. With `'strict'`, the default, every query looks first.

**Several connections in one process, strict mode and the write lease:** set `LITEBUCKET_SHARED_POOL=1`, or `shared=1` in the URI. Then they share one lease. Without it, each connection has a lease of its own, and commits nearly stand still or fail with `database is locked`.

**With `sync: 'batched'` or `shared=1`, end an iterator that you drive yourself.** After `statement.iterate().next()`, it holds a read lock until its last row or `return()`, and no other connection of the process can save: `database is locked`. `for … of` ends it by itself, also after a `break` or an error.

**A local file in `ATTACH` or `VACUUM INTO` needs `file:` in front and `?vfs=unix`:** `ATTACH 'file:/data/import.db?vfs=unix' AS x`, `VACUUM INTO 'file:/data/copy.db?vfs=unix'`. Without them, a name that looks like a file is refused. **Up to v0.8.1, it isn't:** it opens a database in the bucket, or even your production database, and a `DELETE` meant for the file empties it. [How to attach files and other databases](https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md).

**Don't copy a cloud database with `db.serialize()`.** If SQLite can't read a page, it fills it with zeros and says OK. The copy looks fine at first, also after `deserialize()`, until somebody reads that page. `backup()` from `node:sqlite` and `VACUUM INTO` stop with an error.

**On a Linux server, set `MALLOC_ARENA_MAX=2` before the process starts,** for example with `ENV MALLOC_ARENA_MAX=2` in the Dockerfile or `Environment=MALLOC_ARENA_MAX=2` in systemd. Otherwise, glibc's malloc keeps most of the memory that LiteBucket gives back. In our test, a Python app with 31 databases that were written to all the time had 1,000 MB instead of 300, and one with a single database 490 instead of 120. Commits were just as fast.

**After any error from the bucket inside a transaction, run `ROLLBACK`, ignore its error, and run the whole transaction again.** A statement needed something from the bucket and didn't get it: it mostly says `interrupted` or `disk I/O error`, and `lastError()` says why. If the `COMMIT` itself fails, look first, as below. **If your app goes on all the same:** after `disk I/O error`, what you wrote before it is gone, and what you write after it is saved by itself. After `interrupted` from a query, the transaction is still open, with everything that you wrote before it. Up to v0.8.3, every query says `disk I/O error`. In newer versions, mostly these do: a statement that writes, **a full-text search,** a query in an R-Tree, a query beside another one that is still open (also an `INSERT … RETURNING` that is half read), SQL that a function of yours runs during a query, and often a query after a write to an R-Tree or a full-text table in the same transaction.

**If a write to a full-text table (FTS5) says `disk I/O error`, the connection's next write can damage the full-text index,** unless your SQLite is 3.55.0 or newer. So close the connection, and then open a new one. The old one must not write any more, also not later from a pool. Up to v0.8.3, that can happen after every such error. In newer versions, only **while another query is still open on the same connection,** after a full disk, and in a database with pages below 4,096 bytes (`PRAGMA page_size`). But the error looks the same in all of them. A damaged index has empty ranks, and later each `DELETE` and `UPDATE` in that table says `database disk image is malformed`. For a table `docs`, `INSERT INTO docs(docs, rank) VALUES ('integrity-check', 1)` finds it, and `INSERT INTO docs(docs) VALUES ('rebuild')` repairs it.

**Read all rows before you write to a full-text table,** with `statement.all()`, if your SQLite is older than 3.55.0 (`SELECT sqlite_version()`). In `for (const row of statement.iterate())`, the query stays open until its last row. If a write inside such a loop fails because of the bucket, it can damage the index: with SQLite 3.54.1, that happened after 16 of 86 such failures in our test, and after none if all rows were read first. How to find and repair that is in the paragraph above. **Up to v0.8.3, reading them first doesn't help.** There, only a new connection after the error does.

## `disk I/O error` after a `COMMIT`

This is about the bucket, not your disk: it didn't answer, or it said no. SQLite has no text of its own for that. `lastError()` says more.

**The transaction may have been saved all the same.** Its upload can have arrived without an answer, or still arrive. So look whether the rows are there before you write them again, both in one transaction. For that, they need a key that you choose before the first try:

```js
import { randomUUID } from 'node:crypto';
import { openDatabase, lastError } from 'litebucket';

const db = openDatabase('myapp/primary', { sync: 'strict' });
db.exec('CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, total INTEGER)');

function save(id, total) {
  db.exec('BEGIN IMMEDIATE');
  try {
    if (!db.prepare('SELECT 1 FROM orders WHERE id = ?').get(id)) {
      db.prepare('INSERT INTO orders VALUES (?, ?)').run(id, total);
    }
    db.exec('COMMIT');
  } finally {
    if (db.isTransaction) db.exec('ROLLBACK');
  }
}

const id = randomUUID();
try {
  save(id, 4200);
} catch (error) {
  console.log(error.message, '|', lastError());
  save(id, 4200); // finds the order if it was saved
}
```

As long as the bucket is away, the second try fails as well. In strict mode, a `COMMIT` can take minutes to fail if the bucket doesn't answer at all. It is synchronous in Node, so until then the process answers nobody, not even a health check.

## Local overlays

Use an existing SQLite file or a `litebucket://prod/main` source with read-only credentials. Close the connection before changing save states or running another process.

```js
import { OverlaySession, SpeculativeRunner } from 'litebucket';

const run = OverlaySession.create('agent.lbo', 'app.sqlite3');
run.checkpoint('before');
const db = run.connect();
try {
  db.exec('CREATE TABLE experiment (id INTEGER PRIMARY KEY)');
} finally {
  db.close();
}
console.log(run.diff());
run.rewind('before');
new SpeculativeRunner(run).run(process.execPath, 'job.mjs');
```

In the child, use `openDatabase(process.env.DATABASE_URL)`. The runner sets `LITEBUCKET_SPECULATIVE=1`. Use `deferSideEffect` from `litebucket/adapters` in the transaction for effects such as webhooks. The runner does not intercept network calls.

## Persistent Disk Mode (WAL Replicator)

The replicator runs in a small process of its own, `litebucket-worker`, and ends with your app. It never opens your database inside your app's process, because SQLite's locks would not survive that. If it dies, it is started again, and the status counts that in `worker_restarts`.

Its options are in the type file (`ReplicateConfig`). An option without effect, for example a misspelled one, is named on stderr. `retain_hours` says how far back a restore reaches (7 days by default). After an upgrade from v0.8.1 or older, that period fills up from then on. `metrics_addr`, for example `127.0.0.1:9100`, opens `/ready`, `/healthz` and `/metrics` there: `/ready` says 503 if the last good pass was more than `max_lag_secs` ago (60 by default). `/metrics` has the names of all databases. With `LITEBUCKET_METRICS_TOKEN`, it needs `Authorization: Bearer <token>`.

The replicator refuses to upload a very small database (up to 64 pages, usually 256 KB) if its backup has at least 8 pages (usually 32 KB) and is more than four times as large. If the backup is a single upload, it also refuses a database of up to 16 pages that is only a little smaller. It says so on stderr every five minutes. **Then stop your app at once.** The replicator looks again at every pass. As soon as the database has grown past one of these limits, at 65 pages at the latest, it's uploaded and replaces the backup. A file that is replaced while the replicator runs isn't refused at all.

**If a smaller database takes the place of a backup, or one that was refused before, stderr says `THIS BACKUP IS BEING REPLACED`,** with the whole command that fetches the old state, and until when that works. That is 7 days by default, as `retain_hours` says. With 0, the next cleanup deletes it, so be quick. The line also comes if that is what you want, for example after a migration that makes the database less than half as large while the replicator is stopped.

**If the new database isn't smaller, the line says `looks like another database`,** as soon as almost none of the backup's pages are in it. It says nothing below 256 KB, because a few writes change every page there, nor for two databases that were made from the same template. And it can come for nothing: after `VACUUM`, or thousands of writes, in a restored copy while the replicator is stopped.

**It also comes if this server has an older state than the backup,** for example because the machine was put back to a snapshot, or an old server was started again. Then the command fetches the newer one. If you did that on purpose, that's fine. There is no line if somebody copies an older state that is at least half as large into the same file while the replicator is stopped. The old state still stays in the bucket for as long as `retain_hours` says.

**Do you copy databases here yourself, for example with `tar` or `cp`? Then start the replicator only once all files are there.** Otherwise the line can come for each of them, although nothing is wrong: as long as its `-wal` is missing, a young database looks like a new one.

If yours is the right one, upload only that one with the [`litebucket` program](https://github.com/cole-robertson/litebucket) (v0.8.3 or newer). Everything can keep running. The name in the bucket is the one in the message. If the backup is encrypted, that shell needs `LITEBUCKET_ENCRYPTION_KEY`, too. For a tenant with a key of its own, add `--tenant-key-id <id>`. If you have set `retain_hours`, add `--retain-hours` with the same number. If the database isn't refused any more, the command says so and uploads nothing:

```bash
litebucket replicate --once --force-overwrite --only-if-refused --db <file>=<name in the bucket>
```

**`replace_larger_backup: true` counts for all databases and all tenants until the app ends, also for tenants that appear later: each new, empty one replaces its backup too.** After a lost disk, several are often refused at once.

```js
import { DatabaseSync } from 'node:sqlite';
import { startReplicator } from 'litebucket';

const dbs = [{ path: '/data/app.sqlite3', prefix: 'myapp/primary' }];
await fetchBackup(dbs); // on a new server, before anything opens the database: see below

const db = new DatabaseSync('/data/app.sqlite3');
db.exec('PRAGMA journal_mode = WAL');

const rep = startReplicator({ dbs, interval_ms: 1000 });

// ... run your app ...

// Uploads the last changes. Without a handler, Node ends at once, and in a container the replicator ends with it.
process.on('SIGTERM', () => {
  rep.stop();
  process.exit(0);
});
```

**Moving to a new server? Stop the app on the old one first, and upload what is left there.** Check that the database files are at the paths you give: a wrong path isn't an error, only a line on stderr (`NO BACKUP of …`). Then call `startReplicator` with your `dbs` and `once` once more, and wait until `status()` says `finished`. Go on only if `total_errors` is 0 and `active_databases` is the number of your databases. Never do that after the new server has started, and keep the old files until you have checked your data.

**On the new server, fetch the backup before your app opens the database.** Otherwise the app creates an empty one, and the replicator can upload it over your backup. Starting the replicator and waiting isn't enough: with an empty bucket, its status never says that it's done.

```js
import { existsSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { startReplicator } from 'litebucket';

// Call it before the app opens its database. Fetches what is missing here, if there is a backup of it.
export async function fetchBackup(dbs) {
  const missing = dbs.filter((db) => !existsSync(db.path));
  if (!missing.length) return;
  const run = startReplicator({ dbs: missing, once: true });
  while (!run.status().finished) await sleep(100);
  const end = run.stop();
  if (end.total_errors) throw new Error(`The backup could not be fetched: ${end.last_error}`);
}
```

Call it first, with the same `dbs` as `startReplicator` gets later. If there is no backup yet, it just goes on. If the bucket can't be reached, the app doesn't start.

## Multi-Replica Write-Forwarding Middleware (Express / Node `http` & Hono / Fetch)

Serve reads locally from the in-process S3-FIFO L1 cache (~1 µs) on every replica, automatically forward `POST`/`PUT`/`PATCH`/`DELETE` requests to the active lease holder, stamp HMAC-signed `_lb_txid` read-your-writes cookies, and run the write locally if the primary can't be reached. If it was reached but its answer is missing, the client gets a 502, or a 504 after `timeoutMs` (15,000 by default, and longer for a large body), because the write may already be done. **`timeoutMs` has to be longer than your app's slowest write.** Put this middleware in front of `express.json()` and everything else that reads a body. If that's not possible, keep the body in `req.rawBody`, as a Buffer, for example with the `verify` option of `express.json()`. A forwarded body is in memory as a whole, so limit the size of uploads in front of it, for example in your proxy. `LITEBUCKET_ADVERTISE_ADDR` has to be the server's own address: with a load balancer in between, clients get its 503 for a dead server until the lease runs out.

```js
import http from 'node:http';
import { openDatabase } from 'litebucket';
import { createWriteForwardingMiddleware } from 'litebucket/middleware';

const db = openDatabase('myapp/primary');
const forward = createWriteForwardingMiddleware({
  prefix: 'myapp/primary',
  forwardSecret: process.env.LITEBUCKET_FORWARD_SECRET,
});

http.createServer((req, res) => {
  forward(req, res, () => {
    // Runs on the primary for writes, and locally on any replica for reads
    if (req.method === 'POST') {
      db.prepare('INSERT INTO items (name) VALUES (?)').run('hello');
      res.end('ok');
    } else {
      res.end(JSON.stringify(db.prepare('SELECT * FROM items').all()));
    }
  });
}).listen(3000);
```

For Hono, Cloudflare Workers-style Fetch handlers, or Fastify Web Fetch routers, use `createFetchWriteForwarding({ prefix, ... })`.
