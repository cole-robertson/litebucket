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

### How current is a read?

A read can be up to about 500 ms behind a commit made by **another process**: another replica, or another worker process of the same app. Commits made in your own process, worker threads included, show up at once on every connection. A write always looks for newer commits before it starts.

- `refreshMs: 0` checks S3 before every read. Reads are then always current, but each `SELECT` outside a transaction blocks the event loop for one S3 request (about 40 ms from a nearby region) and is billed as one LIST.
- A larger `refreshMs`, or `LITEBUCKET_REFRESH_MS`, asks less often.
- If you read and then write in one transaction while other processes also write, start it with `BEGIN IMMEDIATE`. After a plain `BEGIN`, the write can fail with `database is locked` because the read was behind, and you have to run the transaction again. That connection then checks S3 before every read until the other process has been quiet for 5 s.
- With `writeLease: true`, a process that doesn't hold the lease refreshes in the background. It slows down to once every 4 s while nothing changes and stops after 30 s without a query, so the first read after that can be older.
- `openDatabase` waits up to 5 s for a busy database. If you pass `databaseUri(...)` to `new DatabaseSync()` yourself, set its `timeout` option too.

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

## Persistent Disk Mode (In-Process WAL Replicator, Zero Sidecar)

```js
import { DatabaseSync } from 'node:sqlite';
import { startReplicator } from 'litebucket';

const db = new DatabaseSync('/data/app.sqlite3');
db.exec('PRAGMA journal_mode = WAL');

const rep = startReplicator({
  dbs: [{ path: '/data/app.sqlite3', prefix: 'myapp/primary' }],
  interval_ms: 1000,
});

// ... run your app ...

// Graceful SIGTERM drain (RPO = 0)
rep.stop();
```

## Multi-Replica Write-Forwarding Middleware (Express / Node `http` & Hono / Fetch)

Serve reads locally from the in-process S3-FIFO L1 cache (~1 µs) on every replica, automatically forward `POST`/`PUT`/`PATCH`/`DELETE` requests to the active lease holder, stamp HMAC-signed `_lb_txid` read-your-writes cookies, and fail over with zero 502s if the primary crashes:

```js
import http from 'node:http';
import { openDatabase } from 'litebucket';
import { createWriteForwardingMiddleware } from 'litebucket/middleware';

const db = openDatabase('myapp/primary');
const forward = createWriteForwardingMiddleware({
  prefix: 'myapp/primary',
  advertiseAddr: process.env.LITEBUCKET_ADVERTISE_ADDR,
  secret: process.env.LITEBUCKET_FORWARD_SECRET,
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
