# LiteBucket for Python

**Not on PyPI yet.** Download the wheel for your platform from the [latest release](https://github.com/cole-robertson/litebucket/releases/latest), then:

```sh
pip install ./litebucket-*.whl
```

Durable SQLite directly on S3 & Cloudflare R2 for Python 3.9+ (FastAPI, Django, AI agent sandboxes, scripts) — zero sidecar process, zero proxy, zero runtime dependencies.

On a Mac, use a Python that can load SQLite extensions. Homebrew's can, Apple's `/usr/bin/python3` can't.

## Cloud VFS Mode (Zero Local Disk)

```python
import litebucket

# Uses LITEBUCKET_BUCKET + AWS_ACCESS_KEY_ID + AWS_SECRET_ACCESS_KEY (or ECS/EKS IRSA/IMDSv2!)
conn = litebucket.open_database("myapp/primary", sync="strict")
conn.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)")
conn.execute("INSERT INTO items (name) VALUES (?)", ("hello",))
conn.commit()

# Instant 1-PUT virtual Copy-on-Write branch (ideal for AI agent sandboxes & PR previews!)
litebucket.branch("myapp/primary", "myapp/agent-run-42")
```

**When `commit()` raises, roll back, and look whether the transaction was saved before you run it again.** After `disk I/O error`, that happens; after `database is locked`, very rarely. [An example](#disk-io-error-after-a-commit). `with conn:` rolls back by itself. In SQLAlchemy, `with Session(engine) as s, s.begin():` does too, but `with Session(engine) as s: ... s.commit()` does not: call `s.rollback()` there.

**After any error from the bucket inside a transaction, call `rollback()`, ignore its error, and run the whole transaction again.** With `autocommit=False`, close the connection instead, and open a new one. A statement needed something from the bucket and didn't get it: it mostly says `interrupted` or `disk I/O error`, and `litebucket.last_error()` says why. If `commit()` itself raises, look first, as above. **If your app goes on all the same:** after `disk I/O error`, what you wrote before it is gone, what you write after it is saved by itself, and `commit()` says OK. After `interrupted` from a query, the transaction is still open, with everything that you wrote before it. Up to v0.8.3, every query says `disk I/O error`. In newer versions, mostly these do: a statement that writes, **a full-text search,** a query in an R-Tree, a query beside another one that is still open (also an `INSERT … RETURNING` that is half read), SQL that a function of yours runs during a query, and often a query after a write to an R-Tree or a full-text table in the same transaction.

**If a write to a full-text table (FTS5) says `disk I/O error`, the connection's next write can damage the full-text index,** unless your SQLite is 3.55.0 or newer. So close the connection, and then open a new one. The old one must not write any more, also not later from a pool. Up to v0.8.3, that can happen after every such error. In newer versions, only **while another query is still open on the same connection,** after a full disk, and in a database with pages below 4,096 bytes (`PRAGMA page_size`). But the error looks the same in all of them. A damaged index has empty ranks, and later each `DELETE` and `UPDATE` in that table says `database disk image is malformed`. For a table `docs`, `INSERT INTO docs(docs, rank) VALUES ('integrity-check', 1)` finds it, and `INSERT INTO docs(docs) VALUES ('rebuild')` repairs it.

**Read all rows before you write to a full-text table,** with `.fetchall()`, `.all()` or `list(…)`, if your SQLite is older than 3.55.0 (`sqlite3.sqlite_version`). In `for row in db.execute(…)`, the query stays open until its last row. That's also so in peewee's `for x in Model.select()`, Django's `.iterator()` with more than 2,000 rows, SQLAlchemy Core's `for row in conn.execute(…)`, and with `yield_per`. If a write inside such a loop fails because of the bucket, it can damage the index: with SQLite 3.54.1, that happened after 16 of 86 such failures in our test, and after none if all rows were read first. How to find and repair that is in the paragraph above. **Up to v0.8.3, reading them first doesn't help.** There, only a new connection after the error does. Django's ordinary loop and SQLAlchemy's ORM read all rows first by themselves.

**`sync="strict"`, the default, asks the bucket before every query,** so each one shows the newest commit. **Only while the bucket doesn't answer, it can be an older one:** then a query shows the last version that this process has seen, without an error or a message. If the bucket answers with errors such as a 503, that takes less than a second, and about two minutes if it's silent. With `shared=1`, old rows can still come for about 2.5 seconds after the outage, if the connections read without a pause. If a query needs a page from the bucket while it doesn't answer, it can end with `disk I/O error`, or in a transaction with `interrupted`. Nothing that has been saved is lost by that: run it again later, and if it was in a transaction, all of that. A commit on top of an older version is refused, except after a compaction without the write lease, see below.

Asking costs a LIST for each query: about 430,000 a day for an app with 5 queries a second, or roughly 65 dollars a month at 5 dollars a million. An app that nobody uses makes none. With `refresh_ms=500`, it looks every 500 ms at most, about 145,000 times a day. Then an answer can be half a second old, and up to about 5 seconds in an app that is rarely used.

**`merge_branch` and `promote_branch` belong into a job of their own, or the command line, not into a request.** If a server has the write lease of the target, they wait for it first: usually less than half a second, and 2 seconds at most. Then they raise a `RuntimeError`, and nothing has changed, so you can call them again. **End your own transactions on the target first:** while one is open, the first call fails like that. A second one gets through, and then that transaction can't be saved any more: its `COMMIT` fails. After a server was killed, the first call can fail like that, and one a few seconds later works. While the bucket doesn't answer at all, a call can take longer than 2 seconds, up to the time limit of its requests. In `async` code, use `asyncio.to_thread`: otherwise the whole event loop waits.

**Don't set `PRAGMA locking_mode = EXCLUSIVE` on a database in the bucket.** Such a connection never sees what other servers write. After their first commit, or if the answer to one of its own uploads gets lost, each `COMMIT` says `database is locked`, also if you have only one server. `PRAGMA locking_mode = NORMAL` and one query get it out. For faster reads, use `refresh_ms=500` as above, or set `LITEBUCKET_REFRESH_MS=500`.

**Does another process write to the same database?** Then all of them must use the write lease. Ruby and Laravel do by default, Python doesn't: `litebucket.open_database("myapp/primary", write_lease=True)`, or `LITEBUCKET_WRITE_LEASE=1`. This also goes for strict mode, if anything compacts the database (`compact_every`, `litebucket compact`). Otherwise commits can be lost without an error. [What exactly happens](https://github.com/cole-robertson/litebucket/blob/main/docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease)

**Only if your app uses SQLite's shared cache (`cache=shared`, the flag `SQLITE_OPEN_SHAREDCACHE` or `sqlite3_enable_shared_cache`) and has several databases under one name in one process:** the name is the part before the `?`, as in `file:main?prefix=tenants/1` and `file:main?prefix=tenants/2`. Write `cache=shared` into every address, or give each database a name of its own (`open_database("tenants/1")` does that). A connection that turns the shared cache on in another way, with the flag or the function, can read and write another one's database, and if both ways are mixed, the app can nearly stand still. Otherwise, there's nothing to do. Up to v0.8.1, `cache=shared` in every address doesn't help: give each database a name of its own. **Don't `ATTACH` a file that other threads of the same process open with a shared cache:** SQLite itself can then tell them "no such table" until all of them have closed it. Nothing is lost.

**Several connections in one process, strict mode and the write lease:** set `LITEBUCKET_SHARED_POOL=1`, or `shared=1` in the URI. Then they share one lease. Without it, each connection has a lease of its own, and commits nearly stand still or fail with `database is locked`.

**In batched mode, or with `shared=1`, read a `SELECT` to its end or close its cursor.** After a `break`, an error in the loop or a `fetchone()`, a cursor that you keep holds a read lock, and no other connection of the process can save: `database is locked`. `db.execute(…).fetchone()` is fine, because Python closes that cursor at once.

**A local file in `ATTACH` or `VACUUM INTO` needs `file:` in front and `?vfs=unix`:** `ATTACH 'file:/data/import.db?vfs=unix' AS x`, `VACUUM INTO 'file:/data/copy.db?vfs=unix'`. Without them, a name that looks like a file is refused. **Up to v0.8.1, it isn't:** it opens a database in the bucket, or even your production database, and a `DELETE` meant for the file empties it. [How to attach files and other databases](https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md).

**Don't copy a cloud database with `conn.serialize()`.** If SQLite can't read a page, it fills it with zeros and says OK. The copy looks fine at first, also after `deserialize()`, until somebody reads that page. `conn.backup()` and `VACUUM INTO` stop with an error.

**On a Linux server, set `MALLOC_ARENA_MAX=2` before the process starts,** for example with `ENV MALLOC_ARENA_MAX=2` in the Dockerfile or `Environment=MALLOC_ARENA_MAX=2` in systemd. Otherwise, glibc's malloc keeps most of the memory that LiteBucket gives back. In our test, a Python app with 31 databases that were written to all the time had 1,000 MB instead of 300, and one with a single database 490 instead of 120. Commits were just as fast.

## `disk I/O error` after a `COMMIT`

This is about the bucket, not your disk: it didn't answer, or it said no. SQLite has no text of its own for that. `litebucket.last_error()` says more.

**The transaction may have been saved all the same.** Its upload can have arrived without an answer, or still arrive. So look whether the rows are there before you write them again, both in one transaction. For that, they need a key that you choose before the first try:

```python
import sqlite3
import uuid

import litebucket

db = litebucket.open_database("myapp/primary", sync="strict")
db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, total INTEGER)")

def save(order_id, total):
    with db:  # commits, or rolls back
        db.execute("BEGIN IMMEDIATE")
        if not db.execute("SELECT 1 FROM orders WHERE id = ?", (order_id,)).fetchone():
            db.execute("INSERT INTO orders VALUES (?, ?)", (order_id, total))

order_id = str(uuid.uuid4())
try:
    save(order_id, 4200)
except sqlite3.OperationalError as error:
    print(error, "|", litebucket.last_error())
    save(order_id, 4200)  # finds the order if it was saved
```

As long as the bucket is away, the second try fails as well. In strict mode, a `COMMIT` can take minutes to fail if the bucket doesn't answer at all.

## Local overlays

Use an existing SQLite file or a `litebucket://prod/main` source with read-only credentials. Close the connection before changing save states or running another process.

```python
import sys
from contextlib import closing
from litebucket import OverlaySession, SpeculativeRunner

run = OverlaySession.create("agent.lbo", "app.sqlite3")
run.checkpoint("before")
with closing(run.connect()) as db, db:
    db.execute("CREATE TABLE experiment (id INTEGER PRIMARY KEY)")
print(run.diff())
run.rewind("before")
SpeculativeRunner(run).run(sys.executable, "job.py")
```

In the child, use `litebucket.open_database(os.environ["DATABASE_URL"])`. When `LITEBUCKET_SPECULATIVE=1`, queue effects in the transaction with `litebucket.adapters.defer_side_effect`. The runner does not intercept network calls.

## FastAPI: upload the last commits at shutdown

With `sync="batched"`, a commit says OK from memory and is uploaded a moment later. **If the process dies during a fault of the bucket, commits that said OK can be lost: with the write lease, up to about 10 seconds of them, and without it, everything since the fault began.** After 10 seconds, a line on stderr says how many commits wait. If you can't accept that, use `sync="strict"`. With the write lease, while another process writes to the same database, too, each commit is uploaded before it says OK. On `SIGTERM`, uvicorn ends with the signal itself, so nothing runs that Python or LiteBucket has registered for the end of the process. Flush in the app's lifespan, otherwise every deploy can lose the last commits:

```python
# main.py
from contextlib import asynccontextmanager

import litebucket
from fastapi import FastAPI


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = litebucket.open_database("myapp/primary", sync="batched", write_lease=True)
    with app.state.db as db:
        db.execute("CREATE TABLE IF NOT EXISTS notes (text TEXT)")
    yield
    # Stop your own threads that write first. What they commit after the flush is not covered by it.
    litebucket.flush_staged()  # after the last request, before uvicorn ends the process


app = FastAPI(lifespan=lifespan)


@app.post("/notes", status_code=201)
async def add_note(text: str):
    with app.state.db as db:
        db.execute("INSERT INTO notes VALUES (?)", (text,))
```

**Give the app 30 seconds to stop, not Docker's 10.** When it's stopped, it uploads what still waits. If the bucket doesn't answer just then, a try takes up to 30 seconds. In our tests with 10 seconds, up to 400 of 1,000 rows from the last 2.5 seconds were gone, and none with 30 if the bucket was back by then. **Keep the write lease on, as above:** only with it does an app that is stopped go on trying for 25 seconds after an error such as a 503. Without it, it gives up after about two seconds, and what still waits is lost. With Docker, that's `--stop-timeout 30`, and with Compose `stop_grace_period: 30s`. With Kamal, give the `web` role `stop-timeout: 30` under `options:` in `config/deploy.yml`. It counts for the containers that are started from then on.

```sh
uvicorn main:app
```

The same file works under gunicorn, with uvicorn's worker (`pip install gunicorn uvicorn-worker`):

```sh
gunicorn main:app -k uvicorn_worker.UvicornWorker
```

**With several workers (`-w 2`), a page can be a little older than what another worker has just saved.** With `sync="batched"`, a query starts a look for new commits every 500 ms at most, and the next one has them. Another number goes into `refresh_ms`. With `refresh_ms=0`, nobody looks, and a worker that only reads never sees what the others save. **Up to v0.8.2, that's what `sync="batched"` does without `refresh_ms`,** so write `refresh_ms=500` there. If each page has to show the newest commit, use `sync="strict"`: then every query looks first.

gunicorn's own workers (`sync`, `gthread`) end normally and don't need the line. `sync="strict"`, the default, doesn't either: there a commit says OK only once it is in the bucket.

## `gunicorn --preload` and other forks

A forked process has to open its own connections: one from before the fork raises an error there.

**Don't use the database in threads of the master process before it forks.** If one of them is inside SQLite at that moment, SQLite's memory lock stays locked in the child, and its first query waits forever. That's the same without LiteBucket. The master's main thread may use it, for example for migrations.

**On a Mac, that one mustn't use it before the fork, either.** Otherwise the child dies of signal 5 as soon as its first thread uses a database in the bucket. New threads of the child aren't hit. `multiprocessing` doesn't fork there, unless you tell it to.

## FastAPI / Starlette Horizontal Write-Forwarding Middleware

```python
from fastapi import FastAPI
from litebucket.middleware import WriteForwardingMiddleware

app = FastAPI()
app.add_middleware(WriteForwardingMiddleware, prefix="myapp/primary")
```

If the other server was reached but its answer is missing, the client gets a 502, or a 504 after `timeout_secs` (15 by default, and longer for a large body), because the write may already be done. **`timeout_secs` has to be longer than your app's slowest write.** Add this middleware after every other one that reads the body, so that it gets each request first. Otherwise, such a write ends in an error, or arrives empty if it came over HTTP/2 without a `content-length`. A forwarded body is in memory as a whole, so limit the size of uploads in front of it, for example in your proxy. `LITEBUCKET_ADVERTISE_ADDR` has to be the server's own address: with a load balancer in between, clients get its 503 for a dead server until the lease runs out.

## Persistent Disk Mode (Gear 1 WAL Replicator)

The replicator runs in a small process of its own, `litebucket-worker`, and ends with your app. It never opens your database inside your app's process, because SQLite's locks would not survive that. If it dies, it is started again, and the status counts that in `worker_restarts`.

An option without effect, for example a misspelled one, is named on stderr. `retain_hours` says how far back a restore reaches (7 days by default). After an upgrade from v0.8.1 or older, that period fills up from then on. `metrics_addr`, for example `127.0.0.1:9100`, opens `/ready`, `/healthz` and `/metrics` there: `/ready` says 503 if the last good pass was more than `max_lag_secs` ago (60 by default). `/metrics` has the names of all databases. With `LITEBUCKET_METRICS_TOKEN`, it needs `Authorization: Bearer <token>`.

The replicator refuses to upload a very small database (up to 64 pages, usually 256 KB) if its backup has at least 8 pages (usually 32 KB) and is more than four times as large. If the backup is a single upload, it also refuses a database of up to 16 pages that is only a little smaller. It says so on stderr every five minutes. **Then stop your app at once.** The replicator looks again at every pass. As soon as the database has grown past one of these limits, at 65 pages at the latest, it's uploaded and replaces the backup. A file that is replaced while the replicator runs isn't refused at all.

**If a smaller database takes the place of a backup, or one that was refused before, stderr says `THIS BACKUP IS BEING REPLACED`,** with the whole command that fetches the old state, and until when that works. That is 7 days by default, as `retain_hours` says. With 0, the next cleanup deletes it, so be quick. The line also comes if that is what you want, for example after a migration that makes the database less than half as large while the replicator is stopped.

**If the new database isn't smaller, the line says `looks like another database`,** as soon as almost none of the backup's pages are in it. It says nothing below 256 KB, because a few writes change every page there, nor for two databases that were made from the same template. And it can come for nothing: after `VACUUM`, or thousands of writes, in a restored copy while the replicator is stopped.

**It also comes if this server has an older state than the backup,** for example because the machine was put back to a snapshot, or an old server was started again. Then the command fetches the newer one. If you did that on purpose, that's fine. There is no line if somebody copies an older state that is at least half as large into the same file while the replicator is stopped. The old state still stays in the bucket for as long as `retain_hours` says.

**Do you copy databases here yourself, for example with `tar` or `cp`? Then start the replicator only once all files are there.** Otherwise the line can come for each of them, although nothing is wrong: as long as its `-wal` is missing, a young database looks like a new one.

If yours is the right one, upload only that one with the [`litebucket` program](https://github.com/cole-robertson/litebucket) (v0.8.3 or newer). Everything can keep running. The name in the bucket is the one in the message. If the backup is encrypted, that shell needs `LITEBUCKET_ENCRYPTION_KEY`, too. For a tenant with a key of its own, add `--tenant-key-id <id>`. If you have set `retain_hours`, add `--retain-hours` with the same number. If the database isn't refused any more, the command says so and uploads nothing:

```bash
litebucket replicate --once --force-overwrite --only-if-refused --db <file>=<name in the bucket>
```

**`"replace_larger_backup": True` counts for all databases and all tenants until the app ends, also for tenants that appear later: each new, empty one replaces its backup too.** After a lost disk, several are often refused at once.

```python
import sqlite3
import litebucket

dbs = [{"path": "/data/app.sqlite3", "prefix": "myapp/primary"}]
fetch_backup(dbs)  # on a new server, before anything opens the database: see below

conn = sqlite3.connect("/data/app.sqlite3")
conn.execute("PRAGMA journal_mode = WAL")

with litebucket.start_replicator({"dbs": dbs}):
    conn.execute("INSERT INTO events (body) VALUES ('durable')")
    conn.commit()
# Leaving the `with` block uploads the last changes.
```

A `SIGTERM` doesn't leave the `with` block. In a container, stop the replicator yourself when it comes, otherwise it ends together with your app: keep what `start_replicator` returns and call its `stop()`.

**Moving to a new server? Stop the app on the old one first, and upload what is left there.** Check that the database files are at the paths you give: a wrong path isn't an error, only a line on stderr (`NO BACKUP of …`). Then call `start_replicator` with your `dbs` and `once` once more, and wait until `status()` says `finished`. Go on only if `total_errors` is 0 and `active_databases` is the number of your databases. Never do that after the new server has started, and keep the old files until you have checked your data.

**On the new server, fetch the backup before your app opens the database.** Otherwise the app creates an empty one, and the replicator can upload it over your backup. Starting the replicator and waiting isn't enough: with an empty bucket, its status never says that it's done.

```python
import os, sys, time
import litebucket

def fetch_backup(dbs):
    """Call it before the app opens its database. Fetches what is missing here, if there is a backup of it."""
    missing = [db for db in dbs if not os.path.exists(db["path"])]
    if missing:
        run = litebucket.start_replicator({"dbs": missing, "once": True})
        while not run.status()["finished"]:
            time.sleep(0.1)
        end = run.stop()
        if end["total_errors"]:
            sys.exit(f"The backup could not be fetched: {end['last_error']}")
```

Call it first, with the same `dbs` as `start_replicator` gets later. If there is no backup yet, it just goes on. If the bucket can't be reached, the app doesn't start.
