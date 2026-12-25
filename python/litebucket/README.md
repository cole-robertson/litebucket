# LiteBucket for Python (`pip install litebucket`)

Durable SQLite directly on S3 & Cloudflare R2 for Python 3.10+ (FastAPI, Django, AI agent sandboxes, scripts) — zero sidecar process, zero proxy, zero runtime dependencies.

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

### How current is a read?

A read can be up to about 500 ms behind a commit made by **another process**: another replica, or another worker process of the same app. Commits made in your own process show up at once, on every connection. A write always looks for newer commits before it starts.

- `refresh_ms=0` checks S3 before every read. Reads are then always current, but each `SELECT` outside a transaction waits for one S3 request (about 40 ms from a nearby region) and is billed as one LIST.
- A larger `refresh_ms`, or `LITEBUCKET_REFRESH_MS`, asks less often.
- If you read and then write in one transaction while other processes also write, start it with `BEGIN IMMEDIATE`. After a plain `BEGIN`, the write can fail with `database is locked` because the read was behind, and you have to run the transaction again. That connection then checks S3 before every read until the other process has been quiet for 5 s.
- With `write_lease=1`, a process that doesn't hold the lease refreshes in the background. It slows down to once every 4 s while nothing changes and stops after 30 s without a query, so the first read after that can be older.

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

## FastAPI / Starlette Horizontal Write-Forwarding Middleware

```python
from fastapi import FastAPI
from litebucket.middleware import WriteForwardingMiddleware

app = FastAPI()
app.add_middleware(WriteForwardingMiddleware, prefix="myapp/primary")
```

## Persistent Disk Mode (In-Process Gear 1 WAL Replicator)

```python
import sqlite3
import litebucket

conn = sqlite3.connect("/data/app.sqlite3")
conn.execute("PRAGMA journal_mode = WAL")

with litebucket.start_replicator({"dbs": [{"path": "/data/app.sqlite3", "prefix": "myapp/primary"}]}):
    conn.execute("INSERT INTO events (body) VALUES ('durable')")
    conn.commit()
# Exiting the context manager runs a zero-RPO final WAL drain automatically!
```
