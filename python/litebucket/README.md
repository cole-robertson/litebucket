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

### Django

```python
from litebucket.adapters import django_database_config

DATABASES = {"default": django_database_config("myapp/primary", sync="strict")}
```

A strict database keeps one connection open per server thread (`CONN_MAX_AGE: None`). Reopening it for every request takes several S3 round trips. `runserver` and ASGI servers use a new thread for each request and gain nothing from this, so set `CONN_MAX_AGE` to 0 there. A batched database always closes after each request: that is what flushes its writes and shows it the writes of other worker processes.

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
