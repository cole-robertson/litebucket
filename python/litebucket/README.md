# LiteBucket for Python

**Not on PyPI yet.** Download the wheel for your platform from the [latest release](https://github.com/cole-robertson/litebucket/releases/latest), then:

```sh
pip install ./litebucket-*.whl
```

Durable SQLite directly on S3 & Cloudflare R2 for Python 3.10+ (FastAPI, Django, AI agent sandboxes, scripts) — zero sidecar process, zero proxy, zero runtime dependencies.

**Known problem on a Mac: this package can't open a cloud database there** (`no such vfs: litebucket`). Develop with a local SQLite file. Local branches and the replicator work, if your Python can load SQLite extensions. Homebrew's can, Apple's `/usr/bin/python3` can't.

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

**When `commit()` raises, roll back, then run the whole transaction again.** `with conn:` rolls back by itself. In SQLAlchemy, `with Session(engine) as s, s.begin():` does too, but `with Session(engine) as s: ... s.commit()` does not: call `s.rollback()` there.

**Does another process write to the same database?** Then all of them must use the write lease. Ruby and Laravel do by default, Python doesn't: `litebucket.open_database("myapp/primary", write_lease=True)`, or `LITEBUCKET_WRITE_LEASE=1`. Otherwise commits can be lost without an error. [What exactly happens](https://github.com/cole-robertson/litebucket/blob/main/docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease)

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

## Persistent Disk Mode (Gear 1 WAL Replicator)

The replicator runs in a small process of its own, `litebucket-worker`, and ends with your app. It never opens your database inside your app's process, because SQLite's locks would not survive that. If it dies, it is started again, and the status counts that in `worker_restarts`.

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
