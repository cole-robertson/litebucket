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
