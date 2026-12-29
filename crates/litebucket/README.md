# LiteBucket CLI (`litebucket`)

**Durable SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage.**

One static binary for both persistent VPS/Kamal WAL replication (`litebucket replicate`) and ephemeral cloud operations (`doctor`, `push`, `pull`, `inspect`, `history`, `sql`, `restore`, `rekey`, `clone`, `shred`).

Docs: [https://litebucket.dev](https://litebucket.dev)

## Install

Prebuilt binaries (Linux `x86_64`/`aarch64` & macOS `arm64`/`x86_64`):

```bash
curl -fsSL https://raw.githubusercontent.com/cole-robertson/litebucket/main/scripts/install.sh | sh
```

Or build from source:

```bash
cargo install litebucket
```

## Quick Start (3 Env Vars)

```bash
export LITEBUCKET_BUCKET=my-app-sqlite
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
# Optional: AWS_ENDPOINT_URL (for Cloudflare R2 / MinIO), AWS_REGION (default us-east-1)

# Verify bucket access, 412 CAS fencing, Range GETs, and RTT
litebucket doctor

# Replicate local storage/production.sqlite3 + storage/tenants/*.sqlite3 (1s sync)
litebucket replicate /rails/storage

# Run an app in Cloud VFS mode with fenced lease handoff (sets DATABASE_URL=litebucket://<prefix>)
# A local file next to it needs file: and ?vfs=unix: ATTACH 'file:/data/import.db?vfs=unix' AS x, VACUUM INTO 'file:/data/copy.db?vfs=unix'.
# With v0.8.1 and older, never leave them out: ATTACH '/data/import.db' opens your production database there, and a DELETE empties it.
# More: https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md
# If the bucket is away for more than about 2.5 seconds, it usually kills your app, also with a single server. Commits that said OK shortly before or
# during that time are lost then. With LITEBUCKET_SYNC_MODE=strict, a COMMIT only says OK once it's in the bucket, so none is lost
litebucket run -- ./your-app

# Push, inspect, time-travel query, and pull/restore
litebucket push --prefix prod/main ./database.sqlite
litebucket inspect --prefix prod/main
litebucket sql --prefix prod/main --at=-10m "SELECT COUNT(*) FROM users"
litebucket pull --prefix prod/main --at=-10m -o restored.sqlite3
```

> **How far back a restore reaches:** through the whole retention period: `LITEBUCKET_RETAIN_HOURS` (7 days by default) with `replicate`, and the last 32 commits in the Cloud VFS unless you set more. Older commits are merged into one point per 5 minutes, and later into one per hour. `litebucket history` lists what is left. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. After an upgrade from v0.8.1 or older, the period fills up from then on: what the older version has deleted doesn't come back. If an older version writes to the bucket again, it shortens the period again. For states older than that, keep copies made with `litebucket pull`.

## License

MIT
