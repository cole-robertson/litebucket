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
litebucket run -- ./your-app

# Push, inspect, time-travel query, and pull/restore
litebucket push --prefix prod/main ./database.sqlite
litebucket inspect --prefix prod/main
litebucket sql --prefix prod/main --at=-10m "SELECT COUNT(*) FROM users"
litebucket pull --prefix prod/main --at=-10m -o restored.sqlite3
```

> **Known problem: a restore usually reaches back only to the last compaction.** `replicate` compacts after 64 uploads, the Cloud VFS after 16 commits. In a test of 12 days with the default 7 days of retention, a database with a write every two minutes could go back 1.5 hours at most, and one with a write every hour 32 hours at most. Older points are still listed, but restoring them stops with an error; none gave wrong data. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. The newest state is not affected. If you need older states, keep regular copies made with `litebucket pull`, and check them.

## License

MIT
