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

# Replicate local storage/production.sqlite3 + storage/tenants/*.sqlite3 (1s sync, 7d PITR)
litebucket replicate /rails/storage

# Run an app in Cloud VFS mode with fenced lease handoff (sets DATABASE_URL=litebucket://<prefix>)
litebucket run -- ./your-app

# Push, inspect, time-travel query, and pull/restore
litebucket push --prefix prod/main ./database.sqlite
litebucket inspect --prefix prod/main
litebucket sql --prefix prod/main --at=-10m "SELECT COUNT(*) FROM users"
litebucket pull --prefix prod/main --at=-1h -o restored.sqlite3
```

## License

MIT
