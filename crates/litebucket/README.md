# LiteBucket

**Durable SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage.**

No Postgres server. No sidecar. No persistent disk required.

Docs: [https://litebucket.dev](https://litebucket.dev)

## Install the CLI

```bash
cargo install litebucket
```

## Quick Start

```bash
# Verify bucket access, 412 CAS fencing, Range GETs, and RTT
litebucket doctor

# Push an existing local SQLite database to your bucket
litebucket push --prefix prod/main ./database.sqlite

# Inspect health, chunks, PITR window, and active write lease
litebucket inspect --prefix prod/main

# Run a read-only point-in-time recovery query
litebucket sql --prefix prod/main --at "10m ago" "SELECT COUNT(*) FROM users"
```

## License

MIT
