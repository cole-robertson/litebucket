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

# Replicate local storage/production.sqlite3 + storage/tenants/*.sqlite3 (1s sync). With an app behind it: litebucket replicate /data -- ./your-app
litebucket replicate /rails/storage

# Run an app in Cloud VFS mode with fenced lease handoff (sets DATABASE_URL=litebucket://<prefix>). In a deploy, the new server
# waits until the old app has ended. The app gets the write lease of its database (LITEBUCKET_WRITE_LEASE=1), so don't turn it off
# with write_lease=0. After SIGTERM, the app has 9 s to end, and so has everything that it has started. Then the rest is killed
# A local file next to it needs file: and ?vfs=unix: ATTACH 'file:/data/import.db?vfs=unix' AS x, VACUUM INTO 'file:/data/copy.db?vfs=unix'.
# With v0.8.1 and older, never leave them out: ATTACH '/data/import.db' opens your production database there, and a DELETE empties it.
# More: https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md
# If the bucket can't be reached, the app goes on. If another server takes over meanwhile, commits that said OK in the last seconds before are lost.
# With LITEBUCKET_SYNC_MODE=strict, a COMMIT only says OK once it's in the bucket, so none is lost. Up to v0.8.3, `run` killed the app after 2.5 to 30 s
# without the bucket, also with a single server, and with it commits that had said OK.
# Several processes (`gunicorn -w 4`) take turns with the write lease, so each COMMIT is uploaded first: 2 rows a second in our test. Four threads in
# one process saved 66. Up to v0.8.3, four processes lost a third of what had said OK, also with a healthy bucket.
# With more than about 0.5 s per request to the bucket, each COMMIT is uploaded first, too: about 70 rows in 30 s instead of 515 in our test.
# Each database that the app has written to renews its write lease, also while nobody uses it: about 1.2 GET and 0.4 PUT a second. For an app with
# 100 databases, that's 124 and 43. In our test, it was ready after 22 s instead of 7, and with 0.3 s per request not even after 4 minutes
litebucket run -- ./your-app

# Push, inspect, time-travel query, and pull/restore
litebucket push --prefix prod/main ./database.sqlite
litebucket inspect --prefix prod/main
litebucket sql --prefix prod/main --at=-10m "SELECT COUNT(*) FROM users"
litebucket pull --prefix prod/main --at=-10m -o restored.sqlite3
```

**SIGTERM has to reach `litebucket`, or rows that said OK can be missing in the bucket after a stop.** Behind `migrate &&` and in a start script, write `exec litebucket …`. In a systemd unit, set `KillMode=mixed`, or your app gets it twice. In an image of `php:apache`, and up to v0.8.3 also of `php-fpm` or nginx, set `STOPSIGNAL SIGTERM`. [Why, and what the last one costs](https://github.com/cole-robertson/litebucket/blob/main/README.md#sigterm-has-to-reach-litebucket)

> **How far back a restore reaches:** through the whole retention period: `LITEBUCKET_RETAIN_HOURS` (7 days by default) with `replicate`, and the last 32 commits in the Cloud VFS unless you set more. Older commits are merged into one point per 5 minutes, and later into one per hour. `litebucket history` lists what is left. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. After an upgrade from v0.8.1 or older, the period fills up from then on: what the older version has deleted doesn't come back. If an older version writes to the bucket again, it shortens the period again. For states older than that, keep copies made with `litebucket pull`.

## License

MIT
