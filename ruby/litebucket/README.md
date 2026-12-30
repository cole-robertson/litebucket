# litebucket (Ruby & Rails)

Durable SQLite on S3 & Cloudflare R2 — **3 env vars**, zero Dockerfile compilation, zero external sidecar images, with `If-None-Match: *` split-brain fencing, wall-clock 5-minute / 1-hour PITR rollup, dynamic multi-tenant discovery, and optional client-side AES-256-GCM encryption.

## Local overlays

An existing SQLite file works offline. For a remote source, pass `"litebucket://prod/main"` with read-only credentials. Use the block form to close the database before changing save states.

```ruby
require "litebucket"

run = LiteBucket::OverlaySession.create("agent.lbo", "app.sqlite3")
run.checkpoint("before")
run.open { |db| db.execute("CREATE TABLE experiment (id INTEGER PRIMARY KEY)") }
p run.diff
run.rewind("before")
LiteBucket::SpeculativeRunner.new(run).run("bin/rails", "runner", "Jobs.rebuild")
```

The Railtie reads the injected `DATABASE_URL` for the primary SQLite connection. Configure secondary databases separately. When `LITEBUCKET_SPECULATIVE=1`, queue effects with `LiteBucket.defer_side_effect` in the transaction. The runner does not intercept network calls.

## 3 Required Env Vars

```bash
LITEBUCKET_BUCKET=my-app-backups          # also reads AWS_BUCKET or LITESTREAM_REPLICA_BUCKET
AWS_ACCESS_KEY_ID=...                     # also reads LITESTREAM_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY=...                 # also reads LITESTREAM_SECRET_ACCESS_KEY
```

*(Using Cloudflare R2 or MinIO? Add `AWS_ENDPOINT_URL=https://<account>.r2.cloudflarestorage.com`. Already using `AWS_*` for SES/uploads/another account? Use `LITEBUCKET_ACCESS_KEY_ID`, `LITEBUCKET_SECRET_ACCESS_KEY`, `LITEBUCKET_ENDPOINT`, `LITEBUCKET_REGION` — `LITEBUCKET_*` always takes precedence over `AWS_*`. Want client-side encryption? Add `LITEBUCKET_ENCRYPTION_KEY`. Commits stay in the bucket for 7 days — override with `LITEBUCKET_RETAIN_HOURS`. How far back a restore reaches: see below.)*

---

## Single Server / Kamal VPS (Persistent Disk)

Drop-in Litestream replacement with zero Rails code changes, dynamic `storage/tenants/*.sqlite3` discovery (no reboot when onboarding new tenants), and `flock` zero-overlap Kamal deploy handoff.

1. Add the gem (keeps `web` and `job` untouched):

```ruby
# Gemfile
gem "litebucket", require: false
```

2. Add the replicator role in `config/deploy.yml`:

```yaml
volumes:
  - "app_storage:/rails/storage"

servers:
  web:
    hosts: [your-server-ip]
  replicator:
    hosts: [your-server-ip]
    cmd: bundle exec litebucket-replicate
```

That's it — `bundle exec litebucket-replicate` boots with zero Rails overhead (~32 MiB RAM), replicates `/rails/storage/production.sqlite3` + `/rails/storage/tenants/*.sqlite3` every 1s with 5m L1 / 1h L2 rollups, and drains cleanly on `SIGTERM`. The databases of Solid Queue, Solid Cache and Solid Cable are backed up as well if they have the names that Rails gives them, such as `production_queue.sqlite3`. **For a database with another name in that folder, there's no backup.** Stderr says so at every start, with the variables that you have to set.

**If you've written `bin/docker-entrypoint` yourself, it has to end with `exec "${@}"`,** as the one that Rails generates. Otherwise the replicator doesn't hear of a stop, and the newest rows are only on the server's disk until it starts again.

**So that somebody hears of it if the backup stands still,** let the replicator open a port. Off by default, and only the address you name is opened:

```yaml
  replicator:
    hosts: [your-server-ip]
    cmd: bundle exec litebucket-replicate --metrics-addr 127.0.0.1:9100
```

`/ready` says 200 as long as the last good pass was at most 60 seconds ago (`--max-lag-secs`), and 503 otherwise, for example if the bucket can't be reached and there is something to upload. Let your monitoring ask it, or cron on the server every minute:

```sh
docker exec "$(docker ps -q -f label=service=<your app> -f label=role=replicator | tail -1)" curl -fsS http://127.0.0.1:9100/ready || <tell somebody>
```

- **Don't use `/ready` as the container's health check in Kamal, or every deploy fails:** the new replicator is only ready once the old one has ended, and Kamal ends the old one only once the new one is healthy. If you want a health check there, use `/healthz`: it says 200 while the new one waits. Without one, Kamal's deploy works as before.
- `/ready` also says 503 if one of your databases can't be uploaded, or if nobody can restore its backup any more. The databases in `storage/tenants` are different: one that fails alone leaves `/ready` at 200, so that one customer can't set off the alarm for all. `/metrics` has `litebucket_wal_prefix_failing` and `litebucket_wal_prefix_broken` for each of them: tell somebody if one is 1.
- `/metrics` has the names of all databases, and so of your customers. With `LITEBUCKET_METRICS_TOKEN`, it needs `Authorization: Bearer <token>`.
- If the port is taken, the backup goes on, and stderr says so.

The replicator refuses to upload a very small database (up to 64 pages, usually 256 KB) if its backup has at least 8 pages (usually 32 KB) and is more than four times as large. If the backup is a single upload, it also refuses a database of up to 16 pages that is only a little smaller. It says so on stderr every five minutes. **Then stop it and your app at once.** The replicator looks again at every pass. As soon as the database has grown past one of these limits, at 65 pages at the latest, it's uploaded and replaces the backup. A file that is replaced while the replicator runs isn't refused at all.

**If a smaller database takes the place of a backup, or one that was refused before, stderr says `THIS BACKUP IS BEING REPLACED`,** with the whole command that fetches the old state, and until when that works. That is 7 days by default, as `retain_hours` says. With 0, the next cleanup deletes it, so be quick. The line also comes if that is what you want, for example after a migration that makes the database less than half as large while the replicator is stopped.

**If the new database isn't smaller, the line says `looks like another database`,** as soon as almost none of the backup's pages are in it. It says nothing below 256 KB, because a few writes change every page there, nor for two databases that were made from the same template. And it can come for nothing: after `VACUUM`, or thousands of writes, in a restored copy while the replicator is stopped.

**It also comes if this server has an older state than the backup,** for example because the machine was put back to a snapshot, or an old server was started again. Then the command fetches the newer one. If you did that on purpose, that's fine. There is no line if somebody copies an older state that is at least half as large into the same file while the replicator is stopped. The old state still stays in the bucket for as long as `retain_hours` says.

**Do you copy databases here yourself, for example with `tar` or `cp`? Then start the replicator only once all files are there.** Otherwise the line can come for each of them, although nothing is wrong: as long as its `-wal` is missing, a young database looks like a new one.

If yours is the right one, upload only that one with the [`litebucket` program](https://github.com/cole-robertson/litebucket) (v0.8.3 or newer). Everything can keep running. The name in the bucket is the one in the message. If the backup is encrypted, that shell needs `LITEBUCKET_ENCRYPTION_KEY`, too. For a tenant with a key of its own, add `--tenant-key-id <id>`. If you have set `retain_hours`, add `--retain-hours` with the same number. If the database isn't refused any more, the command says so and uploads nothing:

```bash
litebucket replicate --once --force-overwrite --only-if-refused --db <file>=<name in the bucket>
```

**A whole start of `litebucket-replicate` with `--force-overwrite` counts for all databases and all tenants until it ends, also for tenants that appear later: each new, empty one replaces its backup too.** After a lost disk, several are often refused at once.

**Customers without a backup:** in the bucket, the name of a customer can only have small letters, digits, `-` and `_`, 63 at most. So `storage/tenants/Acme.sqlite3` is in `litebucket/tenants/acme`, and `shop.example.com.sqlite3` has no place. Nor has a link, or the second one of two files with the same place, such as `Acme.sqlite3` next to `acme.sqlite3`. That one doesn't get the place by itself later either, also if the first file is deleted. If nobody needs that one's backup any more, the line says which note to delete, so that it can. For each such file, stderr says `NO BACKUP of …` with the reason, `--once` ends with 1, and `databases_left_out` in the replicator's status counts them. In a customer's folder, only one database is backed up. If there are more, stderr names them once, and `--once` still ends with 0, because that can be on purpose. Give each a place of its own, **and name everything else that's backed up now as well, with the place it has now.** Otherwise, the others lose their backup:

```bash
LITEBUCKET_TENANTS_DIR=storage/tenants \
LITEBUCKET_REPLICATE_DBS="storage/production.sqlite3=litebucket/production,storage/production_queue.sqlite3=litebucket/production_queue,storage/tenants/shop.example.com.sqlite3=litebucket/tenants/shop-example-com" \
  bundle exec litebucket-replicate
```

**Without containers, for example with Capistrano: give it the shared folder,** as in `bundle exec litebucket-replicate /var/www/app/shared/storage`, and restart it with each deploy. Without a path, it uses `./storage` in the release where it was started. Once that release is deleted, nothing is backed up any more, without a message. If the database file itself is a link (`linked_files`), it needs a version newer than v0.8.1: up to that one, the newest rows are missing, and copies can be damaged.

### Moving to a new server

**First stop the old server, or its last changes aren't in the backup that the new one fetches:**

1. Stop the app, then the replicator. With Kamal, `kamal app stop` does both.
2. Upload what is left. In the app's folder on the old server:

   ```sh
   [ -f storage/production.sqlite3 ] && bundle exec litebucket-replicate --once
   ```

   With Kamal, before you change the server in `config/deploy.yml`. It needs the `sh -c`, or only the first half runs in the container:

   ```sh
   kamal app exec --roles replicator "sh -c '[ -f storage/production.sqlite3 ] && bundle exec litebucket-replicate --once'"
   ```

   In a script, write `[ -f storage/production.sqlite3 ] || exit 1` on a line of its own instead of the `&&`. Otherwise the script goes on if the file is missing.

   Go on only if it ends with exit code 0. The replicator's last line, "drained & stopped", isn't enough: it also comes if the last upload failed.
3. Only then start the new server. **Don't run step 2 any more after that:** the two servers could replace each other's changes, without a message.
4. Keep the old server's files until you have checked your data on the new one, and don't start anything there again.

**On the new server, let the app fetch the backup before it creates its databases.** Kamal starts the replicator only after `web` is healthy. By then, `db:prepare` has created empty databases, and the replicator uploads them over your backup. It only refuses that for a tiny new database (up to 256 KB) and a backup of at least 32 KB that is much larger, and only as long as both stay true. A new Rails app with its tables is usually larger than 256 KB. From v0.8.2 on, the old server's last state can then still be fetched for 7 days. With older versions, it's gone for good after 64 uploads if the old server had been running for more than a week.

Put this into `bin/docker-entrypoint`, directly before `./bin/rails db:prepare`:

```sh
  # New server: fetch the backup first. Otherwise db:prepare creates empty databases, and they replace it.
  until bundle exec ruby -rlitebucket -e 'exit %w[production production_queue production_cache production_cable].all? { |db| File.exist?("storage/#{db}.sqlite3") || !LiteBucket.prefix_exists?("litebucket/#{db}") }'; do
    bundle exec litebucket-replicate --once
  done
```

The app only starts if each database is there or has no backup yet. If the bucket can't be reached, the container stops and says why. In an ordinary deploy, the files are there, and `web` doesn't ask the bucket at all.

- **`web` needs the keys too:** `LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, for R2 or MinIO also `AWS_ENDPOINT_URL`, and `LITEBUCKET_ENCRYPTION_KEY` if you use it. In `config/deploy.yml`, put them under the `env:` that all roles share.
- **Change the names in it** if your databases have others, or if you set `LITEBUCKET_PREFIX_ROOT` (`litebucket` by default).
- **Raise `deploy_timeout` in `config/deploy.yml` before you move.** Kamal gives `web` 30 seconds, and fetching a large backup counts towards that.
- **Databases in `storage/tenants/` aren't fetched.** Fetch them by hand, before the replicator starts:

  ```sh
  LITEBUCKET_REPLICATE_DBS="storage/tenants/a.sqlite3=litebucket/tenants/a,storage/tenants/b.sqlite3=litebucket/tenants/b" \
    bundle exec litebucket-replicate --once --lock-file /tmp/tenants.lock
  ```

---

## Ephemeral / Multi-Pod Cloud (No Persistent Disk)

When deploying to ephemeral containers without a persistent volume (Laravel Cloud, Fly, Cloud Run, Render, DigitalOcean App Platform, Kubernetes), set `DATABASE_URL=litebucket://myapp/primary`. LiteBucket then opens the databases directly in the bucket, inside your app's process:

1. Add the gem:

```ruby
# Gemfile
gem "litebucket"
```

2. Leave `config/database.yml` as it is: with `DATABASE_URL`, the gem keeps all four databases of a new Rails app in the bucket, `myapp/primary`, `myapp/queue`, `myapp/cache` and `myapp/cable`. Or write them down yourself:

```yaml
production:
  primary:
    <<: *default
    database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>
  cache:
    <<: *default
    database: <%= LiteBucket.cache_database_uri_from_env("myapp/cache") %>
    migrations_paths: db/cache_migrate
  queue:
    <<: *default
    database: <%= LiteBucket.queue_database_uri_from_env("myapp/queue") %>
    migrations_paths: db/queue_migrate
  cable:
    <<: *default
    database: <%= LiteBucket.cable_database_uri_from_env("myapp/cable") %>
    migrations_paths: db/cable_migrate
```

**Set `DATABASE_URL` in both cases.** With it, the app doesn't start if the bucket's name is missing. With `config/database.yml` alone, it starts without a message and writes to files inside the container, which are lost with it. If the app stops with `unable to open database file`, check the two keys.

With Kamal, add the three names from above under `env: secret:` in `config/deploy.yml`, and lines like `AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID` in `.kamal/secrets` (that file is in Git, so no real values). `DATABASE_URL` and `AWS_ENDPOINT_URL` go under `env: clear:`.

The generated `bin/docker-entrypoint` creates the tables at the first start. If your host starts the app with anything else than `./bin/rails server`, run `bin/rails db:prepare` before it.

**Without the Dockerfile that Rails 8.1 generates, set `MALLOC_ARENA_MAX=2` for the server's process, or use jemalloc,** as that Dockerfile does. Otherwise, glibc's malloc keeps most of the memory that LiteBucket gives back. In our test, a Python app with 31 databases that were written to all the time had 1,000 MB instead of 300, and one with a single database 490 instead of 120. Commits were just as fast.

**Run Solid Queue inside the web server, in a single Puma process.** A new Rails app starts it in processes of its own, also with `bin/jobs`, and with the queue in the bucket they keep waiting for each other. In our tests, that was 2.2 orders a second with one job each, and 68 inside Puma (20 ms per request to the bucket). It's [one change in `config/puma.rb`](#solid-queue-with-its-database-in-the-bucket).

**More than one server?** Set `LITEBUCKET_ADVERTISE_ADDR` on each of them, to the address where the others reach it, for example `http://10.0.1.42:3000`. Then writes go to the process that has the write lease, and whoever has just saved something sees it on the next page, whichever server answers. **Without it, that page can come from a server that doesn't know the change yet.**

Both modes read and write the **exact same S3 LTX1 bucket format**, so you can restore, inspect, or move between a VPS and ephemeral cloud with zero migration.

**Only if your app uses SQLite's shared cache (`cache=shared`, the flag `SQLITE_OPEN_SHAREDCACHE` or `sqlite3_enable_shared_cache`) and has several databases under one name in one process:** the name is the part before the `?`, as in `file:main?prefix=tenants/1` and `file:main?prefix=tenants/2`. Write `cache=shared` into every address, or give each database a name of its own (`LiteBucket.database_uri("tenants/1")` does that). A connection that turns the shared cache on in another way, with the flag or the function, can read and write another one's database, and if both ways are mixed, the app can nearly stand still. Otherwise, there's nothing to do. Up to v0.8.1, `cache=shared` in every address doesn't help: give each database a name of its own. **Don't `ATTACH` a file that other threads of the same process open with a shared cache:** SQLite itself can then tell them "no such table" until all of them have closed it. Nothing is lost.

**Batched mode, the gem's default, answers before the commit is in the bucket.** If the process is killed, or paused for more than a few seconds while another one takes over, its last commits can be lost. Your app only hears of it when it flushes. If the bucket has a fault at that moment, that is up to about 10 seconds of commits that said OK: after that, `COMMIT` gives an error until uploads work again, and a line on stderr says how many commits wait. While another process writes to the same database, too, for example Solid Queue's, each commit is uploaded before it says OK, so it takes as long as an upload. For writes that must not be lost, use `LiteBucket.with_durable_commit { … }` or `sync: :strict`. **With `sync: :strict` and several threads or connections in one process, set `LITEBUCKET_SHARED_POOL=1` too** (or `shared: true`): without it, commits nearly stand still.

**Give the app 30 seconds to stop, not Docker's 10.** When it's stopped, it uploads what still waits. If the bucket doesn't answer just then, a try takes up to 30 seconds. In our tests with 10 seconds, up to 400 of 1,000 rows from the last 2.5 seconds were gone, and none with 30 if the bucket was back by then. With Docker, that's `--stop-timeout 30`, and with Compose `stop_grace_period: 30s`. With Kamal, give the `web` role `stop-timeout: 30` under `options:` in `config/deploy.yml`. It counts for the containers that are started from then on.

If `with_durable_commit` raises an error during an outage of the bucket, the row is still there and gets uploaded later. Don't simply write it again: look first whether it's there, or use a unique key. `LiteBucket::LostCommitError` means that another process took over and the commit is gone; look there too, because in rare cases it isn't. Look and write in one transaction that starts with `BEGIN IMMEDIATE`, and if it fails, start again with the look: very rarely, the lost commit only arrives after you have looked, and the row would then be there twice.

**After any error from the bucket inside a `transaction` block, let it leave the outermost block, and run the whole block again.** With a `BEGIN` of your own, run `ROLLBACK`, ignore its error, and run the whole transaction again. A statement needed something from the bucket and didn't get it: it mostly says `SQLite3::InterruptException: interrupted` or `SQLite3::IOException: disk I/O error`, and `LiteBucket.last_error` says why. In Rails, both are an `ActiveRecord::StatementInvalid`. If the `COMMIT` itself fails, look first, as below. **If your app rescues the error inside the block and goes on all the same:** after `disk I/O error`, what was written before it is gone, and what is written after it is saved by itself. After `interrupted` from a query, the transaction is still open, with everything that was written before it. Up to v0.8.3, every query says `disk I/O error`. In newer versions, mostly these do: a statement that writes, **a full-text search,** a query in an R-Tree, a query beside another one that is still open (also an `INSERT … RETURNING` that is half read), SQL that a function of yours runs during a query, and often a query after a write to an R-Tree or a full-text table in the same transaction.

**If a write to a full-text table (FTS5) says `disk I/O error`, the connection's next write can damage the full-text index,** unless your SQLite is 3.55.0 or newer. So close the connection, and then open a new one. The old one must not write any more, also not later from a pool. Up to v0.8.3, that can happen after every such error. In newer versions, only **while another query is still open on the same connection,** after a full disk, and in a database with pages below 4,096 bytes (`PRAGMA page_size`). But the error looks the same in all of them. A damaged index has empty ranks, and later each `DELETE` and `UPDATE` in that table says `database disk image is malformed`. For a table `docs`, `INSERT INTO docs(docs, rank) VALUES ('integrity-check', 1)` finds it, and `INSERT INTO docs(docs) VALUES ('rebuild')` repairs it.

**Read all rows before you write to a full-text table,** if your SQLite is older than 3.55.0 (`SQLite3::SQLITE_LOADED_VERSION`). **In Rails, `each` and `find_each` do that by themselves.** In the `sqlite3` gem's `db.execute(sql) { |row| … }` and in Sequel's `each`, the query stays open until its last row. Without a block, `db.execute(sql)` reads all rows first, and so does Sequel's `all`. If a write inside such a loop fails because of the bucket, it can damage the index: with SQLite 3.54.1, that happened after 16 of 86 such failures in our test, and after none if all rows were read first. How to find and repair that is in the paragraph above. **Up to v0.8.3, reading them first doesn't help.** There, only a new connection after the error does.

**`SQLite3::IOException: disk I/O error` after a `COMMIT`** is about the bucket, not your disk: it didn't answer, or it said no. The transaction may have been saved all the same, so look here, too, before you write again. `LiteBucket.last_error` says more. Rails takes its records back: a new one is new again, and a changed one is changed. **Up to v0.8.3, with Rails up to 8.1, you see `cannot rollback - no transaction is active` instead, and Rails counts the records as saved:** the next `save` on them writes nothing, or changes a row that isn't there. So load them again there before you go on. After a `SELECT`, nothing that has been saved is lost: it needed a page from the bucket. Run it again once the bucket answers, and if it was in a transaction, all of that.

In Rails, that is one `transaction` block that looks and writes. If it fails, run the whole block again:

```ruby
Order.transaction do
  Order.find_by(uuid: uuid) || Order.create!(uuid: uuid, total: 42)
end
```

Rails 8 starts it with `BEGIN IMMEDIATE` by itself. With Rails 7.1 and 7.2, add `default_transaction_mode: immediate` to `config/database.yml`. It has to be the outermost `transaction`: one inside another only joins it. `with_durable_commit` opens this transaction for you: put the look and the write into its block.

**If a request is cut off in the middle of a long query** (`rack-timeout`, `Timeout`), the others go on. **Up to v0.8.3, nobody else in that process can save after that:** they get `database is locked`, until the same query runs again on that connection or Rails closes it, after five minutes without use. There, write `prepared_statements: false` into `config/database.yml`. Small queries then take about 4 µs longer (52,000 instead of 67,000 a second in our test), and in a whole app we couldn't measure a difference. A cursor that you open yourself (`raw_connection.query`) holds the same lock until you close it.

**A local file in `ATTACH` or `VACUUM INTO` needs `file:` in front and `?vfs=unix`:** `ATTACH 'file:/data/import.db?vfs=unix' AS x`, `VACUUM INTO 'file:/data/copy.db?vfs=unix'`. Without them, a name that looks like a file is refused. **Up to v0.8.1, it isn't:** it opens a database in the bucket, or even your production database, and a `DELETE` meant for the file empties it. [How to attach files and other databases](https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md).

**Don't set `PRAGMA locking_mode = EXCLUSIVE` on a database in the bucket.** Such a connection never sees what other servers write. After their first commit, or if the answer to one of its own uploads gets lost, each `COMMIT` says `database is locked`, also if you have only one server. `PRAGMA locking_mode = NORMAL` and one query get it out. It brings nothing here: the gem looks for new commits every 500 ms at most, not before every query.

**Ruby without Rails:** stop your own threads that write, and wait for them, before the process ends. A thread that is waiting for a locked database when the process stops can keep it from ending, with `sqlite3` older than 2.10.2 also without LiteBucket.

### Delete a customer's database

If each customer has a database of their own (`LiteBucket.tenanted_database_uri`), this deletes the files of one from the bucket, with the older states that LiteBucket could restore:

```ruby
LiteBucket.shred_tenant!("Acme")
```

- **Close the customer's connections first, in every process on every server, and make sure that nothing opens this name again.** Otherwise the customer comes back: an app that still has the database open writes all of the old rows into the bucket again, with the default settings after at most 16 more uploads. The deletion and those commits say OK, there is no message, and the name can be opened as before. If the database is larger than 16 MB, it can also be only a part of the rows. That can also happen right after closing, if the app is just compacting the database in the background. So if you aren't sure, or have to be certain, restart the app everywhere, and run `shred_tenant!` again.
- **The name counts exactly as your app opens it:** `Acme` and `acme` are two customers, for `tenant_exists?` as well. If your template isn't `tenants/%{tenant}/main`, add it: `template: "app/%{tenant}/db"`.
- **If it breaks off, run it again.** The next run deletes the rest.
- **If nothing is there, it raises `LiteBucket::TenantNotFoundError`:** the database was deleted already, or it was never there under this name.

**If you have to prove that the data is gone, don't use `tenant_exists?` for it.** It can say `false` while files of the customer are still there, for example after a deletion that broke off. Run `shred_tenant!` a second time with the same name, after the app has restarted everywhere: `TenantNotFoundError` then means that no file is left at this place.

**It doesn't delete these. Look for them yourself:**

- **Old versions of the files, if your bucket keeps them** (versioning). The deletion says OK, but everything can be brought back. Delete the old versions too, or let a lifecycle rule do it. In S3, `aws s3api list-object-versions --bucket <bucket> --prefix tenants/Acme/main/` must not list anything any more. If the bucket has a retention lock, the versions stay until it runs out.
- **Copies under other names:** clones, branches, files from `litebucket pull`, and backups or replicas of the whole bucket. **A branch can have all of the customer's rows itself, also without `copy: true`:** then `shred_tenant!` says OK, and the branch stays. If a branch still needs the customer's files, `shred_tenant!` raises an error and deletes nothing. So delete the customer's branches first.
- **The backup that `litebucket-replicate` makes of a local file.** It's in another place, with the name in small letters. Stop the replicator, delete the local file, and then run `LiteBucket.shred_tenant!("acme", template: "litebucket/tenants/%{tenant}")`. Before that, make sure that it isn't the backup of another customer whose name differs only in capitals.
- **The servers' disk cache, if you use `disk_cache_persistent`.** Pages of the customer stay in the files `l2-persist-*`, in `LITEBUCKET_DISK_CACHE_DIR` or in `litebucket-cache-<user id>` in the temp folder. All databases share these files. Stop the app on each server, delete them, and start it again: it only has to load the pages once more. Without this option, the cache goes when the process ends. After a crash or `kill -9`, it only goes when the next process opens a database.

A job that may be repeated:

```ruby
class DeleteCustomerJob < ApplicationJob
  discard_on(LiteBucket::TenantNotFoundError) { |_job, error| logger.error(error.message) }

  def perform(name) = LiteBucket.shred_tenant!(name)
end
```

**This job also ends quietly if the name is wrong,** and then the customer's data is still there. So it logs the error, and you should look at it.

### Servers that fork

Puma with several workers loads the app first and then forks, also without `preload_app!`. **Don't use the database in threads of the main process before that.** If one of them is waiting for a locked database at that moment, the new worker can hang for good: the `sqlite3` gem closes the inherited connections there, and SQLite still has one locked. That's the same without LiteBucket. With `preload_app! false`, each worker loads the app itself, and such threads start there.

**On a Mac, if the thread that forks has used a database in the bucket before, the child dies of signal 5 as soon as its first thread uses one, too.** New threads of the child aren't hit, such as the ones in which Puma answers requests.

### Solid Queue with its database in the bucket

Run it inside the web server, in a single Puma process. That needs Solid Queue 1.3.1 or newer (a new Rails app has it) and one change: in `config/puma.rb`, replace the line `plugin :solid_queue if ENV["SOLID_QUEUE_IN_PUMA"]` with

```ruby
if ENV["SOLID_QUEUE_IN_PUMA"]
  plugin :solid_queue
  solid_queue_mode :async
end
```

With Kamal, the generated `config/deploy.yml` already sets `SOLID_QUEUE_IN_PUMA`. Everywhere else, set `SOLID_QUEUE_IN_PUMA=true` yourself: without it, no job runs. **If you have `plugin :litebucket` in `config/puma.rb`, put it above these lines:** then the newest commits are uploaded before Solid Queue ends the process.

**Use `async` only inside Puma, not in a job container of its own.** There, Solid Queue ends its process hard whenever a job is still running after 5 seconds: in our test, the newest commits were missing in 12 of 12 such stops.

- **It has to be exactly one process.** By default, Solid Queue starts several, and the gem says so on stderr when one of its workers starts. They share its database and keep waiting for each other: in our tests, a new Rails app got 7 to 12 jobs done per minute out of 106, and 35 to 46% of the attempts to enqueue a job failed with "database is locked". In one process, it kept up with 106 jobs per minute without an error, like plain SQLite. More than that we didn't try.
- **You have more than one process if** `WEB_CONCURRENCY` is set (`1` is already one worker next to the main process), `config/puma.rb` contains `workers`, `config/deploy.yml` has a role that runs `bin/jobs`, or a second server is up all the time. You notice it by `SQLite3::BusyException: database is locked` in the log, by pages that take many seconds or end with an error, and by jobs that fail with the same message. With `workers`, Puma also says `Puma starting in cluster mode` when it starts. In a rolling deploy, the old and the new process overlap for some seconds. No row was missing in our 16 test deploys, but pages can take several seconds then, and now and then one ends with an error.
- **If the bucket doesn't answer, the whole app stands still until it does, and `/up` with it.** We asked `/up` once a second: in an outage of one minute, its longest silence was 61 s, and in one of 4 minutes 241 s. That's nearly the same if the bucket says 503, and with `bin/jobs` beside Puma it's hardly better. After the outage, the app went on within a second, and no order that had said OK was missing. **So set your platform so that it doesn't restart the app for a silent `/up` alone:** a new one has to wait for the same bucket, and the newest commits can go with the old one. In our test with a restart after three missed answers, 7 orders were lost that had said OK, and none of 3,257 in an app that was left alone.
- **Jobs that are still running when the app stops:** Solid Queue gives them 5 seconds, then it may end the process hard. In batched mode, the newest commits can then be missing without a message; the only sign is exit code 1 instead of 143. In our tests, commits were missing at 7 to 58% of the stops with such jobs, and at none of 71 stops without. In a rolling deploy, the old process was often ended hard without such jobs, too, because it was waiting for the database, but nothing was missing there in 56 stops. **So keep jobs under 5 seconds, or split long ones into short steps.** You can raise the limit (`config.solid_queue.shutdown_timeout = 20.seconds` in `config/environments/production.rb`) if the container gets longer than that to stop. The whole stop takes some seconds more than the limit: Puma finishes its requests first, and the last commits are uploaded at the end. In Kamal, a role behind the proxy has 10 seconds, so set `stop_timeout: 30`.
- **If you can't afford to lose these rows, put your app's own database in strict mode.** In `config/database.yml`, change this one line under `production:`, also if you use `DATABASE_URL`:

  ```yaml
    primary:
      <<: *default
      database: <%= LiteBucket.database_uri_from_env("myapp/primary", sync: :strict, shared: true) %>
  ```

  Don't write `?sync=strict` into `DATABASE_URL`: that puts the queue, the cache and the cable database in strict mode, too. To check, run this. It must say `sync=strict` for `primary` only:

  ```bash
  bin/rails runner 'ActiveRecord::Base.configurations.configs_for(env_name: Rails.env).each { |c| puts "#{c.name}: #{c.database}" }'
  ```

  In our tests, no row was missing in 52 stops with running jobs. Each write then takes as long as two requests to the bucket, about 85 ms at 40 ms per request and 505 ms at 250, instead of a few milliseconds. Writes wait for each other: with a slow bucket, a few per second are already too many. It protects your app's database only: a job that was enqueued right before the end may still be lost.
- **To restart, stop Puma and start it again.** Don't use `bin/rails restart`, `pumactl restart` or the signal `SIGUSR2`: they replace the process without ending it. If a job is running, that can end the server, with plain SQLite too, and without Solid Queue it loses the newest rows.
- **A job that is running when the app stops runs a second time after the restart, even if it finished in time.** Write jobs so that a second run does no harm. Very rarely, Solid Queue marks such a job as failed instead. If the process is killed without a SIGTERM, it does that with all running jobs, after about 5 minutes. Failed jobs don't run again by themselves: look for them in `SolidQueue::FailedExecution`.

Databases in local files with `litebucket-replicate` aren't affected by any of this. **Don't keep only the queue in a local file to run `bin/jobs` beside Puma.** It only helps if no job writes to your app's own database: 56 to 71 orders a second then, and 3 if each job writes there once. And every waiting job is gone with the server's disk: in our test, none of 100 jobs for the next day was left on the new server, and 30 to 41 orders were there without their job. With `DATABASE_URL=litebucket://…` the gem moves the queue, the cache and the cable database into the bucket without a message.

## Restore & Inspect

```bash
litebucket inspect --prefix litebucket/production
litebucket pull    --prefix litebucket/production -o restored.sqlite3
litebucket pull    --prefix litebucket/production --at=-10m -o before-mistake.sqlite3
litebucket verify  --prefix litebucket/production
```

On a new cloud branch, `verify` can report a fault that isn't one (`snapshot watermark LTX txid … was erroneously deleted by GC`): check the branch with `litebucket pull --prefix <branch> -o copy.sqlite3` instead.

> **How far back a restore reaches:** through the whole retention period: `LITEBUCKET_RETAIN_HOURS` (7 days by default) with `replicate`, and the last 32 commits in the Cloud VFS unless you set more. Older commits are merged into one point per 5 minutes, and later into one per hour. `litebucket history` lists what is left. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. After an upgrade from v0.8.1 or older, the period fills up from then on: what the older version has deleted doesn't come back. If an older version writes to the bucket again, it shortens the period again. For states older than that, keep copies made with `litebucket pull`.
