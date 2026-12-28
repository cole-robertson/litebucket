# Attach a local file, or another database

On a connection to the bucket, SQLite gives the names in `ATTACH` and `VACUUM INTO` to LiteBucket, too. So the name has to say what you mean.

| You mean | Write |
|---|---|
| A file on this machine | `ATTACH 'file:/data/import.db?vfs=unix' AS x` |
| A copy into a file on this machine | `VACUUM INTO 'file:/data/copy.db?vfs=unix'` |
| Another database in the bucket | `ATTACH 'file:shop/queue?vfs=litebucket&prefix=shop/queue' AS x` |
| An [overlay](overlays.md) | `ATTACH 'litebucket://shop/main?overlay=/data/trial.lbo' AS x`, or what `session.url` gives you |

**In the path of a file,** write `%25` for `%`, `%3F` for `?` and `%23` for `#`. SQLite cuts the name off at `?` and `#`, so `'file:shop/main#2.db?vfs=unix'` opens the database `shop/main`.

**If you have attached with another name until now, copy the old rows before you use the new one:** see [below](#where-are-the-rows-that-i-wrote-that-way-until-now).

**A name that looks like a file on this machine is refused otherwise.** Those are names that begin with `/`, `./`, `../`, `~` or a drive letter, that end in `.db`, `.sqlite` or `.sqlite3`, or that a file in the current folder has. An address with `litebucket://` is refused, too, unless it has an overlay in it. So is `'file:queue.db?vfs=litebucket'` while `LITEBUCKET_PREFIX` or `S3_PREFIX` is set: it could mean `queue.db` or the database in the variable.

**Any other name is a database in the bucket.** `VACUUM INTO 'backup-2026'` says OK, and there is no file on this machine. The first time, stderr says that it's a new database in the bucket.

**Up to v0.8.1, nothing was refused.** `ATTACH '/data/import.db'` opened a database in the bucket. If `LITEBUCKET_PREFIX` or `S3_PREFIX` was set, that was the one it names, so a `DELETE` meant for the file emptied production. With these versions, never leave `file:` and `?vfs=unix` out.

## A file on this machine

- **Double a `'`** in the path, as everywhere in SQL. If the path begins with `//`, take one of the two off.
- **`~` doesn't work.** Write the whole path.
- **To only read it,** add `&mode=ro`.
- **On Windows,** it's `?vfs=win32`: `'file:/C:/data/import.db?vfs=win32'`.
- **Your connection has to read such addresses.** If the message says `opened without SQLITE_OPEN_URI`, it doesn't. In Python, open it with `sqlite3.connect(…, uri=True)` or with `litebucket.open_database`. In C, add `SQLITE_OPEN_URI`.

## Another database in the bucket

Write its name twice, in front and behind `prefix=`. Without `prefix=`, a name with `.db` at its end would be the one in `LITEBUCKET_PREFIX`.

## Where are the rows that I wrote that way until now?

The message says it: `Up to v0.8.1, that was the database "…" in the bucket.` Look there first, with that name behind `prefix=`:

```sql
ATTACH 'file:x?vfs=litebucket&prefix=litebucket:/acme' AS old;
SELECT * FROM old.orders;
```

**It has an odd name,** such as `litebucket:/acme` after `ATTACH 'litebucket://acme'`. Stop what writes there, and copy it to the name that you meant, before anything uses that one. Otherwise, there is a new, empty database already, and `clone` fails:

```bash
litebucket clone --from litebucket:/acme --to acme
```

From then on, write `ATTACH 'file:acme?vfs=litebucket&prefix=acme' AS x`. The old one stays until you delete it: `litebucket shred --prefix litebucket:/acme --yes`. If other databases lie below this name, such as `litebucket:/acme/jobs`, it deletes nothing and names them. Copy those first, too, then add `--with-databases-below`.

**It is the database of your app,** because `LITEBUCKET_PREFIX` or `S3_PREFIX` was set. Then the tables that you made as `x.jobs` are in your app's database, as `jobs`. The simplest way is to leave them there, and to take the `ATTACH` and the `x.` out. If they should have a database of their own, make a copy of everything, and delete there what doesn't belong:

```bash
litebucket clone --from shop/main --to shop/queue
```

Then write `ATTACH 'file:shop/queue?vfs=litebucket&prefix=shop/queue' AS x`.
