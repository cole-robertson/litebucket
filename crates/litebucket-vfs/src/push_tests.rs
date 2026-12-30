//! `push --force` on top of an existing database: the old one or the new one is always there.
//! And `push` to a new name, while an app creates its database there: one of them comes first, and it can be read.

use std::sync::atomic::AtomicBool;

use bytes::Bytes;
use litebucket_cas::{ListedObject, ObjectData};
use sha2::{Digest, Sha256};

use super::*;

/// Chunks of 16 pages, so that a database of a few hundred KB has many.
const CHUNK: u32 = 16;

type Hook = Box<dyn FnOnce() + Send>;

/// An in-memory bucket that can lose its network, or let someone else act, at a chosen request.
#[derive(Default)]
struct Bucket {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    requests: AtomicUsize,
    uploaded: AtomicUsize,
    /// Every request from this one on fails, as if the process had died. 0 = never.
    dead_from: AtomicUsize,
    /// Every object upload after this many bytes gets a 503. 0 = never.
    outage_after_bytes: AtomicUsize,
    /// Runs just before the numbered request.
    hook: Mutex<Option<(usize, Hook)>>,
    /// Deleting an object is refused.
    keeps_all: AtomicBool,
    parallel: AtomicBool,
    /// Snapshot chunks are stored, but nobody answers: their upload fails after this many ms. 0 = never.
    silent_ms: AtomicU64,
    /// The chunk with this number is refused at once. 0 = none.
    refused_chunk: AtomicUsize,
    /// Uploads of snapshot chunks that were started.
    chunk_uploads: AtomicUsize,
}

impl Bucket {
    fn step(&self) -> Result<(), S3Error> {
        let n = self.requests.fetch_add(1, Ordering::SeqCst) + 1;
        let due = {
            let mut hook = self.hook.lock();
            if hook.as_ref().is_some_and(|(at, _)| *at == n) { hook.take() } else { None }
        };
        if let Some((_, act)) = due {
            act();
        }
        let dead_from = self.dead_from.load(Ordering::SeqCst);
        if dead_from > 0 && n >= dead_from {
            return Err(S3Error::Status { status: 599, key: "dead".into(), body: String::new() });
        }
        Ok(())
    }

    fn store(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.store_if(key, body, |_| true)
    }

    /// If `allowed` agrees with the ETag that is there. Both in one step, as S3 does it: otherwise, two writers at once could
    /// both be told OK.
    fn store_if(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.write();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let sent = self.uploaded.fetch_add(body.len(), Ordering::SeqCst) + body.len();
        let cap = self.outage_after_bytes.load(Ordering::SeqCst);
        if cap > 0 && sent > cap {
            return Err(S3Error::Status { status: 503, key: key.into(), body: String::new() });
        }
        let etag = format!("\"{}\"", hex::encode(&Sha256::digest(&body)[..16]));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }

    /// A copy of the bucket with a network of its own.
    fn fork(&self) -> Arc<Self> {
        Arc::new(Self { objects: RwLock::new(self.objects.read().clone()), ..Self::default() })
    }

    fn keys(&self, prefix: &str) -> Vec<String> {
        self.objects.read().keys().filter(|k| k.starts_with(prefix)).cloned().collect()
    }

    fn corrupt(&self, key: &str, body: Vec<u8>) {
        self.store(key, body).unwrap();
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.step()?;
        let objects = self.objects.read();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.step()?;
        let objects = self.objects.read();
        let (body, _) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        let start = (start as usize).min(body.len());
        Ok(body.slice(start..(end_inclusive as usize + 1).clamp(start, body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.step()?;
        self.store(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.step()?;
        if key.contains("/snapshots/c") {
            self.chunk_uploads.fetch_add(1, Ordering::SeqCst);
            let refused = self.refused_chunk.load(Ordering::SeqCst);
            if refused > 0 && key.contains(&format!("/c{refused:08x}-")) {
                return Err(S3Error::Status { status: 403, key: key.into(), body: "refused".into() });
            }
            let limit = self.silent_ms.load(Ordering::SeqCst);
            if limit > 0 {
                self.store_if(key, body, |there| there.is_none())?;
                std::thread::sleep(Duration::from_millis(limit));
                return Err(S3Error::Status { status: 408, key: key.into(), body: "no answer".into() });
            }
        }
        self.store_if(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.step()?;
        self.store_if(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.step()?;
        if self.keeps_all.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
        }
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.step()?;
        Ok(self
            .objects
            .read()
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        self.parallel.load(Ordering::SeqCst)
    }
}

fn dy(b: &Arc<Bucket>) -> Arc<dyn BlockingObjectStore> {
    Arc::clone(b) as Arc<dyn BlockingObjectStore>
}

/// Local files of one test.
struct Files(PathBuf);

impl Files {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("lb-force-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    /// A database of `rows` rows of about 1 KB.
    fn db(&self, name: &str, rows: i64, page_size: u32) -> PathBuf {
        let path = self.0.join(name);
        let c = open_local_sqlite(&path).unwrap();
        c.execute_batch(&format!(
            "PRAGMA page_size = {page_size};
             CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL, pad BLOB NOT NULL);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {rows})
             INSERT INTO t SELECT i, 'first-' || i, randomblob(1000) FROM s;"
        ))
        .unwrap();
        path
    }

    /// A copy of `from` after running `sql` on it.
    fn edited(&self, from: &Path, name: &str, sql: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::copy(from, &path).unwrap();
        open_local_sqlite(&path).unwrap().execute_batch(sql).unwrap();
        path
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every row, through SQLite, after a full integrity check.
fn rows_of(c: &Connection) -> Result<Rows, String> {
    let read = || {
        let check: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        let rows: Result<Rows, rusqlite::Error> = c
            .prepare("SELECT id, v, pad FROM t ORDER BY id")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect();
        Ok((check, rows))
    };
    let (check, rows) = read().map_err(|e: rusqlite::Error| e.to_string())?;
    if check != "ok" {
        return Err(check);
    }
    rows.map_err(|e| e.to_string())
}

type Rows = Vec<(i64, String, Vec<u8>)>;

fn local(path: &Path) -> Rows {
    rows_of(&open_local_sqlite(path).unwrap()).unwrap()
}

fn open(b: &Arc<Bucket>, prefix: &str, key: Option<&EncryptionKey>) -> Result<S3SqliteDb, VfsError> {
    let mut o = S3VfsOptions::new(prefix);
    o.encryption_key = key.cloned();
    o.snapshot_chunk_pages = CHUNK;
    o.retain_txids = 1;
    S3SqliteDb::open_with_store(dy(b), o)
}

/// What a process that opens the database now would read.
fn remote(b: &Arc<Bucket>, prefix: &str, key: Option<&EncryptionKey>) -> Result<Rows, String> {
    let db = open(b, prefix, key).map_err(|e| e.to_string())?;
    rows_of(db.conn())
}

fn push(
    b: &Arc<Bucket>,
    prefix: &str,
    path: &Path,
    force: bool,
    key: Option<&EncryptionKey>,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_store_chunk_pages(dy(b), prefix, path, force, key.cloned(), CHUNK)
}

fn branch(b: &Arc<Bucket>, from: &str, to: &str) {
    let rep = crate::ops::branch_sqlite_prefix_with_store_keys(
        dy(b), from, to, None, false, None, None, true,
    )
    .unwrap();
    assert!(rep.virtual_branch, "the branch must share the parent's chunks");
}

const EDIT: &str = "UPDATE t SET v = 'second' WHERE id = 200";

// ------------------------------------------------------------------ the two data-loss bugs

#[test]
fn a_forced_push_keeps_live_branches_readable() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 400, 4096);
    push(&b, "app/main", &first, false, None).unwrap();
    branch(&b, "app/main", "app/preview");
    // Another branch, from a parent whose newest commit is a frame on top of the chunks.
    let db = open(&b, "app/main", None).unwrap();
    db.conn().execute("UPDATE t SET v = 'tail' WHERE id = 3", []).unwrap();
    drop(db);
    branch(&b, "app/main", "app/later");
    let later = remote(&b, "app/later", None).unwrap();
    assert_eq!(later[2].1, "tail");

    let second = f.edited(&first, "second", EDIT);
    push(&b, "app/main", &second, true, None).unwrap();

    assert_eq!(remote(&b, "app/main", None).unwrap(), local(&second));
    assert_eq!(remote(&b, "app/preview", None).unwrap(), local(&first));
    assert_eq!(remote(&b, "app/later", None).unwrap(), later);
}

#[test]
fn a_forced_push_that_fails_leaves_the_old_database() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 400, 4096);
    push(&b, "app/main", &first, false, None).unwrap();

    // The bucket stops taking uploads when most of the new file is there.
    let second = f.db("second", 400, 4096);
    let sent = b.uploaded.load(Ordering::SeqCst);
    b.outage_after_bytes.store(sent + 350_000, Ordering::SeqCst);
    push(&b, "app/main", &second, true, None).unwrap_err();
    b.outage_after_bytes.store(0, Ordering::SeqCst);

    let db = open(&b, "app/main", None).unwrap();
    assert_eq!(db.current_txid(), 1);
    assert_eq!(rows_of(db.conn()).unwrap(), local(&first));
}

// ------------------------------------------------------------------ every kind of old database

/// A bucket holding an old version, and a push to run over it.
struct Case {
    name: &'static str,
    bucket: Arc<Bucket>,
    old_key: Option<EncryptionKey>,
    /// `None` when the old version is already unreadable.
    old: Option<Rows>,
    new_file: PathBuf,
    new_key: Option<EncryptionKey>,
    chunk_pages: u32,
    /// The push has to say no, because its version could not be opened next to the old manifest.
    refused: bool,
}

fn cases(f: &Files) -> Vec<Case> {
    let (k1, k2) = (EncryptionKey::from_bytes([1; 32]), EncryptionKey::from_bytes([2; 32]));
    let first = f.db("first", 150, 4096);
    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    let other_page_size = f.db("8k", 150, 8192);
    let small = f.db("small", 20, 4096);
    let small2 = f.edited(&small, "small2", "UPDATE t SET v = 'second' WHERE id = 10");
    let (n1, n2) = (Some(&k1), Some(&k2));

    let holding = |file: &Path, key: Option<&EncryptionKey>| {
        let b = Arc::new(Bucket::default());
        push(&b, "p", file, false, key).unwrap();
        b
    };
    let enveloped = || {
        let b = holding(&first, n1);
        crate::ops::rekey_envelope_with_store(dy(&b), "p", k1.clone(), k1.clone(), None).unwrap();
        b
    };
    // A bucket whose newest commits are still frames on top of the chunks.
    let with_tail = || {
        let b = holding(&first, None);
        let db = open(&b, "p", None).unwrap();
        for id in [3, 90] {
            db.conn().execute("UPDATE t SET v = 'tail' WHERE id = ?1", [id]).unwrap();
        }
        b
    };
    let broken = |hurt: &dyn Fn(&Bucket)| {
        let b = with_tail();
        hurt(&b);
        b
    };
    let case = |name, bucket: Arc<Bucket>, old_key: Option<&EncryptionKey>, new_file: &Path, new_key: Option<&EncryptionKey>| Case {
        name,
        old: remote(&bucket, "p", old_key).ok(),
        bucket,
        old_key: old_key.cloned(),
        new_file: new_file.to_path_buf(),
        new_key: new_key.cloned(),
        chunk_pages: CHUNK,
        refused: false,
    };
    let refused = |c: Case| Case { refused: true, ..c };
    let chunk = |b: &Bucket, i: usize| b.keys(&format!("p/snapshots/c{i:08x}-"))[0].clone();

    let mut all = vec![
        case("chunks", holding(&first, None), None, &second, None),
        case("frames on top", with_tail(), None, &second, None),
        case("one frame, no manifest", holding(&small, None), None, &small2, None),
        case("small over large", holding(&first, None), None, &small, None),
        case("large over small", holding(&small, None), None, &first, None),
        case("encrypted", holding(&first, n1), n1, &second, n1),
        case("envelope", enveloped(), n1, &second, n1),
        case("another key", holding(&first, n1), n1, &second, n2),
        case("small, another key", holding(&small, n1), n1, &small2, n2),
        case("small, plain to encrypted", holding(&small, None), None, &small2, n1),
        case("small, encrypted to plain", holding(&small, n1), n1, &small2, None),
        case("encrypted to plain", holding(&first, n1), n1, &second, None),
        refused(case("envelope of another key", enveloped(), n1, &second, n2)),
        refused(case("envelope to plain", enveloped(), n1, &second, None)),
        refused(case("plain to encrypted", holding(&first, None), None, &second, n1)),
        case("another page size", holding(&first, None), None, &other_page_size, None),
        case("same file", holding(&first, None), None, &first, None),
        case("empty prefix", Arc::new(Bucket::default()), None, &first, None),
    ];
    for c in all.iter().filter(|c| c.name != "empty prefix") {
        assert!(c.old.is_some(), "{}: the old version must be readable to begin with", c.name);
    }
    let mut rechunked = case("another chunk size", holding(&first, None), None, &second, None);
    rechunked.chunk_pages = CHUNK * 2;
    all.push(rechunked);
    let hurt = [
        refused(case("unreadable manifest", broken(&|b| b.corrupt("p/manifest.json", b"{oops".to_vec())), None, &second, None)),
        case("garbage frame", broken(&|b| b.corrupt("p/ltx/0000000000000002.ltx", vec![7; 500])), None, &second, None),
        case("missing chunk", broken(&|b| {
            let key = chunk(b, 1);
            b.objects.write().remove(&key);
        }), None, &second, None),
        case("overwritten chunk", broken(&|b| {
            let key = chunk(b, 1);
            let len = b.objects.read()[&key].0.len();
            b.corrupt(&key, vec![9; len]);
        }), None, &second, None),
    ];
    for c in &hurt {
        assert!(c.old.is_none(), "{}: the old version must be broken to begin with", c.name);
    }
    all.extend(hurt);
    all
}

impl Case {
    fn push(&self, b: &Arc<Bucket>) -> Result<PushReport, VfsError> {
        push_sqlite_file_with_store_chunk_pages(
            dy(b), "p", &self.new_file, true, self.new_key.clone(), self.chunk_pages,
        )
    }

    /// `true` if the new version is live, `false` if the old one is. Never neither.
    fn is_new(&self, b: &Arc<Bucket>, when: &str) -> bool {
        let new = local(&self.new_file);
        let as_new = remote(b, "p", self.new_key.as_ref());
        if as_new.as_ref() == Ok(&new) {
            return true;
        }
        let as_old = remote(b, "p", self.old_key.as_ref());
        match &self.old {
            Some(old) => assert!(
                as_old.as_ref() == Ok(old),
                "{}, {when}: neither version opens (old key: {:?}, new key: {:?})",
                self.name, as_old.map(|r| r.len()), as_new.map(|r| r.len()),
            ),
            None if b.objects.read().is_empty() => {}
            None => assert!(as_old.is_err() || as_old == Ok(new), "{}, {when}: wrong rows", self.name),
        }
        false
    }
}

/// Nothing but what the live version consists of.
fn assert_no_leftovers(b: &Bucket, prefix: &str, when: &str) {
    let m: SnapshotManifest =
        serde_json::from_slice(&b.objects.read()[&format!("{prefix}/manifest.json")].0).unwrap();
    let mut live: Vec<String> = m.chunks.into_iter().map(|c| c.key).chain(m.boot_pack_key).collect();
    live.sort();
    let mut there = b.keys(&format!("{prefix}/snapshots/"));
    // What a cleanup that died had on its list. It holds names, no data.
    there.retain(|k| !k.contains("/.retiring/"));
    assert_eq!(there, live, "{when}");
    assert_eq!(b.keys(&format!("{prefix}/ltx/")).len(), 1, "{when}");
}

#[test]
fn a_forced_push_works_over_anything_or_says_no() {
    let f = Files::new();
    for c in cases(&f) {
        if c.refused {
            let before = c.bucket.objects.read().clone();
            let e = c.push(&c.bucket).expect_err(c.name).to_string();
            assert!(e.contains("was not changed") && e.contains("shred"), "{}: {e}", c.name);
            assert_eq!(*c.bucket.objects.read(), before, "{}", c.name);
            // The way out that the message names.
            crate::ops::shred_prefix_with_store(dy(&c.bucket), "p").unwrap();
        }
        c.push(&c.bucket).unwrap_or_else(|e| panic!("{}: {e}", c.name));
        assert!(c.is_new(&c.bucket, "after the push"), "{}: the new version must be live", c.name);
        assert_no_leftovers(&c.bucket, "p", c.name);
        // And it is an ordinary database again.
        let db = open(&c.bucket, "p", c.new_key.as_ref()).unwrap();
        db.verify_ltx_chain().unwrap_or_else(|e| panic!("{}: {e}", c.name));
        db.conn().execute("UPDATE t SET v = 'after' WHERE id = 5", []).unwrap();
        db.compact_and_gc().unwrap();
        drop(db);
        let after = remote(&c.bucket, "p", c.new_key.as_ref()).unwrap();
        assert_eq!(after.iter().filter(|r| r.1 == "after").count(), 1, "{}", c.name);
    }
}

#[test]
fn a_crash_after_any_request_leaves_the_old_or_the_new_version() {
    let f = Files::new();
    for c in cases(&f).into_iter().filter(|c| !c.refused) {
        let mut turned_new = false;
        for dead_from in 1.. {
            let b = c.bucket.fork();
            b.dead_from.store(dead_from, Ordering::SeqCst);
            let done = c.push(&b).is_ok();
            let survived = b.requests.load(Ordering::SeqCst) < dead_from;
            b.dead_from.store(0, Ordering::SeqCst);
            let when = format!("{}, dead from request {dead_from}", c.name);
            let is_new = c.is_new(&b, &when);
            assert!(is_new || !turned_new, "{when}: the version must flip once");
            turned_new = is_new;
            // Whatever the dead process left behind, the next push gets through and clears it away.
            c.push(&b).unwrap_or_else(|e| panic!("{when}, pushing again: {e}"));
            assert!(c.is_new(&b, "after pushing again"), "{when}");
            assert_no_leftovers(&b, "p", &when);
            if survived {
                assert!(done, "{when}: a push nobody disturbed must succeed");
                break;
            }
        }
        assert!(turned_new);
    }
}

// ------------------------------------------------------------------ other writers

/// At every request of a push, let another process write: one commit, or several that it compacts
/// with the shortest retention there is.
#[test]
fn a_push_that_is_overtaken_changes_nothing() {
    let f = Files::new();
    let first = f.db("first", 150, 4096);
    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    let alone = Arc::new(Bucket::default());
    push(&alone, "p", &first, false, None).unwrap();
    // A live branch makes cleanup keep every later frame, and so every txid taken.
    let branched = alone.fork();
    branch(&branched, "p", "preview");
    for (seed, compacts) in [(&alone, false), (&alone, true), (&branched, false), (&branched, true)] {
        let mut refused = 0;
        for at in 1.. {
            let b = seed.fork();
            let other = Arc::clone(&b);
            let theirs = Arc::new(Mutex::new(None));
            let seen = Arc::clone(&theirs);
            *b.hook.lock() = Some((
                at,
                Box::new(move || {
                    let db = open(&other, "p", None).unwrap();
                    db.conn().execute("UPDATE t SET v = 'other' WHERE id = 7", []).unwrap();
                    if compacts {
                        // Rewrites every chunk, so that all of the old ones become garbage.
                        db.conn().execute("UPDATE t SET pad = randomblob(1000)", []).unwrap();
                        db.compact_and_gc().unwrap();
                    }
                    *seen.lock() = Some(rows_of(db.conn()).unwrap());
                }),
            ));
            let pushed = push(&b, "p", &second, true, None);
            let ran = b.hook.lock().take().is_none();
            let theirs = theirs.lock().take();
            let when = format!("writer at {at}, compacts {compacts}, push {:?}", pushed.as_ref().map(|r| r.txid));
            let now = remote(&b, "p", None).unwrap_or_else(|e| panic!("{when}: {e}"));
            match pushed {
                // They came before the push, which replaced their rows, or after it.
                Ok(_) => assert!(now == local(&second) || Some(&now) == theirs.as_ref(), "{when}"),
                Err(e) => {
                    refused += 1;
                    assert!(e.to_string().contains("another process wrote to"), "{when}: {e}");
                    assert_eq!(Some(&now), theirs.as_ref(), "{when}: {e}");
                }
            }
            if !b.keys("preview/").is_empty() {
                assert_eq!(remote(&b, "preview", None).unwrap(), local(&first), "{when}");
            }
            if !ran {
                assert!(at > 8, "the push made only {at} requests");
                break;
            }
        }
        assert!(refused >= 8, "a writer during the upload must be noticed, but only {refused} were");
    }
}

#[test]
fn a_writer_that_holds_the_lease_is_fenced() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    b.parallel.store(true, Ordering::SeqCst);
    let first = f.db("first", 150, 4096);
    push(&b, "p", &first, false, None).unwrap();
    let mut o = S3VfsOptions::new("p");
    o.write_lease = true;
    o.write_lease_ttl_ms = 60_000;
    let app = S3SqliteDb::open_with_store(dy(&b), o).unwrap();
    app.conn().execute_batch("BEGIN IMMEDIATE; UPDATE t SET v = 'open' WHERE id = 7;").unwrap();

    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    push(&b, "p", &second, true, None).unwrap();
    app.conn().execute_batch("COMMIT").expect_err("the open transaction lost its base");
    assert_eq!(remote(&b, "p", None).unwrap(), local(&second));
}

/// A connection that was open before the push sees the new version, whatever its page size.
#[test]
fn open_connections_follow_a_forced_push() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 150, 4096);
    push(&b, "p", &first, false, None).unwrap();
    for (name, page_size) in [("same", 4096), ("8k", 8192), ("1k", 1024)] {
        let mut db = open(&b, "p", None).unwrap();
        rows_of(db.conn()).unwrap();
        let next = f.db(name, 120, page_size);
        push(&b, "p", &next, true, None).unwrap();
        db.catch_up().unwrap();
        assert_eq!(rows_of(db.conn()).unwrap(), local(&next), "{name}");
    }
}

// ------------------------------------------------------------------ erasing what was replaced

fn clone(b: &Arc<Bucket>, redact: Option<&str>, force: bool) -> Result<crate::ops::CloneReport, VfsError> {
    crate::ops::clone_sqlite_prefix_with_store(dy(b), "prod", "staging", None, redact, force, None)
}

fn leaked(b: &Bucket) -> bool {
    b.objects.read().iter().any(|(k, (body, _))| {
        k.starts_with("staging/") && body.windows(11).any(|w| w == b"SECRET-NAME")
    })
}

const REDACT: Option<&str> = Some("UPDATE t SET v = 'x'");

/// `prod` holds a secret, and `staging` an unredacted copy of it, made from the same file.
fn with_unredacted_copy(f: &Files, rows: i64) -> (Arc<Bucket>, PathBuf) {
    let b = Arc::new(Bucket::default());
    let src = f.db("src", rows, 4096);
    let src = f.edited(&src, "src2", "UPDATE t SET v = 'SECRET-NAME' WHERE id = 3");
    push(&b, "prod", &src, false, None).unwrap();
    // A clone copies the objects inside the bucket once the source has been compacted.
    let db = open(&b, "prod", None).unwrap();
    db.conn().execute("UPDATE t SET v = 'edited' WHERE id = 5", []).unwrap();
    if rows > 20 {
        db.compact_and_gc().unwrap();
    }
    assert_eq!(clone(&b, None, false).unwrap().zero_copy, rows > 20);
    assert!(leaked(&b));
    (b, src)
}

#[test]
fn a_forced_redacted_clone_leaves_no_trace_of_what_it_replaced() {
    let f = Files::new();
    for rows in [20, 150] {
        let (b, src) = with_unredacted_copy(&f, rows);
        // A push that died left more unredacted chunks, of a version that was never published.
        b.dead_from.store(b.requests.load(Ordering::SeqCst) + 7, Ordering::SeqCst);
        let copy = b.keys("staging/snapshots/").len();
        push(&b, "staging", &src, true, None).unwrap_err();
        b.dead_from.store(0, Ordering::SeqCst);
        assert!(b.keys("staging/snapshots/").len() > copy, "the dead push must leave something");
        clone(&b, REDACT, true).unwrap();
        assert!(!leaked(&b), "{rows} rows: the copy that was replaced is still in the bucket");
        assert_eq!(remote(&b, "staging", None).unwrap()[2].1, "x");
        assert_no_leftovers(&b, "staging", "after the clone");
        std::fs::remove_file(f.0.join("src")).unwrap();
        std::fs::remove_file(src).unwrap();
    }
}

#[test]
fn a_forced_clone_that_cannot_erase_the_old_copy_fails() {
    let f = Files::new();
    let (seed, _) = with_unredacted_copy(&f, 150);
    let copy = remote(&seed, "staging", None).unwrap();
    for redact in [REDACT, None] {
        // The bucket does not let us delete.
        let b = seed.fork();
        b.keeps_all.store(true, Ordering::SeqCst);
        clone(&b, redact, true).unwrap_err();

        // A branch of the copy still needs it.
        let b = seed.fork();
        branch(&b, "staging", "preview");
        clone(&b, redact, true).unwrap_err();
        for prefix in ["staging", "preview"] {
            assert_eq!(remote(&b, prefix, None).unwrap(), copy, "{prefix}");
        }
    }
}

/// Puts the secret into chunks that `promote` names, and nothing else needs the old ones.
fn promote_into_staging(b: &Arc<Bucket>) {
    branch(b, "staging", "work");
    let db = open(b, "work", None).unwrap();
    db.conn().execute("UPDATE t SET v = 'SECRET-NAME', pad = randomblob(1000)", []).unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    crate::ops::promote_branch_with_store(dy(b), "work", "staging", None, true, None, None).unwrap();
    crate::ops::shred_prefix_with_store(dy(b), "work").unwrap();
    assert!(!b.keys("staging/snapshots/chunk-").is_empty());
}

/// While a redacted clone runs, somebody makes a branch of what it replaces. The branch needs the old chunks, so they
/// stay, and the clone has to say so, whatever they are called.
#[test]
fn a_forced_clone_says_if_a_new_branch_keeps_the_old_copy() {
    let f = Files::new();
    let (seed, _) = with_unredacted_copy(&f, 150);
    for promoted in [false, true] {
        let seed = seed.fork();
        if promoted {
            promote_into_staging(&seed);
        }
        let (mut kept, mut silent) = (None, Vec::new());
        for at in 1.. {
            let b = seed.fork();
            let other = Arc::clone(&b);
            *b.hook.lock() = Some((
                at,
                Box::new(move || {
                    let _ = crate::ops::branch_sqlite_prefix_with_store_keys(
                        dy(&other), "staging", "preview", None, false, None, None, true,
                    );
                }),
            ));
            let said = clone(&b, REDACT, true).map_err(|e| e.to_string());
            if b.hook.lock().take().is_some() {
                break;
            }
            match said {
                Ok(_) if leaked(&b) => silent.push(at),
                Err(e) if e.contains("still in the bucket. Run the clone again") => kept = Some(b),
                _ => {}
            }
        }
        assert!(silent.is_empty(), "promoted {promoted}: OK with old data left, branch made before request {silent:?}");

        // Running it again says what is in the way, and works once that is gone.
        let b = kept.expect("in some order, the branch keeps them");
        assert!(leaked(&b));
        let e = clone(&b, REDACT, true).unwrap_err().to_string();
        assert!(e.contains("active child branch(es): preview"), "{e}");
        crate::ops::shred_prefix_with_store(dy(&b), "preview").unwrap();
        clone(&b, REDACT, true).unwrap();
        assert!(!leaked(&b));
        assert_no_leftovers(&b, "staging", "once the branch is gone");
    }
}

/// Every kind of file that a database can have: none of them makes a clone say that something is left.
#[test]
fn a_forced_redacted_clone_is_fine_over_every_kind_of_file() {
    let f = Files::new();
    let (b, _) = with_unredacted_copy(&f, 150);
    promote_into_staging(&b);
    let db = open(&b, "staging", None).unwrap();
    db.conn().execute("UPDATE t SET v = 'SECRET-NAME' WHERE id = 9", []).unwrap();
    db.compact_and_gc().unwrap();
    db.conn().execute("UPDATE t SET v = 'SECRET-NAME' WHERE id = 10", []).unwrap();
    drop(db);
    let newest = b.keys("staging/ltx/").pop().unwrap();
    let (frame, _) = b.objects.read()[&newest].clone();
    let txid = newest.strip_prefix("staging/ltx/").unwrap().strip_suffix(".ltx").unwrap();
    for level in ["l1", "l2"] {
        b.store(&format!("staging/ltx/{txid}-{level}-{txid}.ltx"), frame.to_vec()).unwrap();
    }
    let (pack, _) = b.objects.read()[&b.keys("prod/snapshots/boot-").pop().unwrap()].clone();
    b.store("staging/snapshots/boot-0000000000000001-0123456789ab.lbp", pack.to_vec()).unwrap();
    // A cleanup that died has left its list. That holds names, no data, and nothing ever deletes it.
    let list = format!("staging/snapshots/.retiring/{}", uuid::Uuid::new_v4());
    b.store(&list, serde_json::to_vec(&b.keys("staging/snapshots/c")).unwrap()).unwrap();
    for kind in ["snapshots/chunk-", "snapshots/c0", "snapshots/boot-"] {
        assert!(!b.keys(&format!("staging/{kind}")).is_empty(), "{kind}");
    }
    for again in [false, true] {
        clone(&b, REDACT, true).unwrap_or_else(|e| panic!("again {again}: {e}"));
        assert!(!leaked(&b));
        assert_no_leftovers(&b, "staging", "after the clone");
    }
    assert_eq!(b.keys(&list).len(), 1);

    // What we can't place may be old data.
    b.store("staging/snapshots/unknown", b"?".to_vec()).unwrap();
    let e = clone(&b, REDACT, true).unwrap_err().to_string();
    assert!(e.contains("still in the bucket"), "{e}");
}

#[test]
fn a_push_that_cannot_clean_up_says_that_it_is_live() {
    let f = Files::new();
    let (b, src) = with_unredacted_copy(&f, 150);
    let next = f.edited(&src, "next", "UPDATE t SET v = 'x'");
    b.keeps_all.store(true, Ordering::SeqCst);
    let e = push(&b, "staging", &next, true, None).unwrap_err().to_string();
    assert!(e.contains("now has the pushed database"), "{e}");
    assert_eq!(remote(&b, "staging", None).unwrap(), local(&next));
    b.keeps_all.store(false, Ordering::SeqCst);
    push(&b, "staging", &next, true, None).unwrap();
    assert_no_leftovers(&b, "staging", "after pushing again");
}

// ------------------------------------------------------------------ an app that creates the same database

/// One process's way to the bucket. It can end alone, while the others go on.
struct Client {
    bucket: Arc<Bucket>,
    asked: Mutex<Vec<String>>,
    /// From this step on every request fails, as if this process had died. 0 = never.
    dead_from: AtomicUsize,
    /// Runs just before this step.
    hook: Mutex<Option<(usize, Hook)>>,
    /// Runs just before it creates `manifest.json`.
    before_manifest: Mutex<Option<Hook>>,
    /// The first time it creates `manifest.json`, that works, and the answer gets lost.
    loses_an_answer: AtomicBool,
}

impl Client {
    fn new(bucket: &Arc<Bucket>) -> Arc<Self> {
        Arc::new(Self {
            bucket: Arc::clone(bucket),
            asked: Mutex::default(),
            dead_from: AtomicUsize::new(0),
            hook: Mutex::default(),
            before_manifest: Mutex::default(),
            loses_an_answer: AtomicBool::new(false),
        })
    }

    fn ask(&self, what: &str, key: &str) -> Result<&Bucket, S3Error> {
        let n = {
            let mut asked = self.asked.lock();
            asked.push(format!("{what} {key}"));
            steps(&asked)
        };
        let act = self.hook.lock().take_if(|(at, _)| *at == n);
        if let Some((_, act)) = act {
            act();
        }
        let dead_from = self.dead_from.load(Ordering::SeqCst);
        if dead_from > 0 && n >= dead_from {
            return Err(S3Error::Status { status: 599, key: "dead".into(), body: String::new() });
        }
        Ok(&self.bucket)
    }

    /// Without the uploads of data, whose names are random.
    fn asked(&self) -> Vec<String> {
        self.asked.lock().iter().filter(|a| !a.contains("/snapshots/")).cloned().collect()
    }
}

/// So many requests. All those for pieces of data are one step: nobody else looks at these files yet.
fn steps(asked: &[String]) -> usize {
    let pieces = asked.iter().filter(|a| a.contains("/snapshots/")).count();
    asked.len() - pieces.saturating_sub(1)
}

impl BlockingObjectStore for Client {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask("GET", key)?.get_object(key)
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.ask("RANGE", key)?.get_range(key, start, end_inclusive)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.ask("PUT", key)?.put_object(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let act = if key.ends_with("/manifest.json") { self.before_manifest.lock().take() } else { None };
        if let Some(act) = act {
            act();
        }
        let done = self.ask("CREATE", key)?.put_if_none_match(key, body);
        if key.ends_with("/manifest.json") && self.loses_an_answer.swap(false, Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
        }
        done
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.ask("REPLACE", key)?.put_if_match(key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask("DELETE", key)?.delete_object(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask("LIST", prefix)?.list_prefix(prefix)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.bucket.metrics_snapshot()
    }
    fn reset_metrics(&self) {}
}

/// So many rows fit into one commit, and so many go up in chunks.
const SMALL_AND_LARGE: [i64; 2] = [5, 70];

const TABLE: &str = "CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT NOT NULL, pad BLOB NOT NULL)";

fn main_key() -> EncryptionKey {
    EncryptionKey::from_bytes([7; 32])
}

fn push_as(who: &Arc<Client>, path: &Path, key: Option<&EncryptionKey>) -> Result<PushReport, VfsError> {
    let store = Arc::clone(who) as Arc<dyn BlockingObjectStore>;
    push_sqlite_file_with_store_chunk_pages(store, "p", path, false, key.cloned(), CHUNK)
}

#[derive(Clone, Copy, Debug)]
struct App {
    /// A key of its own for each database, as `envelope` does it. Or the main key for all.
    own_key: bool,
    batched: bool,
    lease: bool,
}

const STRICT: App = App { own_key: true, batched: false, lease: false };

fn app(who: &Arc<Client>, App { own_key, batched, lease }: App) -> Result<S3SqliteDb, VfsError> {
    let mut o = S3VfsOptions::new("p");
    o.encryption_key = Some(main_key());
    o.envelope_encryption = own_key;
    o.snapshot_chunk_pages = CHUNK;
    o.sync_mode = if batched { SyncMode::Batched } else { SyncMode::Strict };
    o.flush_interval_ms = 0; // the test says when
    o.auto_refresh_on_lock = true;
    o.write_lease = lease;
    o.write_lease_ttl_ms = 1_000;
    S3SqliteDb::open_with_store(Arc::clone(who) as Arc<dyn BlockingObjectStore>, o)
}

/// Its first write, or the same again. OK if the row is confirmed.
fn first_write(db: &S3SqliteDb) -> Result<(), String> {
    db.conn().busy_timeout(Duration::from_millis(20)).unwrap();
    db.conn()
        .execute_batch(&format!("{TABLE}; INSERT OR IGNORE INTO t VALUES (9999, 'app', x'00')"))
        .map_err(|e| e.to_string())?;
    db.flush().map(drop).map_err(|e| e.to_string())
}

/// What a process with the app's settings finds, and one that only has the main key: the pushed rows and whether the
/// app's is there. `None` if there is no table.
fn found(b: &Arc<Bucket>, when: &str) -> Option<(Rows, bool)> {
    let read = |db: Result<S3SqliteDb, VfsError>| {
        let db = db.unwrap_or_else(|e| panic!("{when}: nobody can open it: {e}"));
        match rows_of(db.conn()) {
            Err(e) if e.contains("no such table") => None,
            rows => {
                let rows = rows.unwrap_or_else(|e| panic!("{when}: nobody can read it: {e}"));
                let (own, pushed): (Rows, Rows) = rows.into_iter().partition(|r| r.0 == 9999);
                Some((pushed, !own.is_empty()))
            }
        }
    };
    let found = read(app(&Client::new(b), STRICT));
    assert_eq!(found, read(open(b, "p", Some(&main_key()))), "{when}");
    found
}

/// Who comes to the same new name as a `push`.
#[derive(Clone, Copy, Debug)]
enum Other<'a> {
    App { app: App, opened_before: bool },
    Push(&'a Path),
}

/// At every step of a `push`, and after it, let the other one come and die after each of its steps, or live.
/// `left`: a `push` that died was there before both.
fn meet(file: &Path, other: Other, left: bool) {
    let rows = local(file);
    let (mut pushed, mut refused) = (0, 0);
    for at in 1.. {
        let mut push_is_over = false;
        for dies_after in 0.. {
            let b = Arc::new(Bucket::default());
            if left {
                let dead = Client::new(&b);
                dead.dead_from.store(4, Ordering::SeqCst);
                push_as(&dead, file, Some(&main_key())).unwrap_err();
                assert!(b.keys("p/ltx/").is_empty());
            }
            let who = Client::new(&b);
            let early = match other {
                Other::App { app: settings, opened_before: true } => Some(app(&who, settings).unwrap()),
                _ => None,
            };
            let before = steps(&who.asked.lock());
            who.dead_from.store(before + dies_after + 1, Ordering::SeqCst);
            let told = Arc::new(Mutex::new(false));
            let act = {
                let (who, told) = (Arc::clone(&who), Arc::clone(&told));
                let other_file = if let Other::Push(file) = other { file.to_path_buf() } else { PathBuf::new() };
                let settings = if let Other::App { app, .. } = other { Some(app) } else { None };
                move || {
                    *told.lock() = match settings {
                        None => push_as(&who, &other_file, Some(&main_key())).is_ok(),
                        Some(settings) => early
                            .map_or_else(|| app(&who, settings), Ok)
                            .is_ok_and(|db| first_write(&db).is_ok()),
                    }
                }
            };
            let pusher = Client::new(&b);
            *pusher.hook.lock() = Some((at, Box::new(act)));
            let push = push_as(&pusher, file, Some(&main_key()));
            let late = pusher.hook.lock().take();
            push_is_over = late.is_some();
            if let Some((_, act)) = late {
                act();
            }
            let told = *told.lock();
            let when = format!(
                "{} rows, {other:?}, left {left}, at step {at} of the push, the other dies after {dies_after} \
                 steps ({:?}), push {:?}, the other told OK: {told}",
                rows.len(),
                who.asked.lock().last(),
                push.as_ref().map(|r| r.txid).map_err(|e| e.to_string())
            );
            let there = found(&b, &when);
            match &push {
                Ok(_) => pushed += 1,
                Err(e) => {
                    refused += 1;
                    assert!(matches!(e, VfsError::Fenced), "{when}");
                }
            }
            if push.is_ok() {
                assert_eq!(there.as_ref().map(|t| &t.0), Some(&rows), "{when}");
            }
            if told {
                match other {
                    Other::App { .. } => assert!(there.is_some_and(|t| t.1), "{when}"),
                    Other::Push(file) => assert_eq!(there.map(|t| t.0), Some(local(file)), "{when}"),
                }
            }
            if steps(&who.asked.lock()) < before + dies_after + 1 {
                assert!(push.is_ok() || told, "{when}: nobody has the name");
                break; // it came to its end
            }
        }
        if push_is_over {
            break;
        }
    }
    assert!(pushed > 0 && refused > 0, "{other:?}: pushed {pushed}, refused {refused}: they never met");
}

/// Strict and batched, for each `(opened_before, lease)`. A small and a large file side by side.
fn meet_apps(own_key: bool, left: bool, small: &[(bool, bool)], large: &[(bool, bool)]) {
    let f = Files::new();
    let files = SMALL_AND_LARGE.map(|rows| f.db(&format!("{rows}"), rows, 4096));
    std::thread::scope(|s| {
        for (file, apps) in files.iter().zip([small, large]) {
            s.spawn(move || {
                for batched in [false, true] {
                    for &(opened_before, lease) in apps {
                        let app = App { own_key, batched, lease };
                        meet(file, Other::App { app, opened_before }, left);
                    }
                }
            });
        }
    });
}

// The lease only adds requests to a file of its own, so once is enough.
#[test]
fn a_push_and_a_new_app_leave_what_one_of_them_was_told() {
    meet_apps(true, false, &[(false, false), (true, false), (true, true)], &[(false, false), (true, false)]);
}

#[test]
fn a_push_and_a_new_app_with_the_main_key_leave_what_one_of_them_was_told() {
    meet_apps(false, false, &[(true, false)], &[(true, false)]);
}

#[test]
fn a_push_and_an_app_on_the_name_of_a_dead_push_leave_what_one_of_them_was_told() {
    meet_apps(true, true, &[(false, false), (true, false)], &[(true, false)]);
}

/// Exactly one of them gets the name, and the other one hears it.
#[test]
fn two_pushes_to_a_new_name_leave_one_of_them() {
    let f = Files::new();
    let files = SMALL_AND_LARGE
        .map(|rows| (f.db(&format!("{rows}"), rows, 4096), f.db(&format!("other-{rows}"), rows, 4096)));
    for (file, _) in &files {
        for (_, other) in &files {
            for left in [false, true] {
                meet(file, Other::Push(other), left);
            }
        }
    }
}

/// It has a key for a new database, and then somebody else creates one. It must not need a restart.
#[test]
fn a_running_app_goes_on_with_what_somebody_else_has_put_there() {
    let f = Files::new();
    let [small, large] = SMALL_AND_LARGE.map(|rows| f.db(&format!("{rows}"), rows, 4096));
    type First<'a> = &'a dyn Fn(&Arc<Bucket>) -> Rows;
    let push = |b: &Arc<Bucket>, file: &Path| {
        push_as(&Client::new(b), file, Some(&main_key())).unwrap();
        local(file)
    };
    let firsts: [(&str, First); 4] = [
        ("a small push", &|b| push(b, &small)),
        ("a large push", &|b| push(b, &large)),
        ("a push that died", &|b| {
            leave_an_empty_manifest(b, &f);
            vec![]
        }),
        ("an app with the main key", &|b| {
            let db = app(&Client::new(b), App { own_key: false, ..STRICT }).unwrap();
            db.conn().execute_batch(&format!("{TABLE}; INSERT INTO t VALUES (1, 'theirs', x'00')")).unwrap();
            // Up to v0.8.1, it left none.
            dy(b).delete_object("p/manifest.json").unwrap();
            vec![(1, "theirs".into(), vec![0])]
        }),
    ];
    for (name, first) in firsts {
        for (batched, lease) in [(false, false), (false, true), (true, false), (true, true)] {
            let when = format!("{name}, batched {batched}, lease {lease}");
            let b = Arc::new(Bucket::default());
            let db = app(&Client::new(&b), App { own_key: true, batched, lease }).unwrap();
            let theirs = first(&b);
            let mut tries = 0;
            while let Err(e) = first_write(&db) {
                tries += 1;
                assert!(tries < 20, "{when}: {e}");
            }
            assert_eq!(rows_of(db.conn()).unwrap().len(), theirs.len() + 1, "{when}");
            assert_eq!(found(&b, &when), Some((theirs.clone(), true)), "{when}");
            // This writes a new manifest. Its own key doesn't belong in there.
            db.compact_and_gc().unwrap();
            drop(db);
            assert_eq!(found(&b, &when), Some((theirs, true)), "{when}, compacted");
        }
    }
}

/// The key has arrived, and the app doesn't know. When it loads the database again, that is its own key and nobody
/// else's database.
#[test]
fn an_app_keeps_its_key_when_the_answer_gets_lost() {
    for (batched, lease) in [(false, false), (false, true), (true, false), (true, true)] {
        let when = format!("batched {batched}, lease {lease}");
        let b = Arc::new(Bucket::default());
        let who = Client::new(&b);
        let db = app(&who, App { own_key: true, batched, lease }).unwrap();
        who.loses_an_answer.store(true, Ordering::SeqCst);
        let first = first_write(&db);
        assert!(!who.loses_an_answer.load(Ordering::SeqCst), "{when}: the key was not saved");
        db.state.inner.lock().load_initial_index().unwrap();
        let again = first_write(&db);
        assert!(first.is_ok() || again.is_ok(), "{when}: {first:?}, {again:?}");
        assert!(String::from_utf8_lossy(&dy(&b).get_object("p/manifest.json").unwrap().body).contains("wrapped_dek"));
        drop(db);
        assert_eq!(found(&b, &when), Some((vec![], true)), "{when}");
    }
}

/// What a `push` leaves when it dies between its two requests.
fn leave_an_empty_manifest(b: &Arc<Bucket>, f: &Files) {
    let dead = Client::new(b);
    dead.dead_from.store(4, Ordering::SeqCst);
    let file = f.db(&uuid::Uuid::new_v4().simple().to_string(), 5, 4096);
    push_as(&dead, &file, Some(&main_key())).unwrap_err();
    assert_eq!(b.keys("p/"), ["p/manifest.json"]);
}

/// What an app with a key of its own leaves when it dies between its two requests.
fn leave_an_own_key(b: &Arc<Bucket>) {
    let db = app(&Client::new(b), STRICT).unwrap();
    first_write(&db).unwrap();
    drop(db);
    for commit in b.keys("p/ltx/") {
        dy(b).delete_object(&commit).unwrap();
    }
}

/// A running app with the main key looks for news. Whether it finds a commit or only a first step: another app's own key comes along.
#[test]
fn a_look_for_news_brings_the_key() {
    for with_commit in [true, false] {
        let b = Arc::new(Bucket::default());
        let db = app(&Client::new(&b), App { own_key: false, ..STRICT }).unwrap();
        if with_commit {
            first_write(&app(&Client::new(&b), STRICT).unwrap()).unwrap();
        } else {
            leave_an_own_key(&b);
        }
        let mut g = db.state.inner.lock();
        g.catch_up_inner_opts(true).unwrap();
        assert!(g.manifest_wrapped_dek.is_some() && !g.has_open_key(), "with a commit: {with_commit}");
    }
}

/// `rekey` wraps the key of a database anew, and another connection of the app loads that while a commit is on its way. It goes on.
#[test]
fn a_commit_goes_on_after_the_key_was_wrapped_anew() {
    let own_key = || {
        let db = app(&Client::new(&Arc::new(Bucket::default())), STRICT).unwrap();
        first_write(&db).unwrap();
        db
    };
    let (db, another) = (own_key(), own_key());
    let used = db.state.inner.lock().manifest_wrapped_dek.clone();
    db.state.inner.lock().manifest_wrapped_dek = another.state.inner.lock().manifest_wrapped_dek.clone();
    settle_first_key(&db.state.inner, Some(used), Instant::now() + Duration::from_secs(30)).unwrap();
}

/// A commit is encrypted before the bucket says which key the database has. In between, another connection of the app can read
/// again and take the key that is there. Then the commit must not go up any more. `false` if that moment was over too soon, and
/// nothing was tested.
fn the_key_goes_during_a_commit(f: &Files, own_key: bool, large: bool) -> bool {
    let b = Arc::new(Bucket::default());
    let who = Client::new(&b);
    let db = app(&who, App { own_key, ..STRICT }).unwrap();
    let writer = db.open_pooled_conn().unwrap();
    match own_key {
        true => leave_an_empty_manifest(&b, f),
        false => leave_an_own_key(&b),
    }
    let inner = Arc::clone(&db.state.inner);
    let mut has_written = false;
    let mut load_it_again = || {
        let mut g = inner.lock();
        has_written |= !g.dirty_pages.is_empty();
        // A large one goes up in pieces first.
        let encrypted = match large {
            true => who.asked.lock().iter().any(|a| a.contains("/snapshots/")),
            false => has_written && g.dirty_pages.is_empty(),
        };
        let in_time = encrypted && g.has_open_key();
        if in_time {
            g.load_initial_index().unwrap();
            assert!(!g.has_open_key());
        }
        in_time
    };
    let blob = if large { 300_000 } else { 30_000 };
    let sql = format!("BEGIN; {TABLE}; INSERT INTO t VALUES (9999, 'app', zeroblob({blob})); COMMIT");
    let first = std::thread::scope(|s| {
        let commit = s.spawn(move || writer.execute_batch(&sql));
        let mut in_time = false;
        while !in_time && !commit.is_finished() {
            in_time = load_it_again();
        }
        in_time.then(|| commit.join().unwrap())
    });
    let Some(first) = first else { return false };
    let when = format!("own key {own_key}, large {large}, the commit {first:?}");
    let there = found(&b, &when);
    assert_eq!(there.is_some_and(|t| t.1), first.is_ok(), "{when}");
    first.expect_err(&when);
    first_write(&db).or_else(|_| first_write(&db)).unwrap();
    assert!(found(&b, &when).is_some_and(|t| t.1), "{when}, and again");
    true
}

#[test]
fn a_commit_with_a_key_that_was_given_up_is_refused() {
    let f = Files::new();
    for (own_key, large) in [(true, false), (true, true), (false, false), (false, true)] {
        let in_time = (0..5_000).any(|_| the_key_goes_during_a_commit(&f, own_key, large));
        assert!(in_time, "own key {own_key}, large {large}: never in time");
    }
}

/// While the key is on its way, another connection loads the database again and finds nothing there.
#[test]
fn a_key_on_its_way_is_not_replaced() {
    let b = Arc::new(Bucket::default());
    let who = Client::new(&b);
    let db = app(&who, STRICT).unwrap();
    let inner = Arc::clone(&db.state.inner);
    *who.before_manifest.lock() = Some(Box::new(move || inner.lock().load_initial_index().unwrap()));
    db.conn().execute_batch(TABLE).unwrap();
    assert!(who.before_manifest.lock().is_none());
    first_write(&db).unwrap();
    drop(db);
    assert_eq!(found(&b, "a key on its way"), Some((vec![], true)));
}

/// It has a manifest, and all of its commits were cleaned up.
#[test]
fn a_push_sees_a_database_without_commits() {
    let f = Files::new();
    let (b, file) = (Arc::new(Bucket::default()), f.db("there", 150, 4096));
    push_as(&Client::new(&b), &file, Some(&main_key())).unwrap();
    b.objects.write().retain(|k, _| !k.contains("/ltx/"));
    let other = f.db("other", 5, 4096);
    for key in [Some(&main_key()), None] {
        assert!(matches!(push_as(&Client::new(&b), &other, key), Err(VfsError::Fenced)));
    }
    assert_eq!(remote(&b, "p", Some(&main_key())).unwrap(), local(&file));
}

/// Its first upload is a `push`. It tries again until that works.
#[test]
fn a_replicator_gets_over_a_first_upload_that_fails() {
    let f = Files::new();
    let file = f.db("replicated", 5, 4096);
    open_local_sqlite(&file).unwrap().execute_batch("PRAGMA journal_mode = WAL").unwrap();
    for fails_at in 1.. {
        let b = Arc::new(Bucket::default());
        let who = Client::new(&b);
        let store = Arc::clone(&who) as Arc<dyn BlockingObjectStore>;
        let mut replicator = crate::WalReplicator::new(store, &file, "p", Some(main_key()));
        who.dead_from.store(fails_at, Ordering::SeqCst);
        let failed = replicator.sync_once().is_err();
        who.dead_from.store(0, Ordering::SeqCst);
        replicator.sync_once().unwrap_or_else(|e| panic!("it failed at request {fails_at}, and then again: {e}"));
        assert_eq!(remote(&b, "p", Some(&main_key())).unwrap(), local(&file), "it failed at request {fails_at}");
        if !failed {
            assert!(fails_at > 4, "it made only {fails_at} requests");
            break;
        }
    }
}

/// Whatever a `push` leaves behind when it dies, the name can be used as before.
#[test]
fn a_push_that_dies_does_not_use_up_the_name() {
    let f = Files::new();
    let key = main_key();
    for rows in SMALL_AND_LARGE {
        let file = f.db(&format!("{rows}"), rows, 4096);
        for key in [Some(&key), None] {
            for dead_from in 1.. {
                let b = Arc::new(Bucket::default());
                let first = Client::new(&b);
                first.dead_from.store(dead_from, Ordering::SeqCst);
                let done = push_as(&first, &file, key).is_ok();
                let left = b.keys("p/");
                let when = format!("{rows} rows, key {}, dead from request {dead_from}, left {left:?}", key.is_some());

                let again = b.fork();
                if let Err(e) = push_as(&Client::new(&again), &file, key) {
                    assert!(matches!(e, VfsError::Fenced), "{when}: {e}");
                    assert!(left.iter().any(|k| k.contains("/ltx/")), "{when}: a second push is refused");
                }
                assert_eq!(remote(&again, "p", key).unwrap(), local(&file), "{when}");

                let shredded = b.fork();
                crate::ops::shred_prefix_with_store(dy(&shredded), "p").unwrap();
                push_as(&Client::new(&shredded), &file, key).unwrap_or_else(|e| panic!("{when}, after shred: {e}"));

                if key.is_some() {
                    let db = app(&Client::new(&b), STRICT).unwrap_or_else(|e| panic!("{when}: {e}"));
                    first_write(&db).unwrap_or_else(|e| panic!("{when}, an app: {e}"));
                    drop(db);
                    assert!(found(&b, &when).is_some_and(|t| t.1), "{when}");
                }
                if done {
                    break;
                }
            }
        }
    }
}

/// Without a key, nobody else's can be in the way.
#[test]
fn only_a_push_with_a_key_looks_after_the_key() {
    let f = Files::new();
    let commit = "CREATE p/ltx/0000000000000001.ltx";
    let look = Some("GET p/manifest.json");
    let end = [[look, look], [Some("CREATE p/manifest.json"), Some("REPLACE p/manifest.json")]];
    for (rows, end) in SMALL_AND_LARGE.into_iter().zip(end) {
        let file = f.db(&format!("{rows}"), rows, 4096);
        for (key, end) in [None, Some(main_key())].iter().zip(end) {
            let who = Client::new(&Arc::new(Bucket::default()));
            push_as(&who, &file, key.as_ref()).unwrap();
            let mut want = vec!["GET p/manifest.json", "LIST p/ltx/"];
            want.extend(key.as_ref().map(|_| "CREATE p/manifest.json"));
            want.push(commit);
            want.extend(end);
            assert_eq!(who.asked(), want, "{rows} rows, key {}", key.is_some());
        }
    }
}

/// At which of its steps a `push` that is alone uploads its commit.
fn commit_step(file: &Path) -> usize {
    let alone = Client::new(&Arc::default());
    push_as(&alone, file, Some(&main_key())).unwrap();
    let asked = alone.asked.lock();
    let commit = asked.iter().position(|a| a == "CREATE p/ltx/0000000000000001.ltx").unwrap();
    steps(&asked[..=commit])
}

/// An app can create the database while the commit of a `push` is on its way. After enough commits, its cleanup deletes
/// number 1, and then the late commit finds that number free.
#[test]
fn a_push_whose_commit_is_late_does_not_say_ok() {
    let f = Files::new();
    for rows in SMALL_AND_LARGE {
        let file = f.db(&format!("{rows}"), rows, 4096);
        let commit = commit_step(&file);
        for own_key in [false, true] {
            let when = format!("{rows} rows, own key {own_key}");
            let b = Arc::new(Bucket::default());
            let early = app(&Client::new(&b), App { own_key, ..STRICT }).unwrap();
            let pusher = Client::new(&b);
            let act = {
                let (b, when) = (Arc::clone(&b), when.clone());
                move || {
                    let db = app(&Client::new(&b), App { own_key, ..STRICT }).unwrap();
                    first_write(&db).unwrap();
                    // As a Rails app does it by itself: it compacts every 16 commits and keeps 32.
                    for n in 2..=48 {
                        db.conn().execute_batch("UPDATE t SET v = v || '.'").unwrap();
                        if n % 16 == 0 {
                            db.compact_and_gc().unwrap();
                        }
                    }
                    assert!(b.keys("p/ltx/0000000000000001.ltx").is_empty(), "{when}: number 1 is not free");
                }
            };
            *pusher.hook.lock() = Some((commit, Box::new(act)));
            let push = push_as(&pusher, &file, Some(&main_key()));
            assert!(pusher.hook.lock().is_none(), "{when}: they never met");
            assert!(matches!(push, Err(VfsError::Fenced)), "{when}: {push:?}");
            assert_eq!(found(&b, &when), Some((vec![], true)), "{when}");
            // Its file stays. A DELETE that arrives late would hit the next database with this name.
            assert_eq!(b.keys("p/ltx/0000000000000001.ltx").len(), 1, "{when}");
            assert!(!pusher.asked().iter().any(|a| a.starts_with("DELETE")), "{when}: {:?}", pusher.asked());
            // Somebody who has opened the name while it was empty must not take the late commit for the first one.
            let ids: Vec<i64> = rows_of(early.conn()).unwrap().iter().map(|r| r.0).collect();
            assert_eq!(ids, [9999], "{when}");
        }
    }
}

/// Its commit is the first one. Then an app opens the database, writes and compacts, before the `push` has looked.
#[test]
fn a_small_push_that_cannot_tell_leaves_its_commit_there() {
    let f = Files::new();
    let file = f.db("small", SMALL_AND_LARGE[0], 4096);
    let look = commit_step(&file) + 1;
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Then {
        CompactsOurs,
        CompactsOursAsV080Does,
        Writes,
        WritesAndCleansUp,
    }
    use Then::*;
    for then in [CompactsOurs, CompactsOursAsV080Does, Writes, WritesAndCleansUp] {
        let first = "p/ltx/0000000000000001.ltx";
        let b = Arc::new(Bucket::default());
        let pusher = Client::new(&b);
        let app_writes = !matches!(then, CompactsOurs | CompactsOursAsV080Does);
        let act = {
            let b = Arc::clone(&b);
            move || {
                let db = app(&Client::new(&b), STRICT).unwrap();
                if app_writes {
                    first_write(&db).unwrap();
                    (0..4).for_each(|_| db.conn().execute_batch("UPDATE t SET v = v || '.' WHERE id = 9999").unwrap());
                }
                let mut manifest = db.compact_and_gc().unwrap().manifest;
                assert_eq!(manifest.snapshot_txid, if app_writes { 6 } else { 1 });
                if then == CompactsOursAsV080Does {
                    assert!(manifest.last_ltx.take().is_some());
                    b.store("p/manifest.json", serde_json::to_vec(&manifest).unwrap()).unwrap();
                }
                if then == WritesAndCleansUp {
                    for n in 7..=48 {
                        db.conn().execute_batch("UPDATE t SET v = v || '.' WHERE id = 9999").unwrap();
                        if n % 16 == 0 {
                            db.compact_and_gc().unwrap();
                        }
                    }
                }
                let two = b.keys("p/ltx/").iter().any(|k| k.ends_with("/0000000000000002.ltx"));
                assert_eq!(two, then == Writes, "{:?}", b.keys("p/ltx/"));
            }
        };
        *pusher.hook.lock() = Some((look, Box::new(act)));
        let push = push_as(&pusher, &file, Some(&main_key()));
        assert!(pusher.hook.lock().is_none(), "{then:?}: they never met");
        if then == CompactsOurs {
            assert_eq!(push.unwrap().txid, 1);
        } else {
            assert!(matches!(push, Err(VfsError::Fenced)), "{then:?}: {push:?}");
        }
        assert_eq!(found(&b, &format!("{then:?}")), Some((local(&file), app_writes)), "{then:?}");
        assert!(!pusher.asked().iter().any(|a| a.starts_with("DELETE")), "{then:?}: {:?}", pusher.asked());
        if then == WritesAndCleansUp {
            assert!(b.keys(first).is_empty());
            continue;
        }
        // Restore points stand on it.
        let mut at_first = S3VfsOptions::new("p");
        at_first.encryption_key = Some(main_key());
        at_first.pin_txid = Some(1);
        let at_first = S3SqliteDb::open_with_store(dy(&b), at_first).unwrap_or_else(|e| panic!("{then:?}: {e}"));
        assert_eq!(rows_of(at_first.conn()).unwrap(), local(&file), "{then:?}");
    }
}

#[test]
fn a_small_push_that_cannot_look_does_not_say_ok() {
    let f = Files::new();
    let file = f.db("small", SMALL_AND_LARGE[0], 4096);
    let b = Arc::new(Bucket::default());
    let pusher = Client::new(&b);
    pusher.dead_from.store(commit_step(&file) + 1, Ordering::SeqCst);
    let said = push_as(&pusher, &file, Some(&main_key())).unwrap_err().to_string();
    // Without another file name, `pull` would replace the file that the user wants to push.
    assert!(said.contains("may be in 'p'") && said.contains("`litebucket pull --prefix p -o <a new file>`"), "{said}");
    assert_eq!(found(&b, "it can't look"), Some((local(&file), false)));
    let again = push_as(&Client::new(&b), &file, Some(&main_key()));
    assert!(matches!(again, Err(VfsError::Fenced)), "{again:?}");
}

/// An app is not a `push`: its late first commit has to go, also if commit 2 is there. Another process that opened the empty
/// name would take it for the real one, and build on it.
#[test]
fn the_late_first_commit_of_an_app_goes() {
    let first = "p/ltx/0000000000000001.ltx";
    let mains = App { own_key: false, ..STRICT };
    let step = {
        let alone = Client::new(&Arc::default());
        first_write(&app(&alone, mains).unwrap()).unwrap();
        let asked = alone.asked.lock();
        steps(&asked[..=asked.iter().position(|a| *a == format!("CREATE {first}")).unwrap()])
    };
    let b = Arc::new(Bucket::default());
    let late = Client::new(&b);
    // Checked at the end: this runs inside a `COMMIT`, and SQLite makes an I/O error of a panic there.
    let there = Arc::new(Mutex::new((true, false)));
    let act = {
        let (b, there) = (Arc::clone(&b), Arc::clone(&there));
        move || {
            let db = app(&Client::new(&b), mains).unwrap();
            db.conn().execute_batch(&format!("BEGIN; {TABLE}; INSERT INTO t VALUES (1, 'theirs', x'00'); COMMIT")).unwrap();
            db.compact_and_gc().unwrap();
            for _ in 0..33 {
                db.conn().execute_batch("UPDATE t SET v = v || '.'").unwrap();
            }
            db.compact_and_gc().unwrap();
            let is_there = |n: u64| !b.keys(&format!("p/ltx/{n:016x}.ltx")).is_empty();
            *there.lock() = (is_there(1), is_there(2));
        }
    };
    *late.hook.lock() = Some((step, Box::new(act)));
    let db = app(&late, mains).unwrap();
    let first_try = first_write(&db);
    assert!(late.hook.lock().is_none(), "they never met");
    assert_eq!(*there.lock(), (false, true), "only number 1 has to be free");
    assert!(late.asked().contains(&format!("DELETE {first}")), "{:?}", late.asked());
    assert!(first_try.is_err());
    assert!(b.keys(first).is_empty(), "its file is still there");
}

// ------------------------------------------------------------------ a bucket that never answers

/// A bucket that takes every chunk and never answers: an upload costs its whole time limit.
fn silent_bucket() -> Arc<Bucket> {
    let b = Arc::new(Bucket::default());
    b.parallel.store(true, Ordering::SeqCst);
    b.silent_ms.store(100, Ordering::SeqCst);
    b
}

/// Four uploads run at a time. None may start after one has failed.
fn assert_waited_once(b: &Bucket, started: Instant) {
    let (uploads, took) = (b.chunk_uploads.load(Ordering::SeqCst), started.elapsed());
    assert!(uploads <= 4 && took < Duration::from_secs(5), "{uploads} uploads in {took:?}");
    b.silent_ms.store(0, Ordering::SeqCst);
    b.refused_chunk.store(0, Ordering::SeqCst);
}

/// Writes on, compacts, and checks that the chunks of the failed upload are gone: each one that is there belongs to the
/// live snapshot, or to an older one that is kept for restores.
fn assert_cleaned_up_later(b: &Arc<Bucket>, prefix: &str) {
    let db = open(b, prefix, None).unwrap();
    for _ in 0..3 {
        db.conn().execute("UPDATE t SET v = v || '+' WHERE id = 1", []).unwrap();
    }
    db.compact_and_gc().unwrap();
    let kept = b.keys(&format!("{prefix}/snapshots/base-")).into_iter().chain([format!("{prefix}/manifest.json")]);
    let used: BTreeSet<String> = kept
        .map(|list| serde_json::from_slice::<SnapshotManifest>(&b.objects.read()[&list].0).unwrap())
        .flat_map(|snapshot| snapshot.chunks.into_iter().map(|c| c.key))
        .collect();
    let there: BTreeSet<String> = b.keys(&format!("{prefix}/snapshots/c")).into_iter().collect();
    assert_eq!(there, used, "after a compaction");
}

#[test]
fn a_big_commit_waits_only_once_for_a_silent_bucket() {
    let b = silent_bucket();
    let db = open(&b, "prod", None).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, pad BLOB)").unwrap();
    let forty_mb = "BEGIN;
        WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 40)
        INSERT INTO t SELECT i, 'big', randomblob(1000000) FROM s;";
    db.conn().execute_batch(forty_mb).unwrap();
    let started = Instant::now();
    db.conn().execute_batch("COMMIT").unwrap_err();
    assert_waited_once(&b, started);
    let _ = db.conn().execute_batch("ROLLBACK");

    db.conn().execute_batch(forty_mb).unwrap();
    db.conn().execute_batch("COMMIT").unwrap();
    assert_eq!(remote(&b, "prod", None).unwrap().len(), 40);
}

#[test]
fn a_push_stops_at_its_first_failed_chunk() {
    let f = Files::new();
    let src = f.db("src", 2000, 4096);
    for force in [false, true] {
        let b = silent_bucket();
        // This one fails first, long before the others give up.
        b.silent_ms.store(500, Ordering::SeqCst);
        b.refused_chunk.store(2, Ordering::SeqCst);
        let started = Instant::now();
        let err = push(&b, "prod", &src, false, None).unwrap_err().to_string();
        assert_waited_once(&b, started);
        assert!(err.contains("refused"), "the first error is the one to report: {err}");
        // Only chunks, and no manifest that would name them.
        assert!(!b.keys("prod/snapshots/c").is_empty());
        assert_eq!(b.keys("prod/"), b.keys("prod/snapshots/c"));

        push(&b, "prod", &src, force, None).unwrap();
        assert_eq!(remote(&b, "prod", None).unwrap(), local(&src));
        if force {
            assert_no_leftovers(&b, "prod", "after a forced push");
        }
        assert_cleaned_up_later(&b, "prod");
    }
}

#[test]
fn a_first_replication_waits_only_once_for_a_silent_bucket() {
    use crate::wal_replicator::{WalReplicator, WalReplicatorConfig};
    let f = Files::new();
    let src = f.db("src", 2000, 4096);
    // Without anything in the WAL, the replicator leaves its first upload to `push`.
    let app = open_local_sqlite(&src).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; UPDATE t SET v = 'new' WHERE id = 7")
        .unwrap();
    let b = silent_bucket();
    let cfg = WalReplicatorConfig { snapshot_chunk_pages: CHUNK, ..WalReplicatorConfig::default() };
    let mut rep = WalReplicator::with_config(dy(&b), &src, "prod", None, cfg);
    let started = Instant::now();
    rep.sync_once().unwrap_err();
    assert_waited_once(&b, started);

    rep.sync_once().unwrap();
    drop(rep);
    assert_eq!(remote(&b, "prod", None).unwrap(), local(&src));
    assert_cleaned_up_later(&b, "prod");
}
