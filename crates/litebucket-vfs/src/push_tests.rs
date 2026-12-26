//! `push --force` on top of an existing database: the old one or the new one is always there.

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
        let sent = self.uploaded.fetch_add(body.len(), Ordering::SeqCst) + body.len();
        let cap = self.outage_after_bytes.load(Ordering::SeqCst);
        if cap > 0 && sent > cap {
            return Err(S3Error::Status { status: 503, key: key.into(), body: String::new() });
        }
        let etag = format!("\"{}\"", hex::encode(&Sha256::digest(&body)[..16]));
        self.objects.write().insert(key.into(), (body.into(), etag.clone()));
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
        if self.objects.read().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        if key.contains("/snapshots/c") {
            self.chunk_uploads.fetch_add(1, Ordering::SeqCst);
            let refused = self.refused_chunk.load(Ordering::SeqCst);
            if refused > 0 && key.contains(&format!("/c{refused:08x}-")) {
                return Err(S3Error::Status { status: 403, key: key.into(), body: "refused".into() });
            }
            let limit = self.silent_ms.load(Ordering::SeqCst);
            if limit > 0 {
                self.store(key, body)?;
                std::thread::sleep(Duration::from_millis(limit));
                return Err(S3Error::Status { status: 408, key: key.into(), body: "no answer".into() });
            }
        }
        self.store(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.step()?;
        if self.objects.read().get(key).is_none_or(|(_, cur)| cur != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.store(key, body)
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
    assert_no_leftover_chunks(b, prefix, when);
    assert_eq!(b.keys(&format!("{prefix}/ltx/")).len(), 1, "{when}");
}

fn assert_no_leftover_chunks(b: &Bucket, prefix: &str, when: &str) {
    let m: SnapshotManifest =
        serde_json::from_slice(&b.objects.read()[&format!("{prefix}/manifest.json")].0).unwrap();
    let mut live: Vec<String> = m.chunks.into_iter().map(|c| c.key).chain(m.boot_pack_key).collect();
    live.sort();
    let mut there = b.keys(&format!("{prefix}/snapshots/"));
    // What a cleanup that died had on its list. It holds names, no data.
    there.retain(|k| !k.contains("/.retiring/"));
    assert_eq!(there, live, "{when}");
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

/// Writes on, compacts, and checks that the chunks of the failed upload are gone.
fn assert_cleaned_up_later(b: &Arc<Bucket>, prefix: &str) {
    let db = open(b, prefix, None).unwrap();
    for _ in 0..3 {
        db.conn().execute("UPDATE t SET v = v || '+' WHERE id = 1", []).unwrap();
    }
    db.compact_and_gc().unwrap();
    assert_no_leftover_chunks(b, prefix, "after a compaction");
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
    drop(db);
    assert_cleaned_up_later(&b, "prod");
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
