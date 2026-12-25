//! `push --force` on top of an existing database: what survives, and what is sent.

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
    /// The next read of a manifest gets a 503.
    manifest_503: AtomicBool,
    parallel: AtomicBool,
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
        if key.ends_with("manifest.json") && self.manifest_503.swap(false, Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: String::new() });
        }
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
    assert_eq!(remote(&b, "app/preview", None).unwrap(), local(&first));

    let second = f.edited(&first, "second", EDIT);
    push(&b, "app/main", &second, true, None).unwrap();

    assert_eq!(remote(&b, "app/main", None).unwrap(), local(&second));
    assert_eq!(remote(&b, "app/preview", None).unwrap(), local(&first));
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

// ------------------------------------------------------------------ crashes and races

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
    };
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
        case("envelope of another key", enveloped(), n1, &second, n2),
        case("plain to encrypted", holding(&first, None), None, &second, n1),
        case("encrypted to plain", holding(&first, n1), n1, &second, None),
        case("envelope to plain", enveloped(), n1, &second, None),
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
        case("unreadable manifest", broken(&|b| b.corrupt("p/manifest.json", b"{oops".to_vec())), None, &second, None),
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
        case("no frames, unreadable manifest", broken(&|b| {
            b.corrupt("p/manifest.json", Vec::new());
            b.objects.write().retain(|k, _| !k.starts_with("p/ltx/"));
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

#[test]
fn a_forced_push_works_over_anything() {
    let f = Files::new();
    for c in cases(&f) {
        c.push(&c.bucket).unwrap_or_else(|e| panic!("{}: {e}", c.name));
        assert!(c.is_new(&c.bucket, "after the push"), "{}: the new version must be live", c.name);
        // The chain checks every chunk and frame that is still needed.
        let db = open(&c.bucket, "p", c.new_key.as_ref()).unwrap();
        if c.old.is_some() && c.old_key.is_some() == c.new_key.is_some() {
            db.verify_ltx_chain().unwrap_or_else(|e| panic!("{}: {e}", c.name));
        }
        // And it is an ordinary database again.
        db.conn().execute("UPDATE t SET v = 'after' WHERE id = 5", []).unwrap();
        db.compact_and_gc().unwrap();
        drop(db);
        let after = remote(&c.bucket, "p", c.new_key.as_ref()).unwrap();
        assert_eq!(after.iter().filter(|r| r.1 == "after").count(), 1, "{}", c.name);
        assert!(c.bucket.keys("_litebucket_overlay_pins/").is_empty(), "{}: pin left", c.name);
    }
}

#[test]
fn a_crash_after_any_request_leaves_the_old_or_the_new_version() {
    let f = Files::new();
    for c in cases(&f) {
        let mut turned_new = false;
        for dead_from in 1.. {
            let b = c.bucket.fork();
            b.dead_from.store(dead_from, Ordering::SeqCst);
            let done = c.push(&b).is_ok();
            let survived = b.requests.load(Ordering::SeqCst) < dead_from;
            b.dead_from.store(0, Ordering::SeqCst);
            let is_new = c.is_new(&b, &format!("dead from request {dead_from}"));
            assert!(is_new || !turned_new, "{}: the version must flip once", c.name);
            turned_new = is_new;
            // Whatever the dead process left behind, the next push gets through.
            expire_leases(&b);
            c.push(&b).unwrap_or_else(|e| panic!("{}, again after {dead_from}: {e}", c.name));
            assert!(c.is_new(&b, "after pushing again"), "{}", c.name);
            if survived {
                assert!(done, "{}: a push nobody disturbed must succeed", c.name);
                break;
            }
        }
        assert!(turned_new);
    }
}

/// Time passes: the lease of a dead process runs out.
fn expire_leases(b: &Bucket) {
    let key = "p/write_lock.json";
    let Some((body, _)) = b.objects.read().get(key).cloned() else { return };
    let mut lock: WriteLockRecord = serde_json::from_slice(&body).unwrap();
    lock.expires_at_ms = 0;
    b.store(key, serde_json::to_vec(&lock).unwrap()).unwrap();
}

/// Another process that only compacts does not move the head, so the push cannot tell from losing
/// its txid that the chunks it wants to reuse are being collected.
#[test]
fn a_compaction_during_a_push_never_takes_a_reused_chunk() {
    let f = Files::new();
    let first = f.db("first", 150, 4096);
    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    let seed = Arc::new(Bucket::default());
    push(&seed, "p", &first, false, None).unwrap();
    // Newer frames change a page in every chunk. The file to push still matches the old chunks.
    // One row at a time: a commit larger than a chunk would replace the chunks by itself.
    let db = open(&seed, "p", None).unwrap();
    for id in (1..150).step_by(10) {
        db.conn().execute("UPDATE t SET v = 'newer' WHERE id = ?1", [id]).unwrap();
    }
    drop(db);
    assert_eq!(manifest(&seed, "p").snapshot_txid, 1, "the commits must still be frames");
    let run = |at: usize, mutant_hooks: VfsMutantHooks| {
        let b = seed.fork();
        let other = Arc::clone(&b);
        *b.hook.lock() = Some((
            at,
            Box::new(move || {
                open(&other, "p", None).unwrap().compact_and_gc().unwrap();
            }),
        ));
        let opts = PushOptions { force: true, mutant_hooks, ..Default::default() };
        let rep = push_sqlite_file_with_store_chunk_pages_opts(dy(&b), "p", &second, opts, CHUNK);
        let reused = rep.unwrap_or_else(|e| panic!("compaction at {at}: {e}")).chunks_reused;
        let ran = b.hook.lock().take().is_none();
        (remote(&b, "p", None), ran, reused)
    };
    let mut broken_without_pin = 0;
    for at in 1.. {
        let (now, ran, reused) = run(at, VfsMutantHooks::default());
        assert_eq!(now.as_ref(), Ok(&local(&second)), "compaction at {at}");
        if !ran {
            assert!(at > 8, "the push made only {at} requests");
            assert!(reused > 0, "nothing was reused, so nothing was tested");
            break;
        }
        let no_pin = VfsMutantHooks { push_skips_pin: true, ..Default::default() };
        broken_without_pin += (run(at, no_pin).0 != Ok(local(&second))) as usize;
    }
    assert!(broken_without_pin > 0, "this test would not notice a missing pin");
}

/// At every request of a push, let another process write, compact and collect with the shortest
/// retention there is.
#[test]
fn a_writer_that_compacts_during_a_push_never_breaks_it() {
    let f = Files::new();
    let first = f.db("first", 150, 4096);
    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    let alone = Arc::new(Bucket::default());
    push(&alone, "p", &first, false, None).unwrap();
    // A live branch makes cleanup keep every later frame, and so every txid taken.
    let branched = alone.fork();
    branch(&branched, "p", "preview");
    // `flaky`: the push cannot read the manifest right after the writer is done. That is where it
    // finds out that its frame is hidden behind a newer snapshot.
    for (seed, flaky) in [(&alone, false), (&alone, true), (&branched, false), (&branched, true)] {
        for at in 1.. {
            let b = seed.fork();
            let other = Arc::clone(&b);
            *b.hook.lock() = Some((
                at,
                Box::new(move || {
                    let db = open(&other, "p", None).unwrap();
                    for _ in 0..3 {
                        // Rewrites every chunk, so that all of the old ones become garbage.
                        db.conn().execute("UPDATE t SET pad = randomblob(1000)", []).unwrap();
                    }
                    db.compact_and_gc().unwrap();
                    other.manifest_503.store(flaky, Ordering::SeqCst);
                }),
            ));
            let pushed = push(&b, "p", &second, true, None);
            b.manifest_503.store(false, Ordering::SeqCst);
            let ran = b.hook.lock().take().is_none();
            let when = format!("writer at {at}, flaky {flaky}, push {:?}", pushed.as_ref().map(|r| r.txid));
            assert!(pushed.is_ok() || flaky, "{when}");
            let now = remote(&b, "p", None).unwrap_or_else(|e| panic!("{when}: {e}"));
            // The writer came either before the push, which replaced its rows, or after it. Either
            // way, a push that says it succeeded is there.
            if pushed.is_ok() {
                assert_eq!(now.iter().filter(|r| r.1 == "second").count(), 1, "{when}");
            }
            if !b.keys("preview/").is_empty() {
                assert_eq!(remote(&b, "preview", None).unwrap(), local(&first), "{when}");
            }
            if !ran {
                assert!(at > 8, "the push made only {at} requests");
                break;
            }
        }
    }
}

// ------------------------------------------------------------------ other writers

#[test]
fn a_commit_that_beats_the_push_stays_in_the_history() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 150, 4096);
    push(&b, "p", &first, false, None).unwrap();
    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");

    // The other process commits txid 2 just before the push does.
    let probe = b.fork();
    push(&probe, "p", &second, true, None).unwrap();
    let total = probe.requests.load(Ordering::SeqCst);
    let mut seen = false;
    for at in 1..=total {
        let b = b.fork();
        let other = Arc::clone(&b);
        *b.hook.lock() = Some((
            at,
            Box::new(move || {
                let db = open(&other, "p", None).unwrap();
                db.conn().execute("UPDATE t SET v = 'other' WHERE id = 7", []).unwrap();
            }),
        ));
        let rep = push(&b, "p", &second, true, None).unwrap();
        if rep.txid == 3 {
            seen = true;
            assert_eq!(remote(&b, "p", None).unwrap(), local(&second));
            let mut o = S3VfsOptions::new("p");
            o.pin_txid = Some(2);
            let before = S3SqliteDb::open_with_store(dy(&b), o).unwrap();
            let v: String =
                before.conn().query_row("SELECT v FROM t WHERE id = 7", [], |r| r.get(0)).unwrap();
            assert_eq!(v, "other");
        }
    }
    assert!(seen, "no interleaving had the other commit first");
}

#[test]
fn the_lease_holder_flushes_before_the_push_and_continues_after_it() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    b.parallel.store(true, Ordering::SeqCst);
    let first = f.db("first", 150, 4096);
    push(&b, "p", &first, false, None).unwrap();

    let mut o = S3VfsOptions::new("p");
    o.sync_mode = SyncMode::Batched;
    o.flush_interval_ms = 60_000; // the commit stays in memory until someone asks for the lease
    o.write_lease = true;
    o.auto_refresh_on_lock = true;
    let app = S3SqliteDb::open_with_store(dy(&b), o).unwrap();
    app.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    app.conn().execute("UPDATE t SET v = 'staged' WHERE id = 7", []).unwrap();
    assert_eq!(app.current_txid(), 1, "not in the bucket yet");
    assert!(app.holds_write_lease());

    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    let rep = push(&b, "p", &second, true, None).unwrap();
    assert_eq!(rep.txid, 3, "the staged commit came first");
    let mut o = S3VfsOptions::new("p");
    o.pin_txid = Some(2);
    let before = S3SqliteDb::open_with_store(dy(&b), o).unwrap();
    let v: String = before.conn().query_row("SELECT v FROM t WHERE id = 7", [], |r| r.get(0)).unwrap();
    assert_eq!(v, "staged");

    // The app goes on, on top of the pushed version.
    app.conn().execute("UPDATE t SET v = 'later' WHERE id = 8", []).unwrap();
    app.flush().unwrap();
    let now = remote(&b, "p", None).unwrap();
    let v = |id: usize| now[id - 1].1.as_str();
    assert_eq!((v(7), v(8), v(100)), ("first-7", "later", "second"));
}

#[test]
fn a_writer_that_keeps_the_lease_is_fenced() {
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

// ------------------------------------------------------------------ what is sent

fn manifest(b: &Bucket, prefix: &str) -> SnapshotManifest {
    serde_json::from_slice(&b.objects.read()[&format!("{prefix}/manifest.json")].0).unwrap()
}

#[test]
fn only_changed_chunks_are_uploaded_and_the_old_version_can_be_restored() {
    let k = EncryptionKey::from_bytes([1; 32]);
    for key in [None, Some(&k)] {
        for parallel in [false, true] {
            let (b, f) = (Arc::new(Bucket::default()), Files::new());
            b.parallel.store(parallel, Ordering::SeqCst);
            let first = f.db("first", 400, 4096);
            push(&b, "p", &first, false, key).unwrap();
            let chunks = manifest(&b, "p").chunks.len();
            let second = f.edited(&first, "second", EDIT);
            let sent = b.uploaded.load(Ordering::SeqCst);
            let rep = push(&b, "p", &second, true, key).unwrap();
            // The chunk with the row, and the one with page 1.
            assert_eq!(rep.chunks_reused, chunks - 2);
            assert_eq!(rep.txid, 2);
            let sent = b.uploaded.load(Ordering::SeqCst) - sent;
            let two_chunks = 2 * CHUNK as usize * 4096;
            assert!(sent > two_chunks && sent < two_chunks + 60_000, "sent {sent} bytes");
            assert_eq!(remote(&b, "p", key).unwrap(), local(&second));

            let mut o = S3VfsOptions::new("p");
            (o.pin_txid, o.encryption_key) = (Some(1), key.cloned());
            let old = S3SqliteDb::open_with_store(dy(&b), o).unwrap();
            assert_eq!(rows_of(old.conn()).unwrap(), local(&first));
            let deep = verify_prefix_streaming_with_store(dy(&b), "p", None, key.cloned()).unwrap();
            assert_eq!(deep.manifest_checksum_matched, Some(true));
        }
    }
}

/// Anyone who can choose the bytes of a row can make a CRC collide, so equal checksums must not
/// count as equal chunks.
#[test]
fn a_crc_collision_is_not_taken_for_an_unchanged_chunk() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 400, 4096);
    // Adding a multiple of CRC-64/XZ's polynomial anywhere in a page leaves its CRC alone.
    let nudge = (1u128 | (0xC96C_5795_D787_0F42_u128 << 1)).to_le_bytes();
    let mut bytes = std::fs::read(&first).unwrap();
    let pad: Vec<u8> = open_local_sqlite(&first)
        .unwrap()
        .query_row("SELECT pad FROM t WHERE id = 200", [], |r| r.get(0))
        .unwrap();
    let at = bytes.windows(pad.len()).position(|w| w == pad).unwrap() + 100;
    for (i, n) in nudge[..9].iter().enumerate() {
        bytes[at + i] ^= n;
    }
    let second = f.0.join("second");
    std::fs::write(&second, &bytes).unwrap();
    let pgno = (at / 4096) as u32 + 1;
    let page = |all: &[u8]| page_checksum(pgno, &all[(pgno as usize - 1) * 4096..pgno as usize * 4096]);
    assert_eq!(page(&std::fs::read(&first).unwrap()), page(&bytes), "the checksums must collide");
    assert_ne!(local(&first), local(&second));

    push(&b, "p", &first, false, None).unwrap();
    push(&b, "p", &second, true, None).unwrap();
    assert_eq!(remote(&b, "p", None).unwrap(), local(&second));
}

/// A release that does not know `identity` drops it when it rewrites the manifest.
#[test]
fn chunks_without_an_identity_are_uploaded_again() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 400, 4096);
    push(&b, "p", &first, false, None).unwrap();
    let mut m = manifest(&b, "p");
    let kept = 3;
    m.chunks.iter_mut().skip(kept).for_each(|c| c.identity = None);
    b.corrupt("p/manifest.json", serde_json::to_vec(&m).unwrap());
    let rep = push(&b, "p", &first, true, None).unwrap();
    assert_eq!(rep.chunks_reused, kept);
    assert_eq!(remote(&b, "p", None).unwrap(), local(&first));
    assert!(manifest(&b, "p").chunks.iter().all(|c| c.identity.is_some()));
}

#[test]
fn a_branch_that_is_pushed_over_stands_on_its_own() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 150, 4096);
    push(&b, "app/main", &first, false, None).unwrap();
    crate::ops::branch_sqlite_prefix_with_store_ttl(
        dy(&b), "app/main", "app/preview", None, false, None, None, true, Some(3600),
    )
    .unwrap();
    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    push(&b, "app/preview", &second, true, None).unwrap();
    let m = manifest(&b, "app/preview");
    assert!(m.chunks.iter().all(|c| c.key.starts_with("app/preview/")));
    // As before this change: the result neither expires nor depends on its old parent.
    assert_eq!((m.expires_at_ms, m.fork_parent_prefix), (None, None));
    crate::ops::shred_prefix_with_store(dy(&b), "app/main").unwrap();
    assert_eq!(remote(&b, "app/preview", None).unwrap(), local(&second));
}

// ------------------------------------------------------------------ cleanup

fn push_with(b: &Arc<Bucket>, path: &Path, history: PushHistory) -> PushReport {
    let opts = PushOptions { force: true, history, ..Default::default() };
    push_sqlite_file_with_store_chunk_pages_opts(dy(b), "p", path, opts, CHUNK).unwrap()
}

#[test]
fn a_push_keeps_at_least_the_history_the_app_keeps() {
    if ["LITEBUCKET_RETAIN_TXIDS", "LITEBUCKET_RETAIN_HOURS"].iter().any(|k| std::env::var(k).is_ok()) {
        return; // the environment decides, for the app as well
    }
    let with = |retain_txids, retain_hours| {
        push::retention(DefaultVfsDefaults { retain_txids, retain_hours, ..Default::default() })
    };
    assert_eq!(with(None, 0), (32, 168));
    assert_eq!(with(Some(64), 720), (64, 720));
    assert_eq!(with(Some(64), 24), (64, 168));
}

#[test]
fn erasing_history_keeps_only_the_new_version_and_live_branches() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 400, 4096);
    push(&b, "p", &first, false, None).unwrap();
    let second = f.edited(&first, "second", EDIT);
    push_with(&b, &second, PushHistory::Retain);
    assert_eq!(b.keys("p/ltx/").len(), 2, "both versions are kept");
    branch(&b, "p", "preview");

    let third = f.edited(&second, "third", "UPDATE t SET v = 'third' WHERE id = 1");
    push_with(&b, &third, PushHistory::Erase);
    assert_eq!(remote(&b, "p", None).unwrap(), local(&third));
    assert_eq!(remote(&b, "preview", None).unwrap(), local(&second));

    crate::ops::shred_prefix_with_store(dy(&b), "preview").unwrap();
    push_with(&b, &first, PushHistory::Erase);
    let m = manifest(&b, "p");
    let mut live: Vec<String> = m.chunks.iter().map(|c| c.key.clone()).chain(m.boot_pack_key).collect();
    live.sort();
    assert_eq!(b.keys("p/snapshots/"), live, "nothing but the live version is left");
    assert_eq!(b.keys("p/ltx/").len(), 1);
    assert_eq!(remote(&b, "p", None).unwrap(), local(&first));
}

#[test]
fn a_forced_redacted_clone_leaves_no_trace_of_what_it_replaced() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let src = f.db("src", 20, 4096);
    let src = f.edited(&src, "src2", "UPDATE t SET v = 'SECRET-NAME' WHERE id = 3");
    push(&b, "prod", &src, false, None).unwrap();
    let clone = |redact: Option<&str>, force| {
        crate::ops::clone_sqlite_prefix_with_store(dy(&b), "prod", "staging", None, redact, force, None)
            .unwrap()
    };
    clone(None, false);
    let leaked = || {
        b.objects.read().iter().any(|(k, (body, _))| {
            k.starts_with("staging/") && body.windows(11).any(|w| w == b"SECRET-NAME")
        })
    };
    assert!(leaked());
    clone(Some("UPDATE t SET v = 'x'"), true);
    assert!(!leaked(), "the copy that was replaced is still in the bucket");
    assert_eq!(remote(&b, "staging", None).unwrap()[2].1, "x");
}

#[test]
fn a_dead_push_blocks_cleanup_only_for_a_while() {
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 150, 4096);
    push(&b, "p", &first, false, None).unwrap();
    let old: Vec<String> = manifest(&b, "p").chunks.into_iter().map(|c| c.key).collect();
    // Dies while uploading, with its pin in place.
    let second = f.edited(&first, "second", "UPDATE t SET v = 'second' WHERE id = 100");
    b.dead_from.store(b.requests.load(Ordering::SeqCst) + 8, Ordering::SeqCst);
    push(&b, "p", &second, true, None).unwrap_err();
    b.dead_from.store(0, Ordering::SeqCst);
    let pins = b.keys("_litebucket_overlay_pins/");
    assert_eq!(pins.len(), 1);

    let churn = || {
        let db = open(&b, "p", None).unwrap();
        for _ in 0..3 {
            db.conn().execute("UPDATE t SET pad = randomblob(1000)", []).unwrap();
        }
        db.compact_and_gc().unwrap();
        old.iter().filter(|k| b.objects.read().contains_key(*k)).count()
    };
    assert_eq!(churn(), old.len(), "the pin protects the chunks it names");
    let mut pin: BranchPinRecord = serde_json::from_slice(&b.objects.read()[&pins[0]].0).unwrap();
    pin.expires_at_ms = Some(1);
    b.corrupt(&pins[0], serde_json::to_vec(&pin).unwrap());
    assert_eq!(churn(), 0, "an expired pin protects nothing");
    assert!(b.keys("_litebucket_overlay_pins/").is_empty());
}

#[test]
fn without_permission_to_pin_everything_is_uploaded() {
    /// Refuses writes outside the database's own prefix, as scoped credentials do.
    struct Scoped(Arc<Bucket>);
    impl BlockingObjectStore for Scoped {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.0.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
            self.0.get_range(key, start, end)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            if !key.starts_with("p/") {
                return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
            }
            self.0.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.0.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.0.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.0.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.0.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            self.0.metrics_snapshot()
        }
        fn reset_metrics(&self) {}
    }
    let (b, f) = (Arc::new(Bucket::default()), Files::new());
    let first = f.db("first", 150, 4096);
    push(&b, "p", &first, false, None).unwrap();
    let scoped: Arc<dyn BlockingObjectStore> = Arc::new(Scoped(Arc::clone(&b)));
    let rep = push_sqlite_file_with_store_chunk_pages(scoped, "p", &first, true, None, CHUNK).unwrap();
    assert_eq!((rep.txid, rep.chunks_reused), (2, 0));
    assert_eq!(remote(&b, "p", None).unwrap(), local(&first));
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
