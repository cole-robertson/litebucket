//! A database with envelope encryption has a random key of its own, wrapped in `manifest.json`. Nothing
//! that is encrypted with it may be uploaded before the key is saved there: if the process ends in
//! between, nobody can read the database again. And two processes that create the same database at
//! once must end up with one key.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{EncryptionKey, S3SqliteDb, S3VfsOptions, SyncMode};

/// `flush_all_open_dbs` flushes the databases of the other tests too. It waits for those that decide
/// themselves when something is uploaded.
static FLUSHES_BY_HAND: RwLock<()> = RwLock::new(());

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }

    fn has(&self, part: &str) -> bool {
        self.objects.lock().unwrap().keys().any(|key| key.contains(part))
    }

    fn key_is_saved(&self) -> bool {
        let objects = self.objects.lock().unwrap();
        objects.get("app/manifest.json").is_some_and(|(body, _)| String::from_utf8_lossy(body).contains("wrapped_dek"))
    }
}

/// What happens to the request that saves the key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum KeyPut {
    /// It fails, however often it is tried.
    Fails,
    FailsOnce,
    /// It arrives, but the answer gets lost.
    LosesItsAnswer,
    /// It is the last thing the process does.
    IsTheLastRequest,
}

/// One process's way to the bucket.
struct Node {
    bucket: Arc<Bucket>,
    key_put: Mutex<Option<KeyPut>>,
    key_puts: AtomicUsize,
    down: AtomicBool,
    /// Runs once, right before the first upload.
    before_upload: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

fn no_answer(what: &str) -> S3Error {
    S3Error::Status { status: 503, key: what.into(), body: "no answer".into() }
}

impl Node {
    fn ask(&self, what: &str) -> Result<(), S3Error> {
        if self.down.load(SeqCst) { Err(no_answer(what)) } else { Ok(()) }
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask(key)?;
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.ask(key)?;
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let before = self.before_upload.lock().unwrap().take_if(|_| !key.ends_with("/write_lock.json"));
        if let Some(run) = before {
            run();
        }
        self.ask(key)?;
        let fault = if key.ends_with("/manifest.json") {
            self.key_puts.fetch_add(1, SeqCst);
            let mut fault = self.key_put.lock().unwrap();
            if *fault == Some(KeyPut::Fails) { *fault } else { fault.take() }
        } else {
            None
        };
        if let Some(KeyPut::Fails | KeyPut::FailsOnce) = fault {
            return Err(no_answer(key));
        }
        let done = self.bucket.put(key, body, |there| there.is_none());
        match fault {
            Some(KeyPut::LosesItsAnswer) => Err(no_answer(key)),
            Some(KeyPut::IsTheLastRequest) => {
                self.down.store(true, SeqCst);
                done
            }
            _ => done,
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.ask(key)?;
        self.bucket.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask(key)?;
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask(prefix)?;
        let objects = self.bucket.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

fn strict() -> S3VfsOptions {
    let mut opts = S3VfsOptions::new("app");
    opts.encryption_key = Some(EncryptionKey::parse(&"7a".repeat(32)).unwrap());
    opts.envelope_encryption = true;
    opts.auto_refresh_on_lock = true;
    opts
}

/// As the Ruby and Laravel packages do it.
fn batched() -> S3VfsOptions {
    let mut opts = strict();
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = 2_000;
    opts.refresh_interval_ms = 500;
    opts.compact_every_txids = 16;
    opts.async_compact = true;
    opts
}

/// Nothing is uploaded before the application asks for it.
fn batched_by_hand() -> S3VfsOptions {
    let mut opts = batched();
    opts.flush_interval_ms = 0;
    opts
}

fn start(bucket: &Arc<Bucket>, opts: S3VfsOptions) -> (S3SqliteDb, Arc<Node>) {
    let node = Arc::new(Node {
        bucket: Arc::clone(bucket),
        key_put: Mutex::default(),
        key_puts: AtomicUsize::default(),
        down: AtomicBool::default(),
        before_upload: Mutex::default(),
    });
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as Arc<dyn BlockingObjectStore>, opts).unwrap();
    db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    (db, node)
}

fn run(db: &S3SqliteDb, sql: &str) -> Result<(), String> {
    db.conn().execute_batch(sql).map_err(|e| e.to_string())
}

/// What a process that starts now finds.
fn rows(bucket: &Arc<Bucket>) -> Result<Vec<String>, String> {
    let (db, _) = start(bucket, strict());
    let read = || -> rusqlite::Result<Vec<String>> {
        let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        assert_eq!(ok, "ok");
        db.conn().prepare("SELECT v FROM t ORDER BY v")?.query_map([], |r| r.get(0))?.collect()
    };
    read().map_err(|e| e.to_string())
}

/// One process creates the database and ends, long before its first compaction.
fn is_readable_after(opts: S3VfsOptions, write: impl Fn(&S3SqliteDb)) {
    let bucket = Arc::new(Bucket::default());
    let (db, _) = start(&bucket, opts);
    write(&db);
    drop(db);
    assert_eq!(rows(&bucket), Ok(vec!["a".into()]));
}

const CREATE: &str = "CREATE TABLE t(v TEXT); INSERT INTO t VALUES('a')";

#[test]
fn a_strict_commit_saves_the_key() {
    is_readable_after(strict(), |db| run(db, CREATE).unwrap());
}

#[test]
fn a_batched_commit_saves_the_key() {
    is_readable_after(batched(), |db| {
        run(db, CREATE).unwrap();
        db.flush().unwrap();
    });
}

#[test]
fn closing_the_database_saves_the_key() {
    is_readable_after(batched_by_hand(), |db| run(db, CREATE).unwrap());
}

#[test]
fn flushing_all_databases_saves_the_key() {
    let _alone = FLUSHES_BY_HAND.write().unwrap_or_else(|e| e.into_inner());
    is_readable_after(batched_by_hand(), |db| {
        run(db, CREATE).unwrap();
        litebucket_vfs::flush_all_open_dbs();
    });
}

/// Too big for one upload: it goes out in chunks, straight from the `COMMIT`.
fn large_first_commit(mut opts: S3VfsOptions) {
    opts.snapshot_chunk_pages = 16;
    is_readable_after(opts, |db| {
        run(db, "BEGIN; CREATE TABLE t(v TEXT); CREATE TABLE big(b BLOB); INSERT INTO t VALUES('a');
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
                 INSERT INTO big SELECT randomblob(4000) FROM n; COMMIT")
        .unwrap();
    });
}

#[test]
fn a_large_strict_commit_saves_the_key() {
    large_first_commit(strict());
}

#[test]
fn a_large_batched_commit_saves_the_key() {
    large_first_commit(batched());
}

#[test]
fn the_background_uploader_saves_the_key_first() {
    let bucket = Arc::new(Bucket::default());
    let (db, _) = start(&bucket, batched());
    run(&db, CREATE).unwrap();
    let started = Instant::now();
    while !bucket.has("/ltx/") {
        assert!(started.elapsed() < Duration::from_secs(10), "nothing was uploaded");
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(bucket.key_is_saved(), "the first upload is there, and its key is not");
    drop(db);
}

/// The key of its own, or the main key.
fn both_kinds(opts: S3VfsOptions) -> [S3VfsOptions; 2] {
    [true, false].map(|own_key| S3VfsOptions { envelope_encryption: own_key, ..opts.clone() })
}

#[test]
fn nothing_is_uploaded_while_the_key_can_not_be_saved() {
    let _by_hand = FLUSHES_BY_HAND.read().unwrap_or_else(|e| e.into_inner());
    for opts in [strict(), batched_by_hand()].into_iter().flat_map(both_kinds) {
        let what = format!("{:?}, own key {}", opts.sync_mode, opts.envelope_encryption);
        let bucket = Arc::new(Bucket::default());
        let (db, node) = start(&bucket, opts);
        // In one transaction, so that no commit is uploaded before the flush.
        *node.key_put.lock().unwrap() = Some(KeyPut::Fails);
        let created = run(&db, &format!("BEGIN; {CREATE}; COMMIT"));
        let flushed = db.flush();
        assert!(created.is_err() || flushed.is_err(), "{what}: the key could not be saved, but nobody was told");
        assert!(!bucket.has("/ltx/") && !bucket.has("/manifest.json"), "{what}");
        assert!(node.key_puts.load(SeqCst) > 1, "{what}: it gave up after one try");
        *node.key_put.lock().unwrap() = None;
        if created.is_err() {
            run(&db, &format!("BEGIN; {CREATE}; COMMIT")).unwrap();
        }
        db.flush().unwrap();
        drop(db);
        assert_eq!(rows(&bucket), Ok(vec!["a".into()]), "{what}");
    }
}

/// It fails once, or it arrives and the process isn't told. That must cost no commit, and not look like somebody else's database.
#[test]
fn one_hiccup_while_the_key_is_saved() {
    let _by_hand = FLUSHES_BY_HAND.read().unwrap_or_else(|e| e.into_inner());
    for opts in [strict(), batched_by_hand()].into_iter().flat_map(both_kinds) {
        for hiccup in [KeyPut::FailsOnce, KeyPut::LosesItsAnswer] {
            let what = format!("{:?}, own key {}, {hiccup:?}", opts.sync_mode, opts.envelope_encryption);
            let bucket = Arc::new(Bucket::default());
            let (db, node) = start(&bucket, opts.clone());
            *node.key_put.lock().unwrap() = Some(hiccup);
            run(&db, &format!("BEGIN; {CREATE}; COMMIT")).unwrap_or_else(|e| panic!("{what}: {e}"));
            db.flush().unwrap_or_else(|e| panic!("{what}: {e}"));
            assert!(node.key_put.lock().unwrap().is_none(), "{what}: nothing happened");
            drop(db);
            assert_eq!(rows(&bucket), Ok(vec!["a".into()]), "{what}");
        }
    }
}

/// The key is saved, and the upload after it is refused. The next commit doesn't begin with the key again.
#[test]
fn the_key_is_saved_once() {
    for opts in both_kinds(strict()) {
        let what = format!("own key {}", opts.envelope_encryption);
        let bucket = Arc::new(Bucket::default());
        let (db, node) = start(&bucket, opts);
        *node.key_put.lock().unwrap() = Some(KeyPut::IsTheLastRequest);
        run(&db, &format!("BEGIN; {CREATE}; COMMIT")).unwrap_err();
        assert!(bucket.has("/manifest.json") && !bucket.has("/ltx/"), "{what}");
        node.down.store(false, SeqCst);
        run(&db, &format!("BEGIN; {CREATE}; COMMIT")).unwrap();
        assert_eq!(node.key_puts.load(SeqCst), 1, "{what}");
        drop(db);
        assert_eq!(rows(&bucket), Ok(vec!["a".into()]), "{what}");
    }
}

/// Another app with the same main key has died after its first step, right before ours. It's the same key, so our first COMMIT goes on.
#[test]
fn the_first_step_of_an_app_with_the_same_key() {
    let bucket = Arc::new(Bucket::default());
    let same = || S3VfsOptions { envelope_encryption: false, write_lease: false, ..strict() };
    let ((early, early_node), (late, late_node)) = (start(&bucket, same()), start(&bucket, same()));
    *late_node.before_upload.lock().unwrap() = Some(Box::new(move || {
        *early_node.key_put.lock().unwrap() = Some(KeyPut::IsTheLastRequest);
        run(&early, CREATE).unwrap_err();
        std::mem::forget(early);
    }));
    run(&late, CREATE).unwrap();
    drop(late);
    assert_eq!(rows(&bucket), Ok(vec!["a".into()]));
}

/// Tries again for a while, as an application does that finds the database locked.
fn keep_trying(db: &S3SqliteDb, sql: &str) -> Result<(), String> {
    let started = Instant::now();
    loop {
        let done = run(db, sql);
        if done.is_ok() || started.elapsed() > Duration::from_secs(30) {
            return done;
        }
        if !db.conn().is_autocommit() {
            let _ = run(db, "ROLLBACK");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Both open the database while it doesn't exist yet. The first one creates it.
fn second_of_two(opts: fn() -> S3VfsOptions) {
    let bucket = Arc::new(Bucket::default());
    let ((a, _), (b, _)) = (start(&bucket, opts()), start(&bucket, opts()));
    run(&a, CREATE).unwrap();
    a.flush().unwrap();

    keep_trying(&b, "CREATE TABLE IF NOT EXISTS t(v TEXT)").unwrap();
    keep_trying(&b, "INSERT INTO t VALUES('b')").unwrap();
    b.flush().unwrap();
    keep_trying(&a, "INSERT INTO t VALUES('c')").unwrap();
    a.flush().unwrap();
    drop((a, b));
    assert_eq!(rows(&bucket), Ok(vec!["a".into(), "b".into(), "c".into()]));
}

#[test]
fn strict_second_of_two() {
    second_of_two(strict);
}

#[test]
fn batched_second_of_two() {
    second_of_two(batched);
}

#[test]
fn batched_by_hand_second_of_two() {
    second_of_two(batched_by_hand);
}

/// It only reads, and finds the database through a refresh in the background.
#[test]
fn a_reader_that_was_there_before_the_database() {
    let bucket = Arc::new(Bucket::default());
    let ((a, _), (reader, _)) = (start(&bucket, batched()), start(&bucket, batched()));
    assert!(run(&reader, "SELECT * FROM t").is_err(), "there is no table yet");
    run(&a, CREATE).unwrap();
    a.flush().unwrap();
    keep_trying(&reader, "SELECT * FROM t").unwrap();
    let v: String = reader.conn().query_row("SELECT v FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(v, "a");
}

/// The creator saved its key and was gone before its first commit.
fn only_a_key_is_left(opts: fn() -> S3VfsOptions) {
    let bucket = Arc::new(Bucket::default());
    let ((a, node), (b, _)) = (start(&bucket, opts()), start(&bucket, opts()));
    *node.key_put.lock().unwrap() = Some(KeyPut::IsTheLastRequest);
    let _ = run(&a, CREATE);
    let _ = a.flush();
    assert!(bucket.key_is_saved() && !bucket.has("/ltx/"));
    a.set_simulated_sigstop(true);
    std::mem::forget(a);

    keep_trying(&b, "CREATE TABLE IF NOT EXISTS t(v TEXT)").unwrap();
    keep_trying(&b, "INSERT INTO t VALUES('b')").unwrap();
    b.flush().unwrap();
    drop(b);
    assert_eq!(rows(&bucket), Ok(vec!["b".into()]));
}

#[test]
fn strict_only_a_key_is_left() {
    only_a_key_is_left(strict);
}

#[test]
fn batched_only_a_key_is_left() {
    only_a_key_is_left(batched);
}

/// Two processes create the same database at the same moment, over and over.
fn at_the_same_moment(opts: fn() -> S3VfsOptions) {
    for round in 0..5 {
        let bucket = Arc::new(Bucket::default());
        let ready = std::sync::Barrier::new(2);
        let mut wrote: Vec<String> = std::thread::scope(|s| {
            let writers: Vec<_> = ["a", "b"]
                .into_iter()
                .map(|name| {
                    let (bucket, ready) = (&bucket, &ready);
                    s.spawn(move || {
                        let (db, _) = start(bucket, opts());
                        ready.wait();
                        keep_trying(&db, "CREATE TABLE IF NOT EXISTS t(v TEXT)").unwrap();
                        let rows: Vec<_> = (0..3).map(|i| format!("{name}{i}")).collect();
                        for row in &rows {
                            // With the lease a commit that said OK stays, without it `strict` makes sure.
                            keep_trying(&db, &format!("INSERT INTO t VALUES('{row}')")).unwrap();
                        }
                        db.flush().unwrap();
                        rows
                    })
                })
                .collect();
            writers.into_iter().flat_map(|w| w.join().unwrap()).collect()
        });
        wrote.sort();
        assert_eq!(rows(&bucket), Ok(wrote), "round {round}");
    }
}

#[test]
fn strict_at_the_same_moment() {
    at_the_same_moment(strict);
}

#[test]
fn batched_at_the_same_moment() {
    at_the_same_moment(batched);
}

/// The other process uses the main key itself. Both have looked, and nothing was there. Then one of them creates the database,
/// or dies after its first step, right before the first upload of the other.
fn own_key_next_to_the_main_key(opts: fn() -> S3VfsOptions) {
    // With the write lease, they come one after the other.
    let with = |own_key: bool| {
        let mut opts = opts();
        (opts.envelope_encryption, opts.write_lease) = (own_key, false);
        opts
    };
    for (own_is_late, dies) in [(true, false), (true, true), (false, false), (false, true)] {
        let bucket = Arc::new(Bucket::default());
        let (own, main) = (start(&bucket, with(true)), start(&bucket, with(false)));
        let ((early, early_node), (late, late_node)) = if own_is_late { (main, own) } else { (own, main) };
        let (done, is_done) = std::sync::mpsc::channel();
        *late_node.before_upload.lock().unwrap() = Some(Box::new(move || {
            if dies {
                *early_node.key_put.lock().unwrap() = Some(KeyPut::IsTheLastRequest);
            }
            let ok = run(&early, CREATE).is_ok() && early.flush().is_ok();
            early.set_simulated_sigstop(true);
            done.send((early, ok)).unwrap();
        }));
        let started = Instant::now();
        // A batched commit says OK before anybody notices, and the flush reports it then. If a flush in the background was faster,
        // the next statement doesn't find the table. So start over from the beginning.
        while let Err(why) = run(&late, "CREATE TABLE IF NOT EXISTS t(v TEXT)")
            .and_then(|()| run(&late, "INSERT INTO t SELECT 'late' WHERE NOT EXISTS (SELECT 1 FROM t WHERE v = 'late')"))
            .and_then(|()| late.flush().map(drop).map_err(|e| e.to_string()))
        {
            assert!(started.elapsed() < Duration::from_secs(30), "it never notices: {why}");
            if !late.conn().is_autocommit() {
                let _ = run(&late, "ROLLBACK");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let (early, ok) = is_done.try_recv().expect("nobody came in between");
        std::mem::forget(early);
        drop(late);
        let mut want = vec!["late".to_string()];
        if ok {
            want.insert(0, "a".into());
        }
        let case = format!("own key late: {own_is_late}, the first one dies: {dies}, and said OK: {ok}");
        assert_eq!(rows(&bucket), Ok(want), "{case}");
    }
}

#[test]
fn strict_own_key_next_to_the_main_key() {
    own_key_next_to_the_main_key(strict);
}

#[test]
fn batched_own_key_next_to_the_main_key() {
    own_key_next_to_the_main_key(batched);
}

/// An app with the main key has opened the database before the other one creates it. It never writes, so it takes no first step itself.
#[test]
fn a_reader_with_the_main_key_finds_the_own_key_later() {
    for opts in [strict, batched] {
        let bucket = Arc::new(Bucket::default());
        let (reader, _) = start(&bucket, S3VfsOptions { envelope_encryption: false, ..opts() });
        let count = |db: &S3SqliteDb| db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string());
        assert!(count(&reader).is_err(), "nothing is there yet");
        let (own, _) = start(&bucket, opts());
        run(&own, CREATE).unwrap();
        own.flush().unwrap();
        let started = Instant::now();
        while count(&reader) != Ok(1) {
            assert!(started.elapsed() < Duration::from_secs(20), "{:?}", count(&reader));
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
