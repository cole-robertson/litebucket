//! A compaction uploads a snapshot, which takes seconds for a large database. `PRAGMA
//! litebucket_compact` used to keep the database's lock for all of it: other connections stood still,
//! and nobody could renew the write lease.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    tag: AtomicU64,
    /// Runs once, in the middle of a compaction: when it uploads its first chunk.
    compacting: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        if key.contains("/snapshots/") {
            let hook = self.compacting.lock().unwrap().take();
            hook.into_iter().for_each(|run| run());
        }
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let objects = self.objects.lock().unwrap();
        let (body, tag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: tag.to_string() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice(start as usize..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |tag| tag.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |tag| tag.is_some_and(|t| t.to_string() == etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock().unwrap();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (body, tag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: tag.to_string(),
            })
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
}

fn open(bucket: &Arc<Bucket>, sync_mode: SyncMode, write_lease: bool) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("compact/db");
    o.sync_mode = sync_mode;
    o.auto_refresh_on_lock = true;
    o.write_lease = write_lease;
    o.write_lease_ttl_ms = 1_000;
    let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    db
}

fn seeded(sync_mode: SyncMode, write_lease: bool) -> (Arc<Bucket>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, sync_mode, write_lease);
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)").unwrap();
    db.flush().unwrap();
    (bucket, db)
}

fn ids(db: &S3SqliteDb) -> Vec<i64> {
    let mut rows = db.conn().prepare("SELECT id FROM t ORDER BY id").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

#[test]
fn other_connections_go_on_during_a_compaction() {
    for sync_mode in [SyncMode::Strict, SyncMode::Batched] {
        for write_lease in [false, true] {
            let (bucket, db) = seeded(sync_mode, write_lease);
            let other = db.open_pooled_conn().unwrap();
            other.busy_timeout(Duration::from_secs(10)).unwrap();
            let (go, started) = channel();
            let (done, finished) = channel();
            let (answer, in_time) = channel();
            *bucket.compacting.lock().unwrap() = Some(Box::new(move || {
                go.send(()).unwrap();
                answer.send(finished.recv_timeout(Duration::from_secs(5)).is_ok()).unwrap();
            }));
            let other = std::thread::spawn(move || {
                started.recv().unwrap();
                let read: i64 = other.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
                other.execute("INSERT INTO t VALUES (2)", []).unwrap();
                let _ = done.send(());
                read
            });
            db.conn().execute_batch("PRAGMA litebucket_compact").unwrap();
            let what = format!("{sync_mode:?}, lease={write_lease}");
            assert_eq!(other.join().unwrap(), 1, "{what}");
            assert!(in_time.recv().unwrap(), "{what}: a read and a commit had to wait for the compaction");
            db.flush().unwrap();
            assert_eq!(ids(&open(&bucket, SyncMode::Strict, false)), [1, 2], "{what}");
        }
    }
}

/// The lease can't be renewed while the lock is taken, so it runs out and another process takes over.
/// The commit that was under way then says OK, and its upload is refused.
#[test]
fn a_commit_during_a_compaction_is_not_lost() {
    let (bucket, db) = seeded(SyncMode::Batched, true);
    let mut writer = db.open_pooled_conn().unwrap();
    let (ready, writer_is_ready) = channel();
    let (go, compacting) = channel();
    // SQLite calls this when the commit has its lock and has not written anything yet.
    let hook = move || {
        ready.send(()).unwrap();
        compacting.recv_timeout(Duration::from_secs(10)).unwrap();
        false
    };
    writer.commit_hook(Some(hook)).unwrap();
    let writer = std::thread::spawn(move || writer.execute("INSERT INTO t VALUES (2)", []).is_ok());
    writer_is_ready.recv().unwrap();

    let elsewhere = bucket.clone();
    *bucket.compacting.lock().unwrap() = Some(Box::new(move || {
        go.send(()).unwrap();
        // Another process. It waits until the lease is free.
        let rival = open(&elsewhere, SyncMode::Batched, true);
        rival.conn().execute("INSERT INTO t VALUES (3)", []).unwrap();
        rival.flush().unwrap();
    }));
    db.conn().execute_batch("PRAGMA litebucket_compact").unwrap();
    let said_ok = writer.join().unwrap();
    let flushed = db.flush().is_ok();
    drop(db);
    let saved = ids(&open(&bucket, SyncMode::Strict, false));
    assert_eq!((said_ok, saved), (true, vec![1, 2, 3]), "(commit said OK, rows), flush ok={flushed}");
}

/// A database that compacts only when it's told to, or in the background after each commit. Whatever `refuses` says gets a 503. Counts the
/// pieces of full copies that come into the bucket.
fn counted(in_background: bool, refuses: impl Fn(&str) -> bool + Send + Sync + 'static) -> (Arc<common::Bucket>, S3SqliteDb, Arc<AtomicUsize>) {
    let (bucket, pieces) = (common::Bucket::new(), Arc::new(AtomicUsize::new(0)));
    let counts = Arc::clone(&pieces);
    bucket.on_request(move |op, key| {
        if op != common::Op::Put {
            return Ok(());
        }
        if refuses(key) {
            return Err(common::unavailable(key));
        }
        counts.fetch_add(usize::from(key.contains("/snapshots/c")), SeqCst);
        Ok(())
    });
    let mut opts = S3VfsOptions::new("app");
    (opts.compact_every_txids, opts.async_compact) = (u64::from(in_background), in_background);
    let db = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t(v)").unwrap();
    (bucket, db, pieces)
}

/// All pieces are up, and just then the bucket is out for a moment. Only the last step is repeated.
#[test]
fn a_short_outage_at_the_end_costs_no_second_copy() {
    let asked = AtomicUsize::new(0);
    let (bucket, db, pieces) = counted(false, move |key| key.ends_with("app/manifest.json") && asked.fetch_add(1, SeqCst) < 2);
    db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    db.compact_and_gc().unwrap();
    assert_eq!(pieces.load(SeqCst), 1);
    let another = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
    assert_eq!(another.conn().query_row("SELECT v FROM t", [], |r| r.get::<_, i64>(0)), Ok(1));
}

/// The bucket stops answering just then. The client has asked again by itself, and gives up after a long time. Nobody asks once more after that,
/// or an app's thread for cleanups would be busy four times as long.
#[test]
fn a_bucket_without_an_answer_at_the_end_is_asked_once() {
    let asked_by_a_compaction = |silent: common::Op| {
        let (bucket, db, pieces) = counted(false, |_| false);
        db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
        let asked = Arc::new(AtomicUsize::new(0));
        let (up, asks) = (Arc::clone(&pieces), Arc::clone(&asked));
        bucket.on_request(move |op, key| {
            up.fetch_add(usize::from(op == common::Op::Put && key.contains("/snapshots/c")), SeqCst);
            if op == silent && key.ends_with("app/manifest.json") && up.load(SeqCst) > 0 {
                asks.fetch_add(1, SeqCst);
                std::thread::sleep(Duration::from_millis(10_100));
                return Err(S3Error::TooSlow(key.into()));
            }
            Ok(())
        });
        assert!(db.compact_and_gc().is_err());
        (pieces.load(SeqCst), asked.load(SeqCst))
    };
    std::thread::scope(|threads| {
        let look = threads.spawn(|| asked_by_a_compaction(common::Op::Read));
        assert_eq!(asked_by_a_compaction(common::Op::Put), (1, 1), "(pieces, writes of the manifest)");
        assert_eq!(look.join().unwrap(), (1, 1), "(pieces, looks at the manifest)");
    });
}

/// Each compaction that fails at the end leaves a whole copy in the bucket, for as long as restore points stay. After three of them, the next
/// one waits, and the commits go on.
#[test]
fn compactions_that_are_refused_for_long_leave_few_copies() {
    let (bucket, db, pieces) = counted(true, |key| key.ends_with("app/manifest.json"));
    let (began, mut rows) = (Instant::now(), 0);
    while began.elapsed() < Duration::from_secs(16) {
        db.conn().execute("INSERT INTO t VALUES(?1)", [rows]).unwrap();
        rows += 1;
        std::thread::sleep(Duration::from_millis(50));
    }
    let copies = pieces.load(SeqCst);
    assert!((1..=3).contains(&copies), "{copies} copies");
    let ends = Instant::now();
    drop(db);
    assert!(ends.elapsed() < Duration::from_secs(20), "the end waits for the pause of 30 s");
    let another = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
    assert_eq!(another.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)), Ok(rows));
}

/// Another process publishes a newer copy just while we compact, and we take over a piece of theirs. Then the bucket says no, once from each of
/// our requests on. What only we have uploaded has to go, or it stays for as long as restore points do. What's in use has to stay, whoever has
/// uploaded it, and so has everything once our manifest is sent: it can have arrived.
#[test]
fn a_compaction_that_fails_deletes_only_what_nobody_can_need() {
    let (mut without_ours, mut with_theirs, mut sent_at_the_end) = (0, 0, 0);
    for parallel in [false, true] {
        for refuse_from in 0.. {
            let bucket = common::Bucket::new();
            bucket.is_parallel.store(parallel, SeqCst);
            let open = || {
                let mut opts = S3VfsOptions::new("app");
                (opts.sync_mode, opts.compact_every_txids, opts.snapshot_chunk_pages) = (SyncMode::Strict, 0, 2);
                (opts.auto_refresh_on_lock, opts.refresh_interval_ms, opts.hotlist) = (false, 0, false);
                S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap()
            };
            let theirs = open();
            let tables: String = (0..6).map(|t| format!("CREATE TABLE t{t}(v); INSERT INTO t{t} VALUES(0);")).collect();
            theirs.conn().execute_batch(&format!("BEGIN; {tables} COMMIT")).unwrap();
            theirs.compact_and_gc().unwrap();
            // Both make a copy of this commit. Ours is published first, and theirs comes in the middle of our next one.
            theirs.conn().execute_batch("UPDATE t5 SET v = 1").unwrap();
            let mut ours = open();
            ours.compact_and_gc().unwrap();
            theirs.conn().execute_batch("UPDATE t0 SET v = 2").unwrap();
            ours.catch_up().unwrap();
            ours.conn().execute_batch("UPDATE t0 SET v = 3").unwrap();
            let rows = common::digest(ours.conn());

            #[derive(Default)]
            struct Seen {
                they_are_at_it: bool,
                they_are_done: bool,
                requests: usize,
                refused: bool,
                sent: bool,
                ours: BTreeSet<String>,
            }
            let seen = Arc::new(Mutex::new(Seen::default()));
            let (sees, theirs) = (Arc::clone(&seen), Arc::new(Mutex::new(Some(theirs))));
            let they = Arc::clone(&theirs);
            bucket.on_request(move |op, key| {
                let mut g = sees.lock().unwrap();
                if g.they_are_at_it {
                    return Ok(());
                }
                let is_piece = op == common::Op::Put && key.contains("/snapshots/c");
                if is_piece && !g.they_are_done {
                    g.they_are_at_it = true;
                    drop(g);
                    they.lock().unwrap().as_ref().unwrap().compact_and_gc().unwrap();
                    g = sees.lock().unwrap();
                    (g.they_are_at_it, g.they_are_done) = (false, true);
                }
                g.requests += 1;
                if op != common::Op::Delete && g.requests > refuse_from {
                    g.refused = true;
                    g.sent |= op == common::Op::Put && key.ends_with("app/manifest.json");
                    return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
                }
                g.sent |= op == common::Op::Put && key.ends_with("app/manifest.json");
                if is_piece {
                    g.ours.insert(key.into());
                }
                Ok(())
            });
            let said = ours.compact_and_gc();
            *bucket.hook.lock() = None;
            let seen = std::mem::take(&mut *seen.lock().unwrap());
            let what = format!("parallel: {parallel}, refused from request {refuse_from} on: {:?}", said.as_ref().map(|_| ()));
            if !seen.refused {
                assert!(said.is_ok(), "{what}");
                break;
            }
            let there: BTreeSet<String> = bucket.keys("app/snapshots/c").into_iter().collect();
            let manifest: serde_json::Value = serde_json::from_slice(&bucket.objects.lock()["app/manifest.json"].0).unwrap();
            let used: BTreeSet<String> = manifest["chunks"].as_array().unwrap().iter().map(|c| c["key"].as_str().unwrap().to_string()).collect();
            assert!(used.is_subset(&there), "{what}: a piece is gone that is in use");
            let left: Vec<_> = seen.ours.iter().filter(|key| there.contains(*key) && !used.contains(*key)).collect();
            if seen.sent {
                sent_at_the_end += 1;
                assert!(seen.ours.is_subset(&there), "{what}: gone, although the manifest was sent");
            } else {
                without_ours += usize::from(!seen.ours.is_empty());
                assert!(left.is_empty(), "{what}: {left:?} stay");
            }
            with_theirs += usize::from(seen.they_are_done);
            let fresh = open();
            assert_eq!(common::digest(fresh.conn()), rows, "{what}");
            fresh.compact_and_gc().unwrap();
            assert_eq!(common::digest(open().conn()), rows, "{what}, and after the next compaction");
        }
    }
    assert!(without_ours > 3 && with_theirs > 3 && sent_at_the_end > 0, "{without_ours}, {with_theirs}, {sent_at_the_end}");
}

/// The first manifest of a database arrives, its answer gets lost, and then the bucket says no to everything but a DELETE. The pieces are in use.
#[test]
fn a_first_manifest_without_an_answer_keeps_its_pieces() {
    let bucket = common::Bucket::new();
    let db = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
    db.conn().execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES(1)").unwrap();
    assert!(bucket.keys("app/manifest.json").is_empty(), "this has to be the first one");
    let (there, sent) = (Arc::downgrade(&bucket), AtomicUsize::new(0));
    bucket.on_request(move |op, key| {
        if sent.load(SeqCst) > 0 && op != common::Op::Delete {
            return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
        }
        if op == common::Op::Put && key.ends_with("app/manifest.json") {
            sent.store(1, SeqCst);
            there.upgrade().unwrap().loses_an_answer.store(true, SeqCst);
        }
        Ok(())
    });
    assert!(db.compact_and_gc().is_err());
    *bucket.hook.lock() = None;
    // A database of one piece also has its pages in the manifest. So opening it doesn't show that the piece is gone.
    let manifest: serde_json::Value = serde_json::from_slice(&bucket.objects.lock()["app/manifest.json"].0).unwrap();
    let there = bucket.keys("app/snapshots/c");
    for piece in manifest["chunks"].as_array().unwrap() {
        assert!(there.iter().any(|key| key == piece["key"].as_str().unwrap()), "{} is gone, and the manifest names it", piece["key"]);
    }
    let another = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
    assert_eq!(another.conn().query_row("SELECT v FROM t", [], |r| r.get::<_, i64>(0)), Ok(1));
}
