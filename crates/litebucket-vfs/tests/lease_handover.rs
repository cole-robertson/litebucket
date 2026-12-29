//! Two processes write to one database and take turns with the write lease. A process that gets the
//! lease must be able to use it, also when the other one already wants it back.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

thread_local! {
    /// How long each request of this thread takes.
    static DELAY: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        std::thread::sleep(DELAY.get());
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        std::thread::sleep(DELAY.get());
        let objects = self.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        std::thread::sleep(DELAY.get());
        let objects = self.objects.lock().unwrap();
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

/// When nobody uses the lease, nobody can write for this long.
const TTL: Duration = Duration::from_secs(12);

fn start(bucket: &Arc<Bucket>, sync_mode: SyncMode) -> S3SqliteDb {
    start_with(bucket, sync_mode, TTL)
}

fn start_with(bucket: &Arc<Bucket>, sync_mode: SyncMode, ttl: Duration) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = sync_mode;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = ttl.as_millis() as i64;
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap()
}

fn new_app(sync_mode: SyncMode) -> Arc<Bucket> {
    let bucket = Arc::new(Bucket::default());
    start(&bucket, sync_mode).conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    bucket
}

fn rows(bucket: &Arc<Bucket>) -> Vec<String> {
    let db = start(bucket, SyncMode::Strict);
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut stmt = db.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// A few tries, as `busy_timeout` makes them, but without the waiting: nothing else happens meanwhile.
fn insert(db: &S3SqliteDb, v: &str) -> Result<(), String> {
    let mut last = Ok(());
    for _ in 0..5 {
        last = db.conn().execute("INSERT INTO t VALUES(?1)", [v]).map(drop).map_err(|e| e.to_string());
        if last.is_ok() {
            break;
        }
    }
    last
}

fn asked_back_before_it_was_picked_up(sync_mode: SyncMode) {
    let bucket = new_app(sync_mode);
    let nodes = [start(&bucket, sync_mode), start(&bucket, sync_mode)];
    for db in &nodes {
        // The test decides when a process looks after its lease.
        db.set_simulated_sigstop(true);
        db.conn().busy_timeout(Duration::ZERO).unwrap();
    }
    let [a, b] = &nodes;
    insert(a, "a1").unwrap();
    insert(b, "b1").unwrap_err();
    std::thread::sleep(Duration::from_millis(25)); // while it goes on writing, it keeps the lease
    assert!(a.poll_write_lease_once(), "a hands the lease to b");
    insert(a, "a2").unwrap_err();

    // The lease is b's now, and a already wants it back.
    insert(b, "b1").unwrap();
    let picked_up = Instant::now();
    while !b.poll_write_lease_once() {
        assert!(picked_up.elapsed() < TTL / 2, "b must still know that a wants the lease");
        std::thread::sleep(Duration::from_millis(100));
    }
    insert(a, "a2").unwrap();

    drop(nodes);
    assert_eq!(rows(&bucket), ["a1", "a2", "b1"]);
}

#[test]
fn strict_asked_back_before_it_was_picked_up() {
    asked_back_before_it_was_picked_up(SyncMode::Strict);
}

#[test]
fn batched_asked_back_before_it_was_picked_up() {
    asked_back_before_it_was_picked_up(SyncMode::Batched);
}

/// On a slow network a claim can be over before it is used. Then the other one must get its turn, and
/// not wait until the slow one has stopped trying.
#[test]
fn a_claim_that_is_always_too_late() {
    let bucket = new_app(SyncMode::Strict);
    let [a, slow] = [(); 2].map(|()| {
        let db = start_with(&bucket, SyncMode::Strict, Duration::from_secs(1));
        db.set_simulated_sigstop(true);
        db.conn().busy_timeout(Duration::ZERO).unwrap();
        db
    });
    insert(&a, "a1").unwrap();
    insert(&slow, "s").unwrap_err();
    assert!(a.poll_write_lease_once(), "a hands the lease over");
    insert(&a, "a2").unwrap_err();

    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        let stop = &stop;
        s.spawn(move || {
            // A lease of a second may be used for 0.4 s, so even a single request is too slow to renew the claim.
            DELAY.set(Duration::from_millis(450));
            while !stop.load(SeqCst) {
                assert!(slow.conn().execute("INSERT INTO t VALUES('s')", []).is_err(), "not slow enough");
            }
        });
        let started = Instant::now();
        let mut done = insert(&a, "a2");
        while done.is_err() && started.elapsed() < Duration::from_secs(8) {
            std::thread::sleep(Duration::from_millis(20));
            done = insert(&a, "a2");
        }
        stop.store(true, SeqCst);
        done.unwrap();
    });
    drop(a);
    assert_eq!(rows(&bucket), ["a1", "a2"]);
}

/// One process has a slow way to the bucket, another one a fast one. The slow one may only just keep its lease, so its next renewal can come too
/// late, and the other one rightly takes it. What has said OK by then has to be in the bucket: there is no place for it any more.
fn slow_next_to_a_fast_one(slow: impl Fn(&S3SqliteDb)) {
    let ttl = Duration::from_secs(2); // it may be used for 1.2 s
    let bucket = new_app(SyncMode::Batched);
    let [a, b] = [(); 2].map(|()| {
        let db = start_with(&bucket, SyncMode::Batched, ttl);
        db.set_simulated_sigstop(true);
        db.conn().busy_timeout(Duration::ZERO).unwrap();
        db
    });
    let in_bucket = || bucket.objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count();
    slow(&a);
    let before = in_bucket();
    insert(&a, "a, slow").unwrap();
    assert_eq!(in_bucket(), before + 1, "it said OK before it was uploaded");

    // Fast again: as ever, it says OK first.
    std::thread::sleep(ttl / 2);
    assert!(!a.poll_write_lease_once());
    insert(&a, "a, fast").unwrap();
    assert_eq!(in_bucket(), before + 1);
    a.flush().unwrap();

    slow(&a);
    insert(&a, "a, slow again").unwrap();
    std::thread::sleep(ttl);
    insert(&b, "b").unwrap();
    let _ = a.flush();
    drop((a, b));
    assert_eq!(rows(&bucket), ["a, fast", "a, slow", "a, slow again", "b"]);
}

fn gets_the_lease(db: &S3SqliteDb) {
    assert!((0..5).any(|_| db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok()));
}

/// Its claim was over before it could be used, and had to be renewed.
#[test]
fn after_a_slow_claim_ok_means_uploaded() {
    slow_next_to_a_fast_one(|a| {
        a.release_write_lease();
        DELAY.set(Duration::from_millis(350));
        gets_the_lease(a);
        DELAY.set(Duration::ZERO);
    });
}

/// The bucket was fast when it got the lease, and slow only when it renewed it.
#[test]
fn after_a_slow_renewal_ok_means_uploaded() {
    slow_next_to_a_fast_one(|a| {
        gets_the_lease(a);
        std::thread::sleep(Duration::from_secs(1));
        DELAY.set(Duration::from_millis(400));
        assert!(!a.poll_write_lease_once());
        DELAY.set(Duration::ZERO);
    });
}

/// Both write without a pause. Both must get their turn, over and over again.
fn both_write_all_the_time(sync_mode: SyncMode) {
    let bucket = new_app(sync_mode);
    let started = Instant::now();
    let wrote: Vec<(Vec<String>, Duration)> = std::thread::scope(|s| {
        let writers = ["a", "b"].map(|name| {
            let bucket = &bucket;
            s.spawn(move || {
                let db = start(bucket, sync_mode);
                db.conn().busy_timeout(TTL * 2).unwrap();
                let (mut wrote, mut slowest) = (vec![], Duration::ZERO);
                while started.elapsed() < TTL {
                    let (row, asked) = (format!("{name}{:05}", wrote.len()), Instant::now());
                    db.conn().execute("INSERT INTO t VALUES(?1)", [&row]).unwrap();
                    wrote.push(row);
                    slowest = slowest.max(asked.elapsed());
                    std::thread::sleep(Duration::from_millis(5));
                }
                (wrote, slowest)
            })
        });
        writers.map(|w| w.join().unwrap()).into()
    });
    for (rows, slowest) in &wrote {
        assert!(*slowest < TTL * 2 / 3, "one of {} commits took {slowest:?}: nobody used the lease", rows.len());
    }
    let mut all: Vec<_> = wrote.into_iter().flat_map(|(rows, _)| rows).collect();
    all.sort();
    assert_eq!(rows(&bucket), all);
}

#[test]
fn strict_both_write_all_the_time() {
    both_write_all_the_time(SyncMode::Strict);
}

#[test]
fn batched_both_write_all_the_time() {
    both_write_all_the_time(SyncMode::Batched);
}

/// Two processes wait while the third one has the lease. They must not keep it from using the lease by
/// writing their wishes over each other's all the time.
#[test]
fn three_write_all_the_time() {
    const TTL: Duration = Duration::from_secs(6);
    let bucket = new_app(SyncMode::Batched);
    let started = Instant::now();
    let mut done: Vec<Duration> = std::thread::scope(|s| {
        let writers = ["a", "b", "c"].map(|name| {
            let bucket = &bucket;
            s.spawn(move || {
                let db = start_with(bucket, SyncMode::Batched, TTL);
                db.conn().busy_timeout(TTL * 3).unwrap();
                DELAY.set(Duration::from_millis(40));
                let mut done = vec![];
                while started.elapsed() < TTL * 5 / 2 {
                    if db.conn().execute("INSERT INTO t VALUES(?1)", [name]).is_ok() {
                        done.push(started.elapsed());
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                done
            })
        });
        writers.into_iter().flat_map(|w| w.join().unwrap()).collect()
    });
    done.sort();
    let still = done.windows(2).map(|w| w[1] - w[0]).max().unwrap();
    assert!(still < TTL * 2 / 3, "nobody wrote for {still:?}, although all three tried all the time");
    assert_eq!(rows(&bucket).len(), done.len());
}
