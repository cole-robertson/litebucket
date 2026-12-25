//! A commit that was acknowledged under the write lease must be in the bucket before another node can
//! take the lease over, however many databases share the process's few upload threads. Uses only the
//! public API, so it also runs against older versions.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

/// The upload threads belong to the whole process: one test at a time.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    tag: AtomicU64,
    /// What every request takes, and what uploading a commit takes on top.
    request_ms: AtomicU64,
    upload_ms: AtomicU64,
    /// Listing the database `stuck` takes this long.
    stuck_ms: AtomicU64,
}

impl Bucket {
    fn wait(&self, ms: &AtomicU64) {
        std::thread::sleep(Duration::from_millis(ms.load(SeqCst)));
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        self.wait(&self.request_ms);
        if key.contains("/ltx/") {
            self.wait(&self.upload_ms);
        }
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
    /// How many commits of this database are in the bucket.
    fn saved(&self, prefix: &str) -> usize {
        let dir = format!("{prefix}/ltx/");
        self.objects.lock().unwrap().keys().filter(|k| k.starts_with(&dir)).count()
    }
    /// Whether nobody may take the lease of this database yet.
    fn leased(&self, prefix: &str) -> bool {
        let objects = self.objects.lock().unwrap();
        let rec: serde_json::Value = serde_json::from_slice(&objects[&format!("{prefix}/write_lock.json")].0).unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis();
        rec["expires_at_ms"].as_i64().unwrap() as u128 > now
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.wait(&self.request_ms);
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
        self.wait(&self.request_ms);
        if prefix.starts_with("stuck/") {
            self.wait(&self.stuck_ms);
        }
        let objects = self.objects.lock().unwrap();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found
            .map(|(k, (b, t))| ListedObject { key: k.clone(), size: b.len() as u64, etag: t.to_string() })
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

/// What the Ruby and Laravel packages use.
fn leased_opts(prefix: &str) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 500;
    opts
}

fn open(bucket: &Arc<Bucket>, opts: S3VfsOptions) -> S3SqliteDb {
    S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap()
}

/// A database that holds its write lease, with row 1 in the bucket.
fn leased(bucket: &Arc<Bucket>, opts: S3VfsOptions) -> S3SqliteDb {
    let db = open(bucket, opts);
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);").unwrap();
    db.flush().unwrap();
    db
}

fn insert(db: &S3SqliteDb, id: i64) -> rusqlite::Result<usize> {
    db.conn().execute("INSERT INTO t VALUES (?1)", [id])
}

/// The rows a new server finds in the bucket.
fn rows(bucket: &Arc<Bucket>, prefix: &str) -> Vec<i64> {
    let db = open(bucket, S3VfsOptions::new(prefix));
    let mut rows = db.conn().prepare("SELECT id FROM t ORDER BY id").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
}

/// Run `f(0..n)` on `threads` threads and return the results in order.
fn parallel<T: Send>(n: usize, threads: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let (next, out) = (AtomicUsize::new(0), Mutex::new(BTreeMap::new()));
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, SeqCst);
                    if i >= n {
                        break;
                    }
                    let v = f(i);
                    out.lock().unwrap().insert(i, v);
                }
            });
        }
    });
    out.into_inner().unwrap().into_values().collect()
}

/// A rolling deploy: every database commits once, nothing crashes, and seconds later the new server
/// starts to write.
#[test]
fn a_rolling_deploy_loses_no_acknowledged_commit() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let (tenants, taken_over) = (250, 40);
    let name = |i: usize| format!("tenant-{i}");
    let old = parallel(tenants, 16, |i| Mutex::new(leased(&bucket, leased_opts(&name(i)))));
    bucket.request_ms.store(100, SeqCst);

    parallel(tenants, 16, |i| insert(&old[i].lock().unwrap(), 2).unwrap());
    std::thread::sleep(Duration::from_secs(6));
    let new = parallel(taken_over, taken_over, |k| {
        let db = open(&bucket, leased_opts(&name(k * tenants / taken_over)));
        insert(&db, 3).unwrap();
        db.flush().unwrap();
        db
    });
    let give_up = Instant::now() + Duration::from_secs(60);
    while old.iter().any(|db| db.lock().unwrap().stats().staged_commits > 0) && Instant::now() < give_up {
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_secs(1));

    bucket.request_ms.store(0, SeqCst);
    let lost: Vec<usize> = (0..tenants).filter(|i| !rows(&bucket, &name(*i)).contains(&2)).collect();
    assert!(lost.is_empty(), "{} acknowledged commits are gone, on databases {lost:?}", lost.len());
    drop(new);
}

/// Four threads upload, and one more database may wait for them. After that, a commit uploads itself:
/// that of a sixth database, and that of one that has a thread already and would keep it for longer.
#[test]
fn a_commit_uploads_itself_while_another_database_waits_for_a_thread() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let name = |i: usize| format!("tenant-{i}");
    let dbs: Vec<_> = (0..6).map(|i| Mutex::new(leased(&bucket, leased_opts(&name(i))))).collect();
    std::thread::sleep(Duration::from_millis(200)); // the threads are done with the uploads so far
    let before = bucket.saved(&name(0));
    bucket.upload_ms.store(2_000, SeqCst);

    let started = Instant::now();
    for db in &dbs[..5] {
        insert(&db.lock().unwrap(), 2).unwrap();
    }
    assert!(started.elapsed() < Duration::from_millis(1_500), "these are acknowledged from RAM");
    let saved = parallel(2, 2, |k| {
        let i = [5, 0][k];
        insert(&dbs[i].lock().unwrap(), 3).unwrap();
        bucket.saved(&name(i)) - before
    });
    assert_eq!(saved, [1, 2], "acknowledged, but only in RAM and in a queue");
    bucket.upload_ms.store(0, SeqCst);
}

/// A forked child has none of its parent's upload threads. If it counted the uploads that the parent
/// has going on, every commit in the child would upload itself, for as long as the child lives.
#[cfg(unix)]
#[test]
fn a_forked_child_does_not_count_the_uploads_of_its_parent() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let dbs: Vec<_> = (0..5).map(|i| leased(&bucket, leased_opts(&format!("parent-{i}")))).collect();
    std::thread::sleep(Duration::from_millis(200)); // the threads are done with the uploads so far
    bucket.upload_ms.store(2_000, SeqCst);
    for db in &dbs {
        insert(db, 2).unwrap(); // four of these uploads run and one waits
    }
    let in_child = || {
        let bucket = Arc::new(Bucket::default());
        let db = leased(&bucket, leased_opts("child"));
        bucket.upload_ms.store(2_000, SeqCst);
        let started = Instant::now();
        insert(&db, 2).unwrap();
        let from_ram = started.elapsed() < Duration::from_millis(1_000);
        db.flush().unwrap();
        bucket.upload_ms.store(0, SeqCst);
        from_ram && rows(&bucket, "child") == [1, 2]
    };
    // SAFETY: the child uses nothing of the parent, and exits without unwinding or running exit handlers.
    let status = unsafe {
        let pid = libc::fork();
        if pid == 0 {
            libc::alarm(30); // ends the child if it hangs
            let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(in_child));
            libc::_exit(if matches!(ok, Ok(true)) { 0 } else { 1 });
        }
        let mut status = 0;
        assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
        status
    };
    bucket.upload_ms.store(0, SeqCst);
    assert_eq!(status, 0, "the child waited for S3 although its threads are free");
}

/// Our lease ended, a peer took it, committed, and handed it back because we asked for it. We have not
/// noticed yet. The background steps are made by hand.
fn handed_back(bucket: &Arc<Bucket>, prefix: &str) -> (S3SqliteDb, S3SqliteDb) {
    let mut opts = leased_opts(prefix);
    opts.flush_interval_ms = 0;
    opts.refresh_interval_ms = 60_000;
    opts.write_lease_ttl_ms = 2_000;
    let ours = leased(bucket, opts.clone());
    ours.set_simulated_sigstop(true);
    std::thread::sleep(Duration::from_millis(2_100));
    let peer = open(bucket, opts);
    peer.set_simulated_sigstop(true);
    insert(&peer, 2).unwrap();
    for db in [&ours, &peer] {
        db.conn().busy_timeout(Duration::ZERO).unwrap();
    }
    insert(&ours, 3).expect_err("the peer has the lease now, and we ask for it");
    assert!(peer.poll_write_lease_once(), "the peer hands it back");
    (ours, peer)
}

/// Our renewal must not carry on with the old lease: the next commit would be made without the
/// peer's and thrown away after it was acknowledged.
#[test]
fn a_lease_that_a_peer_had_in_between_is_not_renewed() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let (ours, _peer) = handed_back(&bucket, "handed-back");
    std::thread::sleep(Duration::from_millis(1_100)); // less than half is left: time to renew
    ours.poll_write_lease_once();
    ours.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    insert(&ours, 3).unwrap();
    let saved = ours.flush();
    assert_eq!(rows(&bucket, "handed-back"), [1, 2, 3], "the upload said {saved:?}");
}

/// If the peer wants it again before we wrote anything, it does not have to wait for the lease to end.
#[test]
fn a_lease_that_was_handed_back_can_be_asked_for_again() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let (ours, peer) = handed_back(&bucket, "asked-again");
    insert(&peer, 4).expect_err("we have the lease now, and the peer asks for it");
    assert!(ours.poll_write_lease_once(), "we hand it over");
    insert(&peer, 4).unwrap();
    peer.flush().unwrap();
    assert_eq!(rows(&bucket, "asked-again"), [1, 2, 4]);
}

/// One database waits for S3 with its own lock held, here because it lists the bucket before every
/// read. The leases of all others must be renewed in the meantime.
#[test]
fn a_locked_database_does_not_hold_up_the_leases_of_others() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let mut opts = S3VfsOptions::new("stuck");
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 0;
    let stuck = Mutex::new(leased(&bucket, opts));
    let read = || {
        let db = stuck.lock().unwrap();
        db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap()
    };
    for flush_interval_ms in [leased_opts("").flush_interval_ms, 0] {
        let name = |i: usize| format!("flush-{flush_interval_ms}-{i}");
        let others: Vec<_> = (0..5)
            .map(|i| {
                let mut opts = leased_opts(&name(i));
                opts.flush_interval_ms = flush_interval_ms;
                leased(&bucket, opts)
            })
            .collect();
        bucket.stuck_ms.store(6_000, SeqCst);
        std::thread::scope(|s| {
            s.spawn(read);
            std::thread::sleep(Duration::from_millis(5_000)); // a lease is good for 4 s
            let ended = (0..others.len()).filter(|i| !bucket.leased(&name(*i))).count();
            bucket.stuck_ms.store(0, SeqCst);
            assert_eq!(ended, 0, "leases that nobody renewed, with flush_interval_ms = {flush_interval_ms}");
        });
    }
}
