//! A commit that was acknowledged under the write lease must be in the bucket before another node can
//! take the lease over, however many databases share the process's few upload threads. Uses only the
//! public API, so it also runs against older versions.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

/// The upload threads belong to the whole process: one test at a time.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(|e| e.into_inner())
}

/// Uploads of commits that wait until the test lets them go.
#[derive(Default)]
struct Held {
    on: bool,
    /// Uploads of these databases don't wait any more.
    let_go: Vec<String>,
    /// The database, and the thread that uploads.
    waiting: Vec<(String, String)>,
}

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    tag: AtomicU64,
    /// What every request takes.
    request_ms: AtomicU64,
    held: Mutex<Held>,
    changed: Condvar,
    /// Listing the database `stuck` takes this long.
    stuck_ms: AtomicU64,
}

impl Bucket {
    fn wait(&self, ms: &AtomicU64) {
        std::thread::sleep(Duration::from_millis(ms.load(SeqCst)));
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        self.wait(&self.request_ms);
        if let Some((db, _)) = key.split_once("/ltx/") {
            let me = (db.to_string(), std::thread::current().name().unwrap_or_default().to_string());
            let mut held = self.held.lock().unwrap();
            if held.on {
                held.waiting.push(me.clone());
                self.changed.notify_all();
                let limit = Duration::from_secs(120);
                let until = |h: &mut Held| h.on && !h.let_go.contains(&me.0);
                let (h, late) = self.changed.wait_timeout_while(held, limit, until).unwrap();
                assert!(!late.timed_out(), "HANGS: nobody lets the upload of {me:?} go");
                held = h;
                held.waiting.retain(|w| *w != me);
            }
        }
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
    /// From now on, every upload of a commit waits.
    fn hold(&self) {
        self.held.lock().unwrap().on = true;
    }
    fn let_all_go(&self) {
        self.held.lock().unwrap().on = false;
        self.changed.notify_all();
    }
    /// Whether an upload of this database waits here.
    fn holds(&self, db: &str) -> bool {
        self.held.lock().unwrap().waiting.iter().any(|w| w.0 == db)
    }
    /// Until each of the four upload threads waits here, one of them with this database.
    fn holds_all_threads(&self, db: &str) {
        let missing = |h: &mut Held| {
            let threads = h.waiting.iter().filter(|w| w.1.starts_with("litebucket-flush-"));
            threads.clone().count() < 4 || !threads.clone().any(|w| w.0 == db)
        };
        let held = self.held.lock().unwrap();
        let (held, late) = self.changed.wait_timeout_while(held, Duration::from_secs(60), missing).unwrap();
        assert!(!late.timed_out(), "HANGS: only {:?} upload", held.waiting);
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

/// The bucket holds an upload of each of the four threads, one of them for `busy`, and `next` waits for a
/// thread. All in a fixed order, so it doesn't matter how slow the machine is.
fn all_threads_are_busy(bucket: &Arc<Bucket>, busy: &S3SqliteDb, next: &S3SqliteDb) -> Vec<S3SqliteDb> {
    // Without a lease, a commit never uploads itself, whatever the threads still have to do from before.
    let without_lease = |i| S3VfsOptions { write_lease: false, ..leased_opts(&format!("other-{i}")) };
    let others: Vec<_> = (0..4).map(|i| leased(bucket, without_lease(i))).collect();
    bucket.hold();
    for db in &others {
        insert(db, 2).unwrap();
    }
    bucket.holds_all_threads("other-3"); // so they are done with everything before
    bucket.held.lock().unwrap().let_go.push("other-3".into());
    bucket.changed.notify_all();
    insert(busy, 2).unwrap();
    bucket.holds_all_threads("busy");
    insert(next, 2).unwrap();
    others
}

/// Four threads upload, and one more database may wait for them. After that, a commit uploads itself:
/// that of a sixth database, and that of one that has a thread already and would keep it for longer.
#[test]
fn a_commit_uploads_itself_while_another_database_waits_for_a_thread() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let [busy, next, sixth] = ["busy", "next", "sixth"].map(|name| leased(&bucket, leased_opts(name)));
    let _others = all_threads_are_busy(&bucket, &busy, &next);
    let before = bucket.saved("sixth");

    let (says_ok, said_ok) = channel();
    let writers = [("busy", busy), ("sixth", sixth)].map(|(name, db)| {
        let says_ok = says_ok.clone();
        std::thread::spawn(move || {
            insert(&db, 3).unwrap();
            says_ok.send(name).unwrap();
        })
    });
    // Nothing gets into the bucket meanwhile, so neither may say OK.
    let started = Instant::now();
    let too_early = loop {
        match said_ok.recv_timeout(Duration::from_millis(500)) {
            Ok(name) => break Some(name),
            Err(_) if bucket.holds("sixth") => break None,
            Err(_) => assert!(started.elapsed() < Duration::from_secs(60), "HANGS: the sixth never uploads"),
        }
    };
    bucket.let_all_go();
    assert_eq!(too_early, None, "acknowledged, but only in RAM and in a queue");
    for writer in writers {
        writer.join().unwrap();
    }
    assert_eq!(bucket.saved("sixth"), before + 1);
}

/// A forked child has none of its parent's upload threads. If it counted the uploads that the parent
/// has going on, every commit in the child would upload itself, for as long as the child lives.
#[cfg(unix)]
#[test]
fn a_forked_child_does_not_count_the_uploads_of_its_parent() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let [busy, next] = ["busy", "next"].map(|name| leased(&bucket, leased_opts(name)));
    let _others = all_threads_are_busy(&bucket, &busy, &next);
    let in_child = || {
        let bucket = Arc::new(Bucket::default());
        let db = leased(&bucket, leased_opts("child"));
        bucket.hold();
        insert(&db, 2).unwrap(); // hangs if it uploads itself
        bucket.let_all_go();
        db.flush().unwrap();
        rows(&bucket, "child") == [1, 2]
    };
    // SAFETY: the child uses nothing of the parent, and exits without unwinding or running exit handlers.
    let status = unsafe {
        let pid = libc::fork();
        if pid == 0 {
            libc::alarm(60); // ends the child if it hangs
            let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(in_child));
            libc::_exit(if matches!(ok, Ok(true)) { 0 } else { 1 });
        }
        let mut status = 0;
        assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
        status
    };
    bucket.let_all_go();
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
    std::thread::sleep(Duration::from_millis(25)); // while it goes on writing, it keeps the lease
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

/// A lease lasts four seconds. If a look at the leases of all databases takes longer than that, they run out.
#[test]
fn the_leases_of_many_databases_are_renewed_in_time() {
    let _alone = alone();
    let bucket = Arc::new(Bucket::default());
    let name = |i: usize| format!("customer-{i}");
    let dbs = parallel(300, 16, |i| Mutex::new(leased(&bucket, leased_opts(&name(i)))));
    bucket.request_ms.store(40, SeqCst);
    for _ in 0..16 {
        std::thread::sleep(Duration::from_millis(500));
        let ended = (0..dbs.len()).filter(|i| !bucket.leased(&name(*i))).count();
        assert_eq!(ended, 0, "leases that nobody renewed");
    }
    bucket.request_ms.store(0, SeqCst);
}

/// The threads that renew the leases of the parent aren't there in a forked child. It has to start its own.
#[cfg(unix)]
#[test]
fn a_forked_child_renews_its_leases() {
    let _alone = alone();
    let parents = Arc::new(Bucket::default());
    let _parent = leased(&parents, leased_opts("parent"));
    // SAFETY: the child only uses what it has made itself, and ends without unwinding or running exit handlers.
    let status = unsafe {
        let child = libc::fork();
        if child == 0 {
            let renews = std::panic::catch_unwind(|| {
                let bucket = Arc::new(Bucket::default());
                let _db = leased(&bucket, leased_opts("child"));
                (0..12).all(|_| {
                    std::thread::sleep(Duration::from_millis(500));
                    bucket.leased("child")
                })
            });
            libc::_exit(if matches!(renews, Ok(true)) { 0 } else { 1 });
        }
        let mut status = 0;
        assert_eq!(libc::waitpid(child, &mut status, 0), child);
        status
    };
    assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0, "the child doesn't renew its lease: {status}");
}

/// Polling isn't writing, but it's a sign that somebody can take the lease. Another process that only opens write transactions and saves
/// nothing, as Solid Queue does once a second, makes each `COMMIT` here wait for its upload. If it said OK from memory, and our uploads
/// failed from then on, the other one would get the lease after ten seconds, write, and all that said OK here would be gone: 29 of 29 commits.
#[test]
fn next_to_somebody_who_only_polls_ok_means_that_it_is_in_the_bucket() {
    let _one = alone();
    let bucket = Arc::new(Bucket::default());
    let ours = leased(&bucket, leased_opts("polled"));
    let polls = open(&bucket, leased_opts("polled"));
    for db in [&ours, &polls] {
        db.conn().busy_timeout(Duration::from_secs(20)).unwrap();
    }
    polls.conn().execute_batch("BEGIN IMMEDIATE; COMMIT").unwrap();
    insert(&ours, 2).unwrap(); // the lease is ours again
    bucket.hold();
    let said_ok = &std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(move || {
            insert(&ours, 3).unwrap();
            said_ok.store(true, SeqCst);
        });
        let since = Instant::now();
        while !bucket.holds("polled") {
            assert!(since.elapsed() < Duration::from_secs(20), "HANGS: nothing is uploaded");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(300));
        let too_early = said_ok.load(SeqCst);
        bucket.let_all_go();
        assert!(!too_early, "the commit said OK, and it isn't in the bucket");
    });
    assert_eq!(rows(&bucket, "polled"), [1, 2, 3]);
}
