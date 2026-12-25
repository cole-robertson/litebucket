//! Many tenants in one process share a few threads. Their leases and acknowledged commits must not
//! depend on how long the queue for those threads is.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use parking_lot::Mutex;

#[derive(Default)]
struct SlowStore {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    requests: AtomicU64,
    rtt_ms: AtomicU64,
    /// When each database's last frame landed.
    frame_landed: Mutex<HashMap<String, Instant>>,
}

impl SlowStore {
    fn round_trip(&self) -> u64 {
        std::thread::sleep(Duration::from_millis(self.rtt_ms.load(Ordering::SeqCst)));
        self.requests.fetch_add(1, Ordering::SeqCst)
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let n = self.round_trip();
        if let Some((prefix, _)) = key.split_once("/ltx/") {
            self.frame_landed.lock().insert(prefix.to_string(), Instant::now());
        }
        let mut map = self.objects.lock();
        if !ok(map.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"e{n}\"");
        map.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for SlowStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.round_trip();
        match self.objects.lock().get(key) {
            Some((b, e)) => Ok(ObjectData { body: Bytes::from(b.clone()), etag: e.clone() }),
            None => Err(S3Error::NotFound(key.to_string())),
        }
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
        self.put(key, body, |cur| cur.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |cur| cur == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.round_trip();
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.round_trip();
        Ok(self
            .objects
            .lock()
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
}

fn open(store: &Arc<SlowStore>, prefix: &str) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 500;
    S3SqliteDb::open_with_store(store.clone(), opts).unwrap()
}

/// Run `f(0..n)` on `threads` threads and return the results in order.
fn parallel<T: Send>(n: usize, threads: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let next = AtomicUsize::new(0);
    let out = Mutex::new(BTreeMap::new());
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= n {
                        break;
                    }
                    let v = f(i);
                    out.lock().insert(i, v);
                }
            });
        }
    });
    out.into_inner().into_values().collect()
}

/// `n` tenants that each hold their write lease and have everything saved.
fn leased_tenants(store: &Arc<SlowStore>, name: &str, n: usize) -> Vec<Mutex<S3SqliteDb>> {
    parallel(n, 16, |i| {
        let db = open(store, &format!("{name}/{i}"));
        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
        db.flush().unwrap();
        Mutex::new(db)
    })
}

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").map(|d| d.count()).unwrap_or(0)
}

/// One test, because the worker threads are shared by the whole process.
#[test]
fn leases_commits_and_threads_with_more_tenants_than_threads() {
    let store = Arc::new(SlowStore::default());
    let one = leased_tenants(&store, "one", 1);
    let base = threads();
    one_busy_database_starts_no_threads(&store, &one[0], base);
    a_commit_is_in_s3_soon_after_it_was_acknowledged(&store);
    if base > 0 {
        assert!(threads() > base, "1,500 commits at once did not start threads");
    }
    a_takeover_never_loses_commits_of_a_healthy_node(&store);
    let give_up = Instant::now() + Duration::from_secs(40);
    while threads() > base {
        assert!(Instant::now() < give_up, "{} threads are left, {base} before", threads());
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A rolling deploy: every tenant commits once, nothing crashes, and a second node starts writing.
/// With four threads for all renewals, leases ended in S3 while their commits were still queued,
/// and the second node took them over without a handoff.
fn a_takeover_never_loses_commits_of_a_healthy_node(store: &Arc<SlowStore>) {
    let tenants = 250;
    let dbs = leased_tenants(store, "takeover", tenants);
    store.rtt_ms.store(100, Ordering::SeqCst);

    parallel(tenants, 16, |i| {
        dbs[i].lock().conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    });
    std::thread::sleep(Duration::from_secs(6));
    let held = dbs.iter().filter(|db| db.lock().holds_write_lease()).count();
    assert!(held * 10 >= tenants * 9, "only {held} of {tenants} leases were renewed in time");

    let peers = parallel(40, 40, |k| {
        let peer = open(store, &format!("takeover/{}", k * tenants / 40));
        peer.conn().execute("INSERT INTO t VALUES (3)", []).unwrap();
        peer.flush().unwrap();
        peer
    });
    for db in &dbs {
        assert_eq!(db.lock().stats().fenced_events, 0, "a takeover threw commits away");
    }
    store.rtt_ms.store(0, Ordering::SeqCst);
    let lost: Vec<usize> = (0..tenants)
        .filter(|i| {
            let cold = open(store, &format!("takeover/{i}"));
            let saved = |id: i64| {
                cold.conn()
                    .query_row("SELECT count(*) FROM t WHERE id = ?1", [id], |r| r.get::<_, i64>(0))
                    .unwrap()
                    == 1
            };
            !saved(2)
        })
        .collect();
    assert!(lost.is_empty(), "acknowledged commits lost on tenants {lost:?}");
    drop(peers);
}

/// More commits at once than the threads can upload in time: the commit call then uploads itself,
/// so nothing acknowledged waits in RAM for longer than a lease is safe.
fn a_commit_is_in_s3_soon_after_it_was_acknowledged(store: &Arc<SlowStore>) {
    let tenants = 1_500;
    let dbs = leased_tenants(store, "burst", tenants);
    store.rtt_ms.store(150, Ordering::SeqCst);

    let started = Instant::now();
    let acknowledged = parallel(tenants, 16, |i| {
        dbs[i].lock().conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
        Instant::now()
    });
    let landed = |i: usize| {
        let at = store.frame_landed.lock().get(&format!("burst/{i}")).copied();
        at.filter(|at| *at > started)
    };
    let mut worst = Duration::ZERO;
    for (i, acknowledged) in acknowledged.iter().enumerate() {
        let landed = loop {
            match landed(i) {
                Some(at) => break at,
                None => std::thread::sleep(Duration::from_millis(5)),
            }
            assert!(started.elapsed() < Duration::from_secs(60), "tenant {i} was never saved");
        };
        worst = worst.max(landed.saturating_duration_since(*acknowledged));
    }
    // Threads alone would need 1500 / 64 * 150 ms = 3.5 s. A peer may take over from 1 s after the
    // lease was last trusted; the test allows for a slow machine.
    assert!(worst < Duration::from_secs(2), "a commit was only in RAM for {worst:?}");
    store.rtt_ms.store(0, Ordering::SeqCst);
}

/// `base` is the number of threads with one leased database open: four per pool, as before.
fn one_busy_database_starts_no_threads(store: &SlowStore, db: &Mutex<S3SqliteDb>, base: usize) {
    store.rtt_ms.store(40, Ordering::SeqCst);
    for id in 10..210 {
        db.lock().conn().execute("INSERT INTO t VALUES (?1)", [id]).unwrap();
        assert!(threads() <= base, "one busy database started threads: {base} -> {}", threads());
        std::thread::sleep(Duration::from_millis(5));
    }
    store.rtt_ms.store(0, Ordering::SeqCst);
}
