use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, SyncMode, VfsError, begin_shutdown_drain, flush_all_open_dbs,
    is_draining, set_draining, try_flush_all_open_dbs,
};
use parking_lot::Mutex;

/// The open-database list and the draining flag belong to the process: one test at a time.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

#[derive(Default)]
struct InMemStore {
    objects: Mutex<HashMap<String, (Vec<u8>, String)>>,
    metrics: S3Metrics,
    fail_puts: AtomicBool,
}

impl BlockingObjectStore for InMemStore {
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.fail_puts.load(Ordering::SeqCst) {
            return Err(S3Error::Status {
                status: 503,
                key: key.to_string(),
                body: "injected S3 outage".into(),
            });
        }
        let mut map = self.objects.lock();
        if map.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"etag-{}\"", map.len() + 1);
        map.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut map = self.objects.lock();
        match map.get(key) {
            Some((_, cur)) if cur == etag => {
                let new_etag = format!("\"etag-{}-{}\"", map.len() + 1, body.len());
                map.insert(key.to_string(), (body, new_etag.clone()));
                Ok(new_etag)
            }
            _ => Err(S3Error::PreconditionFailed(key.to_string())),
        }
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut map = self.objects.lock();
        let etag = format!("\"etag-{}-{}\"", map.len() + 1, body.len());
        map.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let map = self.objects.lock();
        match map.get(key) {
            Some((body, etag)) => Ok(ObjectData {
                body: Bytes::from(body.clone()),
                etag: etag.clone(),
            }),
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let map = self.objects.lock();
        match map.get(key) {
            Some((body, _)) => {
                let s = start as usize;
                let e = (end_inclusive as usize + 1).min(body.len());
                if s >= body.len() {
                    return Err(S3Error::NotFound(key.to_string()));
                }
                Ok(Bytes::copy_from_slice(&body[s..e]))
            }
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let map = self.objects.lock();
        let mut out: Vec<ListedObject> = map
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, etag))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: etag.clone(),
            })
            .collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }

    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.metrics.snapshot()
    }

    fn reset_metrics(&self) {}
}

#[test]
fn begin_shutdown_drain_sets_draining_and_promotes_late_batched_writes_to_sync() {
    let _one = ONE_AT_A_TIME.lock();
    assert!(!is_draining());
    let store = Arc::new(InMemStore::default());
    let prefix = format!("drain-barrier-{}", uuid::Uuid::new_v4().simple());

    let mut opts = S3VfsOptions::new(&prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0; // disable background thread so ONLY sync/explicit flushes write S3!
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();

    // Schema commit flushes, then data insert stays staged while NOT draining.
    db.conn()
        .execute_batch("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);")
        .unwrap();
    db.conn()
        .execute("INSERT INTO notes VALUES (1, 'before-drain')", [])
        .unwrap();
    assert!(
        db.stats().staged_commits >= 1,
        "pre-drain batched write should stay staged in RAM"
    );

    // Trigger graceful shutdown drain -> sets is_draining() = true and flushes row 1!
    let flushed = begin_shutdown_drain();
    assert!(is_draining());
    assert!(flushed >= 1);
    assert_eq!(db.stats().staged_commits, 0);

    // Late in-flight write arriving AFTER SIGTERM/begin_shutdown_drain MUST promote immediately to
    // synchronous S3 upload (staged_commits == 0 immediately upon COMMIT)!
    db.conn()
        .execute("INSERT INTO notes VALUES (2, 'late-during-drain')", [])
        .unwrap();
    assert_eq!(
        db.stats().staged_commits,
        0,
        "late batched write during DRAINING must promote to synchronous flush"
    );

    // Cold reader opening straight from S3 sees BOTH row 1 and row 2 without any extra flush!
    let reader = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(&prefix)).unwrap();
    let count: i64 = reader
        .conn()
        .query_row("SELECT COUNT(*) FROM notes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);

    // Cleanly reset draining flag.
    set_draining(false);
    assert!(!is_draining());

    // Now test parallel flush_all_open_dbs across 8 concurrent multi-tenant DBs!
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let mut dbs = Vec::new();
    for i in 0..8 {
        let p = format!("pflush-{run_id}-t{i}");
        let mut o = S3VfsOptions::new(&p);
        o.sync_mode = SyncMode::Batched;
        o.flush_interval_ms = 0;
        let tdb = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
        tdb.conn()
            .execute_batch(&format!(
                "CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER); INSERT INTO kv VALUES ('t{i}', {i});"
            ))
            .unwrap();
        dbs.push((p, i, tdb));
    }

    let p_flushed = flush_all_open_dbs();
    assert!(p_flushed >= 8, "expected at least 8 flushed DBs, got {p_flushed}");

    for (p, i, _tdb) in &dbs {
        let r = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(p)).unwrap();
        let v: i64 = r
            .conn()
            .query_row("SELECT v FROM kv WHERE k = ?1", [format!("t{i}")], |row| row.get(0))
            .unwrap();
        assert_eq!(v, *i as i64);
    }
    drop(dbs);
    drop(reader);
    drop(db);

    // Test fallible `try_flush_all_open_dbs()`:
    // 1. Returns Ok(count) when all open DBs flush cleanly.
    let ok_store = Arc::new(InMemStore::default());
    let ok_prefix = format!("try-flush-ok-{run_id}");
    let mut ok_opts = S3VfsOptions::new(&ok_prefix);
    ok_opts.sync_mode = SyncMode::Batched;
    ok_opts.flush_interval_ms = 0;
    let ok_db = S3SqliteDb::open_with_store(ok_store.clone(), ok_opts).unwrap();
    ok_db
        .conn()
        .execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1);")
        .unwrap();
    let flushed_ok = try_flush_all_open_dbs().expect("healthy flush must return Ok");
    assert_eq!(flushed_ok, 1);

    // 2. Returns Err(failures) listing failing prefix while still flushing healthy sibling DBs!
    let bad_store = Arc::new(InMemStore::default());
    let bad_prefix = format!("try-flush-bad-{run_id}");
    let mut bad_opts = S3VfsOptions::new(&bad_prefix);
    bad_opts.sync_mode = SyncMode::Batched;
    bad_opts.flush_interval_ms = 0;
    let bad_db = S3SqliteDb::open_with_store(bad_store.clone(), bad_opts).unwrap();
    bad_db
        .conn()
        .execute_batch("CREATE TABLE bad (id INTEGER PRIMARY KEY);")
        .unwrap();
    bad_db.flush().unwrap();

    // Stage writes in BOTH healthy and failing DBs, then inject S3 503 on bad_store.
    ok_db.conn().execute("INSERT INTO items VALUES (2)", []).unwrap();
    bad_db.conn().execute("INSERT INTO bad VALUES (99)", []).unwrap();
    bad_store.fail_puts.store(true, Ordering::SeqCst);

    let errs = try_flush_all_open_dbs().expect_err("failing DB must return Err");
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].0, bad_prefix);

    // Healthy DB MUST still have flushed despite sibling failure!
    let ok_reader = S3SqliteDb::open_with_store(ok_store.clone(), S3VfsOptions::new(&ok_prefix)).unwrap();
    let ok_count: i64 = ok_reader
        .conn()
        .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ok_count, 2);

    // Clear fault injection so drop flush completes cleanly.
    bad_store.fail_puts.store(false, Ordering::SeqCst);
}

type BeforeRequest = Box<dyn Fn(&str, &str) -> Result<(), S3Error> + Send + Sync>;

/// `InMemStore` with a hook that runs before every request (to delay, block or fail it), a gauge of
/// requests in flight, and a log of the uploads that landed.
struct HookStore {
    inner: InMemStore,
    before: BeforeRequest,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    etag: AtomicU64,
    /// `(key, true when it frees a write lease)`, in the order the uploads landed.
    puts: Mutex<Vec<(String, bool)>>,
}

impl HookStore {
    fn new(before: impl Fn(&str, &str) -> Result<(), S3Error> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            inner: InMemStore::default(),
            before: Box::new(before),
            in_flight: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            etag: AtomicU64::new(0),
            puts: Mutex::new(Vec::new()),
        })
    }

    fn request<T>(&self, op: &str, key: &str, f: impl FnOnce() -> Result<T, S3Error>) -> Result<T, S3Error> {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        let res = (self.before)(op, key).and_then(|()| f());
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        res
    }

    /// Store `body` under a fresh ETag when `allowed` accepts the current one.
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl FnOnce(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut map = self.inner.objects.lock();
        if !allowed(map.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"e{}\"", self.etag.fetch_add(1, Ordering::SeqCst));
        let frees_lease = key.ends_with("/write_lock.json") && lock_owner(&body).is_empty();
        self.puts.lock().push((key.to_string(), frees_lease));
        map.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn lease_is_free(&self, prefix: &str) -> bool {
        let map = self.inner.objects.lock();
        lock_owner(&map[&format!("{prefix}/write_lock.json")].0).is_empty()
    }
}

fn lock_owner(body: &[u8]) -> String {
    let rec: serde_json::Value = serde_json::from_slice(body).unwrap();
    rec["owner"].as_str().unwrap().to_string()
}

impl BlockingObjectStore for HookStore {
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request("put", key, || self.put(key, body, |cur| cur.is_none()))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.request("put", key, || self.put(key, body, |cur| cur == Some(etag)))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.request("put", key, || self.put(key, body, |_| true))
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.request("get", key, || self.inner.get_object(key))
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.request("get", key, || self.inner.get_range(key, start, end_inclusive))
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.request("list", prefix, || self.inner.list_prefix(prefix))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.request("delete", key, || self.inner.delete_object(key))
    }
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.inner.metrics_snapshot()
    }
    fn reset_metrics(&self) {}
}

fn is_ltx(op: &str, key: &str) -> bool {
    op == "put" && key.contains("/ltx/")
}

/// Open `n` tenants that hold their write lease and have row 1 acknowledged but not uploaded.
fn staged_tenants(store: &Arc<HookStore>, run: &str, n: usize) -> Vec<(String, S3SqliteDb)> {
    (0..n)
        .map(|i| {
            let prefix = format!("{run}-{}/t{i:03}", uuid::Uuid::new_v4().simple());
            let mut o = S3VfsOptions::new(&prefix);
            o.sync_mode = SyncMode::Batched;
            o.write_lease = true;
            o.write_lease_ttl_ms = 60_000; // no renewals or expiry in the middle of a test
            o.flush_interval_ms = 0; // only the drain uploads
            let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
            db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY);").unwrap();
            db.flush().unwrap();
            db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
            assert_eq!(db.stats().staged_commits, 1);
            assert!(db.holds_write_lease());
            (prefix, db)
        })
        .collect()
}

/// What a new container finds in the bucket.
fn rows_in_bucket(store: &Arc<HookStore>, prefix: &str) -> Vec<i64> {
    let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
    let mut q = db.conn().prepare("SELECT id FROM t ORDER BY id").unwrap();
    q.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
    let t = Instant::now();
    while !ready() {
        assert!(t.elapsed() < Duration::from_secs(20), "timed out waiting for: {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn unavailable(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.to_string(), body: "SlowDown".into() }
}

#[test]
fn drain_starts_every_flush_before_it_releases_a_lease() {
    let _one = ONE_AT_A_TIME.lock();
    let slow = Arc::new(AtomicBool::new(false));
    let s = Arc::clone(&slow);
    let store = HookStore::new(move |_, _| {
        if s.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    });
    let tenants = staged_tenants(&store, "order", 200);
    store.puts.lock().clear();
    store.peak.store(0, Ordering::SeqCst);
    slow.store(true, Ordering::SeqCst);
    assert_eq!(try_flush_all_open_dbs().unwrap(), 200);
    slow.store(false, Ordering::SeqCst);

    let puts = store.puts.lock().clone();
    let first_release = puts.iter().position(|(_, frees)| *frees).unwrap();
    let flushed_before = puts[..first_release].iter().filter(|(k, _)| k.contains("/ltx/")).count();
    assert!(flushed_before >= 200 - 64, "only {flushed_before} of 200 were durable at the first release");
    // 64 drain threads, plus the process's own 4 lease and 4 flush threads.
    let peak = store.peak.load(Ordering::SeqCst);
    assert!((33..=72).contains(&peak), "{peak} requests in flight");
    for (prefix, _db) in &tenants {
        assert_eq!(rows_in_bucket(&store, prefix), [1]);
        assert!(store.lease_is_free(prefix));
    }
}

#[test]
fn hung_tenant_holds_up_neither_the_flushes_nor_the_leases_of_the_others() {
    let _one = ONE_AT_A_TIME.lock();
    let hung: Arc<Mutex<Option<String>>> = Arc::default();
    let h = Arc::clone(&hung);
    let store = HookStore::new(move |op, key| {
        while is_ltx(op, key) && h.lock().as_deref().is_some_and(|p| key.starts_with(p)) {
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    });
    let tenants = staged_tenants(&store, "hung", 100);
    *hung.lock() = Some(tenants[0].0.clone());
    std::thread::scope(|s| {
        let drain = s.spawn(begin_shutdown_drain);
        wait_until("the 99 healthy tenants to be flushed and released", || {
            tenants[1..].iter().all(|(p, db)| db.stats().staged_commits == 0 && store.lease_is_free(p))
        });
        assert!(!drain.is_finished(), "the drain must wait for the hung tenant's commit");
        assert!(!store.lease_is_free(&tenants[0].0), "a lease is only released after its flush");
        *hung.lock() = None;
        assert_eq!(drain.join().unwrap(), 100);
    });
    set_draining(false);
    for (prefix, _db) in &tenants {
        assert_eq!(rows_in_bucket(&store, prefix), [1]);
        assert!(store.lease_is_free(prefix));
    }
}

#[test]
fn drain_retries_a_503_and_reports_every_tenant_it_could_not_flush() {
    let _one = ONE_AT_A_TIME.lock();
    // prefix -> how many more uploads of its commits fail
    let failures: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
    let f = Arc::clone(&failures);
    let store = HookStore::new(move |op, key| {
        if is_ltx(op, key)
            && let Some(left) = f.lock().get_mut(key.split("/ltx/").next().unwrap())
            && *left > 0
        {
            *left -= 1;
            return Err(unavailable(key));
        }
        Ok(())
    });
    let tenants = staged_tenants(&store, "s503", 40);
    failures.lock().insert(tenants[3].0.clone(), 1); // a blip
    failures.lock().insert(tenants[7].0.clone(), usize::MAX); // an outage
    failures.lock().insert(tenants[8].0.clone(), usize::MAX);
    let mut failed: Vec<String> = try_flush_all_open_dbs()
        .expect_err("two tenants can't flush")
        .into_iter()
        .map(|(prefix, e)| {
            assert!(matches!(e, VfsError::S3(_)), "{e}");
            prefix
        })
        .collect();
    failed.sort();
    let mut expected = [tenants[7].0.clone(), tenants[8].0.clone()];
    expected.sort();
    assert_eq!(failed, expected);
    failures.lock().clear();
    for (i, (prefix, _db)) in tenants.iter().enumerate() {
        assert_eq!(rows_in_bucket(&store, prefix), if i == 7 || i == 8 { vec![] } else { vec![1] });
        assert!(store.lease_is_free(prefix));
    }
}

#[test]
fn tenant_that_lost_its_lease_during_the_drain_is_fenced_and_reported() {
    let _one = ONE_AT_A_TIME.lock();
    // The new container takes tenant 0 over while the drain is uploading: its commit gets the txid.
    let victim: Arc<Mutex<Option<String>>> = Arc::default();
    let v = Arc::clone(&victim);
    let store = HookStore::new(move |op, key| {
        if is_ltx(op, key) && v.lock().as_deref().is_some_and(|p| key.starts_with(p)) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        Ok(())
    });
    let tenants = staged_tenants(&store, "fenced", 40);
    *victim.lock() = Some(tenants[0].0.clone());
    // Tenant 1's lease already belongs to somebody else, and this process has noticed.
    let lock_key = format!("{}/write_lock.json", tenants[1].0);
    let taken = serde_json::json!({ "owner": "new-node", "epoch": 9, "expires_at_ms": i64::MAX / 2 });
    store.put_object(&lock_key, taken.to_string().into_bytes()).unwrap();
    tenants[1].1.poll_write_lease_once();
    assert!(!tenants[1].1.holds_write_lease());

    let mut errors = try_flush_all_open_dbs().expect_err("fenced tenants must be reported");
    errors.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected = [&tenants[0], &tenants[1]];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(errors.len(), 2, "{errors:?}");
    for ((prefix, e), (lost, db)) in errors.iter().zip(expected) {
        assert_eq!(prefix, lost);
        assert!(matches!(e, VfsError::Fenced), "{e}");
        assert!(db.was_fenced());
        assert_eq!(rows_in_bucket(&store, prefix), [] as [i64; 0]);
    }
    assert_eq!(lock_owner(&store.get_object(&lock_key).unwrap().body), "new-node");
    for (prefix, _db) in &tenants[2..] {
        assert_eq!(rows_in_bucket(&store, prefix), [1]);
        assert!(store.lease_is_free(prefix));
    }
}

#[test]
fn commit_acknowledged_between_a_flush_and_its_lease_release_is_flushed_too() {
    let _one = ONE_AT_A_TIME.lock();
    // Let 64 uploads through and hold the next 64, so that every drain thread is busy and the
    // first 64 tenants wait, flushed, for their release.
    let uploads = Arc::new(AtomicUsize::new(usize::MAX / 2));
    let hold = Arc::new(AtomicBool::new(true));
    let (u, h) = (Arc::clone(&uploads), Arc::clone(&hold));
    let store = HookStore::new(move |op, key| {
        if is_ltx(op, key) {
            let n = u.fetch_add(1, Ordering::SeqCst);
            while (64..128).contains(&n) && h.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        Ok(())
    });
    let tenants = staged_tenants(&store, "between", 128);
    let flushes = tenants[0].1.stats().flushes;
    uploads.store(0, Ordering::SeqCst);
    std::thread::scope(|s| {
        // Not `begin_shutdown_drain`: without the draining flag a late commit stays in RAM.
        let drain = s.spawn(try_flush_all_open_dbs);
        wait_until("all 128 uploads to start", || uploads.load(Ordering::SeqCst) == 128);
        let (prefix, late) =
            tenants.iter().find(|(_, db)| db.stats().flushes == flushes + 1).expect("a flushed tenant");
        late.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
        assert_eq!(late.stats().staged_commits, 1);
        assert!(!store.lease_is_free(prefix));
        hold.store(false, Ordering::SeqCst);
        assert_eq!(drain.join().unwrap().unwrap(), 128);
        assert_eq!(rows_in_bucket(&store, prefix), [1, 2]);
        assert!(store.lease_is_free(prefix));
    });
}

#[test]
fn writes_acknowledged_while_draining_are_in_the_bucket() {
    let _one = ONE_AT_A_TIME.lock();
    let slow = Arc::new(AtomicBool::new(false));
    let s = Arc::clone(&slow);
    let store = HookStore::new(move |_, _| {
        if s.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(3));
        }
        Ok(())
    });
    let mut tenants = staged_tenants(&store, "late", 80);
    for i in 0..8 {
        // Strict writers next to the batched ones.
        let prefix = format!("late-strict-{}/t{i}", uuid::Uuid::new_v4().simple());
        let mut o = S3VfsOptions::new(&prefix);
        o.write_lease = true;
        let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);").unwrap();
        tenants.push((prefix, db));
    }
    slow.store(true, Ordering::SeqCst);
    // Eight batched and eight strict tenants keep writing until well after the drain has returned.
    let writers: Vec<(String, S3SqliteDb)> = tenants.drain(72..).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let acked: Vec<(String, S3SqliteDb, Vec<i64>)> = std::thread::scope(|s| {
        let handles: Vec<_> = writers
            .into_iter()
            .map(|(prefix, db)| {
                let stop = Arc::clone(&stop);
                s.spawn(move || {
                    let mut acked = vec![1];
                    let mut id = 2;
                    while !stop.load(Ordering::SeqCst) {
                        if db.conn().execute("INSERT INTO t VALUES (?1)", [id]).is_ok() {
                            acked.push(id);
                        }
                        id += 1;
                    }
                    (prefix, db, acked)
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(20));
        begin_shutdown_drain();
        std::thread::sleep(Duration::from_millis(100));
        stop.store(true, Ordering::SeqCst);
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    slow.store(false, Ordering::SeqCst);
    for (prefix, db, acked) in &acked {
        assert!(acked.len() > 2, "{prefix} never got a write in");
        assert_eq!(db.stats().staged_commits, 0);
        let rows = rows_in_bucket(&store, prefix);
        assert!(acked.iter().all(|id| rows.contains(id)), "{prefix}: acknowledged {acked:?}, kept {rows:?}");
    }
    set_draining(false);
}

#[test]
fn hung_hotlist_update_does_not_hold_up_the_exit() {
    let _one = ONE_AT_A_TIME.lock();
    let hang = Arc::new(AtomicBool::new(false));
    let manifest_gets = Arc::new(AtomicUsize::new(0));
    let (h, m) = (Arc::clone(&hang), Arc::clone(&manifest_gets));
    let store = HookStore::new(move |op, key| {
        if op == "get" && key.ends_with("/manifest.json") {
            m.fetch_add(1, Ordering::SeqCst);
            while h.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        Ok(())
    });
    let tenants = staged_tenants(&store, "hotlist", 3);
    for (_, db) in &tenants {
        db.compact_and_gc().unwrap();
        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
        for _ in 0..3 {
            let _: i64 = db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
        }
    }
    hang.store(true, Ordering::SeqCst);
    manifest_gets.store(0, Ordering::SeqCst);
    let t = Instant::now();
    assert_eq!(begin_shutdown_drain(), 3);
    assert!(t.elapsed() < Duration::from_secs(10), "took {:?}", t.elapsed());
    for (prefix, db) in &tenants {
        assert_eq!(db.stats().staged_commits, 0);
        assert!(store.lease_is_free(prefix));
    }
    // The second drain of the same shutdown (`at_exit`, C `atexit`) asks for nothing again.
    assert_eq!(manifest_gets.load(Ordering::SeqCst), 3);
    assert_eq!(begin_shutdown_drain(), 0);
    assert_eq!(manifest_gets.load(Ordering::SeqCst), 3);
    hang.store(false, Ordering::SeqCst);
    set_draining(false);
}

#[test]
fn release_hands_the_lease_to_a_container_that_asks_for_it_mid_release() {
    let _one = ONE_AT_A_TIME.lock();
    // Rewrites the lock between the release's GET and its PUT, once per tenant.
    type Rewrite = Box<dyn Fn(&mut serde_json::Value) + Send + Sync>;
    let race: Arc<Mutex<HashMap<String, Rewrite>>> = Arc::default();
    let bucket: Arc<Mutex<Option<Arc<HookStore>>>> = Arc::default();
    let (r, b) = (Arc::clone(&race), Arc::clone(&bucket));
    let store = HookStore::new(move |op, key| {
        if op == "put" && let Some(rewrite) = r.lock().remove(key) {
            let store = b.lock().clone().unwrap();
            let mut rec = serde_json::from_slice(&store.inner.get_object(key).unwrap().body).unwrap();
            rewrite(&mut rec);
            store.put(key, serde_json::to_vec(&rec).unwrap(), |_| true).unwrap();
        }
        Ok(())
    });
    *bucket.lock() = Some(Arc::clone(&store));
    let tenants = staged_tenants(&store, "yield", 2);
    let lock = |i: usize| format!("{}/write_lock.json", tenants[i].0);
    // Tenant 0: the new container asks for the lease. Tenant 1: the lease is claimed again (new
    // epoch), so it is no longer the one being released.
    race.lock().insert(lock(0), Box::new(|rec| rec["yield_to"] = "new-node".into()));
    race.lock().insert(lock(1), Box::new(|rec| rec["epoch"] = 50.into()));
    let owner_before = lock_owner(&store.inner.get_object(&lock(1)).unwrap().body);
    assert_eq!(try_flush_all_open_dbs().unwrap(), 2);
    assert!(race.lock().is_empty(), "both races must have happened");
    assert_eq!(lock_owner(&store.inner.get_object(&lock(0)).unwrap().body), "new-node");
    assert_eq!(lock_owner(&store.inner.get_object(&lock(1)).unwrap().body), owner_before);
    *bucket.lock() = None;
}
