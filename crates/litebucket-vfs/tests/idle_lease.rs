//! Idle write leases go back to S3 by themselves, driven by the real scheduler and worker threads.
//! One test, because `LITEBUCKET_LEASE_IDLE_SECS` is process-wide.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use parking_lot::Mutex;

#[derive(Default)]
struct CountingStore {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    requests: AtomicU64,
}

impl CountingStore {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let n = self.requests.fetch_add(1, Ordering::SeqCst);
        let mut map = self.objects.lock();
        if !ok(map.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"e{n}\"");
        map.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for CountingStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.requests.fetch_add(1, Ordering::SeqCst);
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
        self.requests.fetch_add(1, Ordering::SeqCst);
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.requests.fetch_add(1, Ordering::SeqCst);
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

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn idle_databases_go_quiet_and_busy_ones_keep_their_lease() {
    // SAFETY: this binary has one test and sets these before any LiteBucket thread exists.
    unsafe {
        std::env::set_var("LITEBUCKET_LEASE_IDLE_SECS", "2");
        std::env::set_var("LITEBUCKET_STANDBY_IDLE_SECS", "1");
    }
    let store = Arc::new(CountingStore::default());
    let open = |name: &str, mode: SyncMode| {
        let mut opts = S3VfsOptions::new(name);
        opts.sync_mode = mode;
        opts.write_lease = true;
        opts.auto_refresh_on_lock = true;
        opts.refresh_interval_ms = 500;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);")
            .unwrap();
        db
    };
    // More databases than background workers.
    let mut dbs: Vec<S3SqliteDb> = (0..12)
        .map(|i| {
            let mode = if i % 2 == 0 { SyncMode::Batched } else { SyncMode::Strict };
            open(&format!("idle/{i}"), mode)
        })
        .collect();
    assert!(dbs.iter().all(|db| db.holds_write_lease()));

    // One of them keeps writing for longer than the limit and must not lose its lease in between.
    let busy = dbs.pop().unwrap();
    let t = Instant::now();
    let mut id = 1;
    while t.elapsed() < Duration::from_secs(5) {
        id += 1;
        busy.conn().execute("INSERT INTO t VALUES (?1)", [id]).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(busy.holds_write_lease(), "a database that is being written gave its lease back");
    }
    assert!(dbs.iter().all(|db| !db.holds_write_lease()), "an idle database still holds its lease");

    wait_until("the last lease is given back", || !busy.holds_write_lease());
    std::thread::sleep(Duration::from_millis(1_500)); // past the standby limit and any late request
    let before = store.requests.load(Ordering::SeqCst);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(store.requests.load(Ordering::SeqCst) - before, 0, "idle databases still talk to S3");

    for db in &dbs {
        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
        assert!(db.holds_write_lease());
        assert_eq!(db.stats().fenced_events, 0);
    }
}
