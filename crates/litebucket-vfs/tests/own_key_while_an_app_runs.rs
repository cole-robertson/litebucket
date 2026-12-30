//! `rekey --envelope` gives a database a key of its own. An app that is running with both keys has to learn it by itself: in every mode,
//! also in the middle of a transaction, and if the `rekey` breaks off.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::*;
use parking_lot::Mutex;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
}

/// The same bucket for `rekey`: from write number `dies_at` on, nothing arrives any more.
struct Rekey(Arc<Bucket>, AtomicU64, u64);

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
    fn etag(&self, key: &str) -> Option<String> {
        self.objects.lock().get(key).map(|(_, etag)| etag.clone())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (body, etag) = self.objects.lock().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.etag(key).is_some() {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.etag(key).as_deref() != Some(etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found.map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        true
    }
}

impl Rekey {
    fn write<T>(&self, key: &str, write: impl FnOnce() -> Result<T, S3Error>) -> Result<T, S3Error> {
        if self.1.fetch_add(1, SeqCst) >= self.2 {
            return Err(S3Error::Status { status: 403, key: key.into(), body: "AccessDenied".into() });
        }
        write()
    }
}

impl BlockingObjectStore for Rekey {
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
        self.write(key, || self.0.put_object(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.write(key, || self.0.put_if_none_match(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.write(key, || self.0.put_if_match(key, body, etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.write(key, || self.0.delete_object(key))
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.0.list_prefix(prefix)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.0.metrics_snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        true
    }
}

fn old() -> EncryptionKey {
    EncryptionKey::from_bytes([1; 32])
}
fn new() -> EncryptionKey {
    EncryptionKey::from_bytes([2; 32])
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum During {
    Nothing,
    ReadTransaction,
    WriteTransaction,
    Compacted,
}

/// What went wrong, if anything did.
fn run(sync: SyncMode, lease: bool, during: During, dies_at: u64) -> (bool, Vec<String>) {
    let b = Arc::new(Bucket::default());
    let options = |key: EncryptionKey| {
        let mut o = S3VfsOptions::new("shop");
        (o.disk_cache_bytes, o.encryption_key, o.snapshot_chunk_pages, o.cache_pages) = (0, Some(key), 16, 4);
        (o.sync_mode, o.write_lease, o.auto_refresh_on_lock, o.refresh_interval_ms) = (sync, lease, true, 30);
        o
    };
    // As in the second deploy of a rotation.
    let app = S3SqliteDb::open_with_store(b.clone(), options(new().with_previous(old()))).unwrap();
    let sql = |sql: &str| app.conn().execute_batch(sql).map_err(|e| format!("{e} ({})", last_vfs_error().unwrap_or_default()));
    app.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    sql("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    for i in 1..=30 {
        sql(&format!("INSERT INTO t VALUES ({i}, hex(randomblob(1500)))")).unwrap();
    }
    app.flush().unwrap();
    if during == During::Compacted {
        app.compact_and_gc().unwrap();
    }
    let rows = || app.conn().query_row("SELECT count(*), sum(length(v)) FROM t", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))).map_err(|e| format!("{e} ({})", last_vfs_error().unwrap_or_default()));
    let (mut wrong, mut confirmed) = (Vec::new(), 30);
    match during {
        During::ReadTransaction => {
            sql("BEGIN").unwrap();
            rows().unwrap();
        }
        During::WriteTransaction => sql("BEGIN IMMEDIATE; INSERT INTO t VALUES (31, 'open')").unwrap(),
        During::Nothing | During::Compacted => {}
    }
    let done = rekey_envelope_with_store(Arc::new(Rekey(b.clone(), AtomicU64::new(0), dies_at)), "shop", old().with_previous(new()), new(), None).is_ok();
    match during {
        During::ReadTransaction => {
            if let Err(e) = rows() {
                wrong.push(format!("the open read transaction: {e}"));
            }
            sql("COMMIT").unwrap();
        }
        During::WriteTransaction => match sql("COMMIT") {
            Ok(()) => confirmed += 1,
            Err(_) => drop(sql("ROLLBACK")),
        },
        During::Nothing | During::Compacted => {}
    }
    // It goes on for a while: page views, and an order now and then. The first ones may still have the old version.
    let began = Instant::now();
    let (mut n, mut failed) = (100, Vec::new());
    while began.elapsed() < Duration::from_millis(900) {
        if let Err(e) = rows() {
            failed.push(format!("page view after {} ms: {e}", began.elapsed().as_millis()));
        }
        if began.elapsed() > Duration::from_millis(500) {
            n += 1;
            match sql(&format!("INSERT INTO t VALUES ({n}, 'later')")) {
                Ok(()) => confirmed += 1,
                // It can be told once that somebody else has written.
                Err(e) => failed.push(format!("order after {} ms: {e}", began.elapsed().as_millis())),
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    if failed.len() > 1 {
        wrong.push(format!("{} failed, the first and the last: {:?}", failed.len(), (failed.first(), failed.last())));
    }
    // `rekey` writes without the lease. So in batched mode, a transaction that was open meanwhile can say OK and be lost, but not in silence.
    let mut may_be_lost = 0;
    if let Err(e) = app.flush() {
        match during == During::WriteTransaction && sync == SyncMode::Batched {
            true => may_be_lost = 1,
            false => wrong.push(format!("flush: {e}")),
        }
    }
    drop(app);
    let fresh = S3SqliteDb::open_with_store(b, options(if done { new() } else { new().with_previous(old()) }));
    match fresh.and_then(|db| Ok(db.conn().query_row("SELECT count(*), (SELECT integrity_check FROM pragma_integrity_check) FROM t", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?)) {
        Ok((there, check)) if check == "ok" && (confirmed - may_be_lost..=confirmed).contains(&there) => {}
        there => wrong.push(format!("{confirmed} rows said OK, and somebody who opens it later finds {there:?}")),
    }
    (done, wrong)
}

#[test]
fn a_running_app_learns_the_own_key() {
    litebucket_vfs::wait_longer_for_leases(); // as the program does
    let mut cases = Vec::new();
    for (sync, lease) in [(SyncMode::Strict, false), (SyncMode::Strict, true), (SyncMode::Batched, true), (SyncMode::Batched, false)] {
        for during in [During::Nothing, During::ReadTransaction, During::WriteTransaction, During::Compacted] {
            for dies_at in 0.. {
                cases.push((sync, lease, during, dies_at));
                if dies_at == 9 {
                    break;
                }
            }
            cases.push((sync, lease, during, u64::MAX));
        }
    }
    let (cases, next, bad) = (&cases, &AtomicU64::new(0), &Mutex::new(Vec::new()));
    let finished = &AtomicU64::new(0);
    std::thread::scope(|s| {
        for _ in 0..24 {
            s.spawn(move || {
                while let Some(&(sync, lease, during, dies_at)) = cases.get(next.fetch_add(1, SeqCst) as usize) {
                    let (done, wrong) = run(sync, lease, during, dies_at);
                    assert!(done || dies_at != u64::MAX, "the rekey itself failed");
                    finished.fetch_add(u64::from(done), SeqCst);
                    let at = if done { "done".into() } else { format!("broken off before write {dies_at}") };
                    bad.lock().extend(wrong.into_iter().map(|w| format!("{sync:?}, lease {lease}, {during:?}, rekey {at}: {w}")));
                }
            });
        }
    });
    let mut bad = std::mem::take(&mut *bad.lock());
    bad.sort();
    println!("{} runs, {} with a finished rekey, {} wrong", cases.len(), finished.load(SeqCst), bad.len());
    assert!(bad.is_empty(), "{} of {}:\n{}", bad.len(), cases.len(), bad.join("\n"));
}
