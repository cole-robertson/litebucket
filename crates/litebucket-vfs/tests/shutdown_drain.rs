use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, SyncMode, begin_shutdown_drain, flush_all_open_dbs, is_draining,
    set_draining,
};
use parking_lot::Mutex;

#[derive(Default)]
struct InMemStore {
    objects: Mutex<HashMap<String, (Vec<u8>, String)>>,
    metrics: S3Metrics,
}

impl BlockingObjectStore for InMemStore {
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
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
}
