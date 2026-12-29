//! An upload that gets no answer may still arrive. The replicator must recognise it as its own,
//! whenever that happens, and must still stop when somebody else has written.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::ltx::{LTX_HEADER_SIZE, LtxHeader};
use litebucket_vfs::{
    ReplicateDbTarget, ReplicatePoolConfig, VfsError, WalReplicator, WalReplicatorConfig,
    WalReplicatorPool, WalSyncReport, pull_sqlite_file_with_store,
};
use parking_lot::Mutex;
use rusqlite::Connection;

const PREFIX: &str = "late/db";

/// What is still on its way arrives right before the request that `when` describes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Arrives {
    BeforeTheNextLook,
    BeforeTheNextUpload,
    AfterTheNextUpload,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Vec<u8>>,
    /// Give up on this many transaction uploads while they are on their way.
    lose: usize,
    on_its_way: Vec<(String, Vec<u8>)>,
    arrives: Option<Arrives>,
    /// Somebody else uploads this as the next transaction, right before ours arrives.
    rival: Option<Vec<u8>>,
}

impl State {
    fn put_if_absent(&mut self, key: &str, body: Vec<u8>) -> bool {
        let absent = !self.objects.contains_key(key);
        if absent {
            self.objects.insert(key.into(), body);
        }
        absent
    }

    fn deliver(&mut self, now: Arrives) {
        if self.arrives != Some(now) || self.on_its_way.is_empty() {
            return;
        }
        if let Some(body) = self.rival.take() {
            let key = self.on_its_way[0].0.clone();
            self.put_if_absent(&key, body);
        }
        for (key, body) in std::mem::take(&mut self.on_its_way) {
            self.put_if_absent(&key, body);
        }
    }
}

#[derive(Default)]
struct SlowBucket(Mutex<State>);

impl BlockingObjectStore for SlowBucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let mut state = self.0.lock();
        if key.contains("/ltx/") {
            state.deliver(Arrives::BeforeTheNextLook);
        }
        let body = state.objects.get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { etag: format!("\"{}\"", body.len()), body: Bytes::from(body) })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.0.lock().objects.insert(key.into(), body);
        Ok("\"etag\"".into())
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut state = self.0.lock();
        if key.contains("/ltx/") {
            if state.lose > 0 {
                state.lose -= 1;
                state.on_its_way.push((key.into(), body));
                return Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() });
            }
            state.deliver(Arrives::BeforeTheNextUpload);
        }
        let done = state.put_if_absent(key, body);
        state.deliver(Arrives::AfterTheNextUpload);
        if done { Ok("\"etag\"".into()) } else { Err(S3Error::PreconditionFailed(key.into())) }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, _etag: &str) -> Result<String, S3Error> {
        self.put_object(key, body)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.0.lock().objects.remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let state = self.0.lock();
        let found = state.objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, body)| ListedObject { key: key.clone(), size: body.len() as u64, etag: String::new() })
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

struct Rig {
    dir: PathBuf,
    db: PathBuf,
    app: Connection,
    bucket: Arc<SlowBucket>,
    store: Arc<dyn BlockingObjectStore>,
    rep: WalReplicator,
}

impl Rig {
    fn new(cfg: WalReplicatorConfig) -> Self {
        let dir = std::env::temp_dir().join(format!("lb-late-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        let app = Connection::open(&db).unwrap();
        app.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
             INSERT INTO t SELECT i, hex(randomblob(900)) FROM n;",
        )
        .unwrap();
        let bucket = Arc::new(SlowBucket::default());
        let store: Arc<dyn BlockingObjectStore> = Arc::clone(&bucket) as _;
        let rep = WalReplicator::with_config(Arc::clone(&store), &db, PREFIX, None, cfg);
        let mut rig = Self { dir, db, app, bucket, store, rep };
        rig.sync().unwrap();
        rig.write(0);
        rig.sync().unwrap();
        rig
    }

    /// Every write goes to pages of its own.
    fn write(&self, n: i64) {
        self.app
            .execute("UPDATE t SET body = 'write ' || ?1 WHERE id BETWEEN ?1 * 10 + 1 AND ?1 * 10 + 4", [n])
            .unwrap();
    }

    fn sync(&mut self) -> Result<WalSyncReport, VfsError> {
        self.rep.sync_once()
    }

    fn rows(path: &Path) -> Vec<(i64, String)> {
        let conn = Connection::open(path).unwrap();
        let mut stmt = conn.prepare("SELECT id, body FROM t ORDER BY id").unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
    }

    fn assert_backup_is_complete(&self) {
        let copy = self.dir.join("copy.sqlite3");
        let _ = std::fs::remove_file(&copy);
        let pulled = pull_sqlite_file_with_store(Arc::clone(&self.store), PREFIX, &copy, None).unwrap();
        assert_eq!(pulled.integrity_check, "ok");
        assert!(Self::rows(&self.db) == Self::rows(&copy), "the backup lacks commits");
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn configs() -> [(&'static str, WalReplicatorConfig); 3] {
    let base = WalReplicatorConfig { checkpoint_threshold_pages: 0, ..Default::default() };
    [
        ("incremental", base.clone()),
        // Its uploads include the ones made under the app's write lock.
        ("with checkpoints", WalReplicatorConfig { checkpoint_threshold_pages: 6, ..base.clone() }),
        ("passive", WalReplicatorConfig { passive_shadow: true, ..base }),
    ]
}

const MOMENTS: [Arrives; 3] =
    [Arrives::BeforeTheNextLook, Arrives::BeforeTheNextUpload, Arrives::AfterTheNextUpload];

#[test]
fn an_upload_that_arrives_late_is_recognised() {
    for (name, cfg) in configs() {
        for arrives in MOMENTS {
            for lost in 1..=3 {
                // The app commits between the attempts, or it does not.
                for app_goes_on in [true, false] {
                    let case = format!("{name}, {lost} lost, arrives {arrives:?}, app_goes_on={app_goes_on}");
                    let mut rig = Rig::new(cfg.clone());
                    rig.bucket.0.lock().lose = lost;
                    for n in 1..=lost as i64 {
                        if app_goes_on || n == 1 {
                            rig.write(n);
                        }
                        assert!(rig.sync().is_err(), "{case}: the upload got no answer");
                    }
                    rig.bucket.0.lock().arrives = Some(arrives);
                    if app_goes_on {
                        rig.write(5);
                    }
                    for n in 6..10 {
                        if let Err(e) = rig.sync() {
                            panic!("{case}: {e}");
                        }
                        rig.write(n);
                    }
                    rig.sync().unwrap();
                    assert!(rig.bucket.0.lock().on_its_way.is_empty(), "{case}");
                    assert_eq!(rig.rep.full_sync_count(), 1, "{case}: only the first upload is full");
                    rig.assert_backup_is_complete();
                }
            }
        }
    }
}

#[test]
fn a_real_rival_still_fences() {
    for (name, cfg) in configs() {
        for arrives in MOMENTS {
            for lost in 1..=2 {
                let case = format!("{name}, {lost} lost, arrives {arrives:?}");
                // What another host would upload as the same transaction.
                let mut other = Rig::new(cfg.clone());
                other.write(15);
                other.sync().unwrap();
                let rival = {
                    let state = other.bucket.0.lock();
                    state.objects[&format!("{PREFIX}/ltx/{:016x}.ltx", 3)].clone()
                };

                let mut rig = Rig::new(cfg.clone());
                rig.bucket.0.lock().lose = lost;
                for n in 1..=lost as i64 {
                    rig.write(n);
                    assert!(rig.sync().is_err());
                }
                {
                    let mut state = rig.bucket.0.lock();
                    state.arrives = Some(arrives);
                    state.rival = Some(rival);
                }
                rig.write(5);
                let mut fenced = false;
                for n in 6..10 {
                    match rig.sync() {
                        Ok(_) => rig.write(n),
                        Err(VfsError::Fenced) => fenced = true,
                        Err(e) => panic!("{case}: {e}"),
                    }
                }
                // After our next upload it is too late for the rival: that one has the txid.
                assert_eq!(fenced, arrives != Arrives::AfterTheNextUpload, "{case}");
            }
        }
    }
}

impl Rig {
    /// What the process knew is gone, except for what lies beside the database.
    fn restart(&mut self, cfg: &WalReplicatorConfig) {
        self.rep = WalReplicator::with_config(Arc::clone(&self.store), &self.db, PREFIX, None, cfg.clone());
    }

    /// Somebody else has made what is on its way.
    fn set_mark(&self, mark: impl Fn(u32) -> u32) {
        for (_, body) in &mut self.bucket.0.lock().on_its_way {
            let header = LtxHeader::decode(body).unwrap();
            body[..LTX_HEADER_SIZE].copy_from_slice(&LtxHeader { mark: mark(header.mark), ..header }.encode());
        }
    }
}

/// `replicate` is stopped or killed while an upload without an answer is on its way. The new process sends the same change, and hears nothing either.
#[test]
fn an_upload_of_the_process_before_is_recognised() {
    for (name, cfg) in configs() {
        for arrives in MOMENTS {
            // Up to v0.8.2, the mark is 0: a restart for an update.
            for before in ["this version", "v0.8.2"] {
                let case = format!("{name}, arrives {arrives:?}, from {before}");
                let mut rig = Rig::new(cfg.clone());
                rig.bucket.0.lock().lose = 2;
                rig.write(1);
                assert!(rig.sync().is_err(), "{case}: the upload got no answer");
                if before == "v0.8.2" {
                    rig.set_mark(|_| 0);
                }
                rig.restart(&cfg);
                assert!(rig.sync().is_err(), "{case}: nor did the second one");
                rig.bucket.0.lock().arrives = Some(arrives);
                for n in 6..10 {
                    rig.sync().unwrap_or_else(|e| panic!("{case}: {e}"));
                    rig.write(n);
                }
                rig.sync().unwrap();
                assert!(rig.bucket.0.lock().on_its_way.is_empty(), "{case}");
                rig.assert_backup_is_complete();
            }
        }
    }
}

#[test]
fn the_same_change_from_another_file_is_not_ours_after_a_restart() {
    let mut rig = Rig::new(WalReplicatorConfig::default());
    rig.bucket.0.lock().lose = 2;
    rig.write(1);
    assert!(rig.sync().is_err());
    rig.set_mark(|mark| mark ^ 1);
    rig.restart(&WalReplicatorConfig::default());
    assert!(rig.sync().is_err());
    rig.bucket.0.lock().arrives = Some(Arrives::BeforeTheNextLook);
    assert!(matches!(rig.sync(), Err(VfsError::Fenced)));
}

/// Whatever goes up for one file has the same mark, or a restart takes a late one for somebody else's.
#[test]
fn every_kind_of_upload_has_the_mark() {
    let cfg = WalReplicatorConfig { passive_shadow: true, checkpoint_threshold_pages: 0, ..Default::default() };
    for (whole, cfg) in [("at once", cfg.clone()), ("in pieces", WalReplicatorConfig { snapshot_chunk_pages: 16, ..cfg })] {
        let mut rig = Rig::new(cfg);
        // The WAL is gone, and only what has changed goes up.
        rig.write(1);
        rig.app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        rig.sync().unwrap();
        assert_eq!((rig.rep.full_sync_count(), rig.rep.delta_reset_sync_count()), (1, 1), "{whole}");
        let state = rig.bucket.0.lock();
        let headers: Vec<_> = state.objects.iter().filter(|(key, _)| key.contains("/ltx/")).map(|(_, body)| LtxHeader::decode(body).unwrap()).collect();
        assert_eq!(headers.iter().map(|h| (h.is_snapshot(), h.is_chunk_commit())).collect::<Vec<_>>()[1..], [(false, false); 2], "{whole}");
        assert_eq!(headers[0].is_chunk_commit(), whole == "in pieces");
        assert!(headers[0].mark != 0 && headers.iter().all(|h| h.mark == headers[0].mark), "{whole}: {:?}", headers.iter().map(|h| h.mark).collect::<Vec<_>>());
    }
}

/// An outage is long, and the interval is short. Only so many tries are remembered, and the first one arrives after all.
#[test]
fn an_upload_is_recognised_after_more_tries_than_anybody_remembers() {
    let mut rig = Rig::new(WalReplicatorConfig::default());
    rig.bucket.0.lock().lose = usize::MAX;
    rig.write(1);
    for _ in 0..1_005 {
        assert!(rig.sync().is_err());
        rig.bucket.0.lock().on_its_way.truncate(1);
    }
    {
        let mut state = rig.bucket.0.lock();
        (state.lose, state.arrives) = (0, Some(Arrives::BeforeTheNextLook));
    }
    rig.sync().unwrap();
    rig.write(2);
    rig.sync().unwrap();
    rig.assert_backup_is_complete();
}

/// What a false fence means: the pool drops the database for good.
#[test]
fn a_pool_goes_on_replicating_after_a_late_upload() {
    let rig = Rig::new(WalReplicatorConfig::default());
    let mut pool = WalReplicatorPool::new(
        Arc::clone(&rig.store),
        None,
        ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget {
                path: rig.db.clone(),
                prefix: PREFIX.into(),
                tenant_key_id: None,
            }],
            replicator: WalReplicatorConfig::default(),
            ..Default::default()
        },
    );
    assert!(pool.sync_pass()[0].is_ok());
    rig.bucket.0.lock().lose = 1;
    rig.write(1);
    assert!(pool.sync_pass()[0].is_err());
    rig.bucket.0.lock().arrives = Some(Arrives::BeforeTheNextUpload);
    for n in 2..6 {
        rig.write(n);
        pool.sync_pass();
    }
    println!("fenced: {:?}, healthy: {}", pool.fenced_prefixes(), pool.is_healthy(60));
    assert!(pool.fenced_prefixes().is_empty(), "the replicator took its own upload for a rival's");
    rig.assert_backup_is_complete();
}

/// A deploy points the link at a copy of the file. It has the same place in the WAL, but other rows after it. What was
/// still on its way is about the old file.
#[cfg(unix)]
#[test]
fn a_link_that_moves_to_another_file_starts_over() {
    for (name, cfg) in configs() {
        for (lost, arrives) in [(0, None), (1, None)].into_iter().chain(MOMENTS.map(|at| (1, Some(at)))) {
            let case = format!("{name}, {lost} lost, arrives {arrives:?}");
            let mut rig = Rig::new(cfg.clone());
            let [link, copy] = ["link.sqlite3", "new.sqlite3"].map(|file| rig.dir.join(file));
            let point_at = |file: &Path| {
                let _ = std::fs::remove_file(&link);
                std::os::unix::fs::symlink(file, &link).unwrap();
            };
            point_at(&rig.db);
            rig.rep = WalReplicator::with_config(Arc::clone(&rig.store), &link, PREFIX, None, cfg.clone());
            rig.sync().unwrap();
            for end in ["", "-wal"] {
                let of = |file: &Path| format!("{}{end}", file.display());
                // Not in this process, which would lose its locks on the file.
                assert!(std::process::Command::new("cp").args([of(&rig.db), of(&copy)]).status().unwrap().success());
            }
            rig.bucket.0.lock().lose = lost;
            rig.write(1);
            assert_eq!(rig.sync().is_err(), lost > 0, "{case}");

            point_at(&copy);
            rig.app = Connection::open(&copy).unwrap();
            rig.app.execute_batch("PRAGMA wal_autocheckpoint = 0").unwrap();
            rig.db = copy;
            rig.write(2);
            rig.bucket.0.lock().arrives = arrives;
            for n in 3..6 {
                rig.sync().unwrap_or_else(|e| panic!("{case}: {e}"));
                rig.assert_backup_is_complete();
                rig.write(n);
            }
            rig.sync().unwrap();
            rig.assert_backup_is_complete();
        }
    }
}
