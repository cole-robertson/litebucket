//! An upload runs out of time and goes on, because on a slow line it may be through before the next try is. It ends as soon as it's settled what has
//! become of its file.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot, StillOnTheWay};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, WalReplicator};
use rusqlite::Connection;

/// The first limit of a `COMMIT` here, and the limit of all others.
const LIMIT: Duration = Duration::from_millis(400);

#[derive(Default)]
struct Objects {
    all: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
}

impl Objects {
    fn put(&self, key: &str, body: &[u8], allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut all = self.all.lock().unwrap();
        if !allowed(all.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        all.insert(key.into(), (Bytes::copy_from_slice(body), etag.clone()));
        Ok(etag)
    }
}

/// An upload that goes on until it's dropped.
struct Upload(Arc<AtomicBool>);

impl Drop for Upload {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

/// A bucket behind a slow line. An upload of a commit is there after so long.
#[derive(Default)]
struct Bucket {
    objects: Arc<Objects>,
    needs: Mutex<Duration>,
    /// Whether each upload that has run out of time has ended, one after the other.
    given_up: Mutex<Vec<Arc<AtomicBool>>>,
    /// What happens while the next one that runs out of time is on its way.
    meanwhile: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Right after this look for a commit, whatever is still on its way arrives.
    all_arrive_after: AtomicUsize,
    looks: AtomicUsize,
    /// The same for this list of what there is.
    all_arrive_after_list: AtomicUsize,
    lists: AtomicUsize,
    waiting: Mutex<Vec<(String, Bytes, Arc<AtomicBool>)>>,
}

impl Bucket {
    fn go_on(&self) -> Vec<bool> {
        self.given_up.lock().unwrap().iter().map(|ended| !ended.load(SeqCst)).collect()
    }
    fn all_arrive(&self) {
        for (key, body, _) in self.waiting.lock().unwrap().iter().filter(|(_, _, ended)| !ended.load(SeqCst)) {
            let _ = self.objects.put(key, body, |there| there.is_none());
        }
    }
    fn look(&self, key: &str) -> Option<(Bytes, String)> {
        let found = self.objects.all.lock().unwrap().get(key).cloned();
        if key.contains("/ltx/") && found.is_none() && self.looks.fetch_add(1, SeqCst) + 1 == self.all_arrive_after.load(SeqCst) {
            self.all_arrive();
        }
        found
    }
    fn commits(&self) -> usize {
        self.objects.all.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count()
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (body, etag) = self.look(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.look(key).ok_or_else(|| S3Error::NotFound(key.into()))?.0;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.objects.put(key, &body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.objects.put(key, &body, |there| there.is_none())
    }
    fn put_if_none_match_again(&self, key: &str, body: Vec<u8>, timeout: Option<Duration>, on_the_way: &mut StillOnTheWay) -> Result<String, S3Error> {
        let (needs, limit) = (*self.needs.lock().unwrap(), timeout.unwrap_or(LIMIT));
        if needs <= limit {
            std::thread::sleep(needs);
            return self.put_if_none_match(key, body);
        }
        let (ended, objects, name, body) = (Arc::new(AtomicBool::new(false)), Arc::clone(&self.objects), key.to_string(), Bytes::from(body));
        self.given_up.lock().unwrap().push(Arc::clone(&ended));
        self.waiting.lock().unwrap().push((name.clone(), body.clone(), Arc::clone(&ended)));
        let (upload, began) = (Upload(Arc::clone(&ended)), Instant::now());
        std::thread::spawn(move || {
            while began.elapsed() < needs && !ended.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            if !ended.load(SeqCst) {
                let _ = objects.put(&name, &body, |there| there.is_none());
            }
        });
        if let Some(meanwhile) = self.meanwhile.lock().unwrap().take() {
            meanwhile();
        }
        std::thread::sleep(limit);
        on_the_way.keep(upload, limit);
        Err(S3Error::TooSlow(format!("{key}: no answer")))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.objects.put(key, &body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.all.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let all = self.objects.all.lock().unwrap().clone();
        if self.lists.fetch_add(1, SeqCst) + 1 == self.all_arrive_after_list.load(SeqCst) {
            self.all_arrive();
        }
        let found = all.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found.map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

fn open(bucket: &Arc<Bucket>, sync_mode: SyncMode) -> S3SqliteDb {
    static ONCE: Once = Once::new();
    // SAFETY: every test begins here, and nobody has read the environment before.
    ONCE.call_once(|| unsafe { std::env::set_var("LITEBUCKET_COMMIT_PUT_TIMEOUT_MS", LIMIT.as_millis().to_string()) });
    let mut opts = S3VfsOptions::new("app");
    (opts.sync_mode, opts.write_lease, opts.flush_interval_ms) = (sync_mode, sync_mode == SyncMode::Batched, 3_600_000);
    let db = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE IF NOT EXISTS t (v); PRAGMA litebucket_flush").unwrap();
    db
}

#[test]
fn a_strict_commit_gets_through_on_a_line_that_is_too_slow_for_one_try() {
    // The first try is through at twice and at three times its limit.
    for times in [2, 3] {
        let bucket = Arc::new(Bucket::default());
        let db = open(&bucket, SyncMode::Strict);
        *bucket.needs.lock().unwrap() = LIMIT * times - LIMIT / 4;
        db.conn().execute_batch("INSERT INTO t VALUES (1)").unwrap();
        assert_eq!(bucket.go_on(), vec![false; times as usize], "{times}: none goes on once it's saved");
    }
}

#[test]
fn after_a_strict_commit_has_failed_nothing_arrives() {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, SyncMode::Strict);
    let before = bucket.commits();
    *bucket.needs.lock().unwrap() = LIMIT * 6;
    assert!(db.conn().execute_batch("INSERT INTO t VALUES (1)").is_err());
    assert_eq!(bucket.go_on(), [false; 4]);
    std::thread::sleep(LIMIT * 7);
    assert_eq!(bucket.commits(), before);
}

/// Whatever is still on its way arrives right after the last look. `COMMIT` would say that it has failed, and it would be saved.
#[test]
fn a_strict_commit_stops_sending_before_its_last_look() {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, SyncMode::Strict);
    let before = bucket.commits();
    *bucket.needs.lock().unwrap() = Duration::from_secs(60);
    bucket.looks.store(0, SeqCst);
    bucket.all_arrive_after.store(4, SeqCst);
    assert!(db.conn().execute_batch("INSERT INTO t VALUES (1)").is_err());
    assert_eq!((bucket.looks.load(SeqCst), bucket.commits()), (4, before));
}

#[test]
fn a_background_upload_goes_on_until_the_next_one_finds_it() {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, SyncMode::Batched);
    *bucket.needs.lock().unwrap() = LIMIT * 5 / 2;
    db.conn().execute_batch("INSERT INTO t VALUES (1)").unwrap();
    let mut tries = 0;
    while db.flush().is_err() {
        tries += 1;
        assert!(tries < 5 && !bucket.go_on().contains(&false), "{:?}", bucket.go_on());
    }
    assert!(tries > 1 && !bucket.go_on().contains(&true), "{:?}", bucket.go_on());
    *bucket.needs.lock().unwrap() = Duration::from_secs(60);
    db.conn().execute_batch("INSERT INTO t VALUES (2)").unwrap();
    assert!(db.flush().is_err() && bucket.go_on().contains(&true));
    // Closing the database sends it once more, and that one gets through. (If none does, the process goes on trying: these commits have said OK.)
    *bucket.needs.lock().unwrap() = Duration::ZERO;
    drop(db);
    assert!(!bucket.go_on().contains(&true), "{:?}", bucket.go_on());
}

#[test]
fn a_commit_of_replicate_goes_on_until_a_later_pass_finds_it() {
    let dir = std::env::temp_dir().join(format!("lb-given-up-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    let bucket = Arc::new(Bucket::default());
    let app = Connection::open(dir.join("app")).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE t (v)").unwrap();
    let mut rep = WalReplicator::with_config(bucket.clone(), dir.join("app"), "app", None, Default::default());
    rep.sync_once().unwrap();
    let before = bucket.commits();
    *bucket.needs.lock().unwrap() = LIMIT * 5 / 2;
    app.execute_batch("INSERT INTO t VALUES (1)").unwrap();
    let mut passes = 1;
    while rep.sync_once().is_err() {
        passes += 1;
        assert!(passes < 6 && bucket.go_on()[0], "{:?}", bucket.go_on());
    }
    assert_eq!((bucket.commits(), bucket.go_on().contains(&true)), (before + 1, false), "after {passes} passes");

    // If one of them gets through, the others end.
    *bucket.needs.lock().unwrap() = Duration::from_secs(60);
    app.execute_batch("INSERT INTO t VALUES (3)").unwrap();
    assert!(rep.sync_once().is_err() && bucket.go_on().contains(&true));
    *bucket.needs.lock().unwrap() = Duration::ZERO;
    rep.sync_once().unwrap();
    assert!(!bucket.go_on().contains(&true), "{:?}", bucket.go_on());

    // In a long outage, only the first few go on. They are the furthest.
    *bucket.needs.lock().unwrap() = Duration::from_secs(60);
    bucket.given_up.lock().unwrap().clear();
    app.execute_batch("INSERT INTO t VALUES (2)").unwrap();
    (0..6).for_each(|_| assert!(rep.sync_once().is_err()));
    assert_eq!(bucket.go_on(), [true, true, true, true, false, false]);
    drop(rep);
    assert!(!bucket.go_on().contains(&true));
    std::fs::remove_dir_all(dir).unwrap();
}

struct Folder(std::path::PathBuf);

impl Folder {
    /// With a database whose app is closed. So the WAL is gone.
    fn with_a_closed_app() -> Self {
        let dir = std::env::temp_dir().join(format!("lb-given-up-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let folder = Self(dir);
        folder.app("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE t (v); INSERT INTO t VALUES (1)");
        assert!(!folder.0.join("app-wal").exists());
        folder
    }
    fn app(&self, sql: &str) {
        Connection::open(self.0.join("app")).unwrap().execute_batch(sql).unwrap();
    }
    fn replicate(&self, bucket: &Arc<Bucket>) -> WalReplicator {
        WalReplicator::with_config(bucket.clone(), self.0.join("app"), "app", None, Default::default())
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rows_in_the_backup(bucket: &Arc<Bucket>) -> i64 {
    let db = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
    db.conn().query_row("SELECT count(*) FROM t", [], |row| row.get(0)).unwrap()
}

#[test]
fn the_first_backup_of_a_closed_database_goes_on_until_a_later_pass_finds_it() {
    let (bucket, folder) = (Arc::new(Bucket::default()), Folder::with_a_closed_app());
    let mut rep = folder.replicate(&bucket);
    *bucket.needs.lock().unwrap() = LIMIT * 5 / 2;
    let mut passes = 1;
    while rep.sync_once().is_err() {
        passes += 1;
        assert!(passes < 6 && bucket.go_on()[0], "{:?}", bucket.go_on());
    }
    // It's ours, so it isn't sent once more.
    assert_eq!((bucket.commits(), bucket.go_on().contains(&true)), (1, false), "after {passes} passes");
    *bucket.needs.lock().unwrap() = Duration::ZERO;
    folder.app("INSERT INTO t VALUES (2)");
    rep.sync_once().unwrap();
    assert_eq!((bucket.commits(), rows_in_the_backup(&bucket)), (2, 2));
}

/// The first backup has the state from before. So the next pass has to look at the file again, although it finds what it has sent itself.
#[test]
fn the_app_writes_while_its_first_backup_is_on_its_way() {
    let (bucket, folder) = (Arc::new(Bucket::default()), Folder::with_a_closed_app());
    folder.app("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) INSERT INTO t SELECT randomblob(900) FROM n");
    let mut rep = folder.replicate(&bucket);
    *bucket.needs.lock().unwrap() = Duration::from_secs(60);
    let file = folder.0.join("app");
    *bucket.meanwhile.lock().unwrap() = Some(Box::new(move || {
        Connection::open(file).unwrap().execute_batch("DELETE FROM t WHERE rowid % 3 = 0; INSERT INTO t VALUES (2)").unwrap();
    }));
    assert!(rep.sync_once().is_err() && bucket.go_on() == [true]);
    *bucket.needs.lock().unwrap() = Duration::ZERO;
    bucket.all_arrive();
    rep.sync_once().unwrap();
    let rows = |conn: &Connection| conn.query_row("SELECT count(*), sum(length(v)), max(rowid) FROM t", [], |row| <(i64, i64, i64)>::try_from(row)).unwrap();
    let backup = || S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
    assert_eq!(rows(backup().conn()), rows(&Connection::open(folder.0.join("app")).unwrap()));
    // And it goes on from the right state.
    folder.app("INSERT INTO t VALUES (3)");
    rep.sync_once().unwrap();
    assert_eq!(rows(backup().conn()), rows(&Connection::open(folder.0.join("app")).unwrap()));
    assert_eq!(backup().conn().query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0)).unwrap(), "ok");
}

/// Nobody needs the first one any more if the next one gets through. If somebody else has created the database by now, the next one has another number.
/// Then the first one ends as well, also if the next one runs out of time, too.
#[test]
fn the_first_backup_that_was_given_up_ends_with_the_next_one() {
    for (somebody_else, needs, go_on) in [
        (false, Duration::ZERO, vec![false]),
        (true, Duration::ZERO, vec![false]),
        (true, Duration::from_secs(60), vec![false, true]),
    ] {
        let (bucket, folder) = (Arc::new(Bucket::default()), Folder::with_a_closed_app());
        let mut rep = folder.replicate(&bucket);
        *bucket.needs.lock().unwrap() = Duration::from_secs(60);
        assert!(rep.sync_once().is_err() && bucket.go_on() == [true]);
        *bucket.needs.lock().unwrap() = Duration::ZERO;
        if somebody_else {
            create_theirs(&bucket);
        }
        *bucket.needs.lock().unwrap() = needs;
        let _ = rep.sync_once();
        assert_eq!(bucket.go_on(), go_on, "somebody else: {somebody_else}, and the next one needs {needs:?}");
    }
}

/// Another server creates the database, and its cleanup frees the first number.
fn create_theirs(bucket: &Arc<Bucket>) {
    let mut opts = S3VfsOptions::new("app");
    (opts.sync_mode, opts.retain_txids, opts.retain_duration_secs) = (SyncMode::Strict, 0, 0);
    let theirs = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
    theirs.conn().execute_batch("CREATE TABLE t (v)").unwrap();
    // A cleanup deletes up to an older snapshot.
    for v in 3..6 {
        theirs.conn().execute("INSERT INTO t VALUES (?1)", [v]).unwrap();
        theirs.compact_and_gc().unwrap();
    }
    assert!(bucket.get_object("app/ltx/0000000000000001.ltx").is_err(), "their cleanup has freed the number");
}

/// Then the bucket refuses the next upload, because there is one. That isn't a second server.
#[test]
fn the_first_backup_arrives_while_the_next_pass_is_under_way() {
    // The pass lists what there is, and before it uploads, once more.
    for list in [1, 2] {
        let (bucket, folder) = (Arc::new(Bucket::default()), Folder::with_a_closed_app());
        let mut rep = folder.replicate(&bucket);
        *bucket.needs.lock().unwrap() = Duration::from_secs(60);
        assert!(rep.sync_once().is_err() && bucket.go_on() == [true]);
        *bucket.needs.lock().unwrap() = Duration::ZERO;
        folder.app("INSERT INTO t VALUES (2)");
        bucket.lists.store(0, SeqCst);
        bucket.all_arrive_after_list.store(list, SeqCst);
        rep.sync_once().unwrap_or_else(|e| panic!("{list}: {e}"));
        assert!(bucket.lists.load(SeqCst) >= list);
        assert_eq!((bucket.commits(), rows_in_the_backup(&bucket), bucket.go_on().contains(&true)), (2, 2, false), "{list}");
    }
}

/// Then it's there, but a restore begins later and never reads it. So `replicate` must not go on after it.
#[test]
fn the_first_backup_arrives_after_somebody_else_has_created_the_database() {
    let (bucket, folder) = (Arc::new(Bucket::default()), Folder::with_a_closed_app());
    let mut rep = folder.replicate(&bucket);
    *bucket.needs.lock().unwrap() = Duration::from_secs(60);
    assert!(rep.sync_once().is_err() && bucket.go_on() == [true]);
    *bucket.needs.lock().unwrap() = Duration::ZERO;
    create_theirs(&bucket);
    let first = "app/ltx/0000000000000001.ltx";
    bucket.all_arrive();
    assert!(bucket.get_object(first).is_ok());
    assert!(matches!(rep.sync_once(), Err(VfsError::Fenced)));
    assert_eq!(rows_in_the_backup(&bucket), 3);
}
