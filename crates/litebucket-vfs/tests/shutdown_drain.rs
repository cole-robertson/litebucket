use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, SyncMode, all_open_dbs_stats, begin_shutdown_drain, flush_all_open_dbs, is_draining,
    set_draining, try_flush_all_open_dbs,
};
use parking_lot::Mutex;

#[derive(Default)]
struct InMemStore {
    objects: Mutex<HashMap<String, (Vec<u8>, String)>>,
    metrics: S3Metrics,
    fail_puts: AtomicBool,
    /// Nothing gets an answer. What is uploaded lands all the same.
    no_answers: AtomicBool,
    /// How long an upload takes.
    put_ms: u64,
    /// Runs once, during the next upload of a commit.
    during_upload: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    bucket: &'static str,
}

impl InMemStore {
    fn answer(&self, key: &str) -> Result<(), S3Error> {
        if self.no_answers.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.to_string(), body: "no answer".into() });
        }
        Ok(())
    }
}

/// Draining is for the whole process.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

impl BlockingObjectStore for InMemStore {
    fn bucket_scope(&self) -> Option<String> {
        Some(self.bucket.to_string())
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        std::thread::sleep(Duration::from_millis(self.put_ms));
        let run = self.during_upload.lock().take_if(|_| key.contains("/ltx/"));
        if let Some(run) = run {
            run();
        }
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
        self.answer(key).map(|()| etag)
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
        self.answer(key)?;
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
        self.answer(key)?;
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
    let _alone = ONE_AT_A_TIME.lock();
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

/// Commits are acknowledged, the upload lands and gets no answer, and a query is open when the process is
/// told to stop. The shutdown must not wait for the query, and every commit that said OK is in the bucket.
#[test]
fn shutdown_with_an_open_query_after_an_upload_without_an_answer() {
    let _alone = ONE_AT_A_TIME.lock();
    for write_lease in [true, false] {
        let store = Arc::new(InMemStore::default());
        let prefix = format!("drain-query-{write_lease}");
        let mut opts = S3VfsOptions::new(&prefix);
        opts.sync_mode = SyncMode::Batched;
        opts.write_lease = write_lease;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE t(id INTEGER PRIMARY KEY);
                 WITH RECURSIVE s(i) AS (SELECT -999 UNION ALL SELECT i + 1 FROM s WHERE i < 0) INSERT INTO t SELECT i FROM s",
            )
            .unwrap();
        db.flush().unwrap();

        // The uploader in the background gets no answer.
        store.no_answers.store(true, Ordering::SeqCst);
        let uploads = store.objects.lock().len();
        db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
        while store.objects.lock().len() == uploads {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();

        let reader = db.open_pooled_conn().unwrap();
        let mut stmt = reader.prepare("SELECT id FROM t ORDER BY id").unwrap();
        let mut query = stmt.query([]).unwrap();
        query.next().unwrap().unwrap();
        store.no_answers.store(false, Ordering::SeqCst);

        // The rest of the application goes on.
        let stop = Arc::new(AtomicBool::new(false));
        let app = {
            let (conn, stop) = (db.open_pooled_conn().unwrap(), Arc::clone(&stop));
            conn.busy_timeout(std::time::Duration::from_millis(50)).unwrap();
            std::thread::spawn(move || {
                let mut said_ok = vec![1, 2];
                for id in 3.. {
                    if stop.load(Ordering::SeqCst) {
                        return said_ok;
                    }
                    if conn.execute("INSERT INTO t VALUES (?1)", [id]).is_ok() {
                        said_ok.push(id);
                    }
                }
                unreachable!()
            })
        };
        let (done, answer) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(begin_shutdown_drain()));
        let drained = answer.recv_timeout(std::time::Duration::from_secs(10));
        let in_bucket = || {
            let cold = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(&prefix)).unwrap();
            let mut stmt = cold.conn().prepare("SELECT id FROM t WHERE id > 0 ORDER BY id").unwrap();
            stmt.query_map([], |r| r.get::<_, i64>(0)).unwrap().map(Result::unwrap).collect::<Vec<_>>()
        };
        let at_the_end = in_bucket();
        let mut read_on = 1;
        while query.next().unwrap().is_some() {
            read_on += 1;
        }
        drop(query);
        std::thread::sleep(std::time::Duration::from_millis(300));
        stop.store(true, Ordering::SeqCst);
        let said_ok = app.join().unwrap();
        set_draining(false);

        drained.unwrap_or_else(|_| panic!("write_lease={write_lease}: the shutdown waits for the query, and the bucket has {at_the_end:?}"));
        assert!(at_the_end.starts_with(&[1, 2]), "write_lease={write_lease}: {at_the_end:?}");
        assert_eq!(read_on, 1_002, "write_lease={write_lease}: the query has its snapshot");
        assert!(said_ok.len() > 2, "write_lease={write_lease}: after the query the application writes again");
        assert_eq!(in_bucket(), said_ok, "write_lease={write_lease}");
    }
}

/// The commits said OK. A pool closes idle connections whenever it wants, also during an outage.
#[test]
fn a_database_closed_during_an_outage_still_uploads_its_commits_and_gives_back_the_lease() {
    let _alone = ONE_AT_A_TIME.lock();
    let store = Arc::new(InMemStore::default());
    let db = open_batched(&store, "app", true);
    store.fail_puts.store(true, Ordering::SeqCst);
    db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    drop(db);
    assert_eq!(rows(&store, "app"), 1, "the outage did not work");
    store.fail_puts.store(false, Ordering::SeqCst);
    wait_for("a commit that said OK never reached the bucket", || rows(&store, "app") == 2);
    wait_for("the next process has to wait for the lease", || nobody_has_the_lease(&store, "app"));
}

fn nobody_has_the_lease(store: &InMemStore, db: &str) -> bool {
    let lease = store.objects.lock()[&format!("{db}/write_lock.json")].0.clone();
    serde_json::from_slice::<serde_json::Value>(&lease).unwrap()["expires_at_ms"] == 0
}

/// Here, the process goes on. That one gives them back when it is stopped is in `rolling_deploy`.
#[test]
fn a_flush_of_all_databases_gives_back_every_lease() {
    let _alone = ONE_AT_A_TIME.lock();
    let store = Arc::new(InMemStore::default());
    let mut dbs = Vec::new();
    for name in ["one", "two"] {
        dbs.push((name, open_batched(&store, name, true)));
        for flush in [flush_all_open_dbs, || try_flush_all_open_dbs().unwrap()] {
            for (name, db) in &dbs {
                db.conn().execute("INSERT INTO t SELECT max(id) + 1 FROM t", []).unwrap();
                assert!(!nobody_has_the_lease(&store, name), "{name}: it writes without the lease");
            }
            flush();
            for (name, _) in &dbs {
                assert!(nobody_has_the_lease(&store, name), "{name} of {}", dbs.len());
            }
        }
    }
}

/// Nobody would ever upload them, so they must not wait, or no commit would work until a restart.
#[test]
fn closed_databases_without_a_background_uploader_block_nothing() {
    let _alone = ONE_AT_A_TIME.lock();
    let store = Arc::new(InMemStore::default());
    let healthy = open_batched(&store, "healthy", false);
    for n in 0..101 {
        let mut opts = S3VfsOptions::new(format!("by-hand/{n}"));
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = 0;
        let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
        store.fail_puts.store(true, Ordering::SeqCst);
        db.conn().execute("INSERT INTO t VALUES (1)", []).unwrap();
        drop(db);
        store.fail_puts.store(false, Ordering::SeqCst);
    }
    healthy.conn().execute("INSERT INTO t VALUES (2)", []).expect("commits must go on working");
}

/// `close` can't fail in SQLite, so with too many closed databases waiting, the commit has to.
#[test]
fn with_too_many_closed_databases_waiting_a_commit_does_not_say_ok() {
    let _alone = ONE_AT_A_TIME.lock();
    let store = Arc::new(InMemStore::default());
    let names: Vec<_> = (0..100).map(|n| format!("tenants/{n}")).collect();
    let waiting: Vec<_> = names.iter().map(|name| open_batched(&store, name, false)).collect();
    let one_more = open_batched(&store, "tenants/100", false);
    store.fail_puts.store(true, Ordering::SeqCst);
    for db in waiting {
        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    }
    wait_for("closed databases keep their page caches", || {
        all_open_dbs_stats().iter().filter(|db| db.cached_pages > 0).count() == 1
    });
    assert!(one_more.conn().execute("INSERT INTO t VALUES (2)", []).is_err());
    store.fail_puts.store(false, Ordering::SeqCst);
    for name in &names {
        wait_for("a commit that said OK never reached the bucket", || rows(&store, name) == 2);
    }
    one_more.conn().execute("INSERT INTO t VALUES (2)", []).expect("commits must work again");
}

/// A loss is only remembered. It must not count as waiting, or no commit would work until a restart.
#[test]
fn lost_commits_of_closed_databases_are_reported_and_block_nothing() {
    let _alone = ONE_AT_A_TIME.lock();
    let store = Arc::new(InMemStore::default());
    let names: Vec<_> = (0..101).map(|n| format!("lost/{n}")).collect(); // more than may wait
    let waiting: Vec<_> = names.iter().map(|name| open_batched(&store, name, false)).collect();
    let healthy = open_batched(&store, "healthy", false);
    store.fail_puts.store(true, Ordering::SeqCst);
    for db in &waiting {
        db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    }
    drop(waiting);
    // Only this process is cut off. Another one writes to all of them.
    let elsewhere = Arc::new(InMemStore::default());
    *elsewhere.objects.lock() = store.objects.lock().clone();
    for name in &names {
        let db = S3SqliteDb::open_with_store(elsewhere.clone(), S3VfsOptions::new(name)).unwrap();
        db.conn().execute("INSERT INTO t VALUES (99)", []).unwrap();
    }
    *store.objects.lock() = elsewhere.objects.lock().clone();
    store.fail_puts.store(false, Ordering::SeqCst);

    wait_for("a database without anything to save stays in memory", || all_open_dbs_stats().len() == 1);
    healthy.conn().execute("INSERT INTO t VALUES (2)", []).expect("commits must work again");
    // The same name in another bucket has lost nothing.
    let elsewhere = Arc::new(InMemStore { bucket: "another", ..Default::default() });
    drop(open_batched(&elsewhere, &names[0], false));
    let same_name = open_again(&elsewhere, &names[0]);
    litebucket_vfs::flush_prefix(&names[0]).expect("told the wrong database");
    drop(same_name);
    for name in [&names[0], &names[100]] {
        let db = open_again(&store, name);
        assert!(litebucket_vfs::flush_prefix(name).is_err(), "nobody was told about the lost commit");
        litebucket_vfs::flush_prefix(name).expect("told twice");
        let ids = db.conn().query_row("SELECT group_concat(id) FROM t", [], |r| r.get::<_, String>(0)).unwrap();
        assert_eq!(ids, "1,99", "nothing of the lost commit may get into the bucket");
    }
}

fn open_again(store: &Arc<InMemStore>, prefix: &str) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 25;
    S3SqliteDb::open_with_store(store.clone(), opts).unwrap()
}

fn open_batched(store: &Arc<InMemStore>, prefix: &str, write_lease: bool) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 25;
    opts.write_lease = write_lease;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn().busy_timeout(std::time::Duration::from_secs(5)).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)").unwrap();
    db.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
    db
}

fn rows(store: &Arc<InMemStore>, prefix: &str) -> i64 {
    let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
    db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
}

fn wait_for(what: &str, done: impl Fn() -> bool) {
    let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !done() {
        assert!(std::time::Instant::now() < end, "{what}");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Ruby flushes when a process ends, while its other threads may still write. What they commit after the flush has
/// begun is not its business: during every upload there would be more of it.
#[test]
fn a_flush_ends_although_others_go_on_writing() {
    let _alone = ONE_AT_A_TIME.lock();
    let store = Arc::new(InMemStore { put_ms: 20, ..Default::default() });
    let mut opts = S3VfsOptions::new("busy");
    opts.sync_mode = SyncMode::Batched;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();

    let (stop, committed) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let writer = std::thread::spawn({
        let (stop, committed) = (Arc::clone(&stop), Arc::clone(&committed));
        move || {
            while !stop.load(Ordering::SeqCst) {
                db.conn().execute("INSERT INTO t DEFAULT VALUES", []).unwrap();
                committed.fetch_add(1, Ordering::SeqCst);
            }
            db
        }
    });
    type Flush = fn() -> bool;
    let flushes: [(&str, Flush); 3] = [
        ("flush_all_open_dbs", || flush_all_open_dbs() > 0),
        ("try_flush_all_open_dbs", || try_flush_all_open_dbs().is_ok()),
        ("flush_prefix", || litebucket_vfs::flush_prefix("busy").is_ok()),
    ];
    let mut failed = Vec::new();
    for (name, flush) in flushes {
        while committed.load(Ordering::SeqCst) < 10 {
            std::thread::sleep(Duration::from_millis(1));
        }
        let before = committed.load(Ordering::SeqCst);
        let (done, is_done) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(flush()));
        match is_done.recv_timeout(Duration::from_secs(5)) {
            Ok(true) => {}
            Ok(false) => failed.push(format!("{name} failed")),
            Err(_) => {
                failed.push(format!("{name} doesn't end"));
                continue;
            }
        }
        let reader = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new("busy")).unwrap();
        let saved = reader.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap() as usize;
        if saved < before {
            failed.push(format!("{name} said OK, and {} of {before} commits are missing", before - saved));
        }
    }
    stop.store(true, Ordering::SeqCst);
    drop(writer.join().unwrap());
    assert!(failed.is_empty(), "{failed:?}");
}

/// A database as Ruby and Laravel open it, which only uploads when it is told to. A second connection writes row 2
/// while row 1 is being uploaded. It must not be closed there: that waits for the upload.
fn commit_during_the_upload(prefix: &str, commit: impl FnOnce(&rusqlite::Connection) + Send + 'static) -> (Arc<InMemStore>, S3SqliteDb, Arc<Mutex<rusqlite::Connection>>) {
    let store = Arc::new(InMemStore::default());
    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
    opts.flush_interval_ms = 0;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    db.flush().unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES (1)").unwrap();
    let second = db.open_pooled_conn().unwrap();
    second.busy_timeout(Duration::from_secs(5)).unwrap();
    let second = Arc::new(Mutex::new(second));
    let connection = Arc::clone(&second);
    *store.during_upload.lock() = Some(Box::new(move || commit(&connection.lock())));
    (store, db, second)
}

fn saved(store: &Arc<InMemStore>, prefix: &str) -> String {
    let reader = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
    reader.conn().query_row("SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY id)", [], |r| r.get(0)).unwrap()
}

/// Ruby flushes at the end of a process, while its threads may still commit. In a rolling deploy, the new server
/// waits for the lease at that very moment.
#[test]
fn a_commit_during_the_last_flush_does_not_lose_its_place_to_another_server() {
    let _alone = ONE_AT_A_TIME.lock();
    let (store, db, _second) = commit_during_the_upload("rolling", |second| second.execute_batch("INSERT INTO t VALUES (2)").expect("the test's own commit"));
    flush_all_open_dbs();
    let mut opts = S3VfsOptions::new("rolling");
    opts.sync_mode = SyncMode::Strict;
    opts.write_lease = true;
    let other = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    other.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    other.conn().execute_batch("INSERT INTO t VALUES (3)").unwrap();
    db.flush().expect("the commit is lost");
    assert_eq!(saved(&store, "rolling"), "1,2,3");
}

/// The same with a transaction that is still open when the flush ends. If it is larger than SQLite's own cache, it has
/// the exclusive lock already, and its `COMMIT` doesn't ask for the lease again.
#[test]
fn a_transaction_open_during_the_last_flush_does_not_lose_its_place_to_another_server() {
    let _alone = ONE_AT_A_TIME.lock();
    let mut lost = Vec::new();
    for (prefix, write) in [
        ("open", "BEGIN IMMEDIATE; INSERT INTO t VALUES (2)"),
        ("large", "PRAGMA cache_size = 2; BEGIN IMMEDIATE; INSERT INTO t VALUES (2);
          CREATE TEMP TABLE n AS WITH RECURSIVE i(n) AS (SELECT 10 UNION ALL SELECT n + 1 FROM i WHERE n < 9000) SELECT n FROM i;
          INSERT INTO t SELECT n FROM n"),
    ] {
        let (store, db, second) = commit_during_the_upload(prefix, move |second| second.execute_batch(write).unwrap());
        flush_all_open_dbs();
        let mut opts = S3VfsOptions::new(prefix);
        opts.sync_mode = SyncMode::Strict;
        opts.write_lease = true;
        let other = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
        other.conn().busy_timeout(Duration::from_millis(500)).unwrap();
        let other_wrote = other.conn().execute_batch("INSERT INTO t VALUES (3)").is_ok();
        let committed = second.lock().execute_batch("COMMIT");
        let flushed = db.flush();
        let there: i64 = {
            let reader = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
            reader.conn().query_row("SELECT count(*) FROM t WHERE id = 2", [], |r| r.get(0)).unwrap()
        };
        if committed.is_ok() && there == 0 {
            lost.push(format!("{prefix}: the other server wrote: {other_wrote}, the next flush said {flushed:?}"));
        }
    }
    assert!(lost.is_empty(), "COMMIT said OK, and the row is gone: {lost:?}");
}

/// It looked whether the process drains right before that began, and says OK from memory. After the drain, the process
/// may be gone.
#[test]
fn a_drain_uploads_a_commit_that_began_before_it() {
    let _alone = ONE_AT_A_TIME.lock();
    let (store, _db, _second) = commit_during_the_upload("late", |second| {
        set_draining(false);
        second.execute_batch("INSERT INTO t VALUES (2)").expect("the test's own commit");
        set_draining(true);
    });
    begin_shutdown_drain();
    let saved = saved(&store, "late");
    set_draining(false);
    assert_eq!(saved, "1,2");
}

/// Of every database: an upload has landed without an answer, another server has written after it, and this one has seen
/// that when it took the lease back. And a query is open.
fn overtaken(store: &Arc<InMemStore>, prefixes: &[String]) -> Vec<(S3SqliteDb, rusqlite::Connection)> {
    let dbs: Vec<_> = prefixes
        .iter()
        .map(|prefix| {
            let mut opts = S3VfsOptions::new(prefix);
            opts.sync_mode = SyncMode::Batched;
            opts.flush_interval_ms = 0; // the test uploads
            opts.write_lease = true;
            opts.write_lease_ttl_ms = 1_000;
            let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
            db.set_simulated_sigstop(true); // nothing renews the lease
            db.conn().busy_timeout(Duration::ZERO).unwrap();
            db.conn().execute_batch("CREATE TABLE t (v TEXT)").unwrap();
            db.flush().unwrap();
            db.conn().execute("INSERT INTO t VALUES ('in doubt')", []).unwrap();
            db
        })
        .collect();
    store.no_answers.store(true, Ordering::SeqCst);
    dbs.iter().for_each(|db| drop(db.flush().unwrap_err()));
    store.no_answers.store(false, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(1_100));
    let open = |(db, prefix): (S3SqliteDb, &String)| {
        let other = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(prefix)).unwrap();
        other.conn().execute("INSERT INTO t VALUES ('other')", []).unwrap();
        db.conn().execute("INSERT INTO t VALUES ('x')", []).unwrap_err();
        let query = db.open_pooled_conn().unwrap();
        query.execute_batch("BEGIN; SELECT count(*) FROM t").unwrap();
        (db, query)
    };
    dbs.into_iter().zip(prefixes).map(open).collect()
}

/// How long it takes on a thread of its own, because it may hang.
fn takes<T: Send + 'static>(what: &str, run: impl FnOnce() -> T + Send + 'static) -> (T, Duration) {
    let (done, is_done) = std::sync::mpsc::channel();
    let started = std::time::Instant::now();
    std::thread::spawn(move || done.send(run()));
    let res = is_done.recv_timeout(Duration::from_secs(30)).unwrap_or_else(|_| panic!("it hangs: {what}"));
    (res, started.elapsed())
}

/// Whoever waits for the upload may be the one with the open query. And 50 databases don't add up: a platform that stops
/// a server gives it 10 seconds.
#[test]
fn no_upload_waits_for_open_queries_after_another_server_has_written() {
    let _alone = ONE_AT_A_TIME.lock();
    type Dbs = Vec<(S3SqliteDb, rusqlite::Connection)>;
    type End = fn(Dbs) -> Dbs;
    let ends: [(&str, End); 5] = [
        ("in the transaction of the query", |dbs| {
            dbs.iter().for_each(|(_, query)| query.execute_batch("PRAGMA litebucket_flush").unwrap());
            dbs
        }),
        ("on the thread of the query", |dbs| {
            dbs.iter().for_each(|(db, _)| db.conn().execute_batch("PRAGMA litebucket_flush").unwrap());
            dbs
        }),
        ("all databases", |dbs| {
            assert_eq!(litebucket_vfs::flush_staged_dbs(), 50);
            dbs
        }),
        ("the process ends", |dbs| {
            assert_eq!(begin_shutdown_drain(), 50);
            set_draining(false);
            dbs
        }),
        ("closing", |dbs| dbs.into_iter().map(|(db, _query)| drop(db)).filter_map(|()| None).collect()),
    ];
    for (what, end) in ends {
        let store = Arc::new(InMemStore::default());
        let prefixes: Vec<_> = (0..50).map(|i| format!("overtaken-{i}")).collect();
        let dbs = overtaken(&store, &prefixes);
        let (dbs, time) = takes(what, move || end(dbs));
        assert!(time < Duration::from_secs(5), "{what}: {time:?} for 50 databases");
        let mut expected = 2;
        if let Some((db, query)) = dbs.first() {
            // New queries come through next to the open one, and writes as soon as it ends. Nobody opens anything again.
            let next = db.open_pooled_conn().unwrap();
            next.busy_timeout(Duration::from_secs(5)).unwrap();
            next.query_row("SELECT count(*) FROM t", [], |_| Ok(())).unwrap();
            query.execute_batch("COMMIT").unwrap();
            let writes = |_: &i32| db.conn().execute("INSERT INTO t VALUES ('after')", []).is_ok();
            let tries = (1..=3).find(writes);
            println!("{what}: {time:?} for 50 databases, then writes at try {tries:?}");
            assert!(tries.is_some(), "{what}: the open query has ended, and writes are still refused");
            db.flush().unwrap();
            expected = 3;
        }
        assert_eq!(rows(&store, &prefixes[0]), expected, "{what}");
        assert_eq!(rows(&store, &prefixes[49]), 2, "{what}");
    }
}

/// The open query wants to write now, and its COMMIT would have to wait for the upload.
#[test]
fn a_query_that_becomes_a_writer_after_another_server_has_written_does_not_hang() {
    let _alone = ONE_AT_A_TIME.lock();
    let large = "INSERT INTO t WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<20000) SELECT hex(randomblob(500)) FROM i";
    for (sql, draining) in [("CREATE TABLE u (x)", false), (large, false), ("INSERT INTO t VALUES ('w')", true)] {
        let store = Arc::new(InMemStore::default());
        let prefix = "becomes-a-writer".to_string();
        let (db, query) = overtaken(&store, std::slice::from_ref(&prefix)).remove(0);
        takes(sql, move || {
            let writer = std::thread::spawn(move || {
                query.busy_timeout(Duration::from_secs(1)).unwrap();
                for _ in 0..20 {
                    let _ = query.execute_batch(sql);
                    std::thread::sleep(Duration::from_millis(5));
                }
                query.execute_batch("COMMIT").or_else(|_| query.execute_batch("ROLLBACK")).unwrap();
            });
            if draining {
                begin_shutdown_drain();
            } else {
                db.flush().unwrap();
            }
            writer.join().unwrap();
            set_draining(false);
            db.flush().unwrap();
        });
        assert_eq!(rows(&store, &prefix), 2, "{sql}: the query began before the other server wrote");
    }
}
