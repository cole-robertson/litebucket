//! A thread that waits for the bucket can hold its database's lock for minutes. Asking for the status must not wait for
//! it, and has to say which database is busy instead of leaving it out.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, SyncMode, all_open_dbs_prometheus_metrics, all_open_dbs_stats, all_open_dbs_stats_within,
    catch_up_prefix, catch_up_to_txid, current_write_owner_addr, current_write_owner_addr_or_probe, effective_txid_for_prefix,
    begin_shutdown_drain, flush_all_open_dbs, flush_prefix, flush_staged_prefix_or_all, notify_remote_commit, set_draining,
};

/// The open databases belong to the whole process.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// While `silent`, no request gets an answer. While it `refuses`, no commit gets in: 0, or the status that it says.
#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicUsize,
    silent: AtomicBool,
    refuses: AtomicU16,
    tries: AtomicUsize,
    waiting: AtomicUsize,
}

impl Bucket {
    fn ask(&self) {
        self.waiting.fetch_add(1, SeqCst);
        while self.silent.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(2));
        }
        self.waiting.fetch_sub(1, SeqCst);
    }
    fn commits(&self) -> usize {
        self.objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count()
    }
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        self.ask();
        self.tries.fetch_add(usize::from(key.contains("/ltx/")), SeqCst);
        if let status @ 1.. = self.refuses.load(SeqCst)
            && key.contains("/ltx/")
        {
            return Err(S3Error::Status { status, key: key.into(), body: "no".into() });
        }
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, e)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask();
        let objects = self.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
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
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask();
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask();
        let objects = self.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

fn open(bucket: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    o.sync_mode = SyncMode::Strict;
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = 0;
    S3SqliteDb::open_with_store(bucket.clone(), o).unwrap()
}

/// Runs `ask` on a thread of its own, and gives up on it after `limit`.
fn within<T: Send + 'static>(limit: Duration, ask: impl FnOnce() -> T + Send + 'static) -> Option<(T, Duration)> {
    let (done, answer) = channel();
    let begun = Instant::now();
    std::thread::spawn(move || done.send((ask(), begun.elapsed())));
    answer.recv_timeout(limit).ok()
}

/// The best of five: a full machine can be late once, but whoever waits for the bucket is late every time.
fn at_once<T: Send + 'static>(what: &str, ask: impl Fn() -> T + Send + Copy + 'static) -> T {
    let mut tries = (0..5).filter_map(|_| within(Duration::from_secs(1), ask));
    let answer = tries.find(|(_, took)| *took < Duration::from_millis(100));
    answer.unwrap_or_else(|| panic!("{what} waits for the bucket")).0
}

#[test]
fn asking_for_the_status_never_waits_for_the_bucket() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (stuck, fine) = (Arc::new(Bucket::default()), Arc::new(Bucket::default()));
    let (stuck_db, fine_db) = (open(&stuck, "shop/stuck"), open(&fine, "shop/fine"));
    for db in [&stuck_db, &fine_db] {
        db.conn().execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
    }
    let line = |prefix: &str, busy: u8| format!("litebucket_database_busy{{prefix=\"{prefix}\"}} {busy}\n");
    let numbers = |prefix: &str| format!("litebucket_commits_total{{prefix=\"{prefix}\"}}");
    let all = all_open_dbs_prometheus_metrics();
    assert!(all.contains(&line("shop/stuck", 0)) && all.contains(&line("shop/fine", 0)), "{all}");
    assert!(all_open_dbs_stats_within(Duration::ZERO).busy.is_empty());

    stuck.silent.store(true, SeqCst);
    let mut answers = Vec::new();
    std::thread::scope(|s| {
        let reader = s.spawn(move || stuck_db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)));
        while stuck.waiting.load(SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        // This is the situation in question: whoever wants to know everything waits.
        let waits = within(Duration::from_millis(300), all_open_dbs_stats).is_none();
        let status = std::panic::catch_unwind(|| {
            let within = at_once("the statistics", || all_open_dbs_stats_within(Duration::from_millis(20)));
            (within, at_once("the Prometheus output", all_open_dbs_prometheus_metrics))
        });
        stuck.silent.store(false, SeqCst);
        assert_eq!(reader.join().unwrap().unwrap(), 1);
        assert!(waits, "the database was not busy, so this test shows nothing");
        answers.push(status.unwrap_or_else(|e| std::panic::resume_unwind(e)));
    });
    let (within, text) = answers.remove(0);
    assert_eq!(within.busy, ["shop/stuck"]);
    assert_eq!(within.stats.iter().map(|s| s.prefix.as_str()).collect::<Vec<_>>(), ["shop/fine"]);
    assert!(text.contains(&line("shop/stuck", 1)) && !text.contains(&numbers("shop/stuck")), "{text}");
    assert!(text.contains(&line("shop/fine", 0)) && text.contains(&numbers("shop/fine")), "{text}");
}

/// Whoever looks for one database by its prefix must not wait for another one that is busy, and with it hold up
/// everybody who needs the list of open databases.
#[test]
fn looking_for_a_database_waits_for_no_other_one() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (stuck, fine) = (Arc::new(Bucket::default()), Arc::new(Bucket::default()));
    let (stuck_db, fine_db) = (open(&stuck, "shop/stuck"), open(&fine, "shop/fine"));
    for db in [&stuck_db, &fine_db] {
        db.conn().execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
    }
    type Ask = fn() -> String;
    let ask: [(&str, Ask); 9] = [
        ("flush_prefix", || format!("{:?}", flush_prefix("shop/fine"))),
        ("flush_staged_prefix_or_all", || format!("{:?}", flush_staged_prefix_or_all(Some("shop/fine")))),
        ("notify_remote_commit", || format!("{:?}", notify_remote_commit("shop/fine", 0))),
        ("catch_up_prefix", || format!("{:?}", catch_up_prefix(Some("shop/fine")))),
        ("effective_txid_for_prefix", || format!("{:?}", effective_txid_for_prefix(Some("shop/fine")))),
        ("the same with slashes", || format!("{:?}", effective_txid_for_prefix(Some("/shop/fine/")))),
        ("catch_up_to_txid", || format!("{:?}", catch_up_to_txid(Some("shop/fine"), 1, 100))),
        ("current_write_owner_addr", || format!("{:?}", current_write_owner_addr(Some("shop/fine")))),
        ("current_write_owner_addr_or_probe", || format!("{:?}", current_write_owner_addr_or_probe("shop/fine"))),
    ];
    let before = ask.map(|(what, ask)| (what, ask()));
    assert!(before[4].1.starts_with("Some(") && before[4].1 == before[5].1, "{before:?}");
    assert_eq!(effective_txid_for_prefix(Some("shop/none")), None);

    stuck.silent.store(true, SeqCst);
    let reader = std::thread::spawn(move || {
        stuck_db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap()
    });
    while stuck.waiting.load(SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    let busy = within(Duration::from_millis(300), all_open_dbs_stats).is_none();
    let (done, answers) = channel();
    for (nth, (_, ask)) in ask.into_iter().enumerate() {
        let done = done.clone();
        std::thread::spawn(move || done.send((nth, ask())));
    }
    std::thread::sleep(Duration::from_millis(100));
    let status = std::panic::catch_unwind(|| {
        at_once("the statistics", || all_open_dbs_stats_within(Duration::from_millis(20)));
        at_once("the Prometheus output", all_open_dbs_prometheus_metrics);
    });
    let another = within(Duration::from_secs(2), || open(&Arc::new(Bucket::default()), "shop/new").conn().is_autocommit());
    let mut meanwhile = before.clone().map(|(what, _)| (what, "no answer".to_string()));
    while let Ok((nth, answer)) = answers.recv_timeout(Duration::from_secs(1)) {
        meanwhile[nth].1 = answer;
    }

    stuck.silent.store(false, SeqCst);
    assert_eq!(reader.join().unwrap(), 1);
    assert!(busy, "the database was not busy, so this test shows nothing");
    println!("status in time: {}, another database opened: {}, answers: {meanwhile:?}", status.is_ok(), another.is_some());
    status.unwrap_or_else(|e| std::panic::resume_unwind(e));
    assert!(another.is_some(), "nobody could open a database");
    assert_eq!(meanwhile, before);
}

/// A batched one that nobody uploads in the background. It has the write lease: without it, no shutdown tries twice.
fn open_batched(bucket: &Arc<Bucket>, prefix: &str) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.write_lease = true;
    (o.disk_cache_bytes, o.sync_mode, o.flush_interval_ms) = (0, SyncMode::Batched, 0);
    S3SqliteDb::open_with_store(bucket.clone(), o).unwrap()
}

/// A server that is stopped saves what it can, also if one of its databases is stuck.
#[test]
fn a_flush_of_all_databases_waits_for_no_busy_one() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (stuck, fine) = (Arc::new(Bucket::default()), Arc::new(Bucket::default()));
    let stuck_db = open(&stuck, "shop/stuck");
    let fine_db = open_batched(&fine, "shop/fine");
    for db in [&stuck_db, &fine_db] {
        db.conn().execute_batch("CREATE TABLE t (v); PRAGMA litebucket_flush").unwrap();
    }
    let commits = || fine.commits();
    let before = commits();
    fine_db.conn().execute_batch("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(commits(), before, "it was saved already, so this test shows nothing");

    stuck.silent.store(true, SeqCst);
    let reader = std::thread::spawn(move || {
        stuck_db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap()
    });
    while stuck.waiting.load(SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    let busy = within(Duration::from_millis(300), all_open_dbs_stats).is_none();
    let all = std::thread::spawn(flush_all_open_dbs);
    let (begun, limit) = (Instant::now(), Duration::from_secs(3));
    while commits() == before && begun.elapsed() < limit {
        std::thread::sleep(Duration::from_millis(5));
    }
    let saved = commits() > before;
    stuck.silent.store(false, SeqCst);
    assert_eq!(reader.join().unwrap(), 0);
    all.join().unwrap();
    assert!(busy, "the database was not busy, so this test shows nothing");
    assert!(saved, "the other one waits for it");
}

/// It uploads 16 at a time. If that many can't be saved for a while, the others still get their turn.
#[test]
fn a_shutdown_tries_each_database_before_it_tries_one_again() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (refuses, fine) = (Arc::new(Bucket::default()), Arc::new(Bucket::default()));
    let open = |bucket, n: usize| (0..n).map(|i| open_batched(bucket, &format!("shop/{i}"))).collect::<Vec<_>>();
    let dbs = [open(&refuses, 20), open(&fine, 2)].map(|dbs| {
        dbs.iter().for_each(|db| db.conn().execute_batch("CREATE TABLE t (v); PRAGMA litebucket_flush").unwrap());
        dbs
    });
    let before = (refuses.commits(), fine.commits());
    refuses.refuses.store(503, SeqCst);
    dbs.iter().flatten().for_each(|db| db.conn().execute_batch("INSERT INTO t VALUES (1)").unwrap());
    assert_eq!((refuses.commits(), fine.commits()), before, "one was saved already, so this test shows nothing");

    let ends = std::thread::spawn(begin_shutdown_drain);
    let begun = Instant::now();
    while fine.commits() < before.1 + 2 && begun.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let saved = fine.commits();
    refuses.refuses.store(0, SeqCst);
    ends.join().unwrap();
    set_draining(false);
    assert_eq!(saved, before.1 + 2, "they wait behind those that can't be saved");
    assert_eq!(refuses.commits(), before.0 + 20, "nobody has tried these again");
}

/// Another try doesn't help if the key isn't allowed.
#[test]
fn a_shutdown_tries_only_once_if_the_answer_stays_the_same() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let bucket = Arc::new(Bucket::default());
    let dbs = [open_batched(&bucket, "shop/a"), open_batched(&bucket, "shop/b")];
    dbs.iter().for_each(|db| db.conn().execute_batch("CREATE TABLE t (v); PRAGMA litebucket_flush; INSERT INTO t VALUES (1)").unwrap());
    let before = bucket.tries.load(SeqCst);
    bucket.refuses.store(403, SeqCst);
    begin_shutdown_drain();
    let tries = bucket.tries.load(SeqCst) - before;
    bucket.refuses.store(0, SeqCst);
    set_draining(false);
    assert_eq!(tries, 2, "one for each database");
}
