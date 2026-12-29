//! Connections that read all the time, so that there is no moment in which nobody does. They still have to see what other
//! processes write, and nobody may wait for long because of that.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SharedRamCache};
use parking_lot::Mutex;
use rusqlite::Connection;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// How long a read takes, in ms.
    slow: AtomicU64,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock();
        if !allowed(objects.get(key).map(|(_, e)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        std::thread::sleep(Duration::from_millis(self.slow.load(SeqCst)));
        let (body, etag) = self.objects.lock().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn get_range_with_etag(&self, key: &str, start: u64, end: u64) -> Result<(Bytes, Option<String>), S3Error> {
        let ObjectData { body, etag } = self.get_object(key)?;
        Ok((body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())), Some(etag)))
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
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

/// The way of one process to the bucket. It breaks off right after the first look into each of `after`: the commit, and the
/// manifest, which a refresh needs with it.
struct Way {
    bucket: Arc<Bucket>,
    after: Mutex<Vec<String>>,
    away: AtomicBool,
    /// Somebody has noticed that.
    noticed: AtomicBool,
    /// How often each file was read.
    reads: Mutex<BTreeMap<String, usize>>,
}

impl Way {
    fn ask<T>(&self, key: &str, what: impl FnOnce(&Bucket) -> Result<T, S3Error>) -> Result<T, S3Error> {
        if self.away.load(SeqCst) {
            self.noticed.store(true, SeqCst);
            return Err(S3Error::Status { status: 503, key: key.into(), body: "test".into() });
        }
        if key.ends_with(".ltx") {
            *self.reads.lock().entry(key.into()).or_default() += 1;
        }
        let got = what(&self.bucket);
        let mut after = self.after.lock();
        if let Some(i) = after.iter().position(|after| key.ends_with(after.as_str())) {
            after.remove(i);
            if after.is_empty() {
                self.away.store(true, SeqCst);
            }
        }
        got
    }
}

impl BlockingObjectStore for Way {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.ask(key, |b| b.get_object(key))
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.ask(key, |b| b.get_range(key, start, end))
    }
    fn get_range_with_etag(&self, key: &str, start: u64, end: u64) -> Result<(Bytes, Option<String>), S3Error> {
        self.ask(key, |b| b.get_range_with_etag(key, start, end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.ask(key, |b| b.put_object(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.ask(key, |b| b.put_if_none_match(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.ask(key, |b| b.put_if_match(key, body, etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask(key, |b| b.delete_object(key))
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.ask(prefix, |b| b.list_prefix(prefix))
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

fn open(bucket: &Arc<Bucket>, change: impl FnOnce(&mut S3VfsOptions)) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("db");
    (opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (true, 50);
    change(&mut opts);
    S3SqliteDb::open_with_store(Arc::clone(bucket) as _, opts).unwrap()
}

fn n(c: &Connection) -> rusqlite::Result<i64> {
    c.query_row("SELECT n FROM a", [], |r| r.get(0))
}

fn accounts(db: &S3SqliteDb) {
    let sql = "CREATE TABLE a (n INT, pad BLOB); INSERT INTO a VALUES (0, randomblob(3000)); CREATE TABLE b (n INT, pad BLOB); INSERT INTO b VALUES (0, randomblob(3000))";
    db.conn().execute_batch(sql).unwrap();
}

/// What one of the readers has noticed.
#[derive(Default, Debug)]
struct Seen {
    /// Until it had the newest version.
    newest_after: Option<Duration>,
    longest_wait: Duration,
    errors: BTreeMap<String, u32>,
}

/// Each of the connections reads for 5 ms at a time, without a pause, until all have seen `newest` or `limit` is over.
fn read_all_the_time(conns: Vec<Connection>, newest: i64, limit: Duration) -> Vec<Seen> {
    read_and_give_back(None, conns, newest, limit).0
}

/// Reads while a test gets everything ready, until the others do. If nobody has read for a second, the first one looks at the bucket itself and takes what is there, without any
/// of the waiting that this is about. On a busy machine, getting ready takes that long.
fn somebody_reads(app: &S3SqliteDb) -> Option<Connection> {
    let c = app.open_pooled_conn().unwrap();
    c.execute_batch("BEGIN").unwrap();
    assert_eq!(n(&c).unwrap(), 0);
    Some(c)
}

fn read_and_give_back(first: Option<Connection>, conns: Vec<Connection>, newest: i64, limit: Duration) -> (Vec<Seen>, Vec<Connection>) {
    let (missing, not_yet, first) = (AtomicU64::new(conns.len() as u64), AtomicU64::new(conns.len() as u64), Mutex::new(first));
    let began = Instant::now();
    std::thread::scope(|s| {
        let readers: Vec<_> = conns
            .into_iter()
            .map(|c| {
                let (missing, not_yet, first) = (&missing, &not_yet, &first);
                s.spawn(move || {
                    let mut seen = Seen::default();
                    let mut is_new = true;
                    while missing.load(SeqCst) > 0 && began.elapsed() < limit {
                        let asked = Instant::now();
                        let read = c.execute_batch("BEGIN").and_then(|()| n(&c));
                        seen.longest_wait = seen.longest_wait.max(asked.elapsed());
                        if std::mem::take(&mut is_new) && not_yet.fetch_sub(1, SeqCst) == 1 {
                            first.lock().take();
                        }
                        std::thread::sleep(Duration::from_millis(5));
                        match read {
                            Ok(n) if n == newest && seen.newest_after.is_none() => {
                                seen.newest_after = Some(began.elapsed());
                                missing.fetch_sub(1, SeqCst);
                            }
                            Ok(_) => {}
                            Err(e) => *seen.errors.entry(e.to_string()).or_default() += 1,
                        }
                        if !c.is_autocommit() {
                            c.execute_batch("ROLLBACK").unwrap();
                        }
                    }
                    (seen, c)
                })
            })
            .collect();
        readers.into_iter().map(|r| r.join().unwrap()).unzip()
    })
}

#[test]
fn busy_readers_see_what_others_write() {
    let bucket = Arc::new(Bucket::default());
    let app = open(&bucket, |_| ());
    accounts(&app);
    let conns: Vec<_> = (0..16).map(|_| app.open_pooled_conn().unwrap()).collect();
    conns.iter().for_each(|c| assert_eq!(n(c).unwrap(), 0));
    let other = open(&bucket, |_| ());
    other.conn().execute_batch("UPDATE a SET n = 1").unwrap();
    let seen = read_all_the_time(conns, 1, Duration::from_secs(10));
    println!("{seen:#?}");
    assert!(seen.iter().all(|s| s.newest_after.is_some() && s.errors.is_empty()), "{seen:#?}");
    assert!(seen.iter().all(|s| s.longest_wait < Duration::from_secs(2)), "{seen:#?}");
}

/// All that it has read is only in memory.
fn without_a_disk_cache(bucket: &Arc<Bucket>) -> (S3SqliteDb, Arc<Way>) {
    let way = Arc::new(Way { bucket: Arc::clone(bucket), after: Mutex::default(), away: AtomicBool::new(false), noticed: AtomicBool::new(false), reads: Default::default() });
    let mut opts = S3VfsOptions::new("db");
    (opts.auto_refresh_on_lock, opts.refresh_interval_ms, opts.disk_cache_bytes) = (true, 50, 0);
    let app = S3SqliteDb::open_with_store(Arc::clone(&way) as _, opts).unwrap();
    accounts(&app);
    (app, way)
}

/// The bucket goes away for `outage` in the worst moment: busy readers have heard of a new commit, and don't have its pages yet.
fn an_outage_right_after_a_commit(commit: &str, outage: Duration) -> Vec<Seen> {
    let bucket = Arc::new(Bucket::default());
    let (app, way) = without_a_disk_cache(&bucket);
    let conns: Vec<_> = (0..8).map(|_| app.open_pooled_conn().unwrap()).collect();
    conns.iter().for_each(|c| assert_eq!(n(c).unwrap(), 0));
    let first = somebody_reads(&app);
    *way.after.lock() = vec![format!("ltx/{:016x}.ltx", app.current_txid() + 1), "manifest.json".into()];
    std::thread::scope(|s| {
        s.spawn(|| {
            let other = open(&bucket, |_| ());
            other.conn().execute_batch(commit).unwrap();
            while !way.away.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(outage);
            way.away.store(false, SeqCst);
        });
        let seen = read_and_give_back(first, conns, 1, Duration::from_secs(12)).0;
        println!("{seen:#?}");
        assert!(way.after.lock().is_empty(), "nobody has looked at the commit");
        assert!(seen.iter().all(|s| s.errors.is_empty()), "the old version is gone, and the new one can't be read: {seen:#?}");
        seen
    })
}

/// The refresh has brought its pages along, so they see the new version although the bucket is away.
#[test]
fn a_small_commit_can_be_read_in_an_outage() {
    let outage = Duration::from_secs(3);
    let seen = an_outage_right_after_a_commit("UPDATE a SET n = 1", outage);
    assert!(seen.iter().all(|s| s.newest_after.is_some_and(|t| t < outage)), "{seen:#?}");
}

/// They go on with the old version, and get the new one once the bucket is back and has been well for two seconds.
#[test]
fn a_large_commit_waits_for_the_end_of_an_outage() {
    let outage = Duration::from_millis(2_500);
    let seen = an_outage_right_after_a_commit("BEGIN; UPDATE a SET n = 1; UPDATE b SET pad = randomblob(400000); COMMIT", outage);
    let in_time = outage..outage + Duration::from_secs(4);
    assert!(seen.iter().all(|s| s.newest_after.is_some_and(|t| in_time.contains(&t))), "{seen:#?}");
}

/// The bucket is back for a moment again and again. If they took a new version then, they'd need its pages when it's gone again.
#[test]
fn while_the_bucket_comes_and_goes_busy_readers_stay_with_the_old_version() {
    let bucket = Arc::new(Bucket::default());
    let (app, way) = without_a_disk_cache(&bucket);
    let conns: Vec<_> = (0..8).map(|_| app.open_pooled_conn().unwrap()).collect();
    conns.iter().for_each(|c| assert_eq!(n(c).unwrap(), 0));
    let first = somebody_reads(&app);
    way.away.store(true, SeqCst);
    open(&bucket, |_| ()).conn().execute_batch("BEGIN; UPDATE a SET n = 1; UPDATE b SET pad = randomblob(400000); COMMIT").unwrap();
    std::thread::scope(|s| {
        let flicker = s.spawn(|| {
            let away = Instant::now();
            while !way.noticed.load(SeqCst) {
                assert!(away.elapsed() < Duration::from_secs(10), "no reader has noticed that the bucket is away");
                std::thread::sleep(Duration::from_millis(1));
            }
            let began = Instant::now();
            for _ in 0..6 {
                std::thread::sleep(Duration::from_millis(300));
                way.away.store(false, SeqCst);
                std::thread::sleep(Duration::from_millis(250));
                way.away.store(true, SeqCst);
            }
            way.away.store(false, SeqCst);
            began.elapsed()
        });
        let seen = read_and_give_back(first, conns, 1, Duration::from_secs(12)).0;
        let over = flicker.join().unwrap();
        println!("{seen:#?}");
        assert!(seen.iter().all(|s| s.errors.is_empty()), "the old version is gone, and the new one can't be read: {seen:#?}");
        let in_time = over..over + Duration::from_secs(4);
        assert!(seen.iter().all(|s| s.newest_after.is_some_and(|t| in_time.contains(&t))), "the bucket was well after {over:?}: {seen:#?}");
    });
}

/// Others have cleaned up, so the app loads a whole snapshot. It brings none of its pages along if it's large, and those in memory go with it. If
/// the bucket is away then, they stay with the old version, too.
#[test]
fn a_cleanup_by_others_waits_for_the_end_of_an_outage() {
    let bucket = Arc::new(Bucket::default());
    let (app, way) = without_a_disk_cache(&bucket);
    let conns: Vec<_> = (0..8).map(|_| app.open_pooled_conn().unwrap()).collect();
    conns.iter().for_each(|c| assert_eq!(n(c).unwrap(), 0));
    let first = somebody_reads(&app);
    way.away.store(true, SeqCst);
    let other = open(&bucket, |o| (o.retain_txids, o.compact_every_txids) = (1, 0));
    other.conn().execute_batch("UPDATE b SET pad = randomblob(400000); UPDATE b SET n = 1; UPDATE a SET n = 1").unwrap();
    other.compact_and_gc().unwrap();
    // The app lists the commits, sees that some are gone, and loads the snapshot: one more list, and the manifest. Then the bucket goes away.
    *way.after.lock() = vec!["ltx/".into(), "ltx/".into(), "manifest.json".into()];
    way.away.store(false, SeqCst);
    let outage = Duration::from_millis(2_500);
    std::thread::scope(|s| {
        s.spawn(|| {
            while !way.away.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(outage);
            way.away.store(false, SeqCst);
        });
        let seen = read_and_give_back(first, conns, 1, Duration::from_secs(12)).0;
        println!("{seen:#?}");
        assert!(way.after.lock().is_empty(), "nobody has loaded the snapshot");
        assert!(seen.iter().all(|s| s.errors.is_empty()), "the old version is gone, and the new one can't be read: {seen:#?}");
        assert!(seen.iter().all(|s| s.newest_after.is_some_and(|t| t > outage)), "{seen:#?}");
    });
}

/// They get the newer versions while they read all the time, and never a part of one. The others change both tables in each of
/// their transactions, so all that one transaction reads has the same number.
#[test]
fn nobody_sees_two_versions() {
    let bucket = Arc::new(Bucket::default());
    let app = open(&bucket, |_| ());
    accounts(&app);
    let conns: Vec<_> = (0..8).map(|_| app.open_pooled_conn().unwrap()).collect();
    let stop = AtomicBool::new(false);
    let versions = std::thread::scope(|s| {
        s.spawn(|| {
            let other = open(&bucket, |_| ());
            for commit in 1.. {
                if stop.load(SeqCst) {
                    break;
                }
                other.conn().execute_batch("BEGIN; UPDATE a SET n = n + 1; UPDATE b SET n = n + 1; COMMIT").unwrap();
                if commit % 20 == 0 {
                    other.compact_and_gc().unwrap();
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let read = |c: Connection, long: u64| {
            let mut versions = BTreeSet::new();
            while !stop.load(SeqCst) {
                let one = |sql| c.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
                c.execute_batch("BEGIN").unwrap();
                let first = one("SELECT n FROM a");
                std::thread::sleep(Duration::from_micros(700 * long));
                c.execute_batch("PRAGMA shrink_memory").unwrap(); // or SQLite still has the rest from the last time
                let rest = [one("SELECT n FROM b"), one("SELECT a.n + b.n - a.n FROM b, a"), one("SELECT n FROM a")];
                c.execute_batch("COMMIT").unwrap();
                assert_eq!(rest, [first; 3], "two versions in one transaction");
                versions.insert(first);
            }
            versions.len()
        };
        // Each takes another time, or all of them would end in the same moment.
        let read = |(c, long)| s.spawn(move || std::panic::catch_unwind(AssertUnwindSafe(|| read(c, long))));
        let readers: Vec<_> = conns.into_iter().zip(1..).map(read).collect();
        std::thread::sleep(Duration::from_secs(4));
        stop.store(true, SeqCst);
        readers.into_iter().map(|r| r.join().unwrap().expect("a reader")).collect::<Vec<_>>()
    });
    println!("versions seen: {versions:?}");
    assert!(versions.iter().all(|&n| n > 5), "an old version is all of one piece, too: {versions:?}");
}

/// Others have cleaned up what they need. Each of them has read page 1 of the old version from memory, so none of them can
/// go on, and there is no moment in which nobody tries. That must not stay so.
#[test]
fn busy_readers_get_over_a_cleanup() {
    for refresh in [false, true] {
        let bucket = Arc::new(Bucket::default());
        let memory = SharedRamCache::new(64 * 4096);
        let set = |o: &mut S3VfsOptions| {
            (o.auto_refresh_on_lock, o.refresh_interval_ms) = (refresh, 60_000);
            (o.shared_ram_cache, o.disk_cache_bytes, o.compact_every_txids) = (Some(memory.clone()), 0, 0);
        };
        let app = open(&bucket, set);
        accounts(&app);
        let conns: Vec<_> = (0..16).map(|_| app.open_pooled_conn().unwrap()).collect();
        let tenants: Vec<_> = (0..30)
            .map(|tenant| {
                let db = open(&Arc::default(), |o| {
                    set(o);
                    o.prefix = format!("tenant-{tenant}");
                });
                accounts(&db);
                db
            })
            .collect();
        // The others need the memory. Then one connection reads the list of tables, so page 1 is there, and not much else.
        assert!(app.stats().cached_pages < 3, "{:?}", app.stats());
        app.open_pooled_conn().unwrap().query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(())).unwrap();
        let other = open(&bucket, |o| (o.snapshot_chunk_pages, o.retain_txids) = (16, 1));
        // A cleanup keeps what the last snapshot but one needs.
        other.conn().execute_batch("UPDATE a SET n = 1; UPDATE b SET n = 1").unwrap();
        other.compact().unwrap();
        other.conn().execute_batch("UPDATE b SET n = 2").unwrap();
        other.compact_and_gc().unwrap();
        bucket.slow.store(10, SeqCst);
        let seen = read_all_the_time(conns, 1, Duration::from_secs(10));
        println!("refresh {refresh}: {seen:#?}");
        assert!(seen.iter().all(|s| s.longest_wait < Duration::from_secs(3)), "refresh {refresh}: {seen:#?}");
        assert!(seen.iter().all(|s| s.newest_after.is_some()), "refresh {refresh}: {seen:#?}");
        drop(tenants);
    }
}

/// A transaction stays open for seconds. The refresh can't happen, but nobody else may notice much of that.
#[test]
fn an_open_transaction_does_not_stop_the_others() {
    let bucket = Arc::new(Bucket::default());
    let app = open(&bucket, |_| ());
    accounts(&app);
    let idle = app.open_pooled_conn().unwrap();
    let conns: Vec<_> = (0..4).map(|_| app.open_pooled_conn().unwrap()).collect();
    idle.execute_batch("BEGIN").unwrap();
    assert_eq!(n(&idle).unwrap(), 0);
    let stop = Arc::new(AtomicBool::new(false));
    let writes = {
        let (bucket, stop) = (bucket.clone(), stop.clone());
        std::thread::spawn(move || {
            let other = open(&bucket, |_| ());
            while !stop.load(SeqCst) {
                other.conn().execute_batch("UPDATE a SET n = n + 1").unwrap();
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    };
    let seen = read_all_the_time(conns, -1, Duration::from_secs(4));
    println!("{seen:#?}");
    assert!(seen.iter().all(|s| s.errors.is_empty() && s.longest_wait < Duration::from_millis(700)), "{seen:#?}");
    // Its own version is the same all the time. Once it has ended, everybody goes on.
    assert_eq!(n(&idle).unwrap(), 0);
    idle.execute_batch("COMMIT").unwrap();
    stop.store(true, SeqCst);
    writes.join().unwrap();
    let truth = n(open(&bucket, |_| ()).conn()).unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while n(&idle).unwrap() != truth {
        assert!(Instant::now() < end, "it stays behind");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Not only the first one.
#[test]
fn later_commits_are_seen_as_fast() {
    let bucket = Arc::new(Bucket::default());
    let app = open(&bucket, |_| ());
    accounts(&app);
    let mut conns: Vec<_> = (0..8).map(|_| app.open_pooled_conn().unwrap()).collect();
    let other = open(&bucket, |_| ());
    for newest in 1..=4 {
        other.conn().execute_batch("UPDATE a SET n = n + 1").unwrap();
        let (seen, back) = read_and_give_back(None, conns, newest, Duration::from_secs(8));
        assert!(seen.iter().all(|s| s.newest_after.is_some_and(|after| after < Duration::from_secs(2))), "commit {newest}: {seen:#?}");
        conns = read_and_give_back(None, back, -1, Duration::from_millis(1_200)).1; // they go on reading
    }
}

/// Once the transaction that was in the way has ended, the refresh doesn't take as long again.
#[test]
fn a_long_transaction_has_no_long_aftermath() {
    let bucket = Arc::new(Bucket::default());
    let app = open(&bucket, |_| ());
    accounts(&app);
    let idle = app.open_pooled_conn().unwrap();
    let conns = (0..4).map(|_| app.open_pooled_conn().unwrap()).collect();
    idle.execute_batch("BEGIN").unwrap();
    n(&idle).unwrap();
    open(&bucket, |_| ()).conn().execute_batch("UPDATE a SET n = 1").unwrap();
    let long = Duration::from_secs(9);
    let ends = std::thread::spawn(move || {
        std::thread::sleep(long);
        idle.execute_batch("ROLLBACK").unwrap();
    });
    let seen = read_all_the_time(conns, 1, Duration::from_secs(40));
    ends.join().unwrap();
    assert!(seen.iter().all(|s| s.newest_after.is_some_and(|after| after < long + Duration::from_secs(7))), "{seen:#?}");
}

/// The first handle has no `busy_timeout` by default. Somebody else's transaction is in the way of a refresh, for three
/// seconds: one that only reads, or one that has the write lock. With the second one there is no use in waiting.
#[test]
fn a_connection_without_patience_reads_without_errors() {
    for (begin, longest) in [("BEGIN", 700), ("BEGIN IMMEDIATE", 90)] {
        let bucket = Arc::new(Bucket::default());
        let app = open(&bucket, |_| ());
        accounts(&app);
        let in_the_way = app.open_pooled_conn().unwrap();
        in_the_way.execute_batch(begin).unwrap();
        n(&in_the_way).unwrap();
        app.conn().busy_timeout(Duration::ZERO).unwrap();
        n(app.conn()).unwrap();
        open(&bucket, |_| ()).conn().execute_batch("UPDATE a SET n = 1").unwrap();
        let began = Instant::now();
        let mut waits = Vec::new();
        while began.elapsed() < Duration::from_secs(3) {
            let asked = Instant::now();
            n(app.conn()).unwrap();
            waits.push(asked.elapsed());
            std::thread::sleep(Duration::from_millis(5));
        }
        // One of them can be slow for another reason.
        waits.sort();
        let (second, count) = (waits[waits.len() - 2], waits.len());
        println!("{begin}: {count} reads, the longest {:?} and {second:?}", waits.last());
        assert!(count > 100 && second < Duration::from_millis(longest), "{begin}: {count} reads, {second:?}");
    }
}

/// SQLite counts the calls of the busy handler for each statement, and that's how `busy_timeout` knows when it's over. If our own wait used it,
/// whoever then meets a real lock would have less time left, or none.
#[test]
fn waiting_costs_nothing_of_the_busy_timeout() {
    static CALLS: AtomicU64 = AtomicU64::new(0);
    fn wait(_: i32) -> bool {
        CALLS.fetch_add(1, SeqCst);
        std::thread::sleep(Duration::from_millis(1));
        true
    }
    let bucket = Arc::new(Bucket::default());
    let app = open(&bucket, |_| ());
    accounts(&app);
    let (idle, mut reader) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
    reader.busy_handler(Some(wait)).unwrap();
    idle.execute_batch("BEGIN").unwrap();
    n(&idle).unwrap();
    n(&reader).unwrap();
    open(&bucket, |_| ()).conn().execute_batch("UPDATE a SET n = 1").unwrap();
    let (began, mut longest) = (Instant::now(), Duration::ZERO);
    while began.elapsed() < Duration::from_secs(2) {
        let asked = Instant::now();
        n(&reader).unwrap();
        longest = longest.max(asked.elapsed());
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(longest > Duration::from_millis(30), "it never waited for the refresh: {longest:?}");
    assert_eq!(CALLS.load(SeqCst), 0);
}

/// While somebody reads for long, others go on writing, and their commits wait in memory. Each look finds them again. It read all of them again,
/// too: with 11 commits a second that was more than 400 requests a second after half a minute.
#[test]
fn what_waits_for_the_readers_is_fetched_only_once() {
    let bucket = Arc::new(Bucket::default());
    accounts(&open(&bucket, |_| ()));
    let way = Arc::new(Way { bucket: bucket.clone(), after: Mutex::default(), away: AtomicBool::new(false), noticed: AtomicBool::new(false), reads: Mutex::default() });
    let mut opts = S3VfsOptions::new("db");
    (opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (true, 50);
    let app = S3SqliteDb::open_with_store(way.clone(), opts).unwrap();
    let idle = app.open_pooled_conn().unwrap();
    idle.execute_batch("BEGIN").unwrap();
    assert_eq!(n(&idle).unwrap(), 0);
    way.reads.lock().clear();
    let other = open(&bucket, |_| ());
    for _ in 0..30 {
        other.conn().execute_batch("UPDATE a SET n = n + 1").unwrap();
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(n(app.conn()).unwrap(), 0);
    }
    let reads = way.reads.lock().clone();
    println!("{reads:?}");
    assert!(reads.len() > 20, "it hasn't looked: {reads:?}");
    // The base of the version that it holds is read by other looks, too.
    let again: Vec<_> = reads.iter().filter(|(_, reads)| **reads > 2).collect();
    assert!(again.is_empty(), "{again:?}");
    idle.execute_batch("COMMIT").unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while n(app.conn()).unwrap() != 30 {
        assert!(Instant::now() < end, "it stays behind");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// But only if it is still the same file. Another one can be under that name by now, if somebody replaces the database.
#[test]
fn a_commit_that_waits_and_is_replaced_is_fetched_again() {
    let bucket = Arc::new(Bucket::default());
    accounts(&open(&bucket, |_| ()));
    let copy = Arc::new(Bucket { objects: Mutex::new(bucket.objects.lock().clone()), writes: AtomicU64::new(1_000), ..Default::default() });
    let app = open(&bucket, |_| ());
    let idle = app.open_pooled_conn().unwrap();
    idle.execute_batch("BEGIN").unwrap();
    assert_eq!(n(&idle).unwrap(), 0);
    open(&bucket, |_| ()).conn().execute_batch("UPDATE a SET n = 1").unwrap();
    let looks = |ms: u64| {
        let end = Instant::now() + Duration::from_millis(ms);
        while Instant::now() < end {
            assert_eq!(n(app.conn()).unwrap(), 0);
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    looks(400); // it waits in memory by now
    let theirs = open(&copy, |_| ());
    theirs.conn().execute_batch("UPDATE a SET n = 2").unwrap();
    let name = format!("db/ltx/{:016x}.ltx", theirs.current_txid());
    let file = copy.objects.lock()[&name].clone();
    assert!(bucket.objects.lock().insert(name, file).is_some());
    looks(400);
    idle.execute_batch("COMMIT").unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while n(app.conn()).unwrap() == 0 {
        assert!(Instant::now() < end, "it stays behind");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(n(app.conn()).unwrap(), 2, "it shows a commit that doesn't exist any more");
}
