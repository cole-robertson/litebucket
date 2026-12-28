//! Several processes, and everything that can go wrong with an upload at the same time: it is refused, its answer gets lost,
//! or it arrives long after everybody has forgotten it. Cleanups free its number meanwhile, and queries stay open.
//!
//! Each transaction adds a row and counts it. So in every version, the counter is the number of rows, and a page from another
//! version, or from a commit that was refused, shows at once. Three rules:
//! 1. A query, and a transaction that reads twice, sees exactly one version.
//! 2. What was confirmed is there in the end, once.
//! 3. A commit that is lost is reported.
//!
//! Longer: `ONE_VERSION_RUNS=200 ONE_VERSION_SEED=1000 cargo test --test one_version -- --nocapture`

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, WarmupMode};
use rusqlite::Connection;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let x = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (x ^ (x >> 31)) % n
    }
}

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    count: AtomicUsize,
    /// Uploads that landed under a number that had been used before.
    strays: AtomicUsize,
    used: Mutex<HashSet<String>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        if key.contains("/ltx/") && !key.contains("-l") && !self.used.lock().unwrap().insert(key.into()) {
            self.strays.fetch_add(1, SeqCst);
        }
        let etag = format!("\"e{}\"", self.count.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    /// Somebody has used it, and a cleanup or merging has deleted it since.
    fn is_free_again(&self, key: &str) -> bool {
        !self.objects.lock().unwrap().contains_key(key) && self.used.lock().unwrap().contains(key)
    }
}

/// One process's connection to the bucket.
struct Node {
    bucket: Arc<Bucket>,
    rng: Mutex<Rng>,
    faults: AtomicBool,
    /// None of its commits' uploads gets an answer, and all of them arrive late.
    slow: bool,
    /// One of so many uploads fails in some way.
    one_of: u64,
}

impl Node {
    fn dice(&self, n: u64) -> u64 {
        self.rng.lock().unwrap().below(n)
    }
    fn wait(&self) {
        std::thread::sleep(Duration::from_micros(self.dice(2_500)));
    }
    fn fails(&self, one_of: u64, key: &str) -> Result<(), S3Error> {
        if self.faults.load(SeqCst) && self.dice(one_of) == 0 { Err(no_answer(key)) } else { Ok(()) }
    }
}

fn no_answer(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "no answer".into() }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.wait();
        self.fails(60, key)?;
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.get_range_with_etag(key, start, end_inclusive).map(|(bytes, _)| bytes)
    }
    fn get_range_with_etag(&self, key: &str, start: u64, end_inclusive: u64) -> Result<(Bytes, Option<String>), S3Error> {
        self.wait();
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok((body.slice((start as usize).min(end)..end), Some(etag.clone())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.wait();
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.wait();
        let fault = key.contains("/ltx/") && self.faults.load(SeqCst) && (self.slow || self.dice(self.one_of) == 0);
        match if self.slow { 0 } else { self.dice(5) } {
            _ if !fault => {}
            0 => {
                // As late as it takes to do harm: right after a cleanup has freed the number. Or at any other time.
                let (bucket, key2, after) = (Arc::clone(&self.bucket), key.to_string(), self.dice(8));
                let (most, aimed) = (self.dice(if self.slow { 1_000 } else { 200 }), self.dice(4) > 0);
                std::thread::spawn(move || {
                    let sent = Instant::now();
                    while sent.elapsed() < Duration::from_millis(most) && !(aimed && bucket.is_free_again(&key2)) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    std::thread::sleep(Duration::from_millis(after));
                    let _ = bucket.put(&key2, body, |there| there.is_none());
                });
                return Err(no_answer(key));
            }
            1 | 2 => return Err(no_answer(key)),
            _ => {
                let _ = self.bucket.put(key, body, |there| there.is_none());
                self.wait();
                return Err(no_answer(key));
            }
        }
        self.bucket.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.wait();
        self.bucket.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    /// Each file of a request has an answer of its own, they go in any order, and some can stay.
    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        let (mut left, mut all) = (keys.to_vec(), Ok(()));
        while !left.is_empty() {
            let key = left.swap_remove(self.dice(left.len() as u64) as usize);
            match self.fails(6, &key) {
                Ok(()) => self.delete_object(&key)?,
                stays => all = stays,
            }
            if self.dice(3) == 0 {
                self.wait();
            }
        }
        all
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.wait();
        self.fails(60, prefix)?;
        let objects = self.bucket.objects.lock().unwrap();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

const TABLES: u64 = 12;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Strict,
    Batched,
    BatchedWithLease,
}

struct Process {
    set: String,
    node: Arc<Node>,
    db: S3SqliteDb,
}

fn start(bucket: &Arc<Bucket>, mode: Mode, seed: u64, slow: bool, rng: &mut Rng) -> Process {
    let one_of = [2, 6, 24][rng.below(3) as usize];
    let node = Arc::new(Node { bucket: Arc::clone(bucket), rng: Mutex::new(Rng(seed)), faults: AtomicBool::new(false), slow, one_of });
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = if mode == Mode::Strict { SyncMode::Strict } else { SyncMode::Batched };
    o.write_lease = mode == Mode::BatchedWithLease;
    o.write_lease_ttl_ms = 1_500;
    o.flush_interval_ms = 10;
    o.flush_max_pages = [1, 64][rng.below(2) as usize];
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = [0, 20][rng.below(2) as usize];
    // Mostly, a cleanup frees one or two numbers. If it frees many at once, whoever is behind needs another one of them, too,
    // and that error comes first.
    o.compact_every_txids = [1, 2, 8][rng.below(3) as usize];
    o.retain_txids = [1, 1, 4, 32][rng.below(4) as usize];
    o.retain_duration_secs = [0, 0, 7 * 86_400][rng.below(3) as usize];
    // Few pages per piece, and hardly any cache: so pages are read from commits' files again and again.
    o.snapshot_chunk_pages = 2 + rng.below(6) as u32;
    o.cache_pages = [4, 1_000][rng.below(2) as usize];
    o.warmup_mode = WarmupMode::Off;
    o.hotlist = false;
    let set = format!(
        "one of {one_of} uploads fails, refresh {}, flush {}, compact {}, keep {} and {} s, {} per piece, {} cached",
        o.refresh_interval_ms, o.flush_max_pages, o.compact_every_txids, o.retain_txids, o.retain_duration_secs, o.snapshot_chunk_pages, o.cache_pages
    );
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as Arc<dyn BlockingObjectStore>, o).unwrap();
    db.conn().busy_timeout(Duration::from_millis(400)).unwrap();
    db.conn().execute_batch("PRAGMA cache_size = 4").unwrap();
    Process { set, node, db }
}

/// The counter, and the number of rows in all tables.
fn look(conn: &Connection) -> rusqlite::Result<(i64, i64)> {
    let all = (0..TABLES).map(|t| format!("SELECT count(*) n FROM t{t} NOT INDEXED")).collect::<Vec<_>>().join(" UNION ALL ");
    conn.query_row(&format!("SELECT (SELECT n FROM c), (SELECT sum(n) FROM ({all}))"), [], |r| Ok((r.get(0)?, r.get(1)?)))
}

#[derive(Default)]
struct Heard {
    durable: HashSet<String>,
    waiting: Vec<String>,
    told: usize,
    failed: usize,
}

impl Heard {
    /// What a COMMIT or a flush says about the commits before it.
    fn settle(&mut self, said: &Result<(), String>) {
        match said {
            Ok(()) => self.durable.extend(self.waiting.drain(..)),
            Err(e) if e.contains("LITEBUCKET_LOST_COMMIT") => self.told += self.waiting.drain(..).count(),
            Err(_) => {}
        }
    }
}

fn write(p: &mut Process, mode: Mode, name: &str, seed: u64, until: Instant) -> Heard {
    let (mut heard, mut rng) = (Heard::default(), Rng(seed));
    let mut id = 0;
    while Instant::now() < until {
        id += 1;
        let row = format!("{name}{id}");
        let sql = format!("BEGIN IMMEDIATE; INSERT INTO t{} VALUES('{row}'); UPDATE c SET n = n + 1; COMMIT", rng.below(TABLES));
        let conn = p.db.conn();
        let said = conn.execute_batch(&sql).map_err(|e| e.to_string());
        if !conn.is_autocommit() {
            let _ = conn.execute_batch("ROLLBACK");
        }
        match &said {
            Ok(()) => heard.waiting.push(row),
            Err(_) => heard.failed += 1,
        }
        if mode == Mode::Strict || said.is_err() {
            heard.settle(&said);
        }
        if mode != Mode::Strict && rng.below(6) == 0 {
            heard.settle(&conn.execute_batch("PRAGMA litebucket_flush").map_err(|e| e.to_string()));
        }
        if rng.below(12) == 0 && p.db.catch_up().is_err_and(|e| matches!(e, VfsError::Fenced)) {
            heard.told += heard.waiting.drain(..).count(); // it says so, too
        }
        std::thread::sleep(Duration::from_millis(rng.below(12)));
    }
    heard
}

/// What is wrong, if anything.
fn run(seed: u64, mode: Mode, time: Duration) -> (String, Vec<String>) {
    let (bucket, mut rng) = (Arc::new(Bucket::default()), Rng(seed));
    let mut ps: Vec<_> = (0..3).map(|i| start(&bucket, mode, seed * 31 + i, i == 2, &mut rng)).collect();
    let mut slow = ps.pop().unwrap();
    let tables: String = (0..TABLES).map(|t| format!("CREATE TABLE t{t}(v);")).collect();
    let first = ps[0].db.conn();
    first.execute_batch(&format!("BEGIN; {tables} CREATE TABLE c(n); INSERT INTO c VALUES(0); COMMIT; PRAGMA litebucket_flush")).unwrap();
    ps[0].db.release_write_lease();
    for p in ps.iter().chain([&slow]) {
        p.node.faults.store(true, SeqCst);
    }
    let started = Instant::now();
    let (wrong, until) = (Mutex::new(Vec::<String>::new()), started + time);
    let (answered, errors) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let readers: Vec<_> = ps.iter().flat_map(|p| [(); 2].map(|()| p.db.open_pooled_conn().unwrap())).collect();
    for conn in &readers {
        conn.execute_batch("PRAGMA cache_size = 4; PRAGMA busy_timeout = 300").unwrap();
    }
    let mut heard = std::thread::scope(|s| {
        for (i, conn) in readers.into_iter().enumerate() {
            let (wrong, answered, errors) = (&wrong, &answered, &errors);
            s.spawn(move || {
                let mut rng = Rng(seed * 37 + i as u64);
                while Instant::now() < until {
                    if conn.execute_batch("BEGIN").is_ok() {
                        let a = look(&conn);
                        std::thread::sleep(Duration::from_millis(rng.below(40)));
                        let b = look(&conn);
                        for seen in [&a, &b] {
                            match seen {
                                Ok((n, rows)) => {
                                    answered.fetch_add(1, SeqCst);
                                    if n != rows {
                                        wrong.lock().unwrap().push(format!("{} ms, reader {i}: {n} counted, {rows} rows", started.elapsed().as_millis()));
                                    }
                                }
                                Err(e) if e.to_string().contains("malformed") => wrong.lock().unwrap().push(e.to_string()),
                                Err(_) => drop(errors.fetch_add(1, SeqCst)),
                            }
                        }
                        if let (Ok(a), Ok(b)) = (&a, &b)
                            && a != b
                        {
                            wrong.lock().unwrap().push(format!("one transaction saw {a:?}, then {b:?}"));
                        }
                        let _ = conn.execute_batch("ROLLBACK");
                    }
                    std::thread::sleep(Duration::from_millis(rng.below(6)));
                }
            });
        }
        // Its commits are all refused in the end, or nobody knows. They only have to leave no trace, or a whole one.
        // With the lease, it would only keep the others from writing.
        if mode != Mode::BatchedWithLease {
            s.spawn(|| write(&mut slow, mode, "s", seed * 47, until));
        }
        let writers: Vec<_> = ps.iter_mut().zip([("a", 41), ("b", 43)]).map(|(p, (name, n))| s.spawn(move || write(p, mode, name, seed * n, until))).collect();
        writers.into_iter().map(|w| w.join().unwrap()).collect::<Vec<_>>()
    });
    let mut wrong = wrong.into_inner().unwrap();
    for p in ps.iter().chain([&slow]) {
        p.node.faults.store(false, SeqCst);
    }
    std::thread::sleep(Duration::from_millis(1_050)); // the last late uploads
    for (p, heard) in ps.iter().zip(&mut heard) {
        let settled = Instant::now();
        while !heard.waiting.is_empty() && settled.elapsed() < Duration::from_secs(20) {
            heard.settle(&p.db.conn().execute_batch("PRAGMA litebucket_flush").map_err(|e| e.to_string()));
            std::thread::sleep(Duration::from_millis(5));
        }
        if !heard.waiting.is_empty() {
            wrong.push(format!("nobody says what became of {:?}", heard.waiting));
        }
    }
    drop(slow);
    let end = start(&bucket, Mode::Strict, 1, false, &mut Rng(1)).db;
    let whole: String = end.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap_or_else(|e| e.to_string());
    let mut there = HashMap::<String, usize>::new();
    for t in 0..TABLES {
        let read = || -> rusqlite::Result<Vec<String>> { end.conn().prepare(&format!("SELECT v FROM t{t}"))?.query_map([], |r| r.get(0))?.collect() };
        match read() {
            Ok(rows) => rows.into_iter().for_each(|row| *there.entry(row).or_default() += 1),
            Err(e) => wrong.push(format!("in the end: table {t}: {e}")),
        }
    }
    let (n, rows) = look(end.conn()).unwrap_or((-1, -1));
    if whole != "ok" || n != rows {
        wrong.push(format!("in the end: {whole}, counted {n}, {rows} rows"));
    }
    if !wrong.is_empty() {
        wrong.splice(0..0, ps.iter().map(|p| p.set.clone()));
    }
    let durable: usize = heard.iter().map(|h| h.durable.len()).sum();
    let lost: Vec<_> = heard.iter().flat_map(|h| &h.durable).filter(|row| !there.contains_key(*row)).take(8).collect();
    if !lost.is_empty() {
        wrong.push(format!("confirmed, and gone: {lost:?}"));
    }
    let twice: Vec<_> = there.iter().filter(|(_, n)| **n > 1).take(8).collect();
    if !twice.is_empty() {
        wrong.push(format!("twice: {twice:?}"));
    }
    let failed: usize = heard.iter().map(|h| h.failed).sum();
    let told: usize = heard.iter().map(|h| h.told).sum();
    let line = format!(
        "seed {seed} {mode:?}: {durable} durable, {told} reported lost, {failed} failed, {} queries answered, {} failed, {} uploads under a used number",
        answered.load(SeqCst),
        errors.load(SeqCst),
        bucket.strays.load(SeqCst),
    );
    (line, wrong)
}

#[test]
fn every_query_sees_one_version_and_every_confirmed_row_stays() {
    let number = |name: &str, default: u64| std::env::var(name).ok().and_then(|n| n.parse().ok()).unwrap_or(default);
    let (runs, first) = (number("ONE_VERSION_RUNS", 6), number("ONE_VERSION_SEED", 1));
    let time = Duration::from_millis(number("ONE_VERSION_MS", 3_000));
    let (next, bad, strays) = (AtomicUsize::new(0), Mutex::new(Vec::new()), AtomicUsize::new(0));
    std::thread::scope(|s| {
        for _ in 0..number("ONE_VERSION_AT_ONCE", 3) {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, SeqCst) as u64;
                    if i >= runs {
                        return;
                    }
                    let mode = [Mode::Strict, Mode::Batched, Mode::BatchedWithLease][number("ONE_VERSION_MODE", i % 3) as usize];
                    let (line, wrong) = run(first + i, mode, time);
                    println!("{} {line}{}", if wrong.is_empty() { "good" } else { "WRONG" }, wrong.iter().take(12).map(|w| format!("\n    {w}")).collect::<String>());
                    strays.fetch_add(line.rsplit(", ").next().and_then(|l| l.split(' ').next()).and_then(|n| n.parse().ok()).unwrap_or(0), SeqCst);
                    if !wrong.is_empty() {
                        bad.lock().unwrap().push(line);
                    }
                }
            });
        }
    });
    let bad = bad.into_inner().unwrap();
    println!("{} of {runs} runs wrong, {} uploads under a used number", bad.len(), strays.load(SeqCst));
    assert!(strays.load(SeqCst) > 0, "no upload ever landed under a used number, so this proves nothing");
    assert!(bad.is_empty(), "{bad:#?}");
}
