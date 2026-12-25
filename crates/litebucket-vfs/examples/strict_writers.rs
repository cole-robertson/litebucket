//! Strict commits from many connections of one pool, against an in-process bucket with a fixed
//! round trip.
//!
//! ```sh
//! cargo run --release -p litebucket-vfs --example strict_writers -- rtt=40 n=1,8,64 secs=4
//! ```
//!
//! `faults=1` makes a commit PUT fail every 250 ms (refused, lost, or landed without an answer),
//! `rival=1` lets a process that ignores the lease take a txid every 400 ms, `readers=4` adds
//! connections that only read. `busy=default` uses SQLite's own busy handler instead of a retry
//! every millisecond, as Rails has it. Every run ends with a check that no answered commit is lost.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::Connection;

const PREFIX: &str = "bench/db";
const ROWS: i64 = 4000;
const BUSY: Duration = Duration::from_secs(5);

type Objects = Arc<Mutex<BTreeMap<String, (Bytes, u64)>>>;

#[derive(Default)]
struct Store {
    objects: Objects,
    rtt: Duration,
    /// 0: none. 1: refused. 2: hangs, and landed. 3: hangs, and is lost.
    fault: AtomicU64,
    commit_puts: AtomicU64,
    requests: AtomicU64,
    bytes: AtomicU64,
}

static ETAG: AtomicU64 = AtomicU64::new(1);

impl Store {
    fn new(objects: &Objects, rtt_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            objects: Arc::clone(objects),
            rtt: Duration::from_millis(rtt_ms),
            ..Self::default()
        })
    }
    fn trip(&self) {
        self.requests.fetch_add(1, SeqCst);
        std::thread::sleep(self.rtt);
    }
    fn store(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        self.bytes.fetch_add(body.len() as u64, SeqCst);
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = ETAG.fetch_add(1, SeqCst);
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
}

impl BlockingObjectStore for Store {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.trip();
        let objects = self.objects.lock().unwrap();
        let (body, tag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: tag.to_string() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice(start as usize..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.trip();
        self.store(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put_if_none_match_with_timeout(key, body, Duration::from_secs(30))
    }
    fn put_if_none_match_with_timeout(&self, key: &str, body: Vec<u8>, timeout: Duration) -> Result<String, S3Error> {
        let mut fault = 0;
        if key.contains("/ltx/") {
            self.commit_puts.fetch_add(1, SeqCst);
            fault = self.fault.swap(0, SeqCst);
        }
        self.trip();
        if fault >= 2 {
            std::thread::sleep(timeout.saturating_sub(self.rtt));
        }
        if fault != 1 && fault != 3 {
            let stored = self.store(key, body, |tag| tag.is_none());
            if fault == 0 {
                return stored;
            }
        }
        Err(S3Error::Status { status: 503, key: key.into(), body: "bench".into() })
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.trip();
        self.store(key, body, |tag| tag.is_some_and(|t| t.to_string() == etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.trip();
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.trip();
        let objects = self.objects.lock().unwrap();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (body, tag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: tag.to_string(),
            })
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

fn plain(objects: &Objects) -> S3SqliteDb {
    S3SqliteDb::open_with_store(Store::new(objects, 0), S3VfsOptions::new(PREFIX)).unwrap()
}

/// Retry every millisecond, like the `busy_handler_timeout` of Ruby's sqlite3.
unsafe extern "C" fn retry_every_ms(_: *mut std::ffi::c_void, tries: std::ffi::c_int) -> std::ffi::c_int {
    thread_local!(static SINCE: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) });
    if tries == 0 {
        SINCE.set(Some(Instant::now()));
    }
    std::thread::sleep(Duration::from_millis(1));
    i32::from(SINCE.get().is_none_or(|t| t.elapsed() < BUSY))
}

fn transaction(c: &Connection, id: i64) -> rusqlite::Result<()> {
    c.execute_batch("BEGIN IMMEDIATE")?;
    let done = c
        .execute("UPDATE t SET n = n + 1 WHERE id = ?1", [id])
        .and_then(|_| c.execute_batch("COMMIT"));
    if done.is_err() && !c.is_autocommit() {
        let _ = c.execute_batch("ROLLBACK");
    }
    done
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    sorted
        .get(((sorted.len() as f64 * p) as usize).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0.0)
}

fn main() {
    let args: BTreeMap<String, String> = std::env::args()
        .skip(1)
        .filter_map(|a| a.split_once('=').map(|(k, v)| (k.into(), v.into())))
        .collect();
    let text = |key: &str, default: &str| args.get(key).cloned().unwrap_or_else(|| default.into());
    let number = |key: &str, default: u64| args.get(key).map_or(default, |v| v.parse().unwrap());
    let (rtt, secs) = (number("rtt", 40), Duration::from_secs(number("secs", 4)));
    let label = text("label", "");
    println!("label rtt writers commits/s ok failed p50_ms p95_ms max_ms puts puts/commit requests/commit KB/commit reads/s read_p50_us read_p99_us lost longest_pause_ms peak_rss_mb");
    for n in text("n", "1,2,4,8,16,32,64").split(',').map(|n| n.parse::<usize>().unwrap()) {
        run(&label, rtt, n, secs, number("readers", 0), number("faults", 0) == 1, number("rival", 0) == 1, text("busy", "ms") == "ms");
    }
}

#[allow(clippy::too_many_arguments)]
fn run(label: &str, rtt: u64, n: usize, secs: Duration, readers: u64, faults: bool, rival: bool, every_ms: bool) {
    let objects = Objects::default();
    plain(&objects)
        .conn()
        .execute_batch(&format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, v TEXT NOT NULL);
             CREATE TABLE rival (id INTEGER PRIMARY KEY);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {ROWS})
             INSERT INTO t SELECT i, 0, hex(randomblob(60)) FROM s"
        ))
        .unwrap();
    let store = Store::new(&objects, rtt);
    let mut o = S3VfsOptions::new(PREFIX);
    o.sync_mode = SyncMode::Strict;
    o.write_lease = true;
    o.auto_refresh_on_lock = true;
    o.refresh_interval_ms = 500;
    o.async_compact = true;
    let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
    transaction(db.conn(), 1).unwrap(); // claims the lease
    let connect = || {
        let c = db.open_pooled_conn().unwrap();
        c.busy_timeout(BUSY).unwrap();
        if every_ms {
            // SAFETY: the handler keeps no state behind its argument.
            unsafe { rusqlite::ffi::sqlite3_busy_handler(c.handle(), Some(retry_every_ms), std::ptr::null_mut()) };
        }
        c
    };
    let mut writers: Vec<Connection> = (0..n).map(|_| connect()).collect();
    let mut reading: Vec<Connection> = (0..readers).map(|_| connect()).collect();
    let counters = || [&store.commit_puts, &store.requests, &store.bytes].map(|c| c.load(SeqCst));
    let before = counters();
    let (failed, start) = (AtomicU64::new(0), Barrier::new(n + 1));
    let (latencies, read_us) = (Mutex::new(Vec::new()), Mutex::new(Vec::new()));
    let (stop, longest_pause) = (AtomicBool::new(false), AtomicU64::new(0));
    let mut began = Instant::now();
    std::thread::scope(|s| {
        for (w, c) in writers.iter_mut().enumerate() {
            let (failed, start, latencies, stop) = (&failed, &start, &latencies, &stop);
            s.spawn(move || {
                let mut mine = Vec::new();
                start.wait();
                for i in 0.. {
                    if stop.load(SeqCst) {
                        break;
                    }
                    let t = Instant::now();
                    match transaction(c, 1 + (w as i64 * 61 + i) % ROWS) {
                        Ok(()) => mine.push(t.elapsed().as_secs_f64() * 1e3),
                        Err(_) => drop(failed.fetch_add(1, SeqCst)),
                    }
                }
                latencies.lock().unwrap().extend(mine);
            });
        }
        for c in reading.iter_mut() {
            let (read_us, stop) = (&read_us, &stop);
            s.spawn(move || {
                let mut mine = Vec::new();
                for i in 0.. {
                    if stop.load(SeqCst) {
                        break;
                    }
                    let t = Instant::now();
                    let _: i64 = c
                        .query_row("SELECT n FROM t WHERE id = ?1", [1 + i * 37 % ROWS], |r| r.get(0))
                        .unwrap_or(-1);
                    mine.push(t.elapsed().as_secs_f64() * 1e6);
                    std::thread::sleep(Duration::from_micros(200));
                }
                read_us.lock().unwrap().extend(mine);
            });
        }
        s.spawn(|| {
            // A frozen machine shows up here, and its numbers have to be thrown away.
            while !stop.load(SeqCst) {
                let t = Instant::now();
                std::thread::sleep(Duration::from_millis(10));
                longest_pause.fetch_max(t.elapsed().as_millis() as u64 - 10, SeqCst);
            }
        });
        if faults {
            s.spawn(|| {
                for kind in [1, 2, 3].iter().cycle() {
                    std::thread::sleep(Duration::from_millis(250));
                    if stop.load(SeqCst) {
                        break;
                    }
                    store.fault.store(*kind, SeqCst);
                }
                store.fault.store(0, SeqCst);
            });
        }
        if rival {
            s.spawn(|| {
                while !stop.load(SeqCst) {
                    std::thread::sleep(Duration::from_millis(400));
                    let _ = plain(&objects).conn().execute("INSERT INTO rival DEFAULT VALUES", []);
                }
            });
        }
        start.wait();
        began = Instant::now();
        std::thread::sleep(secs);
        stop.store(true, SeqCst);
    });
    let elapsed = began.elapsed(); // the last writer has finished
    let used: Vec<f64> = counters().iter().zip(before).map(|(a, b)| (a - b) as f64).collect();
    drop((writers, reading, db));
    let (mut latencies, mut read_us) = (latencies.into_inner().unwrap(), read_us.into_inner().unwrap());
    latencies.sort_by(f64::total_cmp);
    read_us.sort_by(f64::total_cmp);
    let check = plain(&objects);
    let found: i64 = check.conn().query_row("SELECT sum(n) FROM t", [], |r| r.get(0)).unwrap();
    let sound: String = check.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(sound, "ok");
    let ok = latencies.len();
    let peak_mb = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| s.lines().find_map(|l| l.strip_prefix("VmHWM:")?.trim().strip_suffix(" kB")?.trim().parse::<u64>().ok()))
        .unwrap_or(0)
        / 1024;
    println!(
        "{label} {rtt} {n} {:.1} {ok} {} {:.1} {:.1} {:.1} {} {:.3} {:.2} {:.1} {:.0} {:.0} {:.0} {} {} {peak_mb}",
        ok as f64 / elapsed.as_secs_f64(),
        failed.load(SeqCst),
        percentile(&latencies, 0.5),
        percentile(&latencies, 0.95),
        percentile(&latencies, 1.0),
        used[0],
        used[0] / ok.max(1) as f64,
        used[1] / ok.max(1) as f64,
        used[2] / 1024.0 / ok.max(1) as f64,
        read_us.len() as f64 / elapsed.as_secs_f64(),
        percentile(&read_us, 0.5),
        percentile(&read_us, 0.99),
        (ok as i64 + 1 - found).max(0),
        longest_pause.load(SeqCst),
    );
}
