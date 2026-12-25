//! What automatic compaction costs: bytes, requests, stored objects, memory, and cold opens.
//!
//!   cargo run --release -p litebucket-vfs --example compaction_bench -- <mode> [key=value ...]
//!
//!   trace    kind=vfs|repl size_mb pattern=hot|scatter|insert commits every
//!            One small transaction per commit; bytes and requests by object class.
//!   open     size_mb pattern commits every rtt_ms down_mbps reps
//!            Cold open, first point read, 20 more point reads, full scan, after such a trace.
//!
//! Both use an in-process bucket that keeps objects on disk (so RSS is the library's), pages
//! listings at 1,000 keys, and can add round-trip time and limit bandwidth.
//! `LITEBUCKET_DELTA_COMPACTION=0` measures folding on every compaction.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::ltx::LtxHeader;
use litebucket_vfs::rusqlite::{self, Connection, params};
use litebucket_vfs::{
    PushIntegrityCheck, PushOptions, S3SqliteDb, S3VfsOptions, SharedRamCache, SnapshotManifest,
    SyncMode, WalReplicator, WalReplicatorConfig, WarmupMode, push_sqlite_file_with_options,
};
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};

const CLASSES: [&str; 6] = ["ltx", "chunk", "delta", "boot", "manifest", "other"];
const OPS: [&str; 5] = ["get", "put", "list", "delete", "304"];

fn class_of(key: &str) -> usize {
    match key {
        k if k.contains("/ltx/") => 0,
        k if k.contains("/snapshots/c") => 1,
        k if k.contains("/snapshots/d") => 2,
        k if k.ends_with(".lbp") => 3,
        k if k.ends_with("manifest.json") => 4,
        _ => 5,
    }
}

enum Body {
    Mem(Bytes),
    Disk(PathBuf, u64),
}

impl Body {
    fn len(&self) -> u64 {
        match self {
            Body::Mem(b) => b.len() as u64,
            Body::Disk(_, n) => *n,
        }
    }
    fn read(&self, start: u64, end: u64) -> Bytes {
        let end = end.min(self.len());
        let start = start.min(end);
        match self {
            Body::Mem(b) => Bytes::copy_from_slice(&b[start as usize..end as usize]),
            Body::Disk(p, _) => {
                let mut v = vec![0u8; (end - start) as usize];
                File::open(p).unwrap().read_exact_at(&mut v, start).unwrap();
                Bytes::from(v)
            }
        }
    }
}

struct Bucket {
    root: PathBuf,
    objects: RwLock<BTreeMap<String, (Body, String)>>,
    seq: AtomicU64,
    rtt_ms: AtomicU64,
    down_mbps: AtomicU64,
    link_free: Mutex<Instant>,
    count: Vec<AtomicU64>,
    bytes: Vec<AtomicU64>,
    changed_pages: AtomicU64,
}

impl Bucket {
    fn new() -> Arc<Self> {
        let root = tmp("bucket");
        std::fs::create_dir_all(&root).unwrap();
        let zeros = || (0..CLASSES.len() * OPS.len()).map(|_| AtomicU64::new(0)).collect();
        Arc::new(Self {
            root,
            objects: RwLock::default(),
            seq: AtomicU64::new(0),
            rtt_ms: AtomicU64::new(0),
            down_mbps: AtomicU64::new(0),
            link_free: Mutex::new(Instant::now()),
            count: zeros(),
            bytes: zeros(),
            changed_pages: AtomicU64::new(0),
        })
    }
    fn wait(&self, round_trips: u64) {
        let ms = self.rtt_ms.load(Ordering::Relaxed) * round_trips;
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
    /// Concurrent downloads share the link in 64 KB slices.
    fn download(&self, mut bytes: u64) {
        let mbps = self.down_mbps.load(Ordering::Relaxed);
        while mbps > 0 && bytes > 0 {
            let n = bytes.min(65_536);
            bytes -= n;
            let until = {
                let mut free = self.link_free.lock();
                *free = (*free).max(Instant::now())
                    + Duration::from_secs_f64(n as f64 * 8.0 / (mbps as f64 * 1e6));
                *free
            };
            std::thread::sleep(until.saturating_duration_since(Instant::now()));
        }
    }
    fn rec(&self, key: &str, op: usize, requests: u64, bytes: u64) {
        let i = class_of(key) * OPS.len() + op;
        self.count[i].fetch_add(requests, Ordering::Relaxed);
        self.bytes[i].fetch_add(bytes, Ordering::Relaxed);
    }
    fn reset(&self) {
        self.count.iter().chain(&self.bytes).for_each(|c| c.store(0, Ordering::Relaxed));
        self.changed_pages.store(0, Ordering::Relaxed);
    }
    fn total(&self, op: usize) -> (u64, u64) {
        let sum = |v: &[AtomicU64]| {
            v.iter().skip(op).step_by(OPS.len()).map(|c| c.load(Ordering::Relaxed)).sum()
        };
        (sum(&self.count), sum(&self.bytes))
    }
    fn requests(&self) -> u64 {
        (0..OPS.len()).map(|o| self.total(o).0).sum()
    }
    fn report(&self) -> Value {
        let mut out = serde_json::Map::new();
        for (c, class) in CLASSES.iter().enumerate() {
            for (o, op) in OPS.iter().enumerate() {
                let i = c * OPS.len() + o;
                let n = self.count[i].load(Ordering::Relaxed);
                if n > 0 {
                    let b = self.bytes[i].load(Ordering::Relaxed);
                    out.insert(format!("{class}.{op}"), json!([n, mb(b)]));
                }
            }
        }
        Value::Object(out)
    }
    fn stored(&self) -> Value {
        let mut m: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        for (k, (b, _)) in self.objects.read().iter() {
            let e = m.entry(CLASSES[class_of(k)]).or_default();
            *e = (e.0 + 1, e.1 + b.len());
        }
        let total: u64 = m.values().map(|v| v.1).sum();
        let mut out: serde_json::Map<String, Value> =
            m.into_iter().map(|(k, (n, b))| (k.into(), json!([n, mb(b)]))).collect();
        out.insert("total_mb".into(), json!(mb(total)));
        Value::Object(out)
    }
    fn manifest(&self) -> Option<SnapshotManifest> {
        let g = self.objects.read();
        serde_json::from_slice(&g.get("t/db/manifest.json")?.0.read(0, u64::MAX)).ok()
    }
    fn insert(&self, key: &str, body: Vec<u8>) -> String {
        let id = self.seq.fetch_add(1, Ordering::Relaxed);
        let etag = format!("\"{id}\"");
        let stored = if body.len() > 4 * 1024 {
            let p = self.root.join(id.to_string());
            std::fs::write(&p, &body).unwrap();
            Body::Disk(p, body.len() as u64)
        } else {
            Body::Mem(body.into())
        };
        let old = self.objects.write().insert(key.into(), (stored, etag.clone()));
        if let Some((Body::Disk(p, _), _)) = old {
            let _ = std::fs::remove_file(p);
        }
        etag
    }
    fn upload(&self, key: &str, body: &[u8]) {
        self.wait(1);
        self.rec(key, 1, 1, body.len() as u64);
        if class_of(key) == 0
            && let Ok(h) = LtxHeader::decode(body)
            && h.min_txid == h.max_txid
            && !h.is_chunk_commit()
        {
            self.changed_pages.fetch_add(u64::from(h.page_count), Ordering::Relaxed);
        }
    }
    fn fetch(&self, key: &str, start: u64, end: u64) -> Result<(Bytes, String), S3Error> {
        self.wait(1);
        let got = self.objects.read().get(key).map(|(b, e)| (b.read(start, end), e.clone()));
        let n = got.as_ref().map_or(0, |(b, _)| b.len() as u64);
        self.download(n);
        self.rec(key, 0, 1, n);
        got.ok_or_else(|| S3Error::NotFound(key.into()))
    }
}

impl Drop for Bucket {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.fetch(key, 0, u64::MAX).map(|(body, etag)| ObjectData { body, etag })
    }
    fn get_object_if_none_match(&self, key: &str, etag: &str) -> Result<Option<ObjectData>, S3Error> {
        if self.objects.read().get(key).is_some_and(|(_, e)| e == etag) {
            self.wait(1);
            self.rec(key, 4, 1, 0);
            return Ok(None);
        }
        self.get_object(key).map(Some)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.fetch(key, start, end + 1).map(|(b, _)| b)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.upload(key, &body);
        Ok(self.insert(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.upload(key, &body);
        if self.objects.read().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.insert(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.upload(key, &body);
        if self.objects.read().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.insert(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.delete_objects(&[key.to_string()])
    }
    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        for batch in keys.chunks(1_000) {
            self.wait(1);
            self.rec(&batch[0], 3, 1, 0);
            for k in batch {
                if let Some((Body::Disk(p, _), _)) = self.objects.write().remove(k) {
                    let _ = std::fs::remove_file(p);
                }
            }
        }
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    fn list_prefix_after(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ListedObject>, S3Error> {
        let out: Vec<ListedObject> = self
            .objects
            .read()
            .range(after.unwrap_or(prefix).to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .filter(|(k, _)| after.is_none_or(|a| k.as_str() > a))
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len(), etag: e.clone() })
            .collect();
        let pages = (out.len() as u64).div_ceil(1_000).max(1);
        self.wait(pages);
        self.rec(prefix, 2, pages, 0);
        Ok(out)
    }
    fn list_prefix_first_page(&self, prefix: &str) -> Result<(Vec<ListedObject>, bool), S3Error> {
        let mut out: Vec<ListedObject> = self
            .objects
            .read()
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .take(1_001)
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len(), etag: e.clone() })
            .collect();
        self.wait(1);
        self.rec(prefix, 2, 1, 0);
        let more = out.len() > 1_000;
        out.truncate(1_000);
        Ok((out, more))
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

struct Args(HashMap<String, String>);

impl Args {
    fn num<T: std::str::FromStr>(&self, k: &str, default: T) -> T {
        self.0.get(k).and_then(|v| v.parse().ok()).unwrap_or(default)
    }
    fn text(&self, k: &str, default: &str) -> String {
        self.0.get(k).cloned().unwrap_or_else(|| default.into())
    }
}

fn mb(bytes: u64) -> f64 {
    (bytes as f64 / 1e3).round() / 1e3
}

fn tmp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("compaction-bench-{}-{name}", uuid::Uuid::new_v4()))
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// About `size_mb` of 1 KB rows of random text. Returns the row count.
fn make_db(path: &Path, size_mb: u64) -> i64 {
    let c = Connection::open(path).unwrap();
    c.execute_batch(
        "PRAGMA page_size=4096; PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
         CREATE TABLE items (id INTEGER PRIMARY KEY, cnt INTEGER NOT NULL, body TEXT NOT NULL);
         BEGIN",
    )
    .unwrap();
    let rows = (size_mb * 1024 * 1024 / 1365).max(16) as i64;
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut st = c.prepare("INSERT INTO items VALUES (?1, 0, ?2)").unwrap();
    for id in 1..=rows {
        let body: String = (0..77).map(|_| format!("{:016x}", rng.next())).collect();
        st.execute(params![id, body]).unwrap();
    }
    c.execute_batch("COMMIT").unwrap();
    rows
}

struct Load {
    pattern: String,
    rows: i64,
    next_id: i64,
    rng: Rng,
}

impl Load {
    fn new(pattern: &str, rows: i64, seed: u64) -> Self {
        Self { pattern: pattern.into(), rows, next_id: rows + 1, rng: Rng(seed | 1) }
    }
    fn step(&mut self, c: &Connection) -> rusqlite::Result<usize> {
        let r = self.rng.next();
        if self.pattern == "insert" {
            self.next_id += 1;
            let body = format!("{r:016x}").repeat(20);
            return c
                .prepare_cached("INSERT INTO items VALUES (?1, 0, ?2)")?
                .execute(params![self.next_id - 1, body]);
        }
        let id = match self.pattern.as_str() {
            "hot" => self.rows / 2 + (r % 100) as i64,
            _ => (r % self.rows as u64) as i64 + 1,
        };
        c.prepare_cached("UPDATE items SET cnt = cnt + 1 WHERE id = ?1")?.execute([id])
    }
}

fn opts(a: &Args) -> S3VfsOptions {
    let mut o = S3VfsOptions::new("t/db");
    o.sync_mode = SyncMode::Strict;
    o.compact_every_txids = a.num("every", 16);
    o.shared_ram_cache = Some(SharedRamCache::new(a.num("ram_mb", 64usize) << 20));
    o
}

/// The longest time this process went without running, so a frozen machine shows in the result.
fn watch_pauses() -> Arc<AtomicU64> {
    let longest = Arc::new(AtomicU64::new(0));
    let out = Arc::clone(&longest);
    std::thread::spawn(move || {
        loop {
            let t = Instant::now();
            std::thread::sleep(Duration::from_millis(10));
            longest.fetch_max(t.elapsed().as_millis() as u64 - 10, Ordering::Relaxed);
        }
    });
    out
}

fn status_mb(field: &str) -> f64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = s.lines().find(|l| l.starts_with(field)).unwrap_or("");
    line.split_whitespace().nth(1).and_then(|v| v.parse::<f64>().ok()).map_or(0.0, |kb| (kb / 1024.0).round())
}

/// Start a new peak and return the memory in use now.
fn reset_peak() -> f64 {
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    status_mb("VmRSS")
}

/// Run the commits and count folds (each new base). Returns RSS before and at its peak, and folds.
fn run_trace(a: &Args, bucket: &Arc<Bucket>) -> (f64, f64, u64) {
    let (kind, pattern) = (a.text("kind", "vfs"), a.text("pattern", "scatter"));
    let commits: u64 = a.num("commits", 160);
    let path = tmp("seed.db");
    let rows = make_db(&path, a.num("size_mb", 100));
    let mut load = Load::new(&pattern, rows, a.num("seed", 88_172_645_463_325_252));
    let (mut folds, mut base) = (0, None);
    let before;
    let mut folded = |bucket: &Bucket| {
        let now = bucket.manifest().map(|m| m.snapshot_txid);
        folds += u64::from(base.is_some() && now != base);
        base = now;
    };
    if kind == "repl" {
        let c = Connection::open(&path).unwrap();
        c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=0;")
            .unwrap();
        let mut cfg = WalReplicatorConfig::production();
        cfg.compact_every_txids = a.num("every", 64);
        let mut r = WalReplicator::with_config(bucket.clone(), &path, "t/db", None, cfg);
        r.sync_once().unwrap();
        bucket.reset();
        before = reset_peak();
        for _ in 0..commits {
            load.step(&c).unwrap();
            r.sync_once().unwrap();
            while r.is_compacting() {
                std::thread::sleep(Duration::from_micros(200));
            }
            folded(bucket);
        }
    } else {
        let push = PushOptions { integrity_check: PushIntegrityCheck::Quick, ..Default::default() };
        push_sqlite_file_with_options(bucket.clone(), "t/db", &path, push).unwrap();
        let mut o = opts(a);
        o.warmup_mode = WarmupMode::Off;
        let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
        bucket.reset();
        before = reset_peak();
        for _ in 0..commits {
            load.step(db.conn()).unwrap();
            folded(bucket);
        }
    }
    let peak = status_mb("VmHWM");
    for ext in ["", "-wal", "-shm", "-litebucket-pos.json"] {
        let _ = std::fs::remove_file(format!("{}{ext}", path.display()));
    }
    (before, peak, folds)
}

fn trace(a: &Args) -> Value {
    let bucket = Bucket::new();
    let pauses = watch_pauses();
    let t = Instant::now();
    let (rss_before, peak, folds) = run_trace(a, &bucket);
    let commits: i64 = a.num("commits", 160);
    let (up, down) = (bucket.total(1).1, bucket.total(0).1);
    let mut out = json!({
        "mode": "trace", "kind": a.text("kind", "vfs"), "size_mb": a.num("size_mb", 100u64),
        "pattern": a.text("pattern", "scatter"), "commits": commits, "folds": folds,
        "changed_mb": mb(bucket.changed_pages.load(Ordering::Relaxed) * 4096),
        "up_mb": mb(up), "down_mb": mb(down), "requests": bucket.requests(), "stored": bucket.stored(),
        "rss_before_mb": rss_before, "peak_rss_mb": peak, "secs": t.elapsed().as_secs_f64().round(), "longest_pause_ms": pauses.load(Ordering::Relaxed),
        "by_class": bucket.report(),
    });
    let mut o = opts(a);
    o.compact_every_txids = 0;
    let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
    let c = db.conn();
    let check: String = c.query_row("PRAGMA quick_check(1)", [], |r| r.get(0)).unwrap();
    let sum: i64 = c.query_row("SELECT SUM(cnt) FROM items", [], |r| r.get(0)).unwrap();
    let ok = check == "ok" && (a.text("pattern", "") == "insert" || sum == commits);
    out["fresh_handle_ok"] = json!(ok);
    out
}

fn ms(t: Instant) -> f64 {
    (t.elapsed().as_secs_f64() * 1e4).round() / 10.0
}

fn open(a: &Args) -> Value {
    let bucket = Bucket::new();
    run_trace(a, &bucket);
    let rows = a.num("size_mb", 100u64) as i64 * 1024 * 1024 / 1365;
    let tail = bucket.manifest().map_or(0, |m| {
        bucket.objects.read().keys().filter(|k| {
            let hex = k.strip_prefix("t/db/ltx/").and_then(|f| u64::from_str_radix(&f[..16], 16).ok());
            hex.is_some_and(|t| t > m.snapshot_txid)
        }).count()
    });
    bucket.rtt_ms.store(a.num("rtt_ms", 40), Ordering::Relaxed);
    bucket.down_mbps.store(a.num("down_mbps", 500), Ordering::Relaxed);
    let pauses = watch_pauses();
    let mut rng = Rng(777);
    let mut runs = Vec::new();
    for rep in 0..a.num("reps", 5) {
        pauses.store(0, Ordering::Relaxed);
        bucket.reset();
        let mut o = opts(a);
        o.compact_every_txids = 0;
        o.warmup_mode = WarmupMode::parse(&a.text("warmup", "auto")).unwrap();
        let t = Instant::now();
        let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
        let (open_ms, open_requests, open_mb) = (ms(t), bucket.requests(), mb(bucket.total(0).1));
        let mut point = || {
            let id = (rng.next() % rows as u64) as i64 + 1;
            let t = Instant::now();
            let _: i64 = db.conn().query_row("SELECT cnt FROM items WHERE id=?1", [id], |r| r.get(0)).unwrap();
            ms(t)
        };
        let first_read_ms = point();
        let mut points: Vec<f64> = (0..20).map(|_| point()).collect();
        points.sort_by(f64::total_cmp);
        let mut row = json!({"open_ms": open_ms, "open_requests": open_requests, "open_mb": open_mb,
            "first_read_ms": first_read_ms, "point_read_ms_p50": points[10]});
        if rep < a.num("scans", 1) {
            drop(db);
            let mut o = opts(a);
            o.compact_every_txids = 0;
            o.warmup_mode = WarmupMode::parse(&a.text("scan_warmup", "off")).unwrap();
            let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
            bucket.reset();
            let t = Instant::now();
            let _: i64 = db.conn().query_row("SELECT SUM(cnt) FROM items", [], |r| r.get(0)).unwrap();
            row["scan_ms"] = json!(ms(t));
            row["scan_requests"] = json!(bucket.requests());
            row["scan_mb"] = json!(mb(bucket.total(0).1));
        }
        row["longest_pause_ms"] = json!(pauses.load(Ordering::Relaxed));
        runs.push(row);
    }
    json!({"mode": "open", "size_mb": a.num("size_mb", 100u64), "pattern": a.text("pattern", "scatter"),
        "commits": a.num("commits", 160u64), "tail_frames": tail, "rtt_ms": a.num("rtt_ms", 40u64),
        "down_mbps": a.num("down_mbps", 500u64), "stored": bucket.stored(), "runs": runs})
}

fn main() {
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap_or_default();
    let a = Args(args.filter_map(|s| s.split_once('=').map(|(k, v)| (k.into(), v.into()))).collect());
    let out = match mode.as_str() {
        "trace" => trace(&a),
        "open" => open(&a),
        _ => {
            eprintln!("modes: trace, open (see the top of this file)");
            std::process::exit(2);
        }
    };
    println!("{out}");
}
