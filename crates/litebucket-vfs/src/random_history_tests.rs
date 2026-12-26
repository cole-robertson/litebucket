//! 1. Random cleanups of one history: some overlap, some are killed, some deletes fail, and now and then a commit
//!    fails and its upload stays. After each step, no commit may be gone, and a restore gives exactly the commit
//!    it was asked for, or an error.
//! 2. Two or three processes write to one database, and compact in the middle of each other's uploads. Parts of
//!    it are busy for a while and then rest. After each step, a new process has to find every row.
//!
//! The same histories every time. After 20 s only the first ones still run, which found the bugs we had. To look
//! for longer:
//! `FIRST=5000 HISTORIES=100000 SECONDS=600 cargo test --release -p litebucket-vfs --lib random_history`
use super::*;
use crate::ltx::encode_ltx;
use bytes::Bytes;
use litebucket_cas::{ListedObject, ObjectData, S3MetricsSnapshot};
use std::sync::atomic::AtomicU64;

type Objects = BTreeMap<String, (Vec<u8>, String)>;
type Rows = Vec<(i64, String)>;
type Others = Box<dyn FnOnce() + Send>;
const LAST: u64 = 40;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) % n
    }
    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len() as u64) as usize]
    }
}

/// The bucket as one process sees it.
struct Process {
    bucket: Arc<Mutex<Objects>>,
    rng: Mutex<Rng>,
    /// Uploads and deletes until it is killed.
    left: Mutex<u64>,
    /// Of 100 deletes.
    fail: u64,
    /// After that many uploads and deletes, others run.
    others: Mutex<Option<(u64, Others)>>,
}
fn etag(body: &[u8]) -> String {
    let mut hasher = std::hash::DefaultHasher::new();
    std::hash::Hash::hash(body, &mut hasher);
    format!("{:016x}", std::hash::Hasher::finish(&hasher))
}
impl Process {
    fn reads(bucket: &Arc<Mutex<Objects>>) -> Arc<Self> {
        Arc::new(Self { bucket: bucket.clone(), rng: Mutex::new(Rng(1)), left: Mutex::new(u64::MAX), fail: 0, others: Mutex::new(None) })
    }
    fn alive(&self, key: &str, writes: bool) -> Result<(), S3Error> {
        if writes {
            let mut others = self.others.lock();
            let now = others.as_mut().is_some_and(|(after, _)| std::mem::replace(after, after.saturating_sub(1)) == 0);
            let run = if now { others.take() } else { None };
            drop(others);
            run.into_iter().for_each(|(_, others)| others());
            let mut left = self.left.lock();
            if *left > 0 {
                *left -= 1;
                return Ok(());
            }
        } else if *self.left.lock() > 0 {
            return Ok(());
        }
        Err(S3Error::Status { status: 503, key: key.into(), body: "killed".into() })
    }
}
impl BlockingObjectStore for Process {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.alive(key, false)?;
        let objects = self.bucket.lock();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.alive(key, true)?;
        let etag = etag(&body);
        self.bucket.lock().insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.alive(key, true)?;
        let mut objects = self.bucket.lock();
        if objects.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = etag(&body);
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, before: &str) -> Result<String, S3Error> {
        self.alive(key, true)?;
        let mut objects = self.bucket.lock();
        if objects.get(key).is_none_or(|(_, etag)| etag != before) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = etag(&body);
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.alive(key, true)?;
        if self.rng.lock().below(100) < self.fail {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "SlowDown".into() });
        }
        self.bucket.lock().remove(key);
        Ok(())
    }
    /// As S3 does it: in any order, and some can fail.
    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        let mut keys = keys.to_vec();
        keys.sort();
        (1..keys.len()).rev().for_each(|i| keys.swap(i, self.rng.lock().below(i as u64 + 1) as usize));
        let mut done = Ok(());
        for key in &keys {
            done = self.delete_object(key).and(done);
        }
        done
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.alive(prefix, false)?;
        let objects = self.bucket.lock();
        let there = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(there.map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        unimplemented!()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        false
    }
}

struct History {
    /// Each commit as its own upload.
    uploads: Objects,
    manifest: SnapshotManifest,
    versions: BTreeMap<u64, Rows>,
}
impl History {
    fn new() -> Self {
        let bucket = Arc::default();
        let store = Process::reads(&bucket);
        let db = S3SqliteDb::open_with_store(store, S3VfsOptions::new("f")).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
        let mut versions = BTreeMap::from([(1, Vec::new())]);
        for n in 2..=LAST {
            // Scattered over many pages, and now and then fewer of them.
            let sql = match n % 9 {
                8 => format!("DELETE FROM t WHERE id % 7 = {}", n % 7),
                _ => format!(
                    "WITH RECURSIVE s(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM s WHERE k < 6)
                     INSERT OR REPLACE INTO t SELECT k * 40 + {n} % 12, printf('%0300d', {n} * 100 + k) FROM s"
                ),
            };
            db.conn().execute_batch(&sql).unwrap();
            assert_eq!(db.current_txid(), n);
            versions.insert(n, rows(db.conn()).unwrap());
        }
        let manifest = db.compact().unwrap();
        let uploads = bucket.lock().clone();
        Self { uploads, manifest, versions }
    }

    /// An upload of the commit `of` with another number and time.
    fn upload(&self, of: u64, txid: u64, at: i64) -> (String, (Vec<u8>, String)) {
        let (hdr, pages) = decode_ltx_pages_with_key(&self.uploads[&key(of)].0, None).unwrap();
        let pages: BTreeMap<u32, Vec<u8>> = pages.into_iter().collect();
        let body = encode_ltx(hdr.flags, hdr.page_size, hdr.commit_pages, txid, txid, at, &pages).unwrap();
        let etag = etag(&body);
        (key(txid), (body, etag))
    }
}
fn key(txid: u64) -> String {
    format!("f/ltx/{txid:016x}.ltx")
}
fn rows(conn: &rusqlite::Connection) -> rusqlite::Result<Rows> {
    let ok: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    assert_eq!(ok, "ok");
    conn.prepare("SELECT id, v FROM t ORDER BY id")?.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()
}
fn spans(bucket: &Mutex<Objects>) -> Vec<(u64, u64)> {
    let objects = bucket.lock();
    let uploads = objects.iter().filter(|(key, _)| key.starts_with("f/ltx/"));
    uploads.map(|(_, (body, _))| LtxHeader::decode(body).unwrap()).map(|hdr| (hdr.min_txid, hdr.max_txid)).collect()
}

/// A commit that fails: its upload stays, at a number that merging has freed.
fn failed_commit(history: &History, times: &[i64], bucket: &Mutex<Objects>, rng: &mut Rng) -> Option<String> {
    let merged: Vec<_> = spans(bucket).into_iter().filter(|(first, last)| first < last).collect();
    let (first, last) = *merged.get(rng.below(merged.len().max(1) as u64) as usize)?;
    let txid = first + rng.below(last - first + 1);
    // Its own time, or that of the commit it lost to, if it was sent for the second time.
    let at = times[txid as usize] + rng.pick(&[0, 700_000, 20 * 3_600_000]);
    let (key, upload) = history.upload(2 + rng.below(LAST - 2), txid, at);
    let mut objects = bucket.lock();
    if objects.contains_key(&key) {
        return None;
    }
    objects.insert(key, upload);
    Some(format!("the upload of a failed commit stays at {txid}"))
}

fn cleanup(history: &Arc<History>, bucket: &Arc<Mutex<Objects>>, rng: &mut Rng, log: &Arc<Mutex<Vec<String>>>, alone: bool) {
    let config = RollupConfig {
        l1_window: rng.pick(&[2, 3, 5, 64]),
        l1_bucket_secs: 300,
        l1_min_age_secs: 300,
        l2_window: rng.pick(&[0, 2, 3, 16, 16]),
        l2_bucket_secs: 3_600,
        l2_min_age_secs: 3_600,
        ..rollup_settings()
    };
    let cutoff = 3 + rng.below(LAST - 3);
    let left = if rng.below(2) == 0 { rng.below(14) } else { u64::MAX };
    let fail = rng.pick(&[0, 0, 0, 30, 70]);
    let mut others = None;
    let mut then = String::new();
    if alone && rng.below(2) == 0 {
        let after = rng.below(10);
        then = format!(", and after {after} of them the next one or two run");
        let (history, bucket, log, mut rng) = (history.clone(), bucket.clone(), log.clone(), Rng(rng.below(u64::MAX) | 1));
        let run = move || (0..1 + rng.below(2)).for_each(|_| cleanup(&history, &bucket, &mut rng, &log, false));
        others = Some((after, Box::new(run) as Others));
    }
    let killed = if left == u64::MAX { "not killed".into() } else { format!("killed after {left} uploads and deletes") };
    log.lock().push(format!(
        "cleanup up to {cutoff}, merges {} and {}, {killed}, {fail}% of deletes fail{then}",
        config.l1_window, config.l2_window
    ));
    let rng = Mutex::new(Rng(rng.below(u64::MAX) | 1));
    let store: Arc<dyn BlockingObjectStore> =
        Arc::new(Process { bucket: bucket.clone(), rng, left: Mutex::new(left), fail, others: Mutex::new(others) });
    let _ = gc_and_rollup_ltx_history_with_config(
        &store, "f/ltx/", "f/snapshots/", &history.manifest, Some(&[]), cutoff, 7 * 86_400, None, false, false, config,
    );
}

/// What is wrong, if anything is.
fn check(history: &History, bucket: &Arc<Mutex<Objects>>, rng: &mut Rng) -> Result<(), String> {
    let spans = spans(bucket);
    if let Some(gone) = (1..=LAST).find(|t| !spans.iter().any(|(first, last)| first <= t && t <= last)) {
        return Err(format!("txid {gone} is gone"));
    }
    let store = Process::reads(bucket);
    let points: Vec<u64> =
        crate::ops::list_ltx_history_with_store(store.clone(), "f").map_err(|e| e.to_string())?.iter().map(|p| p.txid).collect();
    for txid in [rng.pick(&points), 1 + rng.below(LAST + 1)] {
        let opts = S3VfsOptions { pin_txid: Some(txid), ..S3VfsOptions::new("f") };
        match S3SqliteDb::open_with_store(store.clone(), opts) {
            Ok(db) if rows(db.conn()).ok().as_ref() != history.versions.get(&txid) => return Err(format!("txid {txid} gives other rows")),
            Err(e) if points.contains(&txid) => return Err(format!("txid {txid} is listed, but: {e}")),
            _ => {}
        }
    }
    Ok(())
}

fn env(name: &str, or: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or)
}
/// Side by side, until all are done or the time is up. The first `at_least` always run.
fn run_histories(name: &str, at_least: u64, histories: u64, run: impl Fn(u64) + Sync) {
    let (first, histories) = (env("FIRST", 1), env("HISTORIES", histories));
    let begun = Instant::now();
    let until = begun + Duration::from_secs(env("SECONDS", 20));
    let (next, done) = (AtomicU64::new(first), AtomicU64::new(0));
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(4, |n| n.get()) {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::SeqCst);
                    if seed >= first + histories || seed >= first + at_least && Instant::now() > until {
                        break;
                    }
                    run(seed);
                    if done.fetch_add(1, Ordering::SeqCst) + 1 == at_least {
                        say(&format!("{name}: the first {at_least} histories took {:.1?}", begun.elapsed()));
                    }
                }
            });
        }
    });
    say(&format!("{name}: {} of {histories} histories in {:.1?}", done.load(Ordering::SeqCst), begun.elapsed()));
}
/// Into the log also if the test is green, so that one can see how far a slow machine gets.
fn say(line: &str) {
    let _ = std::io::Write::write_all(&mut std::io::stderr(), format!("{line}\n").as_bytes());
}

#[test]
fn random_cleanups_lose_no_commit_and_change_no_point_in_time() {
    let history = Arc::new(History::new());
    run_histories("random cleanups", 100, 1_000, |seed| {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        // Quiet and busy times: from several commits in five minutes to one an hour. All of it two days ago.
        let mut at = (Utc::now().timestamp_millis() / 3_600_000 - 48) * 3_600_000;
        let mut times = vec![at];
        let mut objects = history.uploads.clone();
        for txid in 1..=LAST {
            let most = rng.pick(&[70_000, 70_000, 70_000, 400_000, 400_000, 3_000_000]);
            at += rng.below(most) as i64;
            times.push(at);
            objects.extend([history.upload(txid, txid, at)]);
        }
        let bucket = Arc::new(Mutex::new(objects));
        let log = Arc::new(Mutex::new(Vec::new()));
        for _ in 0..1 + rng.below(6) {
            if seed.is_multiple_of(2) && rng.below(3) == 0 {
                let did = failed_commit(&history, &times, &bucket, &mut rng);
                log.lock().extend(did);
            }
            cleanup(&history, &bucket, &mut rng, &log, true);
            if let Err(e) = check(&history, &bucket, &mut rng) {
                panic!("history {seed}: {e}\n  {}\n  left: {:?}", log.lock().join("\n  "), spans(&bucket));
            }
        }
    });
}

/// Only 8 commits are kept, so that a part that rests soon has pieces that cleanup may delete.
#[test]
fn random_compactions_keep_the_current_version_whole() {
    const ROWS: usize = 70; // about one on each page, so five chunks
    let read = |db: &S3SqliteDb| -> rusqlite::Result<Vec<i64>> {
        db.conn().prepare("SELECT n FROM t ORDER BY id")?.query_map([], |r| r.get(0))?.collect()
    };
    run_histories("random compactions", 40, 60, |seed| {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let bucket = Arc::default();
        let open = || {
            let store = Process::reads(&bucket);
            let opts = S3VfsOptions {
                snapshot_chunk_pages: 16,
                compact_every_txids: 0,
                retain_txids: 8,
                refresh_interval_ms: 0,
                auto_refresh_on_lock: true,
                write_lease: false,
                ..S3VfsOptions::new("f")
            };
            (store.clone(), Arc::new(Mutex::new(S3SqliteDb::open_with_store(store, opts).unwrap())))
        };
        let first = open();
        first.1.lock().conn().execute_batch(&format!(
            "BEGIN; CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, body TEXT);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {ROWS})
             INSERT INTO t SELECT i, 0, hex(zeroblob(1800)) FROM s; COMMIT"
        )).unwrap();
        let mut all = vec![first, open()];
        all.extend((rng.below(3) == 0).then(open));
        let (mut want, mut busy) = (vec![0i64; ROWS], 0);
        let mut log = Vec::new();
        for _ in 0..30 {
            // Everybody follows, or they would load the database anew and know everything again.
            all.iter().for_each(|(_, db)| drop(read(&db.lock())));
            let who = rng.below(all.len() as u64) as usize;
            let (store, db) = &all[who];
            let mut then = String::new();
            if rng.below(2) == 0 {
                let after = rng.below(12);
                let others: Vec<_> = (0..1 + rng.below(2)).map(|_| (who + 1 + rng.below(all.len() as u64 - 1) as usize) % all.len()).collect();
                then = format!(", and after {after} uploads {others:?} compact");
                let others: Vec<_> = others.into_iter().map(|i| all[i].1.clone()).collect();
                let run = move || others.iter().for_each(|db| drop(db.lock().compact_and_gc()));
                *store.others.lock() = Some((after, Box::new(run)));
            }
            if rng.below(3) == 0 {
                busy = rng.below(5) as usize * 14;
            }
            let commits = 1 + rng.below(6);
            let large = rng.below(6) == 0;
            for i in 0..commits {
                // A commit of more than 16 pages is larger than a chunk.
                let one = busy + rng.below(14) as usize;
                let rows = if large && i == 0 { let from = rng.below(40) as usize; from..from + 25 } else { one..one + 1 };
                let sql = format!("UPDATE t SET n = n + 1 WHERE id BETWEEN {} AND {}", rows.start + 1, rows.end);
                // It can fail if another process has cleaned up pages that it needs. Then nothing may have changed.
                if db.lock().conn().execute_batch(&sql).is_ok() {
                    want[rows].iter_mut().for_each(|n| *n += 1);
                }
            }
            let compacts = rng.below(2) == 0;
            if compacts {
                let _ = db.lock().compact_and_gc();
            }
            *store.others.lock() = None;
            log.push(format!("{who}: {commits} commits{}{}{then}", if large { ", one is large" } else { "" }, if compacts { ", compacts" } else { "" }));
            let now = open();
            match read(&now.1.lock()) {
                Ok(rows) if rows == want => {}
                Ok(_) => panic!("history {seed}: a new process has other rows\n  {}", log.join("\n  ")),
                Err(e) => panic!("history {seed}: a new process can't read the database: {e}\n  {}", log.join("\n  ")),
            }
        }
    });
}
