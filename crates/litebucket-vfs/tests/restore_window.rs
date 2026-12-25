//! Every point inside the retention window can be restored, byte for byte, however old the database is.
//!
//! After each commit the tests keep a copy of the whole database file. Later they restore the points one
//! by one and compare every byte. Time passes by moving the timestamps in the bucket back.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::ltx::{LTX_HEADER_SIZE, LtxHeader};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_keys,
    pull_sqlite_file_with_store_opts, restore_in_place_with_store, shred_prefix_with_store,
};
use parking_lot::Mutex;
use rusqlite::Connection;

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

// ---------------------------------------------------------------- the bucket

type Objects = BTreeMap<String, (Vec<u8>, String)>;
type Hook = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

/// An in-memory bucket that counts requests and can refuse them.
#[derive(Default)]
struct Bucket {
    objects: Mutex<Objects>,
    etags: AtomicU64,
    reads: AtomicU64,
    lists: AtomicU64,
    writes: AtomicU64,
    /// Reads by kind of object.
    kinds: Mutex<BTreeMap<&'static str, u64>>,
    /// Called with ("read" | "write", key) before a request. `false` makes the request fail.
    hook: Mutex<Option<Hook>>,
    parallel: AtomicBool,
    latency_us: AtomicU64,
}

impl Bucket {
    fn fork(&self) -> Arc<Self> {
        let copy = Self::default();
        *copy.objects.lock() = self.objects.lock().clone();
        copy.etags.store(self.etags.load(Relaxed), Relaxed);
        Arc::new(copy)
    }

    fn allow(&self, kind: &str, key: &str) -> Result<(), S3Error> {
        if kind == "read" && !key.ends_with('/') {
            let of = |part: &str| key.contains(part);
            let kind = match () {
                _ if of("-l1-") => "merged (5 min)",
                _ if of("-l2-") => "merged (1 h)",
                _ if of("/ltx/") => "commits",
                _ if of("/base-") => "bases",
                _ if of("/snapshots/") => "chunks",
                _ => "other",
            };
            *self.kinds.lock().entry(kind).or_default() += 1;
        }
        let latency = self.latency_us.load(Relaxed);
        if latency > 0 {
            std::thread::sleep(Duration::from_micros(latency));
        }
        // Not while holding the lock: the hook can make requests of its own.
        let hook = self.hook.lock().clone();
        match hook {
            Some(hook) if !hook(kind, key) => {
                Err(S3Error::Status { status: 503, key: key.into(), body: "SlowDown".into() })
            }
            _ => Ok(()),
        }
    }

    fn put(&self, g: &mut Objects, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, Relaxed));
        g.insert(key.into(), (body, etag.clone()));
        etag
    }

    fn keys(&self, prefix: &str) -> Vec<String> {
        self.objects.lock().keys().filter(|k| k.starts_with(prefix)).cloned().collect()
    }

    fn bytes(&self) -> usize {
        self.objects.lock().values().map(|(b, _)| b.len()).sum()
    }

    /// `ms` go by: everything in the bucket gets that much older.
    fn age(&self, ms: i64) {
        for (key, (body, _)) in self.objects.lock().iter_mut() {
            if key.ends_with(".ltx") {
                let mut hdr = LtxHeader::decode(body).unwrap();
                hdr.timestamp_ms -= ms;
                body[..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
            }
        }
    }

    /// `(min_txid, max_txid)` of everything in `ltx/`.
    fn frames(&self, prefix: &str) -> Vec<(u64, u64)> {
        let g = self.objects.lock();
        let ltx = format!("{prefix}/ltx/");
        let hits = g.range(ltx.clone()..).take_while(|(k, _)| k.starts_with(&ltx));
        hits.map(|(_, (b, _))| LtxHeader::decode(b).unwrap()).map(|h| (h.min_txid, h.max_txid)).collect()
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn supports_parallel_io(&self) -> bool {
        self.parallel.load(Relaxed)
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.allow("read", key)?;
        self.reads.fetch_add(1, Relaxed);
        match self.objects.lock().get(key) {
            Some((b, e)) => Ok(ObjectData { body: Bytes::copy_from_slice(b), etag: e.clone() }),
            None => Err(S3Error::NotFound(key.into())),
        }
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.allow("read", key)?;
        self.reads.fetch_add(1, Relaxed);
        let g = self.objects.lock();
        let (b, _) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        let end = (end as usize + 1).min(b.len());
        Ok(Bytes::copy_from_slice(&b[(start as usize).min(end)..end]))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.allow("write", key)?;
        self.writes.fetch_add(1, Relaxed);
        Ok(self.put(&mut self.objects.lock(), key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.allow("write", key)?;
        self.writes.fetch_add(1, Relaxed);
        let mut g = self.objects.lock();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(&mut g, key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.allow("write", key)?;
        self.writes.fetch_add(1, Relaxed);
        let mut g = self.objects.lock();
        if g.get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(&mut g, key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.allow("write", key)?;
        self.writes.fetch_add(1, Relaxed);
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.allow("read", prefix)?;
        self.lists.fetch_add(1, Relaxed);
        let g = self.objects.lock();
        let hits = g.range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix));
        Ok(hits.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn reset_metrics(&self) {}
}

// ---------------------------------------------------------------- the writer and its saved copies

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

/// The file that a restore of `txid` (`None`: the newest state) gives. The restore itself runs SQLite's
/// integrity check.
fn restore(
    s: &Arc<Bucket>,
    prefix: &str,
    txid: Option<u64>,
    key: Option<&EncryptionKey>,
) -> Result<(u64, Vec<u8>), String> {
    let out = std::env::temp_dir().join(format!("lb-restore-window-{}.sqlite3", uuid::Uuid::new_v4()));
    let store: Arc<dyn BlockingObjectStore> = s.clone();
    let rep = pull_sqlite_file_with_store_opts(store, prefix, &out, txid, key.cloned()).map_err(|e| e.to_string())?;
    assert_eq!(rep.integrity_check, "ok");
    let file = std::fs::read(&out).unwrap();
    std::fs::remove_file(&out).unwrap();
    Ok((rep.txid, file))
}

struct App {
    s: Arc<Bucket>,
    opts: S3VfsOptions,
    db: S3SqliteDb,
    /// txid -> (the database file, how long ago it was committed)
    saved: BTreeMap<u64, (Vec<u8>, i64)>,
}

fn open(s: &Arc<Bucket>, opts: &S3VfsOptions) -> S3SqliteDb {
    S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap()
}

impl App {
    /// `pages` pages of rows that nothing changes unless a test does.
    fn new(opts: S3VfsOptions, pages: u32) -> Self {
        let s = Arc::new(Bucket::default());
        let db = open(&s, &opts);
        let mut app = Self { s, opts, db, saved: BTreeMap::new() };
        app.commit(&format!(
            "BEGIN;
             CREATE TABLE cold (id INTEGER PRIMARY KEY, body TEXT);
             CREATE TABLE hot (id INTEGER PRIMARY KEY, body TEXT);
             CREATE INDEX hot_body ON hot (body);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {})
               INSERT INTO cold SELECT i, printf('%0900d', i) FROM n;
             COMMIT;",
            pages * 4
        ));
        app
    }

    fn head(&self) -> u64 {
        *self.saved.last_key_value().unwrap().0
    }

    /// Run `sql` as one commit and save a copy of the database file.
    fn commit(&mut self, sql: &str) {
        if let Err(e) = self.db.conn().execute_batch(sql) {
            // A server whose snapshot was cleaned up by another one can fail a commit. It starts again.
            println!("  reopening after: {e}");
            self.db = open(&self.s, &self.opts);
            self.db.conn().execute_batch(sql).unwrap();
        }
        if self.opts.async_compact {
            // Let the compaction in the background finish: `age` rewrites objects under it.
            quiet(&self.s);
        }
        let newest = || restore(&self.s, &self.opts.prefix, None, self.opts.encryption_key.as_ref());
        // A reader can lose a race against cleanup. It gets an error, and tries again.
        let (txid, file) = newest().or_else(|_| {
            std::thread::sleep(Duration::from_millis(300));
            newest()
        }).unwrap();
        assert_eq!(txid, self.db.current_txid());
        let rows = |c: &Connection| -> (i64, i64, Option<String>) {
            c.query_row("SELECT (SELECT count(*) FROM cold), count(*), max(body) FROM hot", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap()
        };
        let out = std::env::temp_dir().join(format!("lb-restore-window-{}.sqlite3", uuid::Uuid::new_v4()));
        std::fs::write(&out, &file).unwrap();
        assert_eq!(rows(&Connection::open(&out).unwrap()), rows(self.db.conn()));
        std::fs::remove_file(&out).unwrap();
        self.saved.insert(txid, (file, 0));
    }

    fn small(&mut self, i: u64) {
        self.commit(&format!("INSERT OR REPLACE INTO hot VALUES ({}, 'row {i} {}')", i % 40, "x".repeat(i as usize % 90)));
    }

    fn age(&mut self, ms: i64) {
        self.s.age(ms);
        self.saved.values_mut().for_each(|(_, age)| *age += ms);
    }

    /// The oldest point that the retention settings promise.
    fn window_start(&self) -> u64 {
        let by_count = self.head().saturating_sub(self.opts.retain_txids) + 1;
        if self.opts.retain_duration_secs == 0 {
            return by_count;
        }
        // What the database looked like when the window began.
        let window = self.opts.retain_duration_secs as i64 * 1000;
        let by_time = self.saved.iter().rev().find(|(_, (_, age))| *age > window).map_or(1, |(t, _)| *t);
        by_time.min(by_count)
    }

    /// Restore every point there is or was. Each is exact or refused, and none in the window is refused,
    /// except those that were merged into a later one on purpose. Returns how many were restored.
    fn check(&self, s: &Arc<Bucket>, only: impl Fn(u64) -> bool) -> (usize, usize) {
        if std::env::var_os("LITEBUCKET_TEST_ONLY_REPORT").is_some() {
            return (0, 0);
        }
        let start = self.window_start();
        let frames = s.frames(&self.opts.prefix);
        let (mut inside, mut outside) = (0, 0);
        let mut refused = Vec::new();
        for (&t, (file, _)) in self.saved.iter().filter(|(t, _)| only(**t)) {
            match restore(s, &self.opts.prefix, Some(t), self.opts.encryption_key.as_ref()) {
                Ok((txid, got)) => {
                    assert_eq!(txid, t, "another point than asked for");
                    assert!(got == *file, "txid {t}: not the bytes that were committed");
                    if t >= start { inside += 1 } else { outside += 1 }
                }
                Err(e) if t >= start => {
                    let merged = frames.iter().any(|&(min, max)| min <= t && t < max);
                    if !merged || frames.iter().any(|&(_, max)| max == t) {
                        refused.push(format!("txid {t}: {e}"));
                    }
                }
                Err(_) => {}
            }
        }
        let n = refused.len();
        refused.truncate(3);
        assert!(n == 0, "{n} points in the window {start}..={} refused, {inside} restored: {refused:#?}", self.head());
        assert!(inside > 0);
        (inside, outside)
    }

    fn check_all(&self) -> (usize, usize) {
        self.check(&self.s, |_| true)
    }

    /// The history gets shorter: the first commit and what only it needed are gone.
    fn assert_history_was_cut(&self) {
        let first = self.s.frames(&self.opts.prefix).iter().map(|f| f.0).min().unwrap();
        assert!(first > 1, "the first commit should have expired");
        assert!(first <= self.window_start());
    }
}

/// A server with seven days of history that compacts every 32 commits, as with `LITEBUCKET_RETAIN_HOURS`.
fn seven_days(chunk_pages: u32) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new("app");
    opts.compact_every_txids = 32;
    opts.retain_duration_secs = 7 * 86_400;
    opts.snapshot_chunk_pages = chunk_pages;
    opts
}

fn key() -> EncryptionKey {
    EncryptionKey::from_bytes([7; 32])
}

// ---------------------------------------------------------------- restores across the window

/// Twelve days of commits, checked at several ages. Every 40th commit changes rows that were left alone
/// for long, so that chunks older than the window are replaced.
fn twelve_days(opts: S3VfsOptions, pages: u32) {
    let mut app = App::new(opts, pages);
    let commits: u64 = 12 * 24;
    for i in 1..=commits {
        if i.is_multiple_of(40) {
            app.commit(&format!("UPDATE cold SET body = 'changed' || body WHERE id = {}", (i / 40) * 53 % (pages as u64 * 4)));
        } else {
            app.small(i);
        }
        // Two close together, so that some are merged.
        app.age(if i % 2 == 0 { HOUR / 6 } else { 2 * HOUR - HOUR / 6 });
        if i > 200 && i.is_multiple_of(29) {
            app.check(&app.s, |t| t % 5 == i % 5 || t + 3 > i);
        }
    }
    let (inside, _) = app.check_all();
    assert!(inside > 80, "{inside}");
    app.assert_history_was_cut();
}

#[test]
fn one_chunk_database_after_the_first_commit_expired() {
    twelve_days(seven_days(4096), 8);
}

#[test]
fn multi_chunk_database_after_the_first_commit_expired() {
    twelve_days(seven_days(16), 150);
}

#[test]
fn encrypted_database_after_the_first_commit_expired() {
    let mut opts = seven_days(16);
    opts.encryption_key = Some(key());
    twelve_days(opts, 60);
}

/// The default without hours: the last 32 commits.
#[test]
fn window_by_number_of_commits() {
    let mut opts = S3VfsOptions::new("app");
    opts.compact_every_txids = 16;
    opts.snapshot_chunk_pages = 16;
    let mut app = App::new(opts, 60);
    for i in 1..=140 {
        app.small(i);
        if i > 60 && i.is_multiple_of(7) {
            app.check(&app.s, |t| t + 34 > i);
        }
    }
    app.check_all();
    app.assert_history_was_cut();
}

/// Cause B on its own: a chunk that did not change for longer than the window, and is replaced today.
#[test]
fn a_chunk_unchanged_for_longer_than_the_window_and_then_replaced() {
    let mut app = App::new(seven_days(16), 100);
    for i in 1..=100 {
        app.small(i);
    }
    app.age(20 * DAY);
    for i in 101..=140 {
        app.small(i);
        app.age(HOUR);
    }
    let yesterday = app.head();
    app.age(DAY);
    // Every chunk is replaced. The old ones are weeks old, and only a day out of use.
    app.commit("UPDATE cold SET body = 'new' || body");
    for i in 141..=220 {
        app.small(i);
    }
    app.check_all();
    let (_, file) = restore(&app.s, "app", Some(yesterday), None).unwrap();
    assert!(file == app.saved[&yesterday].0);

    // `restore` puts that state back as a new commit.
    restore_in_place_with_store(app.s.clone(), "app", yesterday, None).unwrap();
    let old: i64 = open(&app.s, &app.opts)
        .conn()
        .query_row("SELECT count(*) FROM cold WHERE body LIKE 'new%'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(old, 0);

    // And after the window they go.
    let old_chunk = |s: &Bucket| s.keys("app/snapshots/c").iter().filter(|k| k.contains("-0000000000000001-")).count();
    assert!(old_chunk(&app.s) > 0);
    drop(app.db);
    app.db = open(&app.s, &app.opts);
    app.age(8 * DAY);
    app.saved.clear();
    for i in 0..70 {
        app.small(i);
    }
    app.age(8 * DAY);
    for i in 0..70 {
        app.small(i);
    }
    assert_eq!(old_chunk(&app.s), 0, "nothing needs them any more");
}

/// Points that are gone are refused with an error that says so, and so is one that never was.
#[test]
fn points_that_cannot_be_restored_are_refused() {
    let mut app = App::new(seven_days(16), 40);
    for i in 1..=200 {
        app.small(i);
        app.age(2 * HOUR);
    }
    let refused = |s: &Arc<Bucket>, t| restore(s, "app", Some(t), None).map(|r| r.0).unwrap_err();
    assert!(refused(&app.s, 3).contains("already garbage-collected"));
    assert!(refused(&app.s, app.head() + 1).contains("cannot be restored"));

    // Whatever single object goes missing: a restore is exact or an error.
    let points: Vec<u64> = (app.window_start()..=app.head()).step_by(11).collect();
    let keys = app.s.keys("app/");
    for lost in keys.iter().step_by(keys.len() / 60 + 1) {
        let s = app.s.fork();
        s.objects.lock().remove(lost);
        for t in &points {
            if let Ok((txid, file)) = restore(&s, "app", Some(*t), None) {
                assert!(txid == *t && file == app.saved[t].0, "wrong data at {t} without {lost}");
            }
        }
    }
}

// ---------------------------------------------------------------- crashes, races and old leftovers

/// Stop a compaction before each of its writes in turn. Whatever that leaves must restore, and the next
/// compaction must finish the job.
fn crash_between_every_two_steps(mut opts: S3VfsOptions) {
    opts.compact_every_txids = 0;
    let mut app = App::new(opts, 60);
    for i in 1..=150 {
        app.small(i);
        app.age(HOUR + HOUR / 2);
        if i.is_multiple_of(15) {
            app.db.compact_and_gc().unwrap();
            // Make some rollups too.
            for j in 0..3 {
                app.small(i + j);
            }
        }
    }
    // Enough for cleanup to delete a bit of everything.
    for i in 0..15 {
        app.small(i);
    }
    app.age(2 * DAY);
    let (start, head) = (app.window_start(), app.head());
    let sample = |t: u64| t <= start + 2 || t + 3 > head || t.is_multiple_of(9);
    let mut finished = false;
    let mut survive = 0;
    while !finished {
        let s = app.s.fork();
        let db = open(&s, &app.opts);
        let left = AtomicI64::new(survive);
        let crashed = Arc::new(AtomicU64::new(0));
        let c = crashed.clone();
        *s.hook.lock() = Some(Arc::new(move |kind, _| {
            if kind == "write" && left.fetch_sub(1, Relaxed) <= 0 {
                c.store(1, Relaxed);
            }
            c.load(Relaxed) == 0
        }));
        let _ = db.compact_and_gc();
        drop(db);
        *s.hook.lock() = None;
        app.check(&s, |t| t >= start && sample(t));
        // The next process.
        open(&s, &app.opts).compact_and_gc().unwrap();
        app.check(&s, |t| t >= start && sample(t));
        finished = crashed.load(Relaxed) == 0;
        survive += 1;
    }
    assert!(survive > 10, "only {survive} steps");
}

#[test]
fn a_crash_between_every_two_steps_with_a_window_in_days() {
    crash_between_every_two_steps(seven_days(16));
}

#[test]
fn a_crash_between_every_two_steps_with_a_window_in_commits() {
    let mut opts = seven_days(16);
    opts.retain_duration_secs = 0;
    crash_between_every_two_steps(opts);
}

#[test]
fn a_crash_between_every_two_steps_of_an_encrypted_database() {
    let mut opts = seven_days(4096);
    opts.encryption_key = Some(key());
    crash_between_every_two_steps(opts);
}

/// A compaction does not hold the write lease, and uploading big chunks can delay its renewal. Between
/// every two steps in turn, the lease lapses, and another server commits, compacts and cleans up. Then
/// the first one goes on where it was.
#[test]
fn another_server_takes_over_between_every_two_steps() {
    let mut opts = seven_days(16);
    opts.compact_every_txids = 0;
    let mut app = App::new(opts, 60);
    for i in 1..=120 {
        app.small(i);
        app.age(2 * HOUR);
        if i.is_multiple_of(15) {
            app.db.compact_and_gc().unwrap();
        }
    }
    app.age(2 * DAY);
    let mut leased = app.opts.clone();
    leased.write_lease = true;
    leased.write_lease_ttl_ms = 150;
    let steps = AtomicI64::new(0);
    let last = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !last.load(Relaxed) {
                    let at = steps.fetch_add(1, Relaxed);
                    let s = app.s.fork();
                    let first = open(&s, &leased);
                    first.conn().execute_batch("INSERT INTO hot VALUES (1000, 'first')").unwrap();
                    let mut second = App {
                        s: s.clone(),
                        db: open(&s, &leased),
                        opts: leased.clone(),
                        saved: app.saved.clone(),
                    };
                    let (txid, file) = restore(&s, "app", None, None).unwrap();
                    second.saved.insert(txid, (file, 0));
                    let second = Arc::new(Mutex::new((second, None)));
                    let (peer, left) = (second.clone(), AtomicI64::new(at));
                    *s.hook.lock() = Some(Arc::new(move |kind, key| {
                        let Some(mut g) = peer.try_lock() else {
                            return true; // The second server's own requests.
                        };
                        let (app, turn) = &mut *g;
                        let me = std::thread::current().id();
                        if turn.is_some() || kind != "write" || key.ends_with("write_lock.json") {
                            return true;
                        }
                        if left.fetch_sub(1, Relaxed) > 0 {
                            return true;
                        }
                        *turn = Some(me);
                        // As if the first server had not come round to renewing it.
                        app.s.objects.lock().remove("app/write_lock.json");
                        for i in 0..18 {
                            app.small(i);
                            if i == 8 {
                                app.db.compact_and_gc().unwrap();
                            }
                        }
                        app.db.compact_and_gc().unwrap();
                        app.small(18);
                        true
                    }));
                    let _ = first.compact_and_gc();
                    *s.hook.lock() = None;
                    let (mut app, turn) = Arc::into_inner(second).unwrap().into_inner();
                    if turn.is_none() {
                        last.store(true, Relaxed);
                    }
                    let start = app.window_start();
                    app.check(&s, |t| t >= start && (t <= start + 2 || t % 13 == 0 || t > 118));
                    // The first server writes again. Neither loses what the other committed.
                    let mut first = first;
                    if first.conn().execute_batch("INSERT INTO hot VALUES (1001, 'again')").is_err() {
                        drop(first);
                        first = open(&s, &leased);
                        first.conn().execute_batch("INSERT INTO hot VALUES (1001, 'again')").unwrap();
                    }
                    drop(first);
                    app.db = open(&s, &app.opts);
                    let sql = "SELECT count(*) FROM hot WHERE id >= 1000 OR (body LIKE 'row 18 %' AND id = 18)";
                    let n: i64 = app.db.conn().query_row(sql, [], |r| r.get(0)).unwrap();
                    assert_eq!(n, 2 + i64::from(turn.is_some()), "step {at}");
                    app.small(500);
                    app.db.compact_and_gc().unwrap();
                    app.saved.remove(&(app.head() - 1));
                    app.check(&s, |t| t >= start && (t <= start + 2 || t % 13 == 0 || t > 118));
                }
            });
        }
    });
    assert!(steps.load(Relaxed) > 20, "only {steps:?} steps");
}

/// A process that was still busy with a database that has been overwritten leaves a base of that one.
#[test]
fn a_base_of_an_overwritten_database_is_not_used() {
    let mut opts = seven_days(16);
    opts.compact_every_txids = 20;
    let mut old = App::new(opts.clone(), 30);
    for i in 0..70 {
        old.small(i);
    }
    let bases: Vec<_> =
        old.s.objects.lock().iter().filter(|(k, _)| k.contains("/base-")).map(|(k, v)| (k.clone(), v.0.clone())).collect();
    assert!(bases.len() >= 2);
    let mut new = App::new(opts, 50);
    for (k, body) in bases {
        new.s.put_object(&k, body).unwrap();
    }
    for i in 0..90 {
        new.small(i * 3);
        new.age(3 * HOUR);
        if i.is_multiple_of(10) {
            new.check(&new.s, |t| t % 3 == 0 || t + 20 > new.head());
        }
    }
    new.check_all();
}

/// Two servers with different chunk sizes take turns: one inherits chunks that the other dropped.
#[test]
fn servers_with_different_chunk_sizes() {
    let mut app = App::new(seven_days(16), 60);
    let mut other = app.opts.clone();
    other.snapshot_chunk_pages = 32;
    other.compact_every_txids = 0;
    for i in 1..=260 {
        app.small(i);
        app.age(HOUR);
        if i.is_multiple_of(50) {
            open(&app.s, &other).compact_and_gc().unwrap();
        }
    }
    app.check_all();
    app.assert_history_was_cut();
}

// ---------------------------------------------------------------- branches

/// A branch shares its parent's chunks. Its own history needs them even after its newest snapshot does
/// not, and while the parent cleans up.
#[test]
fn a_branch_keeps_the_chunks_of_its_parent_as_long_as_its_history_needs_them() {
    let mut parent = App::new(seven_days(16), 60);
    for i in 1..=31 {
        parent.small(i);
    }
    let store: Arc<dyn BlockingObjectStore> = parent.s.clone();
    let rep = branch_sqlite_prefix_with_store_keys(store, "app", "branch", None, false, None, None, true).unwrap();
    assert!(rep.virtual_branch);
    let mut opts = parent.opts.clone();
    opts.prefix = "branch".into();
    let mut branch =
        App { s: parent.s.clone(), db: open(&parent.s, &opts), opts, saved: BTreeMap::new() };
    for i in 1..=10 {
        branch.small(i);
    }
    // From here on the newest snapshot of the branch has none of the parent's chunks left.
    branch.commit("UPDATE cold SET body = 'mine' || body");
    for i in 11..=80 {
        branch.small(i);
    }
    let pins = |s: &Bucket| s.keys("app/branches/").len();
    assert_eq!(pins(&branch.s), 1, "the parent must know that the branch still needs its chunks");
    // Meanwhile the parent replaces all of its own.
    parent.commit("UPDATE cold SET body = 'theirs' || body");
    for i in 32..=150 {
        parent.small(i);
        parent.age(2 * HOUR);
    }
    // Only the parent has got older. For the branch it is still day one.
    branch.check_all();
    branch.age(8 * DAY);
    parent.saved.values_mut().for_each(|(_, age)| *age += 8 * DAY);
    branch.saved.clear();
    for i in 0..100 {
        branch.small(i);
    }
    branch.check_all();
    branch.age(8 * DAY);
    branch.saved.clear();
    for i in 0..100 {
        branch.small(i);
    }
    branch.check_all();
    assert_eq!(pins(&branch.s), 0, "nothing in the branch needs the parent any more");
}

#[test]
fn shredding_a_branch_lets_go_of_the_parent() {
    let mut parent = App::new(seven_days(16), 60);
    for i in 1..=31 {
        parent.small(i);
    }
    let store: Arc<dyn BlockingObjectStore> = parent.s.clone();
    branch_sqlite_prefix_with_store_keys(store.clone(), "app", "branch", None, false, None, None, true).unwrap();
    let mut opts = parent.opts.clone();
    opts.prefix = "branch".into();
    let db = open(&parent.s, &opts);
    db.conn().execute_batch("UPDATE cold SET body = 'mine' || body").unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    assert!(shred_prefix_with_store(store.clone(), "app").is_err(), "the branch can still go back to the parent's data");
    shred_prefix_with_store(store.clone(), "branch").unwrap();
    shred_prefix_with_store(store, "app").unwrap();
    assert!(parent.s.keys("").is_empty());
}

// ---------------------------------------------------------------- random histories

/// Random commits, bulk loads, `VACUUM`s, pauses, failing requests and two servers that take turns to
/// compact. Every point is compared with the saved copy, again and again.
fn random_history(seed: u64) {
    let mut rng = Rng(seed);
    let mut opts = seven_days([8, 16, 64, 4096][rng.below(4) as usize]);
    opts.compact_every_txids = [0, 8, 32][rng.below(3) as usize];
    opts.retain_txids = [1, 4, 32][rng.below(3) as usize];
    opts.retain_duration_secs = [0, 86_400, 7 * 86_400][rng.below(3) as usize];
    opts.async_compact = rng.below(2) == 0;
    opts.encryption_key = (rng.below(3) == 0).then(key);
    let about = format!(
        "seed {seed}: chunk_pages={} compact_every={} retain={} txids, {} s, async={} encrypted={}",
        opts.snapshot_chunk_pages, opts.compact_every_txids, opts.retain_txids, opts.retain_duration_secs,
        opts.async_compact, opts.encryption_key.is_some()
    );
    println!("{about}");
    let mut app = App::new(opts, 40);
    let mut peer_opts = app.opts.clone();
    peer_opts.compact_every_txids = 0;
    peer_opts.async_compact = false;
    let mut peer = open(&app.s, &peer_opts);
    let steps: u64 = 220;
    for i in 1..=steps {
        match rng.below(40) {
            0 => app.commit(&format!("UPDATE cold SET body = 'v{i}' || body WHERE id > {}", rng.below(160))),
            1 => app.commit(&format!("DELETE FROM cold WHERE id BETWEEN {0} AND {0} + 30", rng.below(160))),
            2 => app.commit("VACUUM"),
            3 => app.commit(&format!(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 150)
                 INSERT OR REPLACE INTO cold SELECT i + {}, printf('%0700d', {i}) FROM n",
                rng.below(200)
            )),
            _ => app.small(rng.below(1000)),
        }
        app.age(match rng.below(20) {
            0 => rng.below(4 * DAY as u64) as i64,
            1..=9 => rng.below(4 * HOUR as u64) as i64,
            _ => rng.below(HOUR as u64 / 20) as i64,
        });
        if rng.below(12) == 0 {
            // Another server, which may have looked at the bucket last a while ago.
            let n = AtomicU64::new(rng.below(1000));
            if rng.below(2) == 0 {
                *app.s.hook.lock() = Some(Arc::new(move |_, _| {
                    Rng(n.fetch_add(1, Relaxed)).below(15) != 0
                }));
            }
            let _ = peer.compact_and_gc();
            if rng.below(2) == 0 {
                peer = loop {
                    if let Ok(db) = S3SqliteDb::open_with_store(app.s.clone(), peer_opts.clone()) {
                        break db;
                    }
                };
            }
            *app.s.hook.lock() = None;
        }
        if i.is_multiple_of(55) {
            app.check(&app.s, |t| t % 4 == i % 4 || t + 6 > app.head());
        }
    }
    let (inside, outside) = app.check_all();
    println!("  {inside} points restored inside the window, {outside} before it, {} commits", app.head());
}

/// Wait until nobody has written to the bucket for a moment.
fn quiet(s: &Bucket) {
    loop {
        let before = (s.reads.load(Relaxed), s.writes.load(Relaxed), s.lists.load(Relaxed));
        std::thread::sleep(Duration::from_millis(8));
        if before == (s.reads.load(Relaxed), s.writes.load(Relaxed), s.lists.load(Relaxed)) {
            return;
        }
    }
}

#[test]
fn random_histories() {
    // LITEBUCKET_TEST_SEEDS=100..200 for a longer run.
    let range = std::env::var("LITEBUCKET_TEST_SEEDS").unwrap_or("0..12".into());
    let (from, to) = range.split_once("..").unwrap();
    let next = AtomicU64::new(from.parse().unwrap());
    let to: u64 = to.parse().unwrap();
    let failed = Mutex::new(BTreeSet::new());
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(2, |n| n.get().min(8)) {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Relaxed);
                    if seed >= to {
                        break;
                    }
                    if std::panic::catch_unwind(|| random_history(seed)).is_err() {
                        failed.lock().insert(seed);
                    }
                }
            });
        }
    });
    let failed = failed.into_inner();
    assert!(failed.is_empty(), "failed seeds: {failed:?}");
}

// ---------------------------------------------------------------- what it costs

/// What cleanup reads to decide about chunks stays the same however much history there is, and storage
/// stops growing. `LITEBUCKET_TEST_ONLY_REPORT=<days>` only prints, for a comparison with older versions.
#[test]
fn a_longer_history_does_not_make_cleanup_slower_or_storage_endless() {
    let report = std::env::var("LITEBUCKET_TEST_ONLY_REPORT").ok().and_then(|v| v.parse::<u64>().ok());
    let mut runs = Vec::new();
    for days in report.map_or(vec![9, 30], |d| vec![d]) {
        for (name, together) in [("8 commits at once, 20 times a day", 8), ("a commit every 9 minutes", 1)] {
            runs.push((days, name, together));
        }
    }
    std::thread::scope(|scope| {
        for (days, name, together) in runs {
            scope.spawn(move || cleanup_cost(days, name, together, report.is_some()));
        }
    });
}

/// A small app that commits 160 times a day, so five compactions.
fn cleanup_cost(days: u64, name: &str, together: u64, only_report: bool) {
    let mut opts = seven_days(16);
    opts.compact_every_txids = 0;
    opts.retain_duration_secs = days * 86_400;
    let s = Arc::new(Bucket::default());
    s.parallel.store(true, Relaxed);
    let db = open(&s, &opts);
    db.conn()
        .execute_batch(
            "CREATE TABLE hot (id INTEGER PRIMARY KEY, body TEXT);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400)
               INSERT INTO hot SELECT i, printf('%0900d', i) FROM n;",
        )
        .unwrap();
    let mut i = 0u64;
    let mut commits = |s: &Bucket| {
        for _ in 0..32 {
            i += 1;
            let sql = "UPDATE hot SET body = ?1 || substr(body, 9) WHERE id = ?2";
            db.conn().execute(sql, (format!("{i:08}"), (i * 37 % 400) as i64)).unwrap();
            if i.is_multiple_of(together) {
                s.age(together as i64 * DAY / 160);
            }
        }
    };
    let mut stored = Vec::new();
    for window in 0..if only_report { 1 } else { 3 } {
        let mut kinds: BTreeMap<&str, u64> = BTreeMap::new();
        let mut max = 0;
        // A bit more than the window, so that something has expired.
        let compactions = days * 5 + days / 2;
        let measured = compactions.min(20);
        for n in 0..compactions {
            commits(&s);
            s.kinds.lock().clear();
            let before = [s.reads.load(Relaxed), s.lists.load(Relaxed), s.writes.load(Relaxed)];
            db.compact_and_gc().unwrap();
            if n >= compactions - measured {
                for (kind, n) in s.kinds.lock().iter() {
                    *kinds.entry(*kind).or_default() += n;
                }
                *kinds.entry("lists").or_default() += s.lists.load(Relaxed) - before[1];
                *kinds.entry("writes and deletes").or_default() += s.writes.load(Relaxed) - before[2];
                *kinds.entry("TOTAL requests").or_default() += s.reads.load(Relaxed) + s.lists.load(Relaxed)
                    + s.writes.load(Relaxed) - before.iter().sum::<u64>();
            }
            max = max.max(s.bytes());
        }
        let avg = |k: &str| *kinds.get(k).unwrap_or(&0) as f64 / measured as f64;
        commits(&s);
        s.latency_us.store(25_000, Relaxed);
        let started = Instant::now();
        if only_report || window == 2 {
            db.compact_and_gc().unwrap();
        }
        let took = started.elapsed();
        s.latency_us.store(0, Relaxed);
        println!(
            "{days} days of history, {name}, window {window}: per compaction {}; {} KB stored at most; the last one, at 25 ms per request: {took:.1?}",
            kinds.keys().map(|k| format!("{k} {:.1}", avg(k))).collect::<Vec<_>>().join(", "),
            max / 1024
        );
        stored.push(max);
        if !only_report {
            let decide = avg("chunks") + avg("bases");
            assert!(decide < 60.0, "{days} days, {name}: {decide} reads of chunks and bases per compaction");
        }
    }
    if !only_report {
        assert!(stored[2] * 10 <= stored[1] * 11, "storage grows: {stored:?}");
    }
}
