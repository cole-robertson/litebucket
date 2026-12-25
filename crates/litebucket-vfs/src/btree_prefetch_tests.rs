use super::*;
use bytes::Bytes;
use litebucket_cas::{ListedObject, ObjectData};
use std::sync::atomic::AtomicU32;

/// A bucket with a delay per range GET and switches for what can go wrong.
#[derive(Default)]
struct Store {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    seq: AtomicU64,
    ranges: AtomicU64,
    /// Range GETs SQLite itself had to wait for from start to end.
    foreground: AtomicU64,
    range_ms: AtomicU64,
    /// Fail range GETs made by prefetch threads: 1 = not found, 2 = 503.
    fail: AtomicU32,
    /// Prefetch GETs wait here, with the old bytes already read.
    hold: Mutex<bool>,
    held: AtomicU64,
    free: Condvar,
}

/// These tests work the CPU hard, and others in this crate check how long things take. One at a time.
fn alone() -> parking_lot::MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock()
}

fn on_prefetch_thread() -> bool {
    std::thread::current().name() == Some("litebucket-prefetch")
}

impl BlockingObjectStore for Store {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let g = self.objects.read();
        let (b, e) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(b), etag: e.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.ranges.fetch_add(1, Ordering::Relaxed);
        self.foreground.fetch_add(!on_prefetch_thread() as u64, Ordering::Relaxed);
        let out = {
            let g = self.objects.read();
            let (b, _) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            Bytes::copy_from_slice(&b[(start as usize).min(b.len())..(end as usize + 1).min(b.len())])
        };
        std::thread::sleep(Duration::from_millis(self.range_ms.load(Ordering::Relaxed)));
        if on_prefetch_thread() {
            match self.fail.load(Ordering::Relaxed) {
                1 => return Err(S3Error::NotFound(key.into())),
                2 => return Err(S3Error::Config("503 slow down".into())),
                _ => {}
            }
            let mut hold = self.hold.lock();
            self.held.fetch_add(1, Ordering::SeqCst);
            while *hold {
                self.free.wait(&mut hold);
            }
        }
        Ok(out)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"{}\"", self.seq.fetch_add(1, Ordering::Relaxed));
        self.objects.write().insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.read().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.put_object(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.read().get(key).is_none_or(|o| o.1 != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.put_object(key, body)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.read();
        let hits = g.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(hits.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            get_requests: 0,
            range_requests: self.ranges.load(Ordering::Relaxed),
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn bucket_scope(&self) -> Option<String> {
        Some(format!("test-{:p}", self))
    }
    fn reset_metrics(&self) {
        self.ranges.store(0, Ordering::Relaxed);
    }
}

struct Shape {
    page_size: usize,
    reserved: i32,
    auto_vacuum: bool,
    rows: i64,
    key: Option<EncryptionKey>,
}

const PLAIN: Shape = Shape { page_size: 4096, reserved: 0, auto_vacuum: false, rows: 6000, key: None };

/// Rows are wide and index keys random, so rows next to each other in an index are on far-apart pages.
fn bucket(shape: &Shape) -> Arc<Store> {
    let dir = std::env::temp_dir().join(format!("lb-btree-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("a.db");
    {
        let c = Connection::open(&path).unwrap();
        let mut reserve: c_int = shape.reserved;
        let rc = unsafe {
            ffi::sqlite3_file_control(c.handle(), ptr::null(), ffi::SQLITE_FCNTL_RESERVE_BYTES, (&raw mut reserve).cast())
        };
        assert_eq!(rc, ffi::SQLITE_OK);
        c.execute_batch(&format!(
            "PRAGMA page_size={}; PRAGMA auto_vacuum={}; PRAGMA journal_mode=OFF;
             CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, acct INTEGER, name TEXT, pad TEXT);
             CREATE INDEX t_k ON t(k);
             CREATE INDEX t_k_desc ON t(k DESC);
             CREATE INDEX t_acct ON t(acct, k);
             CREATE INDEX t_name ON t(name COLLATE NOCASE);
             CREATE INDEX t_part ON t(k) WHERE k % 2 = 0;
             CREATE INDEX t_expr ON t(abs(k - 500000));
             CREATE INDEX t_small ON t(k) WHERE id % 40 = 0;
             CREATE TABLE w(a INTEGER, b INTEGER, pad TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
             CREATE INDEX w_b ON w(b);
             CREATE TABLE side(id INTEGER PRIMARY KEY, pad TEXT);",
            shape.page_size,
            if shape.auto_vacuum { "FULL" } else { "NONE" },
        ))
        .unwrap();
        c.execute_batch(&format!(
            "BEGIN;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < {0})
             INSERT INTO t SELECT i, (i * 7919) % 1000003, i % 7, printf('Name-%07d', (i * 104729) % 9999991), hex(zeroblob(700)) FROM n;
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < {0})
             INSERT INTO w SELECT i % 50, i, hex(zeroblob(100)) FROM n;
             INSERT INTO side SELECT i, pad FROM (SELECT id AS i, pad FROM t LIMIT 1000);
             COMMIT;",
            shape.rows
        ))
        .unwrap();
    }
    let head = std::fs::read(&path).unwrap();
    assert_eq!(head[20] as i32, shape.reserved);
    let store = Arc::new(Store::default());
    let opts = PushOptions {
        force: false,
        encryption_key: shape.key.clone(),
        integrity_check: PushIntegrityCheck::Quick,
        hotlist: Some(true),
    };
    push_sqlite_file_with_options(store.clone(), "db", &path, opts).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    store
}

fn options(shape: &Shape, on: bool) -> S3VfsOptions {
    let mut o = S3VfsOptions::new("db");
    o.shared_ram_cache = Some(crate::cache::SharedRamCache::new(64 << 20));
    o.encryption_key = shape.key.clone();
    o.btree_prefetch = on;
    if !on {
        o.readahead_pages = 1;
    }
    o
}

const QUERIES: &[&str] = &[
    "SELECT * FROM t INDEXED BY t_k WHERE k BETWEEN 100000 AND 180000 ORDER BY k",
    "SELECT * FROM t INDEXED BY t_k WHERE k BETWEEN 100000 AND 180000 ORDER BY k DESC",
    "SELECT * FROM t INDEXED BY t_k_desc WHERE k BETWEEN 100000 AND 180000 ORDER BY k",
    "SELECT * FROM t INDEXED BY t_acct WHERE acct = 3 ORDER BY k",
    "SELECT * FROM t INDEXED BY t_acct WHERE acct IN (1, 4) ORDER BY acct DESC, k DESC LIMIT 700",
    "SELECT * FROM t INDEXED BY t_name WHERE name BETWEEN 'name-1' AND 'NAME-2' COLLATE NOCASE ORDER BY name COLLATE NOCASE",
    "SELECT * FROM t INDEXED BY t_part WHERE k % 2 = 0 AND k < 150000",
    "SELECT * FROM t INDEXED BY t_expr WHERE abs(k - 500000) < 60000",
    "SELECT * FROM t INDEXED BY t_small WHERE id % 40 = 0 ORDER BY k",
    "SELECT COUNT(*), SUM(k) FROM t INDEXED BY t_k WHERE k > 0",
    "SELECT COUNT(*), SUM(length(pad)) FROM t NOT INDEXED",
    "SELECT id, length(pad) FROM t NOT INDEXED ORDER BY id DESC",
    "SELECT * FROM w WHERE a BETWEEN 3 AND 9",
    "SELECT * FROM w INDEXED BY w_b WHERE b BETWEEN 500 AND 1500",
    "SELECT a.id, b.id, b.pad FROM t a INDEXED BY t_k JOIN side b ON b.id = a.id % 1000 WHERE a.k < 60000",
];

fn answer(c: &Connection, sql: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let mut st = c.prepare(sql).unwrap();
    let n = st.column_count();
    let rows = st.query_map([], |r| (0..n).map(|i| r.get(i)).collect::<Result<Vec<_>, _>>()).unwrap();
    rows.map(|r| r.unwrap()).collect()
}

fn check_all(shape: &Shape) {
    let store = bucket(shape);
    let plain = S3SqliteDb::open_with_store(store.clone(), options(shape, false)).unwrap();
    for sql in QUERIES {
        answer(plain.conn(), sql);
    }
    // Without a delay SQLite is done before the first GET starts.
    store.range_ms.store(1, Ordering::Relaxed);
    let mut gets = 0;
    for sql in QUERIES {
        let db = S3SqliteDb::open_with_store(store.clone(), options(shape, true)).unwrap();
        assert_eq!(answer(db.conn(), sql), answer(plain.conn(), sql), "page size {}: {sql}", shape.page_size);
        gets += db.stats().btree_prefetch_gets;
    }
    assert!(gets > 0, "page size {}: nothing was prefetched", shape.page_size);
    assert_eq!(plain.stats().btree_prefetch_gets, 0);
}

#[test]
fn answers_match_plain_reads_on_small_pages() {
    let _alone = alone();
    for page_size in [512, 1024] {
        check_all(&Shape { page_size, rows: 1500, ..PLAIN });
    }
}

#[test]
fn answers_match_plain_reads_on_large_pages() {
    let _alone = alone();
    for page_size in [4096, 16384, 65536] {
        check_all(&Shape { page_size, rows: 3000, ..PLAIN });
    }
}

#[test]
fn answers_match_plain_reads_with_reserved_bytes_encryption_and_auto_vacuum() {
    let _alone = alone();
    let key = EncryptionKey::from_bytes([7; 32]);
    check_all(&Shape { page_size: 512, reserved: 16, rows: 700, ..PLAIN });
    check_all(&Shape { reserved: 32, key: Some(key), rows: 1000, ..PLAIN });
    check_all(&Shape { auto_vacuum: true, rows: 1000, ..PLAIN });
}

/// (GETs made by the reading thread, all GETs) for some queries on a fresh connection, with today's
/// read-ahead by page number, on a store where each GET takes 10 ms.
fn gets(store: &Arc<Store>, prefetch: bool, sql: &[String]) -> (u64, u64) {
    let mut o = options(&PLAIN, prefetch);
    o.readahead_pages = 256;
    let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
    store.range_ms.store(10, Ordering::Relaxed);
    store.foreground.store(0, Ordering::Relaxed);
    db.reset_s3_metrics();
    for q in sql {
        answer(db.conn(), q);
    }
    store.range_ms.store(0, Ordering::Relaxed);
    (store.foreground.load(Ordering::Relaxed), db.stats().s3.range_requests)
}

#[test]
fn rows_found_through_an_index_do_not_cost_a_round_trip_each() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let sql = ["SELECT * FROM t INDEXED BY t_k WHERE k BETWEEN 100000 AND 180000 ORDER BY k".to_string()];
    let (before, _) = gets(&store, false, &sql);
    let (after, all) = gets(&store, true, &sql);
    assert!(before > 100, "the query should need many separate pages, not {before}");
    assert!(after < before / 5, "{after} GETs in the foreground with prefetching, {before} without");
    assert!(all < 700, "{all} GETs for about 480 rows");
}

/// All of the index is one page, which has no parent.
#[test]
fn rows_of_an_index_of_one_page_are_prefetched() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let sql = ["SELECT * FROM t INDEXED BY t_small WHERE id % 40 = 0 ORDER BY k".to_string()];
    let (before, after) = (gets(&store, false, &sql).0, gets(&store, true, &sql).0);
    assert!(before > 50 && after < before / 4, "{after} GETs in the foreground with prefetching, {before} without");
}

/// Leaves that lie next to each other arrive in one GET and are read without a miss.
#[test]
fn a_long_scan_keeps_growing_its_window() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    for sql in ["SELECT SUM(length(pad)) FROM t NOT INDEXED", "SELECT id, length(pad) FROM t NOT INDEXED ORDER BY id DESC"] {
        let (foreground, all) = gets(&store, true, &[sql.to_string()]);
        assert!(foreground <= 15 && all <= 40, "{foreground} GETs in the foreground, {all} in all: {sql}");
    }
}

/// The index leaf is in memory, so no miss says which index SQLite is following.
#[test]
fn rows_are_prefetched_when_their_index_leaf_is_in_memory() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let index = "SELECT COUNT(*) FROM t INDEXED BY t_k WHERE k BETWEEN 90000 AND 190000".to_string();
    let rows = "SELECT * FROM t INDEXED BY t_k WHERE k BETWEEN 100000 AND 180000 ORDER BY k".to_string();
    let count = |prefetch| gets(&store, prefetch, &[index.clone(), rows.clone()]).0;
    let (before, after) = (count(false), count(true));
    assert!(before > 100, "the query should need many separate pages, not {before}");
    assert!(after < before / 4, "{after} GETs in the foreground with prefetching, {before} without");
}

#[test]
fn an_overlay_prefetches_from_its_cloud_base() {
    let _alone = alone();
    use super::overlay::{OverlayOptions, OverlaySession};
    let shape = Shape { rows: 2000, ..PLAIN };
    let store = bucket(&shape);
    let dir = std::env::temp_dir().join(format!("lb-btree-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let opts = OverlayOptions { source: "litebucket://db".into(), ..Default::default() };
    let session = OverlaySession::create_with_store(dir.join("a.lbo"), opts, store.clone(), None).unwrap();
    store.range_ms.store(2, Ordering::Relaxed);
    store.foreground.store(0, Ordering::Relaxed);
    assert!(answer(session.conn(), QUERIES[0]).len() > 130);
    let foreground = store.foreground.load(Ordering::Relaxed);
    assert!(foreground < 45, "{foreground} GETs in the foreground");
    store.range_ms.store(0, Ordering::Relaxed);
    // Rows, and index pages, that the overlay has changed.
    let change = "UPDATE t SET pad='new' WHERE id % 97 = 0; UPDATE t SET k = k + 1 WHERE id % 89 = 0; DELETE FROM t WHERE id % 83 = 0";
    session.conn().execute_batch(change).unwrap();
    let got: Vec<_> = QUERIES.iter().map(|q| answer(session.conn(), q)).collect();
    let base: Vec<_> = QUERIES.iter().map(|q| answer(session.base_conn(), q)).collect();
    session.materialize(&dir.join("out.db")).unwrap();
    let local = Connection::open(dir.join("out.db")).unwrap();
    let plain = S3SqliteDb::open_with_store(store.clone(), options(&shape, false)).unwrap();
    for ((sql, got), base) in QUERIES.iter().zip(got).zip(base) {
        assert_eq!(got, answer(&local, sql), "{sql}");
        assert_eq!(base, answer(plain.conn(), sql), "{sql}");
    }
    drop((session, local));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn single_row_lookups_make_no_extra_gets() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let one = |i: i64| format!("SELECT * FROM t INDEXED BY t_k WHERE k = {}", (i * 311 * 7919) % 1000003);
    let sql: Vec<String> = (0..20).map(one).collect();
    let (_, before) = gets(&store, false, &sql);
    let (_, after) = gets(&store, true, &sql);
    assert!(after <= before + 1, "{after} GETs, {before} without prefetching");
}

/// What memory pressure does: interior pages are protected in the RAM cache. Without them no scan can be
/// recognised, and SQLite does not ask for them again while they are in its own page cache.
fn forget_leaves(db: &S3SqliteDb) {
    let v = &mut View { g: &mut db.state.inner.lock(), usable: 4096 };
    for pgno in v.g.cache.cached_pgnos() {
        if pgno != 1 && v.look(pgno, |p| Some(p.interior)) == Ok(false) {
            v.g.cache.invalidate(pgno);
        }
    }
}

/// With every thread busy elsewhere, a scan must not fall back to one page per GET.
#[test]
fn a_scan_takes_over_gets_that_are_still_queued() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let db = S3SqliteDb::open_with_store(store.clone(), options(&PLAIN, true)).unwrap();
    db.state.inner.lock().prefetch.gauge.limit.store(0, Ordering::Relaxed);
    db.reset_s3_metrics();
    answer(db.conn(), "SELECT SUM(length(pad)) FROM t NOT INDEXED");
    let (gets, prefetched) = (db.stats().s3.range_requests, db.stats().btree_prefetch_gets);
    assert_eq!(prefetched, 0);
    // Nobody works on this queue, as in a forked process. What finished statements leave in it must not pile up.
    let gauge = Arc::clone(&db.state.inner.lock().prefetch.gauge);
    // Other rows each time: the same ones would take over what the statement before left behind.
    let mut from = 0;
    for _ in 0..21 {
        from += 40_000;
        forget_leaves(&db);
        answer(db.conn(), &format!("SELECT * FROM t INDEXED BY t_k WHERE k > {from} ORDER BY k LIMIT 40"));
    }
    // One statement leaves up to about 90 behind. If they piled up, this would be over 1,000.
    let left = POOL.lock().queue.iter().filter(|j| Arc::ptr_eq(&j.gauge, &gauge)).count();
    assert!(left <= 300, "{left} jobs of finished statements are still queued");
    assert!(gets <= 40, "{gets} GETs for {} pages", db.stats().commit_pages);
}

/// The database is bigger than the RAM cache, but the pages in use fit. Once they are there, nothing is
/// fetched any more, for SQLite or ahead of it.
#[test]
fn nothing_is_fetched_when_nothing_is_missing() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let mut o = options(&PLAIN, true);
    o.shared_ram_cache = Some(crate::cache::SharedRamCache::new(4 << 20));
    // Read-ahead by page number pushes pages in use out of a small cache. That is not what this is about.
    o.readahead_pages = 2;
    let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
    // Make SQLite ask for nearly every page again.
    db.conn().execute_batch("PRAGMA cache_size = 10").unwrap();
    store.range_ms.store(1, Ordering::Relaxed);
    let pass = || {
        for k in (0..5).map(|i| i * 150_000) {
            let rows = format!("SELECT * FROM t INDEXED BY t_k WHERE k BETWEEN {k} AND {} ORDER BY k", k + 9_000);
            assert!(answer(db.conn(), &rows).len() > 40);
            answer(db.conn(), &format!("SELECT COUNT(*) FROM t INDEXED BY t_acct WHERE acct = 2 AND k > {k}"));
        }
        std::thread::sleep(Duration::from_millis(50));
        let stats = db.stats();
        assert!(stats.cached_pages < stats.commit_pages as usize, "the database fits, so this proves nothing");
        (stats.s3.range_requests, stats.btree_prefetch_gets)
    };
    let first = pass();
    assert!(first.1 > 0, "nothing was prefetched");
    let second = pass();
    assert_eq!(pass(), second, "GETs in all, and ahead of SQLite, before and after a pass over cached pages");
}

#[test]
fn a_query_that_stops_early_leaves_little_behind() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    store.range_ms.store(5, Ordering::Relaxed);
    let db = S3SqliteDb::open_with_store(store.clone(), options(&PLAIN, true)).unwrap();
    db.reset_s3_metrics();
    answer(db.conn(), "SELECT * FROM t INDEXED BY t_k WHERE k > 100000 ORDER BY k LIMIT 25");
    std::thread::sleep(Duration::from_millis(200));
    let gets = db.stats().s3.range_requests;
    assert!(gets <= 140, "{gets} GETs for 25 rows");
}

#[test]
fn failed_prefetches_fall_back_to_plain_reads() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let plain = S3SqliteDb::open_with_store(store.clone(), options(&PLAIN, false)).unwrap();
    for fail in [1, 2] {
        store.fail.store(fail, Ordering::Relaxed);
        for sql in QUERIES {
            let db = S3SqliteDb::open_with_store(store.clone(), options(&PLAIN, true)).unwrap();
            assert_eq!(answer(db.conn(), sql), answer(plain.conn(), sql), "{sql}");
            assert_eq!(db.stats().btree_prefetch_pages, 0);
        }
    }
}

/// GETs sent before another process commits must not put the old pages in the cache after it.
#[test]
fn pages_fetched_before_a_commit_do_not_land_after_it() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let other = S3SqliteDb::open_with_store(store.clone(), options(&PLAIN, false)).unwrap();
    // Read-ahead by page number would bring in half of this small table while it warms up.
    let mut o = options(&PLAIN, true);
    o.readahead_pages = 2;
    let mut db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
    let sql = "SELECT id, pad FROM t INDEXED BY t_k WHERE k > 100000 ORDER BY k LIMIT 60";
    let ids: Vec<i64> = answer(other.conn(), sql)
        .into_iter()
        .map(|r| if let rusqlite::types::Value::Integer(i) = r[0] { i } else { unreachable!() })
        .collect();
    // Bring in the interior pages, so that the first two misses below are the first two rows.
    for id in (1..=PLAIN.rows).step_by(600) {
        answer(db.conn(), &format!("SELECT * FROM t WHERE id = {id}"));
    }
    store.held.store(0, Ordering::SeqCst);
    *store.hold.lock() = true;
    {
        // The second row confirms the pattern. The rows after it are now in flight, held by the store.
        let mut st = db.conn().prepare(sql).unwrap();
        let mut rows = st.query([]).unwrap();
        for _ in 0..2 {
            rows.next().unwrap().unwrap();
        }
        let t = Instant::now();
        while store.held.load(Ordering::SeqCst) < 4 {
            assert!(t.elapsed() < Duration::from_secs(20), "nothing was prefetched");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    for id in ids {
        other.conn().execute("UPDATE t SET pad = 'new' WHERE id = ?1", [id]).unwrap();
    }
    db.catch_up().unwrap();
    assert!(!db.state.inner.lock().in_flight_pages.is_empty(), "the old pages must still be on their way");
    // Catching up can put the new pages in the cache, and then the old ones find their place taken. Under
    // memory pressure they are gone again, and only the check of the page's location is left.
    db.state.inner.lock().cache.clear();
    *store.hold.lock() = false;
    store.free.notify_all();
    let t = Instant::now();
    while !db.state.inner.lock().in_flight_pages.is_empty() {
        assert!(t.elapsed() < Duration::from_secs(20), "pages stay in flight for ever");
        std::thread::sleep(Duration::from_millis(1));
    }
    // Every page in the cache is the one another reader gets now.
    let fresh = S3SqliteDb::open_with_store(store.clone(), options(&PLAIN, false)).unwrap();
    let cached_pages = db.state.inner.lock().cache.cached_pgnos();
    for pgno in cached_pages {
        let cached = db.state.inner.lock().cache.peek_with(pgno, |b| b.to_vec());
        let current = fresh.state.inner.lock().read_page_for(pgno, false).unwrap();
        assert!(cached.is_none_or(|c| c == current), "page {pgno} in the cache is old");
    }
    for row in answer(db.conn(), sql) {
        assert_eq!(row[1], rusqlite::types::Value::Text("new".into()), "row {:?} is old", row[0]);
    }
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
}

/// Each way a location can go stale while a GET is out: `Job::is_current` must refuse the page.
#[test]
fn a_job_refuses_pages_that_moved() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let db = S3SqliteDb::open_with_store(store, options(&PLAIN, true)).unwrap();
    let job = |g: &mut DbInner| {
        let live = Arc::new(());
        let plan = issue(g, &live, 9, vec![9]).unwrap();
        Job::new(g, plan, &live)
    };
    let mut g = db.state.inner.lock();
    let j = job(&mut g);
    let start = j.plan.batch[0].1;
    assert!(j.is_current(&g, 9, start));
    // Written to another object: a commit, or a compaction.
    g.page_index.insert_overlay(9, "db/ltx/0000000000000099.ltx", start, 99, 99, false, false);
    assert!(!j.is_current(&g, 9, start));
    // The same object, somewhere else.
    let j = job(&mut g);
    assert!(j.is_current(&g, 9, start) && !j.is_current(&g, 9, start + 4096));
    // Written, but not uploaded yet.
    g.staged_pages.insert(9, vec![0; 4096]);
    assert!(!j.is_current(&g, 9, start));
    g.staged_pages.clear();
    g.flushing_pages.insert(9, vec![0; 4096]);
    assert!(!j.is_current(&g, 9, start));
    g.flushing_pages.clear();
    g.dirty_pages.insert(9, vec![0; 4096]).unwrap();
    assert!(!j.is_current(&g, 9, start));
    g.dirty_pages.clear();
    assert!(j.is_current(&g, 9, start));
    // Cut off.
    let pages = std::mem::replace(&mut g.commit_pages, 8);
    assert!(!j.is_current(&g, 9, start));
    g.commit_pages = pages;
    // A remote change or a fence, even if it left the same key and offset.
    g.pager_reset_gen += 1;
    assert!(!j.is_current(&g, 9, start));
}

#[test]
fn cells_match_what_sqlite_says() {
    let _alone = alone();
    let store = bucket(&Shape { rows: 3000, ..PLAIN });
    let mut o = options(&PLAIN, true);
    o.warmup_mode = WarmupMode::Full;
    let db = S3SqliteDb::open_with_store(store, o).unwrap();
    let want = answer(db.conn(), "SELECT id FROM t INDEXED BY t_name ORDER BY name COLLATE NOCASE");
    let root: u32 = db.conn().query_row("SELECT rootpage FROM sqlite_schema WHERE name='t_name'", [], |r| r.get(0)).unwrap();
    answer(db.conn(), "SELECT COUNT(*) FROM t INDEXED BY t_name WHERE name > '' COLLATE NOCASE");
    let v = &mut View { g: &mut db.state.inner.lock(), usable: 4096 };
    // Down the left edge, then along the leaves.
    let (mut path, mut leaf) = (Path::new(), root);
    while v.look(leaf, |p| Some(p.interior)).unwrap() {
        let child = v.look(leaf, |p| p.child(0)).unwrap();
        path.push((leaf, 0));
        leaf = child;
    }
    let rowids = |v: &mut View, leaf| v.index_entries(leaf).unwrap().into_iter().map(|e| e.unwrap().rowid);
    let mut got: Vec<i64> = rowids(v, leaf).collect();
    loop {
        let found = v.find_leaf(root, |_, l, path| (l == leaf).then(|| path.clone()));
        assert_eq!(found.as_ref(), Some(&path));
        match v.step(&path, 1) {
            Ok((p, l, between)) => {
                assert_eq!(v.step(&p, -1).unwrap().1, leaf);
                got.push(v.look(between.0, |p| p.entry(between.1, 4096)).unwrap().rowid);
                got.extend(rowids(v, l));
                (path, leaf) = (p, l);
            }
            Err(e) => {
                assert_eq!(e, Stop::End);
                break;
            }
        }
    }
    let want: Vec<_> = want.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(got.into_iter().map(rusqlite::types::Value::Integer).collect::<Vec<_>>(), want);
}

/// The plan names the pages SQLite will read, in the order it will read them, in both directions.
#[test]
fn the_plan_is_what_sqlite_does_next() {
    let _alone = alone();
    let shape = Shape { rows: 3000, ..PLAIN };
    let store = bucket(&shape);
    let mut o = options(&shape, true);
    o.warmup_mode = WarmupMode::Full;
    let db = S3SqliteDb::open_with_store(store, o).unwrap();
    let root = |name: &str| -> u32 {
        db.conn().query_row("SELECT rootpage FROM sqlite_schema WHERE name = ?1", [name], |r| r.get(0)).unwrap()
    };
    let (table, index) = (root("t"), root("t_k"));
    for (sql, dir) in [("SELECT id FROM t ORDER BY k", 1), ("SELECT id FROM t ORDER BY k DESC", -1)] {
        answer(db.conn(), "SELECT COUNT(*), SUM(length(pad)) FROM t NOT INDEXED");
        let ids = answer(db.conn(), sql).into_iter().map(|r| if let rusqlite::types::Value::Integer(i) = r[0] { i } else { 0 });
        let v = &mut View { g: &mut db.state.inner.lock(), usable: 4096 };
        let mut pages: Vec<u32> = ids.map(|id| v.seek(table, id, MAX_DEPTH).unwrap().1).collect();
        pages.dedup();
        let (path, _) = v.seek(table, 1, MAX_DEPTH).unwrap();
        let row = Leaf { pgno: pages[0], path, is_index: false, table };
        // The leaf SQLite starts in is the first or the last one of the index.
        let mut leaves = Vec::new();
        v.find_leaf(index, |_, leaf, path| -> Option<()> {
            leaves.push((leaf, path.clone()));
            None
        });
        assert!(leaves.len() > 5);
        let (leaf, path) = if dir > 0 { &leaves[0] } else { &leaves[leaves.len() - 1] };
        let mut scan = rows_from(v, *leaf, path, &row, pages[1]).unwrap();
        assert_eq!(scan.dir, dir);
        let mut plan = vec![pages[0], pages[1]];
        while let Ok(page) = scan.next(v) {
            plan.push(page);
        }
        plan.dedup();
        assert_eq!(plan.len(), pages.len(), "{sql}");
        assert!(plan == pages, "{sql}: the order differs");
    }
}

/// Pages that the disk cache holds are cheap to read, so they must not be fetched again.
#[test]
fn pages_on_the_disk_cache_are_not_fetched() {
    let _alone = alone();
    let store = bucket(&PLAIN);
    let dir = std::env::temp_dir().join(format!("lb-btree-{}", uuid::Uuid::new_v4()));
    let mut o = options(&PLAIN, true);
    o.readahead_pages = 2;
    o.disk_cache_dir = Some(dir.clone());
    o.disk_cache_bytes = 64 << 20;
    let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
    db.conn().execute_batch("PRAGMA cache_size = 10").unwrap();
    // Three in four of the rows go to the disk cache. The other misses set off prefetching.
    let range = "FROM t INDEXED BY t_k WHERE k BETWEEN 100000 AND 180000 ORDER BY k";
    let plain = S3SqliteDb::open_with_store(store.clone(), options(&PLAIN, false)).unwrap();
    let ids = answer(plain.conn(), &format!("SELECT id {range}"));
    for (_, id) in ids.iter().enumerate().filter(|(i, _)| i % 4 != 0) {
        db.conn().query_row("SELECT length(pad) FROM t WHERE id = ?1", [&id[0]], |r| r.get::<_, i64>(0)).unwrap();
    }
    let root = db.conn().query_row("SELECT rootpage FROM sqlite_schema WHERE name = 't'", [], |r| r.get(0)).unwrap();
    db.state.inner.lock().cache.clear();
    {
        let v = &mut View { g: &mut db.state.inner.lock(), usable: 4096 };
        let depth = v.seek(root, 1, MAX_DEPTH).unwrap().0.len();
        for (i, id) in ids.iter().enumerate() {
            let rusqlite::types::Value::Integer(id) = id[0] else { unreachable!() };
            // With the depth known this finds the page without looking at it.
            let page = v.seek(root, id, depth).unwrap().1;
            assert!(i % 4 == 0 || v.has(page) || !is_absent(v.g, page), "page {page} is on the disk");
        }
    }
    db.reset_s3_metrics();
    let ahead = db.stats().btree_prefetch_gets;
    store.range_ms.store(1, Ordering::Relaxed);
    assert_eq!(answer(db.conn(), &format!("SELECT * {range}")).len(), ids.len());
    let stats = db.stats();
    assert!(stats.btree_prefetch_gets > ahead, "nothing was prefetched");
    let gets = stats.s3.range_requests as usize;
    assert!(gets < ids.len() / 2, "{gets} GETs for {} rows, most of them on the disk", ids.len());
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Scans of databases in the shared RAM cache divide it. A database with a cache of its own does not.
#[test]
fn a_database_with_its_own_cache_does_not_share_its_window() {
    let _alone = alone();
    let store = bucket(&Shape { rows: 500, ..PLAIN });
    let mut o = options(&PLAIN, true);
    o.shared_ram_cache = None;
    o.cache_pages = 2048;
    let own = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
    let shared = S3SqliteDb::open_with_store(store, options(&PLAIN, true)).unwrap();
    let shares = || (share_of_cache(&own.state.inner.lock()), share_of_cache(&shared.state.inner.lock()));
    let before = shares();
    SHARED_SCANS.fetch_add(100, Ordering::Relaxed);
    let after = shares();
    SHARED_SCANS.fetch_sub(100, Ordering::Relaxed);
    assert_eq!(before.0, after.0);
    assert!(after.1 < before.1 / 50, "{before:?} {after:?}");
}

fn rng(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

/// Damaged pages: no panic, no endless loop, whatever the bytes are.
#[test]
fn damaged_pages_never_panic_or_loop() {
    let _alone = alone();
    let store = bucket(&Shape { rows: 1500, ..PLAIN });
    let mut o = options(&PLAIN, true);
    o.warmup_mode = WarmupMode::Full;
    let db = S3SqliteDb::open_with_store(store, o).unwrap();
    for sql in QUERIES {
        answer(db.conn(), sql);
    }
    let pages: Vec<(u32, Vec<u8>)> = {
        let g = db.state.inner.lock();
        (1..=g.commit_pages).filter_map(|p| Some((p, g.cache.peek_with(p, |b| b.to_vec())?))).collect()
    };
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let rounds = std::env::var("BTREE_FUZZ_ROUNDS").ok().and_then(|n| n.parse().ok()).unwrap_or(3);
    for _ in 0..rounds {
        // Not for all rounds at once: one thread renews the leases of every open database, and takes this lock.
        let g = &mut *db.state.inner.lock();
        for (p, page) in &pages {
            let mut page = page.clone();
            match rng(&mut seed) % 6 {
                0 => page.fill_with(|| rng(&mut seed) as u8),
                1 => {
                    for _ in 0..rng(&mut seed) % 64 {
                        let at = rng(&mut seed) as usize % page.len();
                        page[at] = rng(&mut seed) as u8;
                    }
                }
                // The header and the cell pointers are where it hurts.
                2 => {
                    for _ in 0..8 {
                        let at = rng(&mut seed) as usize % 64;
                        page[at] = rng(&mut seed) as u8;
                    }
                }
                // Children that point back up.
                3 => page[8..12].copy_from_slice(&(1 + rng(&mut seed) as u32 % g.commit_pages).to_be_bytes()),
                4 => page.truncate(rng(&mut seed) as usize % 4096),
                _ => {}
            }
            for i in 0..=(rng(&mut seed) % 700) as usize {
                if let Some(p) = Page::new(*p, &page) {
                    let _ = (p.child(i), p.rowid(i), p.entry(i, 4096), p.schema_row(i));
                }
            }
            g.cache.insert(*p, page);
        }
        let mut me = Predictor::default();
        for _ in 0..300 {
            let pgno = 2 + rng(&mut seed) as u32 % (g.commit_pages + 8);
            let _ = on_miss(g, &mut me, pgno);
            let missing = 2 + rng(&mut seed) as u32 % g.commit_pages;
            g.cache.invalidate(missing);
        }
    }
}
