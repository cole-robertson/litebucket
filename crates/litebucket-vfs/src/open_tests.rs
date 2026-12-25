//! Opening against a store that pages its listings and lets a compaction land in the middle.

use super::*;
use bytes::Bytes;
use litebucket_cas::ObjectData;

type Hook = Box<dyn FnOnce() + Send>;

/// In-memory store with S3's paged listings. `on_list(n, ..)` runs a hook just before the n-th LIST
/// after `watch()` answers, once the manifest has been read.
#[derive(Default)]
struct PagedStore {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    page: usize,
    ignores_start_after: bool,
    serial: bool,
    scope: Option<String>,
    manifest_reads: AtomicUsize,
    /// `start-after` (or continuation) of every LIST request for `ltx/`.
    lists: Mutex<Vec<Option<String>>>,
    list_hook: Mutex<Option<(usize, Hook)>>,
    frame_hook: Mutex<Option<Hook>>,
}

impl PagedStore {
    fn new(page: usize) -> Self {
        Self { page, ..Self::default() }
    }
    fn watch(&self) {
        self.lists.lock().clear();
        self.manifest_reads.store(0, Ordering::SeqCst);
    }
    fn lists(&self) -> Vec<Option<String>> {
        self.lists.lock().clone()
    }
    fn on_list(&self, n: usize, hook: impl FnOnce() + Send + 'static) {
        self.watch();
        *self.list_hook.lock() = Some((n, Box::new(hook)));
    }
    fn on_frame(&self, hook: impl FnOnce() + Send + 'static) {
        *self.frame_hook.lock() = Some(Box::new(hook));
    }
    fn hooks_ran(&self) -> bool {
        self.list_hook.lock().is_none() && self.frame_hook.lock().is_none()
    }
    fn frames(&self) -> Vec<String> {
        self.objects.lock().keys().filter(|k| k.contains("/ltx/")).cloned().collect()
    }
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, Ordering::SeqCst));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
    fn list_page(&self, prefix: &str, after: Option<&str>) -> (Vec<ListedObject>, bool) {
        let n = {
            let mut lists = self.lists.lock();
            if prefix.ends_with("/ltx/") {
                lists.push(after.map(str::to_string));
            }
            lists.len()
        };
        let mut hook = self.list_hook.lock();
        if hook.as_ref().is_some_and(|(at, _)| *at == n) {
            let (_, run) = hook.take().unwrap();
            drop(hook);
            while self.manifest_reads.load(Ordering::SeqCst) == 0 {
                std::thread::yield_now();
            }
            run();
        }
        let objects = self.objects.lock();
        let mut keys = objects
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && after.is_none_or(|a| k.as_str() > a));
        let page = keys
            .by_ref()
            .take(self.page)
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
            .collect();
        (page, keys.next().is_some())
    }
}

impl BlockingObjectStore for PagedStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.objects.lock().get(key).cloned();
        if key.ends_with("/manifest.json") {
            self.manifest_reads.fetch_add(1, Ordering::SeqCst);
        }
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        if key.contains("/ltx/") {
            let hook = self.frame_hook.lock().take();
            if let Some(run) = hook {
                run();
            }
        }
        let (body, _) =
            self.objects.lock().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    fn list_prefix_after(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ListedObject>, S3Error> {
        let (mut all, mut more) = self.list_page(prefix, after.filter(|_| !self.ignores_start_after));
        while more {
            let last = all.last().unwrap().key.clone();
            let (page, m) = self.list_page(prefix, Some(&last));
            all.extend(page);
            more = m;
        }
        Ok(all)
    }
    fn list_prefix_first_page(&self, prefix: &str) -> Result<(Vec<ListedObject>, bool), S3Error> {
        Ok(self.list_page(prefix, None))
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        !self.serial
    }
    fn bucket_scope(&self) -> Option<String> {
        self.scope.clone()
    }
}

const FRAME: &str = "db/ltx/";

fn key(txid: u64) -> String {
    format!("{FRAME}{txid:016x}.ltx")
}

fn open(store: &Arc<PagedStore>, change: impl FnOnce(&mut S3VfsOptions)) -> Result<S3SqliteDb, VfsError> {
    let mut opts = S3VfsOptions::new("db");
    change(&mut opts);
    S3SqliteDb::open_with_store(Arc::clone(store) as Arc<dyn BlockingObjectStore>, opts)
}

/// A writer that keeps `retain` frames, with the table there: txid 1.
fn writer(store: &Arc<PagedStore>, retain: u64) -> S3SqliteDb {
    let db = open(store, |o| o.retain_txids = retain).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    assert_eq!(db.current_txid(), 1);
    db
}

/// One row per commit, so every missing frame is a missing or stale row.
fn commit(db: &S3SqliteDb, n: u64) {
    for _ in 0..n {
        let id = db.current_txid() as i64;
        db.conn().execute("INSERT INTO t VALUES (?1, hex(randomblob(700)))", [id]).unwrap();
    }
}

fn rows(db: &S3SqliteDb) -> Vec<(i64, String)> {
    let mut st = db.conn().prepare("SELECT id, v FROM t ORDER BY id").unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().collect::<Result<_, _>>().unwrap()
}

#[test]
fn open_skips_history_the_snapshot_covers() {
    let store = Arc::new(PagedStore::new(4));
    let db = writer(&store, 1_000);
    commit(&db, 40);
    db.compact_and_gc().unwrap();
    commit(&db, 3);
    assert_eq!(store.frames().len(), 44, "history is retained");

    store.watch();
    let cold = open(&store, |_| {}).unwrap();
    assert_eq!(store.lists(), [None, Some(key(41))]);
    assert_eq!((cold.current_txid(), rows(&cold)), (44, rows(&db)));

    // The same through the existence check that hands its first page to the open.
    store.watch();
    assert!(s3_prefix_exists_and_prefetch(store.as_ref(), "paged-bucket", "db").unwrap());
    let (_, page) = take_prefetched_list("paged-bucket", "db/").unwrap();
    assert_eq!(store.lists(), [None]);
    let all = finish_listing(store.as_ref(), FRAME, page, 41).unwrap();
    let newer = all.iter().filter(|o| o.key > key(41)).count();
    assert_eq!((store.lists().len(), newer), (2, 3));
}

#[test]
fn a_history_of_one_page_costs_one_list() {
    let store = Arc::new(PagedStore::new(1000));
    let db = writer(&store, 1_000);
    commit(&db, 10);
    db.compact_and_gc().unwrap();
    commit(&db, 3);
    store.watch();
    let cold = open(&store, |_| {}).unwrap();
    assert_eq!(rows(&cold), rows(&db));
    assert_eq!(store.lists(), [None]);
    assert_eq!(store.manifest_reads.load(Ordering::SeqCst), 1);
}

#[test]
fn a_long_tail_never_costs_more_lists_than_paging_through() {
    // The base is inside the first page, or there is none: go on from the page, don't read it twice.
    for compacted in [true, false] {
        let store = Arc::new(PagedStore::new(8));
        let db = writer(&store, 1_000);
        commit(&db, 2);
        if compacted {
            db.compact_and_gc().unwrap();
        }
        commit(&db, 27);
        store.watch();
        let cold = open(&store, |_| {}).unwrap();
        assert_eq!(rows(&cold), rows(&db));
        assert_eq!(store.lists(), [None, Some(key(8)), Some(key(16)), Some(key(24))]);
    }
}

#[test]
fn a_pinned_open_lists_from_the_manifest_it_starts_from() {
    let store = Arc::new(PagedStore::new(4));
    let db = writer(&store, 1_000);
    commit(&db, 11);
    let older = db.compact_and_gc().unwrap().manifest;
    commit(&db, 9);
    let at_21 = rows(&db);
    commit(&db, 9);
    db.compact_and_gc().unwrap();
    commit(&db, 5);
    assert_eq!((older.snapshot_txid, db.current_txid()), (12, 35));

    // Above the manifest (txid 30): from the manifest.
    store.watch();
    let cold = open(&store, |o| o.pin_txid = Some(33)).unwrap();
    assert_eq!((cold.current_txid(), rows(&cold).len()), (33, 32));
    assert_eq!(store.lists()[..2], [None, Some(key(30))]);

    // Below it, that manifest is no base. The frames right after the pin's real base must be there...
    let cold = open(&store, |o| o.pin_txid = Some(21)).unwrap();
    assert_eq!((cold.current_txid(), rows(&cold)), (21, at_21.clone()));

    // ...and an older manifest the caller knows is where the listing goes on from.
    store.watch();
    let cold = open(&store, |o| {
        o.pin_txid = Some(21);
        o.base_manifest_override = Some(older);
    })
    .unwrap();
    assert_eq!((cold.current_txid(), rows(&cold)), (21, at_21));
    assert_eq!(store.lists()[..2], [None, Some(key(12))]);
}

#[test]
fn an_overlay_on_a_busy_database_skips_history_too() {
    let scope = Some(format!("overlay-{}", uuid::Uuid::new_v4()));
    let store = Arc::new(PagedStore { scope, ..PagedStore::new(4) });
    let db = writer(&store, 1_000);
    commit(&db, 40);
    db.compact_and_gc().unwrap();
    commit(&db, 3);
    let path = std::env::temp_dir().join(format!("{}.lbo", uuid::Uuid::new_v4()));
    let opts = overlay::OverlayOptions { source: "litebucket://db".into(), ..Default::default() };
    store.watch();
    let backend = Arc::clone(&store) as Arc<dyn BlockingObjectStore>;
    let branch = overlay::OverlaySession::create_with_store(&path, opts, backend, None).unwrap();
    assert_eq!(store.lists(), [None, Some(key(41))]);
    let n: i64 = branch.conn().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 43);
    drop(branch);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_store_that_ignores_start_after_still_opens_right() {
    let store = Arc::new(PagedStore { ignores_start_after: true, ..PagedStore::new(4) });
    let db = writer(&store, 1_000);
    commit(&db, 9);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    let cold = open(&store, |_| {}).unwrap();
    assert_eq!((cold.current_txid(), rows(&cold)), (19, rows(&db)));
}

/// A compaction with the shortest retention there is, plus one more commit, from another node.
fn compact_and_commit(store: &Arc<PagedStore>) -> impl FnOnce() + Send + 'static {
    let peer = open(store, |o| o.retain_txids = 1).unwrap();
    move || {
        peer.compact_and_gc().unwrap();
        commit(&peer, 1);
    }
}

#[test]
fn a_compaction_between_the_manifest_and_the_listing_leaves_no_hole() {
    // (keys per LIST page, LIST the compaction lands before, one request at a time)
    for (page, before_list, serial) in [(1000, 1, false), (1000, 1, true), (4, 2, false), (4, 2, true)] {
        for has_manifest in [true, false] {
            let store = Arc::new(PagedStore { serial, ..PagedStore::new(page) });
            let db = writer(&store, 1_000);
            commit(&db, 9);
            if has_manifest {
                db.compact_and_gc().unwrap();
            }
            commit(&db, 9);
            let compact = compact_and_commit(&store);
            store.on_list(before_list, compact);
            let cold = open(&store, |_| {}).unwrap();
            assert!(store.hooks_ran());
            let case = format!("page={page} serial={serial} manifest={has_manifest}");
            let ids: Vec<i64> = rows(&cold).into_iter().map(|r| r.0).collect();
            assert_eq!(ids, (1..=19).collect::<Vec<i64>>(), "{case}");
            assert_eq!(cold.current_txid(), 20, "{case}");
        }
    }
}

#[test]
fn a_compaction_between_the_listing_and_the_frames_does_not_fail_the_open() {
    let store = Arc::new(PagedStore::new(1000));
    let db = writer(&store, 1_000);
    commit(&db, 9);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    let compact = compact_and_commit(&store);
    store.on_frame(compact);
    let cold = open(&store, |_| {}).unwrap();
    assert!(store.hooks_ran());
    assert_eq!((cold.current_txid(), rows(&cold).len()), (20, 19));
}

#[test]
fn a_background_reload_leaves_no_hole_and_skips_history() {
    let store = Arc::new(PagedStore::new(4));
    let db = writer(&store, 1_000);
    commit(&db, 20);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    let s3 = Arc::clone(&store) as Arc<dyn BlockingObjectStore>;
    let reload =
        || fetch_full_index_off_lock(&s3, "db/", "db/manifest.json", FRAME, None, 4096, None, true);
    store.watch();
    let snap = reload().unwrap();
    assert_eq!((snap.current_txid, &store.lists()[..2]), (30, &[None, Some(key(21))][..]));

    let compact = compact_and_commit(&store);
    store.on_list(2, compact);
    assert!(matches!(reload(), Err(VfsError::S3(S3Error::NotFound(_)))));
    assert!(store.hooks_ran());
    // The next poll starts from the new manifest.
    assert_eq!(reload().unwrap().current_txid, 31);
}

#[test]
fn a_frame_that_is_really_gone_fails_the_open_after_one_more_try() {
    let store = Arc::new(PagedStore::new(1000));
    let db = writer(&store, 1_000);
    commit(&db, 3);
    db.compact_and_gc().unwrap();
    commit(&db, 9);
    store.delete_object(&key(7)).unwrap();
    store.delete_object(&key(8)).unwrap();
    store.watch();
    let err = open(&store, |_| {}).err().unwrap().to_string();
    assert!(err.contains("db/ltx/ has no frames for txid 7..=8"), "{err}");
    assert_eq!(store.lists().len(), 2);
    // Everything before the hole is still there for a pinned open.
    assert_eq!(rows(&open(&store, |o| o.pin_txid = Some(6)).unwrap()).len(), 5);
}

#[test]
fn shrinking_and_growing_again_never_leaves_pages_past_the_end() {
    let store = Arc::new(PagedStore::new(1000));
    let db = writer(&store, 1_000);
    db.conn()
        .execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
             INSERT INTO t SELECT i, hex(randomblob(900)) FROM n;",
        )
        .unwrap();
    let mut follower = open(&store, |_| {}).unwrap();
    assert_eq!(rows(&follower).len(), 200);
    let big = db.commit_pages_count();
    db.conn().execute_batch("DELETE FROM t WHERE id <= 180; VACUUM;").unwrap();
    let small = db.commit_pages_count();
    assert!(small < big / 2);

    follower.catch_up().unwrap();
    let cold = open(&store, |_| {}).unwrap();
    for reader in [&follower, &cold] {
        let g = reader.state.inner.lock();
        assert!((small + 1..=big).all(|pg| g.page_index.get(pg).is_none() && !g.cache.contains(pg)));
    }

    commit(&db, 30);
    follower.catch_up().unwrap();
    let cold = open(&store, |_| {}).unwrap();
    for reader in [&follower, &cold] {
        assert_eq!(rows(reader), rows(&db));
        let check: String =
            reader.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(check, "ok");
    }
}

#[test]
fn a_frame_with_pages_past_its_own_end_truncates() {
    let hdr = |commit_pages| LtxHeader {
        flags: LTX_FLAG_INCREMENTAL,
        page_size: 4096,
        commit_pages,
        min_txid: 1,
        max_txid: 1,
        timestamp_ms: 0,
        page_count: 2,
        payload_crc64: 0,
    };
    assert!(!frame_truncates(0, &hdr(5), &[1, 5]));
    assert!(!frame_truncates(5, &hdr(5), &[1, 5]));
    assert!(!frame_truncates(5, &hdr(9), &[1, 9]));
    assert!(frame_truncates(9, &hdr(5), &[1]));
    assert!(frame_truncates(5, &hdr(5), &[1, 6]));
}
