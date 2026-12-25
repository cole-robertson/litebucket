use std::sync::atomic::AtomicBool;

use bytes::Bytes;
use litebucket_cas::ObjectData;

use super::*;
use crate::ops::{branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store_keys};

type Hook = Box<dyn FnMut(&Store, &str, &str) -> Option<S3Error> + Send>;

/// In-memory bucket that pages listings at 1,000 keys and can run code before any request.
#[derive(Default)]
struct Store {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    seq: AtomicU64,
    requests: Mutex<Vec<(String, String)>>,
    hook: Mutex<Option<Hook>>,
    /// Hide `delta_runs`, as a release that doesn't know the field would.
    parent: Option<Arc<Store>>,
    serial: AtomicBool,
}

impl Store {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    /// The same bucket as an older release sees it: unknown manifest fields are gone on read, and so
    /// on every write-back.
    fn old_release(self: &Arc<Self>) -> Arc<Self> {
        Arc::new(Self {
            parent: Some(Arc::clone(self)),
            ..Self::default()
        })
    }
    fn root(&self) -> &Store {
        self.parent.as_deref().unwrap_or(self)
    }
    fn on(&self, hook: impl FnMut(&Store, &str, &str) -> Option<S3Error> + Send + 'static) {
        *self.root().hook.lock() = Some(Box::new(hook));
    }
    fn off(&self) {
        *self.root().hook.lock() = None;
    }
    fn before(&self, op: &str, key: &str) -> Result<(), S3Error> {
        let root = self.root();
        root.requests.lock().push((op.into(), key.into()));
        let hook = root.hook.lock().take();
        if let Some(mut h) = hook {
            let res = h(root, op, key);
            let mut slot = root.hook.lock();
            if slot.is_none() {
                *slot = Some(h);
            }
            if let Some(e) = res {
                return Err(e);
            }
        }
        Ok(())
    }
    fn insert(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.root().seq.fetch_add(1, Ordering::Relaxed));
        self.root()
            .objects
            .write()
            .insert(key.into(), (body, etag.clone()));
        etag
    }
    fn keys(&self, part: &str) -> Vec<String> {
        let g = self.root().objects.read();
        g.keys().filter(|k| k.contains(part)).cloned().collect()
    }
    fn manifest(&self, prefix: &str) -> SnapshotManifest {
        let g = self.root().objects.read();
        serde_json::from_slice(&g[&format!("{prefix}/manifest.json")].0).unwrap()
    }
    fn remove(&self, key: &str) {
        self.root().objects.write().remove(key);
    }
    fn count(&self, op: &str, part: &str) -> usize {
        let g = self.root().requests.lock();
        g.iter().filter(|(o, k)| o == op && k.contains(part)).count()
    }
}

fn no_metrics() -> S3MetricsSnapshot {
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

fn unavailable(key: &str) -> S3Error {
    S3Error::Status {
        status: 503,
        key: key.into(),
        body: "SlowDown".into(),
    }
}

impl BlockingObjectStore for Store {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.before("get", key)?;
        let g = self.root().objects.read();
        let (body, etag) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        let mut body = body.clone();
        if self.parent.is_some()
            && key.ends_with("manifest.json")
            && let Ok(mut v) = serde_json::from_slice::<serde_json::Value>(&body)
        {
            v.as_object_mut().unwrap().remove("delta_runs");
            body = serde_json::to_vec(&v).unwrap();
        }
        Ok(ObjectData {
            body: Bytes::from(body),
            etag: etag.clone(),
        })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.before("range", key)?;
        let g = self.root().objects.read();
        let (body, _) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        let end = (end as usize + 1).min(body.len());
        Ok(Bytes::copy_from_slice(&body[(start as usize).min(end)..end]))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before("put", key)?;
        Ok(self.insert(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before("put", key)?;
        if self.root().objects.read().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.insert(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.before("cas", key)?;
        if self.root().objects.read().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.insert(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.before("delete", key)?;
        self.remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    fn list_prefix_after(
        &self,
        prefix: &str,
        after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        self.before("list", prefix)?;
        let g = self.root().objects.read();
        Ok(g.iter()
            .filter(|(k, _)| k.starts_with(prefix) && after.is_none_or(|a| k.as_str() > a))
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }
    fn list_prefix_first_page(&self, prefix: &str) -> Result<(Vec<ListedObject>, bool), S3Error> {
        let mut all = self.list_prefix(prefix)?;
        let more = all.len() > 1_000;
        all.truncate(1_000);
        Ok((all, more))
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        no_metrics()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        !self.root().serial.load(Ordering::Relaxed)
    }
}

/// Limits that layer even tiny databases, and fold after `frames` commits.
fn limits(frames: u64) -> DeltaLimits {
    DeltaLimits {
        enabled: true,
        min_fold_bytes: 0,
        fold_share: 0,
        min_tail_frames: frames,
        tail_frames_per_chunk: 0,
        ..DeltaLimits::default()
    }
}

fn opts(prefix: &str, every: u64) -> S3VfsOptions {
    let mut o = S3VfsOptions::new(prefix);
    o.compact_every_txids = every;
    o.retain_txids = 8;
    o.snapshot_chunk_pages = 64;
    o.cache_pages = 64;
    o.delta = limits(120);
    o
}

fn open(store: &Arc<Store>, o: S3VfsOptions) -> S3SqliteDb {
    S3SqliteDb::open_with_store(store.clone(), o).unwrap()
}

const ROWS: i64 = 1_500;

/// About 500 pages (8 chunks of 64), folded once.
fn seed(store: &Arc<Store>, prefix: &str, key: Option<EncryptionKey>) {
    let mut o = opts(prefix, 0);
    o.encryption_key = key;
    let db = open(store, o);
    db.conn()
        .execute_batch(&format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, pad TEXT NOT NULL);
             WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {ROWS})
             INSERT INTO t SELECT x, 0, hex(zeroblob(600)) FROM c;"
        ))
        .unwrap();
    db.compact().unwrap();
}

fn bump(db: &S3SqliteDb, i: i64) {
    db.conn()
        .execute(
            "UPDATE t SET n = n + 1 WHERE id = ?1",
            [i * 7_919 % ROWS + 1],
        )
        .unwrap();
}

fn total(db: &S3SqliteDb) -> i64 {
    let ok: String = db
        .conn()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ok, "ok");
    db.conn()
        .query_row("SELECT SUM(n) FROM t", [], |r| r.get(0))
        .unwrap()
}

/// Every reader there is must see `n` updates: this release, an older one, and `verify --deep`.
fn check(store: &Arc<Store>, prefix: &str, key: Option<&EncryptionKey>, n: i64) {
    let mut o = opts(prefix, 0);
    o.encryption_key = key.cloned();
    let db = open(store, o.clone());
    assert_eq!(total(&db), n, "fresh open");
    db.verify_ltx_chain().unwrap();
    assert_eq!(total(&open(&store.old_release(), o)), n, "older release");
}

#[test]
fn layers_small_changes_and_folds_a_long_tail() {
    let store = Store::new();
    seed(&store, "db", None);
    let base = store.manifest("db");
    let db = open(&store, opts("db", 16));
    for i in 0..112 {
        bump(&db, i);
    }
    let m = store.manifest("db");
    assert_eq!(m.snapshot_txid, base.snapshot_txid, "no fold yet");
    assert_eq!(m.chunks, base.chunks, "no chunk rewritten");
    assert_eq!(m.updated_at_ms, base.updated_at_ms, "still says when the base was made");
    assert_eq!(m.compacted_txid(), base.snapshot_txid + 112);
    assert!(m.delta_runs.len() <= MAX_RUNS);
    for t in base.snapshot_txid..=db.current_txid() {
        assert_eq!(store.keys(&format!("/ltx/{t:016x}.ltx")).len(), 1, "frame {t} kept");
    }
    check(&store, "db", None, 112);

    for i in 112..200 {
        bump(&db, i);
    }
    let m = store.manifest("db");
    assert!(m.snapshot_txid >= base.snapshot_txid + 120, "folded at the tail limit");
    check(&store, "db", None, 200);
}

#[test]
fn opens_from_the_runs_not_the_frames() {
    let store = Store::new();
    seed(&store, "db", None);
    let db = open(&store, opts("db", 16));
    for i in 0..100 {
        bump(&db, i);
    }
    store.requests.lock().clear();
    let fresh = open(&store, opts("db", 0));
    assert_eq!(fresh.current_txid(), db.current_txid());
    assert_eq!(store.count("range", "/ltx/"), 4, "only the frames after the last run");
    assert_eq!(
        store.count("range", "/snapshots/d"),
        store.manifest("db").delta_runs.len(),
        "one read per run"
    );
}

/// A scan of the base meets a page of a run every few pages. It must not start its read-ahead over
/// each time.
#[test]
fn a_scan_reads_through_the_runs() {
    let store = Store::new();
    seed(&store, "db", None);
    store.serial.store(true, Ordering::Relaxed);
    let scan = || {
        let mut o = opts("db", 0);
        o.cache_pages = 2_048;
        o.warmup_mode = WarmupMode::Off;
        let db = open(&store, o);
        store.requests.lock().clear();
        for order in ["ASC", "DESC"] {
            let sql = format!("SELECT SUM(n) FROM (SELECT n FROM t ORDER BY id {order})");
            db.conn().query_row(&sql, [], |r| r.get::<_, i64>(0)).unwrap();
            db.state.inner.lock().cache.clear();
        }
        store.count("range", "")
    };
    let folded = scan();
    let db = open(&store, opts("db", 16));
    for i in 0..48 {
        bump(&db, i);
    }
    assert!(!store.manifest("db").delta_runs.is_empty());
    let layered = scan();
    assert!(layered <= folded + 8, "{layered} requests with runs, {folded} without");
}

#[test]
fn folds_when_that_is_cheap_or_overdue() {
    let store = Store::new();
    seed(&store, "db", None);
    let folds = |edit: &dyn Fn(&mut DeltaLimits)| {
        let mut o = opts("db", 16);
        edit(&mut o.delta);
        let before = store.manifest("db").snapshot_txid;
        let db = open(&store, o);
        for i in 0..16 {
            bump(&db, i);
        }
        let m = store.manifest("db");
        assert_eq!(m.compacted_txid(), db.current_txid());
        m.snapshot_txid > before
    };
    assert!(!folds(&|_| ()));
    assert!(folds(&|l| l.enabled = false));
    assert!(folds(&|l| l.min_fold_bytes = 64 << 20));
    assert!(folds(&|l| l.fold_share = 1_000));
    assert!(folds(&|l| l.max_base_age_secs = 0));
}

#[test]
fn old_and_new_releases_share_a_prefix() {
    let store = Store::new();
    seed(&store, "db", None);
    let old = store.old_release();
    let mut old_opts = opts("db", 16);
    old_opts.delta.enabled = false;
    let (mut a, mut b) = (open(&store, opts("db", 16)), open(&old, old_opts));
    let (mut runs_seen, mut runs_dropped) = (0, 0);
    let mut had_runs = false;
    for i in 0..600i64 {
        // Uneven turns, so each compacts at every distance from the other's last one.
        let db = if (i / 23 + i / 41) % 2 == 0 { &mut a } else { &mut b };
        db.catch_up().unwrap();
        bump(db, i);
        let has_runs = !store.manifest("db").delta_runs.is_empty();
        runs_seen += i32::from(has_runs);
        runs_dropped += i32::from(had_runs && !has_runs);
        had_runs = has_runs;
        if i % 29 == 0 {
            check(&store, "db", None, i + 1);
        }
    }
    assert!(runs_seen > 50 && runs_dropped > 5, "{runs_seen} {runs_dropped}");
    check(&store, "db", None, 600);
}

#[test]
fn a_paused_writer_still_meets_its_412() {
    for tail in [40, 100, 170] {
        let store = Store::new();
        seed(&store, "db", None);
        let paused = open(&store, opts("db", 0));
        let db = open(&store, opts("db", 16));
        for i in 0..tail {
            bump(&db, i);
        }
        let err = paused.conn().execute("UPDATE t SET n = 1000000", []);
        assert!(err.is_err(), "tail {tail}: stale commit went through");
        assert!(paused.was_fenced());
        check(&store, "db", None, tail);
    }
}

#[test]
fn a_missing_or_damaged_run_costs_time_not_data() {
    for damage in [false, true] {
        let store = Store::new();
        seed(&store, "db", None);
        let db = open(&store, opts("db", 16));
        for i in 0..100 {
            bump(&db, i);
        }
        let run = store.manifest("db").delta_runs[0].key.clone();
        if damage {
            store.insert(&run, vec![7; 5_000]);
        } else {
            store.remove(&run);
        }
        assert_eq!(total(&open(&store, opts("db", 0))), 100);
        assert_eq!(total(&open(&store.old_release(), opts("db", 0))), 100);
        // The next compactions leave the bad run behind.
        for i in 100..200 {
            bump(&db, i);
        }
        assert!(store.manifest("db").delta_runs.iter().all(|r| r.key != run));
        check(&store, "db", None, 200);
    }
}

#[test]
fn open_handles_survive_the_collection_of_their_runs() {
    for pinned in [false, true] {
        let store = Store::new();
        seed(&store, "db", None);
        let db = open(&store, opts("db", 16));
        for i in 0..48 {
            bump(&db, i);
        }
        let mut o = opts("db", 0);
        o.cache_pages = 8;
        o.pin_txid = pinned.then(|| db.current_txid());
        let reader = open(&store, o);
        let old_runs = store.manifest("db").delta_runs;
        for i in 48..112 {
            bump(&db, i);
        }
        for r in &old_runs {
            store.remove(&r.key);
        }
        // Newer runs hold newer versions of the same pages. The reader must not see those.
        assert_eq!(total(&reader), 48, "pinned={pinned}");
    }
}

#[test]
fn a_pin_outlives_the_fold_that_passed_it() {
    let store = Store::new();
    seed(&store, "db", None);
    let mut o = opts("db", 16);
    o.retain_duration_secs = 3_600;
    let db = open(&store, o);
    for i in 0..48 {
        bump(&db, i);
    }
    let mut o = opts("db", 0);
    o.cache_pages = 8;
    o.pin_txid = Some(db.current_txid());
    let reader = open(&store, o);
    let runs = store.manifest("db").delta_runs;
    for i in 48..60 {
        bump(&db, i);
    }
    db.compact_and_gc().unwrap();
    assert!(store.manifest("db").snapshot_txid > reader.current_txid());
    for r in runs {
        store.remove(&r.key);
    }
    assert_eq!(total(&reader), 48);
}

#[test]
fn pins_anywhere_in_the_tail_restore_exactly() {
    let store = Store::new();
    seed(&store, "db", None);
    let from = store.manifest("db").snapshot_txid;
    let db = open(&store, opts("db", 16));
    for i in 0..100 {
        bump(&db, i);
    }
    for n in [0, 1, 15, 16, 17, 47, 48, 64, 79, 96, 97, 100] {
        let mut o = opts("db", 0);
        o.pin_txid = Some(from + n);
        assert_eq!(total(&open(&store, o)), n as i64);
        let out = std::env::temp_dir().join(format!("delta-pin-{}.db", uuid::Uuid::new_v4()));
        pull_sqlite_file_with_store_opts(store.clone(), "db", &out, Some(from + n), None).unwrap();
        let sum: i64 = Connection::open(&out)
            .unwrap()
            .query_row("SELECT SUM(n) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum, n as i64);
        std::fs::remove_file(&out).unwrap();
    }
}

/// Raw access to the state machine under `S3SqliteDb`, for page images SQLite would never write.
struct Raw {
    store: Arc<Store>,
    key: Option<EncryptionKey>,
}

impl Raw {
    const PAGES: u32 = 40;

    fn frame(&self, t: u64, commit_pages: u32, pages: &BTreeMap<u32, Vec<u8>>) {
        let body = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            t,
            t,
            1_000 + t as i64,
            pages,
            self.key.as_ref(),
        )
        .unwrap();
        self.store.insert(&format!("raw/ltx/{t:016x}.ltx"), body);
    }
    fn load(&self, store: &Arc<Store>, pin: Option<u64>) -> DbInner {
        let mut o = opts("raw", 0);
        o.encryption_key = self.key.clone();
        o.pin_txid = pin;
        let mut db = DbInner::configured(store.clone(), &o).unwrap();
        db.load_initial_index().unwrap();
        db
    }
    fn publish(&self, txid: u64) -> DeltaStep {
        publish(
            &(self.store.clone() as Arc<dyn BlockingObjectStore>),
            "raw/",
            txid,
            self.key.as_ref(),
            &limits(10_000),
            10_000,
            VfsMutantHooks::default(),
        )
        .unwrap()
    }
}

fn image(fill: u8) -> Vec<u8> {
    vec![fill; 4096]
}

/// Random commits that write, truncate, regrow and leave holes, compacted at random points. After
/// every step each reader must produce the exact page images of a plain model.
#[test]
fn random_tails_match_a_model_page_for_page() {
    for seed in 0..12u64 {
        let key = (seed % 2 == 1).then(EncryptionKey::generate_random);
        let raw = Raw { store: Store::new(), key };
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut rnd = |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        // A base of 40 full pages in chunks of 8.
        let first: BTreeMap<u32, Vec<u8>> = (1..=Raw::PAGES).map(|n| (n, image(1))).collect();
        raw.frame(1, Raw::PAGES, &first);
        let mut boot = raw.load(&raw.store, None);
        boot.snapshot_chunk_pages = 8;
        boot.compact().unwrap();

        let mut model: BTreeMap<u32, Vec<u8>> = first;
        let mut size = Raw::PAGES;
        let mut history = vec![(size, model.clone())];
        for t in 2..=60u64 {
            size = match rnd(6) {
                0 => rnd(u64::from(size)) as u32 + 1,
                1 => size + rnd(12) as u32,
                _ => size,
            };
            model.split_off(&(size + 1));
            let mut pages = BTreeMap::new();
            for _ in 0..=rnd(4) {
                let n = rnd(u64::from(size)) as u32 + 1;
                pages.insert(n, image((t + u64::from(n)) as u8));
            }
            raw.frame(t, size, &pages);
            model.extend(pages);
            history.push((size, model.clone()));
            if rnd(5) == 0 {
                assert!(!matches!(raw.publish(t), DeltaStep::Fold { .. }));
            }
            if rnd(25) == 0 {
                let mut db = raw.load(&raw.store, None);
                db.snapshot_chunk_pages = 8;
                db.compact().unwrap();
            }
            if t % 5 != 0 {
                continue;
            }
            let snap = raw.store.manifest("raw").snapshot_txid;
            for at in [t, snap + rnd(t - snap + 1)] {
                let (size, model) = &history[at as usize - 1];
                let pin = (at < t).then_some(at);
                let mut new = raw.load(&raw.store, pin);
                let mut old = raw.load(&raw.store.old_release(), pin);
                let second = load_index_at(
                    &(raw.store.clone() as Arc<dyn BlockingObjectStore>),
                    "raw/",
                    at,
                    *size,
                    8,
                    raw.key.as_ref(),
                    None,
                    true,
                )
                .unwrap()
                .expect("background loader");
                assert_eq!((new.commit_pages, old.commit_pages), (*size, *size));
                for n in 1..=*size {
                    let want = model.get(&n).cloned().unwrap_or_else(|| image(0));
                    let ctx = format!("seed {seed} txid {t} at {at} page {n}");
                    assert!(new.read_page(n).unwrap() == want, "{ctx}: new");
                    assert!(old.read_page(n).unwrap() == want, "{ctx}: old");
                    let got = second.page_index.get(n).map_or(image(0), |loc| {
                        let raw_page = raw.store.get_range(&loc.key, loc.start, loc.end).unwrap();
                        decode_stored_page(&raw_page, 4096, &loc, n, raw.key.as_ref(), false).unwrap()
                    });
                    assert!(got == want, "{ctx}: background loader");
                }
            }
        }
    }
}

/// A base plus 20 frames, ready for [`Raw::publish`].
fn raw_tail() -> Raw {
    let raw = Raw { store: Store::new(), key: None };
    let first = (1..=Raw::PAGES).map(|n| (n, image(1))).collect();
    raw.frame(1, Raw::PAGES, &first);
    raw.load(&raw.store, None).compact().unwrap();
    for t in 2..=21 {
        let pages = BTreeMap::from([(1, image(t as u8)), (t as u32, image(t as u8))]);
        raw.frame(t, Raw::PAGES, &pages);
    }
    raw
}

fn assert_raw_head(raw: &Raw) {
    for store in [raw.store.clone(), raw.store.old_release()] {
        let mut db = raw.load(&store, None);
        assert_eq!(db.current_txid, 21);
        assert_eq!(db.read_page(1).unwrap(), image(21));
        assert_eq!(db.read_page(9).unwrap(), image(9));
        assert_eq!(db.read_page(30).unwrap(), image(1));
    }
}

#[test]
fn publish_keeps_a_concurrent_hot_list_change() {
    let raw = raw_tail();
    let mut fired = false;
    raw.store.on(move |s, op, key| {
        if op == "cas" && !std::mem::replace(&mut fired, true) {
            let mut m = s.manifest("raw");
            m.hot_page_ranges = vec![[3, 2]];
            s.insert(key, serde_json::to_vec(&m).unwrap());
        }
        None
    });
    assert!(matches!(raw.publish(21), DeltaStep::Published { .. }));
    let m = raw.store.manifest("raw");
    assert_eq!((m.hot_page_ranges, m.delta_runs.len()), (vec![[3, 2]], 1));
    assert_raw_head(&raw);
}

#[test]
fn publish_yields_to_a_peer_that_moved_the_base_or_the_runs() {
    for peer_folds in [true, false] {
        let raw = raw_tail();
        let peer = Raw { store: raw.store.clone(), key: None };
        let mut fired = false;
        raw.store.on(move |_, op, _| {
            if op == "cas" && !std::mem::replace(&mut fired, true) {
                if peer_folds {
                    let mut db = peer.load(&peer.store, Some(15));
                    db.pin_txid = None;
                    db.compact().unwrap();
                } else {
                    assert!(matches!(peer.publish(18), DeltaStep::Published { .. }));
                }
            }
            None
        });
        let before = raw.store.manifest("raw").snapshot_txid;
        assert!(matches!(raw.publish(21), DeltaStep::Covered(_)));
        raw.store.off();
        let m = raw.store.manifest("raw");
        assert_eq!(m.snapshot_txid, if peer_folds { 15 } else { before });
        assert_eq!(m.compacted_txid(), if peer_folds { 15 } else { 18 });
        assert_raw_head(&raw);
        // Ours is left over, and the next one builds on the peer's.
        assert!(matches!(raw.publish(21), DeltaStep::Published { .. }));
        assert_raw_head(&raw);
    }
}

#[test]
fn publish_survives_a_failure_at_every_request() {
    let mut steps = 0;
    for landed in [false, true] {
        for fail_at in 0.. {
            let raw = raw_tail();
            raw.publish(9);
            let (mut n, hit) = (0, Arc::new(AtomicBool::new(false)));
            let hit2 = Arc::clone(&hit);
            raw.store.requests.lock().clear();
            raw.store.on(move |_, _, key| {
                n += 1;
                (n == fail_at + 1).then(|| {
                    hit2.store(true, Ordering::Relaxed);
                    unavailable(key)
                })
            });
            let store: Arc<dyn BlockingObjectStore> = if landed {
                Arc::new(LostReply(raw.store.clone()))
            } else {
                raw.store.clone()
            };
            let res = publish(
                &store,
                "raw/",
                21,
                None,
                &limits(10_000),
                10_000,
                VfsMutantHooks::default(),
            );
            raw.store.off();
            if !hit.load(Ordering::Relaxed) {
                assert!(res.is_ok());
                break;
            }
            steps += 1;
            assert_raw_head(&raw);
            // Whatever was left behind, the next attempt gets there.
            assert!(!matches!(raw.publish(21), DeltaStep::Fold { .. }));
            assert_eq!(raw.store.manifest("raw").compacted_txid(), 21);
            assert_raw_head(&raw);
        }
    }
    assert!(steps > 25, "{steps}");
}

/// Turns the failure of a write into a write that happened but whose response was lost.
struct LostReply(Arc<Store>);

impl BlockingObjectStore for LostReply {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.0.get_object(key)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.0.get_range(key, start, end)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.0.put_object(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.0.put_if_none_match(key, body.clone()).inspect_err(|_| {
            self.0.insert(key, body);
        })
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.0.put_if_match(key, body.clone(), etag).inspect_err(|e| {
            if !matches!(e, S3Error::PreconditionFailed(_)) {
                self.0.insert(key, body);
            }
        })
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.0.delete_object(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.0.list_prefix(prefix)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        no_metrics()
    }
    fn reset_metrics(&self) {}
}

#[test]
fn a_huge_commit_in_the_tail_becomes_the_base() {
    let store = Store::new();
    seed(&store, "db", None);
    let db = open(&store, opts("db", 16));
    for i in 0..20 {
        bump(&db, i);
    }
    // More than one chunk of dirty pages: a chunk commit. Its manifest update fails, so the live
    // manifest keeps the older base and runs while `ltx/` holds a frame that replaces the base.
    store.on(|_, op, key| (op == "cas" && key.ends_with("manifest.json")).then(|| unavailable(key)));
    db.conn().execute("UPDATE t SET n = n + 1, pad = pad || 'x'", []).unwrap();
    store.off();
    let m = store.manifest("db");
    assert!(m.snapshot_txid < db.current_txid() && !m.delta_runs.is_empty());
    check(&store, "db", None, 20 + ROWS);
    // That frame sits above the snapshot and names this database's chunks: a clone has to stream.
    let rep = clone_sqlite_prefix_with_store_keys(
        store.clone(), "db", "copy", None, None, false, None, None, true,
    )
    .unwrap();
    assert!(!rep.zero_copy);
    assert_eq!(total(&open(&store, opts("copy", 0))), 20 + ROWS);
    for i in 20..60 {
        bump(&db, i);
    }
    assert!(store.manifest("db").snapshot_txid > m.snapshot_txid);
    check(&store, "db", None, 60 + ROWS);
}

#[test]
fn vacuum_and_growth_in_the_tail() {
    let store = Store::new();
    seed(&store, "db", None);
    let mut o = opts("db", 5);
    o.delta.min_tail_frames = 1_000;
    let db = open(&store, o);
    let c = db.conn();
    let mut n = 0;
    for round in 0..6 {
        for i in 0..7 {
            bump(&db, i);
            n += 1;
        }
        c.execute("CREATE TABLE IF NOT EXISTS big (b BLOB)", []).unwrap();
        c.execute("INSERT INTO big VALUES (zeroblob(150000))", []).unwrap();
        if round % 2 == 1 {
            c.execute("DROP TABLE big", []).unwrap();
            c.execute_batch("VACUUM").unwrap();
        }
        check(&store, "db", None, n);
    }
}

#[test]
fn encrypted_tails_and_key_rotation() {
    let store = Store::new();
    let old_key = EncryptionKey::generate_random();
    seed(&store, "db", Some(old_key.clone()));
    let mut o = opts("db", 16);
    o.encryption_key = Some(old_key.clone());
    let db = open(&store, o);
    for i in 0..100 {
        bump(&db, i);
    }
    assert!(!store.manifest("db").delta_runs.is_empty());
    check(&store, "db", Some(&old_key), 100);
    let mut wrong = opts("db", 0);
    wrong.encryption_key = Some(EncryptionKey::generate_random());
    assert!(
        S3SqliteDb::open_with_store(store.clone(), wrong)
            .map(|d| d.read_page_raw(1).is_err())
            .unwrap_or(true)
    );
    drop(db);

    let new_key = EncryptionKey::generate_random();
    crate::ops::rekey_prefix_with_store(store.clone(), "db", new_key.clone(), Some(old_key)).unwrap();
    assert!(store.manifest("db").delta_runs.is_empty(), "a rekey rewrites the base");
    check(&store, "db", Some(&new_key), 100);
}

#[test]
fn rekey_encrypts_a_plaintext_tail() {
    let store = Store::new();
    seed(&store, "db", None);
    let db = open(&store, opts("db", 16));
    for i in 0..100 {
        bump(&db, i);
    }
    drop(db);
    assert!(!store.manifest("db").delta_runs.is_empty());
    let key = EncryptionKey::generate_random();
    crate::ops::rekey_prefix_with_store(store.clone(), "db", key.clone(), None).unwrap();
    assert!(store.manifest("db").delta_runs.is_empty());
    check(&store, "db", Some(&key), 100);
}

#[test]
fn a_new_wrapping_key_keeps_the_runs() {
    let store = Store::new();
    let kek = EncryptionKey::generate_random();
    let mut o = opts("db", 0);
    o.encryption_key = Some(kek.clone());
    o.envelope_encryption = true;
    open(&store, o.clone())
        .conn()
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, pad TEXT)")
        .unwrap();
    seed_rows(&store, &o);
    o.compact_every_txids = 16;
    let db = open(&store, o);
    for i in 0..40 {
        bump(&db, i);
    }
    let runs = store.manifest("db").delta_runs;
    assert!(!runs.is_empty());
    let next = EncryptionKey::generate_random();
    crate::ops::rekey_envelope_with_store(store.clone(), "db", kek, next.clone(), None).unwrap();
    assert_eq!(store.manifest("db").delta_runs, runs);
    check(&store, "db", Some(&next), 40);
}

fn seed_rows(store: &Arc<Store>, o: &S3VfsOptions) {
    let db = open(store, o.clone());
    db.conn()
        .execute_batch(&format!(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {ROWS})
             INSERT INTO t SELECT x, 0, hex(zeroblob(600)) FROM c;"
        ))
        .unwrap();
    db.compact().unwrap();
}

#[test]
fn branches_and_clones_copy_a_long_tail_in_a_few_objects() {
    for key in [None, Some(EncryptionKey::generate_random())] {
        let store = Store::new();
        seed(&store, "db", key.clone());
        let mut o = opts("db", 16);
        o.encryption_key = key.clone();
        let db = open(&store, o.clone());
        for i in 0..100 {
            bump(&db, i);
        }
        branch_sqlite_prefix_with_store_ttl(
            store.clone(), "db", "pr", None, false, key.clone(), key.clone(), true, None,
        )
        .unwrap();
        let rep = clone_sqlite_prefix_with_store_keys(
            store.clone(), "db", "copy", None, None, false, key.clone(), key.clone(), true,
        )
        .unwrap();
        assert!(rep.zero_copy, "though the snapshot's own frame is a chunk commit");
        assert!(store.keys("pr/ltx/").len() <= MAX_RUNS + 4);
        assert!(store.keys("copy/ltx/").len() <= MAX_RUNS + 5);
        for copy in ["pr", "copy"] {
            assert!(store.manifest(copy).delta_runs.is_empty(), "nothing borrowed from the source");
        }

        // The source folds, collects, and loses its own runs. Both copies keep their state and
        // compact their own commits on top of the merged frames.
        for i in 100..260 {
            bump(&db, i);
        }
        db.compact_and_gc().unwrap();
        check(&store, "db", key.as_ref(), 260);
        for copy in ["pr", "copy"] {
            let mut o = opts(copy, 16);
            o.encryption_key = key.clone();
            let c = open(&store, o);
            let snap = store.manifest(copy).snapshot_txid;
            for i in 0..40 {
                bump(&c, i);
            }
            if copy == "pr" {
                let m = store.manifest(copy);
                assert_eq!(m.snapshot_txid, snap, "an inherited tail doesn't force a fold");
                assert!(!m.delta_runs.is_empty());
            }
            let mut o = opts(copy, 0);
            o.encryption_key = key.clone();
            let fresh = open(&store, o.clone());
            assert_eq!(total(&fresh), 140);
            if copy == "copy" {
                fresh.verify_ltx_chain().unwrap();
            }
            assert_eq!(total(&open(&store.old_release(), o)), 140);
        }

        // A 3-way merge reopens `db` at the fork, long since folded over: 160 commits there and 40 on
        // the branch, on different rows.
        let rep = crate::ops::merge_branch_with_store(
            store.clone(),
            "pr",
            "db",
            None,
            crate::logical::MergeConflictPolicy::Fail,
            false,
            key.clone(),
            key.clone(),
        )
        .unwrap();
        assert!(rep.applied, "{rep:?}");
        check(&store, "db", key.as_ref(), 300);
        // A promote folds the source of its chunks first, then replaces the target.
        crate::ops::promote_branch_with_store(
            store.clone(), "copy", "db", None, true, key.clone(), key.clone(),
        )
        .unwrap();
        check(&store, "db", key.as_ref(), 140);
    }
}

#[test]
fn a_listing_longer_than_one_page() {
    let store = Store::new();
    seed(&store, "db", None);
    let base = store.manifest("db").snapshot_txid;
    let mut o = opts("db", 16);
    o.delta.min_tail_frames = 100_000;
    let db = open(&store, o);
    for i in 0..1_205 {
        bump(&db, i);
        // On and around every boundary: nothing after the last run, one frame, more than guessed.
        if [1_056, 1_057, 1_071, 1_200, 1_201, 1_205].contains(&(i + 1)) {
            assert_eq!(total(&open(&store, opts("db", 0))), i + 1);
        }
    }
    store.requests.lock().clear();
    let fresh = open(&store, opts("db", 0));
    assert_eq!(fresh.current_txid(), base + 1_205);
    assert!(store.count("range", "/ltx/") <= 16, "guesses only, no replay");

    // Without runs (an older release dropped them) every frame counts again.
    let mut m = store.manifest("db");
    m.delta_runs.clear();
    store.insert("db/manifest.json", serde_json::to_vec(&m).unwrap());
    assert_eq!(total(&open(&store, opts("db", 0))), 1_205);
    store.serial.store(true, Ordering::Relaxed);
    assert_eq!(total(&open(&store, opts("db", 0))), 1_205);
}

#[test]
fn a_handle_far_behind_reloads_from_the_runs() {
    let store = Store::new();
    seed(&store, "db", None);
    let mut o = opts("db", 16);
    o.delta.min_tail_frames = 10_000;
    let mut near = open(&store, opts("db", 0));
    let mut far = open(&store, opts("db", 0));
    let db = open(&store, o);
    for i in 0..200 {
        bump(&db, i);
        if i == 180 {
            near.catch_up().unwrap();
        }
    }
    store.requests.lock().clear();
    near.catch_up().unwrap();
    assert_eq!(store.count("range", "/ltx/"), 19, "a short gap is replayed");
    store.requests.lock().clear();
    far.catch_up().unwrap();
    assert!(store.count("range", "/ltx/") <= 16, "a long one is not");
    assert_eq!((total(&near), total(&far)), (200, 200));
}

#[test]
fn replaced_runs_go_after_a_grace_period() {
    let store = Store::new();
    seed(&store, "db", None);
    let mut o = opts("db", 16);
    o.delta.min_tail_frames = 10_000;
    let db = open(&store, o);
    for i in 0..400 {
        bump(&db, i);
    }
    let live = store.manifest("db");
    let live_keys: HashSet<String> = live.delta_runs.iter().map(|r| r.key.clone()).collect();
    let all = store.keys("/snapshots/d");
    assert!(all.len() > live_keys.len() + 5, "nothing collected inside the grace period");
    let named = |keys: &[String]| -> Vec<(RunName, String)> {
        keys.iter().map(|k| (parse_run_key(k).unwrap(), k.clone())).collect()
    };
    let now = Utc::now().timestamp_millis();
    assert!(retired_runs(named(&all), &live, now, 3_600_000).is_empty());
    let later: HashSet<String> =
        retired_runs(named(&all), &live, now + 3_600_001, 3_600_000).into_iter().collect();
    let expected: HashSet<String> =
        all.iter().filter(|k| !live_keys.contains(*k)).cloned().collect();
    assert_eq!(later, expected, "then every run nobody names, and no live one");

    // The same through the real collector: age every name (and the manifest) by two hours.
    let aged = |key: &str| {
        let n = parse_run_key(key).unwrap();
        let old = format!("d{:012x}", n.created_ms);
        key.replace(&old, &format!("d{:012x}", n.created_ms - 7_200_000))
    };
    let mut m = live.clone();
    for key in &all {
        let body = store.root().objects.read()[key].0.clone();
        store.remove(key);
        store.insert(&aged(key), body);
    }
    for r in &mut m.delta_runs {
        r.key = aged(&r.key);
    }
    store.insert("db/manifest.json", serde_json::to_vec(&m).unwrap());
    let db = open(&store, opts("db", 0));
    db.state.inner.lock().collect_garbage(&m).unwrap();
    let mut left = store.keys("/snapshots/d");
    let mut want: Vec<String> = m.delta_runs.iter().map(|r| r.key.clone()).collect();
    left.sort();
    want.sort();
    assert_eq!(left, want);
    check(&store, "db", None, 400);
}

#[test]
fn cleanup_after_a_fold_waits_and_then_leaves_only_what_is_live() {
    let store = Store::new();
    seed(&store, "db", None);
    let mut o = opts("db", 16);
    o.delta.collect_every_txids = 32;
    let db = open(&store, o);
    let first = store.manifest("db");
    let mut i = 0;
    let mut commit_until = |stop: &dyn Fn(&SnapshotManifest) -> bool| {
        while !stop(&store.manifest("db")) {
            bump(&db, i);
            i += 1;
        }
    };
    commit_until(&|m| m.snapshot_txid > first.snapshot_txid);
    let fold = store.manifest("db");
    for c in &first.chunks {
        assert_eq!(store.keys(&c.key).len(), 1, "readers of the replaced base get time to finish");
    }
    assert_eq!(store.keys(&format!("ltx/{:016x}.ltx", first.snapshot_txid + 1)).len(), 1);

    commit_until(&|m| m.compacted_txid() >= fold.snapshot_txid + 32);
    let m = store.manifest("db");
    assert_eq!(m.snapshot_txid, fold.snapshot_txid);
    let live: HashSet<&str> = m.chunks.iter().map(|c| c.key.as_str()).collect();
    assert!(store.keys("snapshots/c").iter().all(|k| live.contains(k.as_str())));
    let oldest = store.keys("db/ltx/").iter().filter_map(|k| parse_txid_from_key(k)).min();
    assert_eq!(oldest, Some(m.snapshot_txid), "the snapshot's own frame and the whole tail stay");
    let n = i;
    check(&store, "db", None, n);
}

#[test]
fn a_long_lived_run_gets_its_grace_when_it_is_replaced() {
    let live = |runs: &[(u64, u64, &str)], snapshot_txid, folded_ms| {
        let store = Store::new();
        seed(&store, "x", None);
        let mut m = store.manifest("x");
        m.snapshot_txid = snapshot_txid;
        m.updated_at_ms = folded_ms;
        m.delta_runs = runs
            .iter()
            .map(|(min, max, key)| DeltaRun {
                key: key.to_string(),
                min_txid: *min,
                max_txid: *max,
                pages: 1,
            })
            .collect();
        m
    };
    let key = |created, min, max| run_key("x/", created, min, max);
    let names = |keys: &[&String]| -> Vec<(RunName, String)> {
        keys.iter().map(|k| (parse_run_key(k).unwrap(), k.to_string())).collect()
    };
    let hour = 3_600_000;
    // `big` was live for ten hours next to newer small runs, and was merged away a minute ago.
    let (big, small) = (key(0, 101, 200), key(5 * hour, 201, 216));
    let all = key(10 * hour, 101, 232);
    let m = live(&[(101, 232, &all)], 100, 0);
    let seen = [&big, &small, &all];
    assert!(retired_runs(names(&seen), &m, 10 * hour + 60_000, hour).is_empty());
    assert_eq!(retired_runs(names(&seen), &m, 11 * hour, hour).len(), 2);
    // A fold replaces everything at or below it, at the time of the fold.
    let m = live(&[], 232, 20 * hour);
    assert!(!retired_runs(names(&[&all]), &m, 20 * hour + 1, hour).contains(&all));
    assert!(retired_runs(names(&[&all]), &m, 21 * hour, hour).contains(&all));
    // A run above everything the live manifest covers may be about to be named.
    let next = key(0, 233, 248);
    assert!(retired_runs(names(&[&next]), &m, 99 * hour, hour).is_empty());
}

#[test]
fn an_older_release_parses_a_run_name_as_its_last_txid() {
    let key = run_key("db/", 1_766_000_000_000, 5, 77);
    assert_eq!(parse_txid_from_key(&key), Some(77));
    let n = parse_run_key(&key).unwrap();
    assert_eq!((n.created_ms, n.min_txid, n.max_txid), (1_766_000_000_000, 5, 77));
    for other in [
        "db/snapshots/c00000000-000000000000002a-0123456789ab.ltx",
        "db/snapshots/chunk-000001-tx000000000000002a-01234567.ltx",
        "db/snapshots/boot-000000000000002a-0123456789ab.lbp",
        "db/ltx/000000000000002a.ltx",
    ] {
        assert!(parse_run_key(other).is_none(), "{other}");
    }
}

#[test]
fn a_run_outside_the_prefix_is_refused() {
    let store = Store::new();
    seed(&store, "db", None);
    let mut m = store.manifest("db");
    m.delta_runs = vec![DeltaRun {
        key: "other/snapshots/d000000000000-0000000000000009-0000000000000008-x.ltx".into(),
        min_txid: m.snapshot_txid + 1,
        max_txid: m.snapshot_txid + 2,
        pages: 1,
    }];
    assert!(validate_snapshot_manifest(&m, "db/", false).is_err());
}
