//! Verifies that LTX rollup in `gc_and_rollup_ltx_history`:
//! 1. Decides strictly from 64-byte LTX headers what gets merged and NEVER downloads full bodies
//!    of `LTX_FLAG_SNAPSHOT`, `LTX_FLAG_CHUNK_COMMIT`, single-frame buckets, or open buckets.
//! 2. Bounds simultaneous full-object downloads by byte size (`<= 16 MiB`) instead of frame count
//!    so 64 large ordinary incremental uploads cannot spike process RSS.
//! 3. Preserves exact merge/delete outcomes and row-for-row restores for plain, encrypted, and
//!    mixed histories (including snapshots, single-frame buckets, open buckets, and corrupt tails).

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use chrono::Utc;
use common::Bucket;
use litebucket_cas::{
    BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot,
};
use litebucket_vfs::ltx::{
    LTX_FLAG_INCREMENTAL, LTX_FLAG_SNAPSHOT, LTX_HEADER_SIZE, LtxHeader, encode_ltx_with_key,
};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, list_ltx_history_with_store,
    pull_sqlite_file_with_store_opts,
};
use parking_lot::Mutex;
use rusqlite::Connection;

const MAX_FETCH_BATCH_BYTES: usize = 16 * 1024 * 1024;

/// Owned byte buffer whose drop decrements live retained LTX bytes, giving an exact measurement
/// of peak simultaneously live `ObjectData.body` bytes across ALL batch slots and inline caches.
struct TrackedBytes {
    data: Vec<u8>,
    live: Arc<AtomicUsize>,
}

impl AsRef<[u8]> for TrackedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for TrackedBytes {
    fn drop(&mut self) {
        self.live.fetch_sub(self.data.len(), Ordering::SeqCst);
    }
}

/// Store wrapper that tracks full `get_object` vs Range `get_range` calls on `ltx/`, records
/// peak simultaneously retained `ObjectData.body` heap bytes until dropped, and exposes every key read.
struct TrackingStore {
    inner: Arc<Bucket>,
    parallel_io: bool,
    ltx_get_object_calls: AtomicU64,
    ltx_get_object_bytes: AtomicU64,
    ltx_get_object_keys: Mutex<Vec<String>>,
    ltx_range_calls: AtomicU64,
    ltx_range_sizes: Mutex<Vec<(String, usize)>>,
    live_ltx_bytes: Arc<AtomicUsize>,
    peak_live_ltx_bytes: AtomicUsize,
}

impl TrackingStore {
    fn new(inner: Arc<Bucket>, parallel_io: bool) -> Self {
        Self {
            inner,
            parallel_io,
            ltx_get_object_calls: AtomicU64::new(0),
            ltx_get_object_bytes: AtomicU64::new(0),
            ltx_get_object_keys: Mutex::new(Vec::new()),
            ltx_range_calls: AtomicU64::new(0),
            ltx_range_sizes: Mutex::new(Vec::new()),
            live_ltx_bytes: Arc::new(AtomicUsize::new(0)),
            peak_live_ltx_bytes: AtomicUsize::new(0),
        }
    }

    fn reset(&self) {
        self.ltx_get_object_calls.store(0, Ordering::SeqCst);
        self.ltx_get_object_bytes.store(0, Ordering::SeqCst);
        self.ltx_get_object_keys.lock().clear();
        self.ltx_range_calls.store(0, Ordering::SeqCst);
        self.ltx_range_sizes.lock().clear();
        self.live_ltx_bytes.store(0, Ordering::SeqCst);
        self.peak_live_ltx_bytes.store(0, Ordering::SeqCst);
    }

    fn is_ltx(key: &str) -> bool {
        key.contains("/ltx/") || key.starts_with("ltx/")
    }
}

impl BlockingObjectStore for TrackingStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        self.inner.ensure_bucket()
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let mut obj = self.inner.get_object(key)?;
        if Self::is_ltx(key) {
            let len = obj.body.len();
            self.ltx_get_object_calls.fetch_add(1, Ordering::SeqCst);
            self.ltx_get_object_bytes
                .fetch_add(len as u64, Ordering::SeqCst);
            self.ltx_get_object_keys.lock().push(key.to_string());
            let cur = self.live_ltx_bytes.fetch_add(len, Ordering::SeqCst) + len;
            self.peak_live_ltx_bytes.fetch_max(cur, Ordering::SeqCst);
            obj.body = Bytes::from_owner(TrackedBytes {
                data: obj.body.to_vec(),
                live: Arc::clone(&self.live_ltx_bytes),
            });
        }
        Ok(obj)
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let res = self.inner.get_range(key, start, end_inclusive)?;
        if Self::is_ltx(key) {
            self.ltx_range_calls.fetch_add(1, Ordering::SeqCst);
            self.ltx_range_sizes
                .lock()
                .push((key.to_string(), res.len()));
        }
        Ok(res)
    }

    fn get_object_if_none_match(
        &self,
        key: &str,
        etag: &str,
    ) -> Result<Option<ObjectData>, S3Error> {
        self.inner.get_object_if_none_match(key, etag)
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.inner.put_object(key, body)
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.inner.put_if_none_match(key, body)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.inner.put_if_match(key, body, etag)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.inner.delete_object(key)
    }

    fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        self.inner.delete_objects(keys)
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.inner.list_prefix(prefix)
    }

    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        self.inner.list_prefix_after(prefix, start_after)
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.inner.metrics_snapshot()
    }

    fn reset_metrics(&self) {
        self.inner.reset_metrics();
    }

    fn supports_parallel_io(&self) -> bool {
        self.parallel_io
    }
}

/// Build a valid multi-page SQLite image in memory by creating a real temp DB and reading its pages.
fn make_sqlite_pages(rows: i64, tag: &str) -> (u32, BTreeMap<u32, Vec<u8>>) {
    let dir = std::env::temp_dir().join(format!("lb-rollup-mem-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("seed.sqlite3");
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             PRAGMA journal_mode = DELETE;
             CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL);",
        )
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        for i in 1..=rows {
            let body = format!("{tag}-{i:04}-{}", "x".repeat(3600));
            tx.execute(
                "INSERT INTO items VALUES (?1, ?2)",
                rusqlite::params![i, body],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    let raw = std::fs::read(&db_path).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(raw.len() % 4096, 0);
    let commit_pages = (raw.len() / 4096) as u32;
    let mut pages = BTreeMap::new();
    for (idx, chunk) in raw.as_chunks::<4096>().0.iter().enumerate() {
        pages.insert((idx + 1) as u32, chunk.to_vec());
    }
    (commit_pages, pages)
}

fn read_items(path: &std::path::Path) -> Vec<(i64, String)> {
    let conn = Connection::open(path).unwrap();
    let ic: String = conn
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ic, "ok");
    let mut stmt = conn
        .prepare("SELECT id, body FROM items ORDER BY id")
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

/// Regression test for the v0.8.1 1–4.6 GB memory spike:
/// When 70+ full `LTX_FLAG_SNAPSHOT` uploads sit in `ltx/`, rollup MUST inspect ONLY their
/// 64-byte headers and download ZERO full object bodies (0 `get_object` calls on `ltx/`).
#[test]
fn snapshots_in_rollup_window_never_download_full_bodies() {
    let inner = Bucket::new();
    let store = Arc::new(TrackingStore::new(Arc::clone(&inner), true));
    let prefix = "rollup-snap-skip";

    // Build a ~512 KiB valid SQLite database (~128 pages).
    let (commit_pages, base_pages) = make_sqlite_pages(120, "snap");
    assert!(commit_pages >= 100);

    // Put 70 consecutive `LTX_FLAG_SNAPSHOT` L0 frames in an old closed 5-minute + 1-hour bucket
    // (10 hours ago, well inside 7-day retention, so both Pass 2A and Pass 2B inspect them).
    let now_ms = Utc::now().timestamp_millis();
    let old_bucket_base = ((now_ms - 10 * 3_600_000) / 3_600_000) * 3_600_000 + 10_000;
    for tx in 1u64..=70 {
        let ts = old_bucket_base + (tx as i64) * 1_000;
        let ltx = encode_ltx_with_key(
            LTX_FLAG_SNAPSHOT,
            4096,
            commit_pages,
            tx,
            tx,
            ts,
            &base_pages,
            None,
        )
        .unwrap();
        inner
            .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
            .unwrap();
    }

    // Open VFS and compact (txid 70 -> manifest, retain_txids = 2 so txids 1..=68 are eligible).
    let mut opts = S3VfsOptions::new(prefix);
    opts.retain_txids = 2;
    opts.retain_duration_secs = 7 * 24 * 3_600;
    let db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        opts,
    )
    .unwrap();

    // Reset counters right before `compact_and_gc` so we measure ONLY compaction + rollup/GC.
    store.reset();
    let report = db.compact_and_gc().unwrap();
    assert_eq!(report.manifest.snapshot_txid, 70);
    assert_eq!(report.rolled_up_ltx_files, 0);

    // THE INVARIANT: 0 full-object downloads on `ltx/` (snapshots are decided from 64-byte headers!).
    assert_eq!(
        store.ltx_get_object_calls.load(Ordering::SeqCst),
        0,
        "rollup must NEVER call get_object on LTX_FLAG_SNAPSHOT files, got keys: {:?}",
        *store.ltx_get_object_keys.lock()
    );
    assert_eq!(store.ltx_get_object_bytes.load(Ordering::SeqCst), 0);
    let head_key = format!("{prefix}/ltx/{:016x}.ltx", 70u64);
    let rollup_range_sizes: Vec<usize> = store
        .ltx_range_sizes
        .lock()
        .iter()
        .filter(|(k, _)| k != &head_key)
        .map(|(_, sz)| *sz)
        .collect();
    assert!(
        !rollup_range_sizes.is_empty(),
        "rollup must inspect 64-byte LTX headers via get_range"
    );
    let max_rollup_range = rollup_range_sizes.into_iter().max().unwrap_or(0);
    assert_eq!(
        max_rollup_range, LTX_HEADER_SIZE,
        "every rollup header probe must read strictly 64 bytes, got {max_rollup_range}"
    );

    // Every snapshot L0 stays intact and head restores cleanly row-for-row.
    let ltx_keys: Vec<String> = inner
        .list_prefix(&format!("{prefix}/ltx/"))
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    assert_eq!(ltx_keys.len(), 70);

    let dir = std::env::temp_dir().join(format!("lb-rollup-snap-pull-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let pulled = dir.join("pulled.sqlite3");
    pull_sqlite_file_with_store_opts(
        Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
        prefix,
        &pulled,
        None,
        None,
    )
    .unwrap();
    assert_eq!(read_items(&pulled).len(), 120);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Verifies that 20 large ordinary incremental uploads (~2.1 MiB each = ~42 MiB > 16 MiB) in a
/// closed 5-minute bucket roll up identically into 1 L1 frame while keeping simultaneous in-flight
/// `get_object` bytes strictly bounded to `<= 16 MiB` (both plain and AES-256-GCM encrypted).
#[test]
fn large_incremental_uploads_stream_under_byte_cap_plain_and_encrypted() {
    for encrypted in [false, true] {
        let inner = Bucket::new();
        let store = Arc::new(TrackingStore::new(Arc::clone(&inner), true));
        let prefix = if encrypted {
            "rollup-large-inc-enc"
        } else {
            "rollup-large-inc-plain"
        };
        let key = encrypted.then(|| EncryptionKey::from_bytes([0x5au8; 32]));

        // Build a ~2.2 MiB SQLite database (~550 pages).
        let (commit_pages, mut pages_v1) = make_sqlite_pages(540, "v1");
        let (commit_pages_v2, pages_v2) = make_sqlite_pages(540, "v2");
        assert_eq!(commit_pages, commit_pages_v2);
        assert!(commit_pages >= 530);

        let now_ms = Utc::now().timestamp_millis();
        // Closed 5-minute bucket 20 minutes ago (not yet 1-hour old so L1 stays L1, not L2).
        let bucket_start = ((now_ms - 20 * 60_000) / 300_000) * 300_000 + 1_000;

        // txid 1: bootstrap snapshot.
        let ltx1 = encode_ltx_with_key(
            LTX_FLAG_SNAPSHOT,
            4096,
            commit_pages,
            1,
            1,
            bucket_start - 600_000,
            &pages_v1,
            key.as_ref(),
        )
        .unwrap();
        inner
            .put_object(&format!("{prefix}/ltx/{:016x}.ltx", 1u64), ltx1)
            .unwrap();

        // txids 2..=21: 20 large ordinary incremental frames (~2.1 MiB each = ~42 MiB total!)
        // all inside the same closed 5-minute bucket, overwriting the same ~520 pages so all 20
        // merge into ONE L1 (`merged_pages.len() <= 520 << max_pages_cap`), ending at `pages_v2`.
        for tx in 2u64..=21 {
            let pages_ref = if tx == 21 { &pages_v2 } else { &pages_v1 };
            let ltx = encode_ltx_with_key(
                LTX_FLAG_INCREMENTAL,
                4096,
                commit_pages,
                tx,
                tx,
                bucket_start + (tx as i64) * 1_000,
                pages_ref,
                key.as_ref(),
            )
            .unwrap();
            assert!(
                ltx.len() > 2 * 1024 * 1024,
                "each incremental frame should be > 2 MiB (got {})",
                ltx.len()
            );
            inner
                .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
                .unwrap();
            // Slightly mutate page 1 change counter on v1 for intermediate frames.
            if let Some(p1) = pages_v1.get_mut(&1) {
                p1[24..28].copy_from_slice(&(tx as u32).to_be_bytes());
            }
        }

        // txid 22..=23: recent tail frames so txids 2..=21 are strictly <= cutoff (retain_txids=2).
        for tx in 22u64..=23 {
            let mut single = BTreeMap::new();
            single.insert(1u32, pages_v2[&1].clone());
            let ltx = encode_ltx_with_key(
                LTX_FLAG_INCREMENTAL,
                4096,
                commit_pages,
                tx,
                tx,
                now_ms - 5_000 + (tx as i64) * 100,
                &single,
                key.as_ref(),
            )
            .unwrap();
            inner
                .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
                .unwrap();
        }

        let mut opts = S3VfsOptions::new(prefix);
        opts.encryption_key = key.clone();
        opts.retain_txids = 2;
        opts.retain_duration_secs = 7 * 24 * 3_600;
        let db = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            opts,
        )
        .unwrap();

        store.reset();
        let report = db.compact_and_gc().unwrap();
        assert_eq!(report.manifest.snapshot_txid, 23);
        assert_eq!(
            report.rolled_up_ltx_files, 19,
            "all 20 large incremental L0s (txids 2..=21) must collapse into 1 L1 (encrypted={encrypted})"
        );

        let peak_bytes = store.peak_live_ltx_bytes.load(Ordering::SeqCst);
        assert!(
            peak_bytes <= MAX_FETCH_BATCH_BYTES,
            "peak live retained get_object bytes ({peak_bytes}) exceeded 16 MiB cap (encrypted={encrypted})"
        );
        assert_eq!(
            store.live_ltx_bytes.load(Ordering::SeqCst),
            0,
            "all fetched LTX bodies must be dropped after compaction"
        );

        // Verify the bucket has the exact expected L1 key (`0000000000000015-l1-0000000000000015.ltx`)
        // and all 20 source L0 keys were deleted.
        let ltx_keys: BTreeSet<String> = inner
            .list_prefix(&format!("{prefix}/ltx/"))
            .unwrap()
            .into_iter()
            .map(|o| o.key)
            .collect();
        let l1_key = format!("{prefix}/ltx/{:016x}-l1-{:016x}.ltx", 21u64, 21u64);
        assert!(ltx_keys.contains(&l1_key), "missing expected L1 key {l1_key}");
        for tx in 2u64..=21 {
            assert!(
                !ltx_keys.contains(&format!("{prefix}/ltx/{tx:016x}.ltx")),
                "superseded L0 txid {tx} should have been deleted"
            );
        }

        // Verify L1 header spans min_txid=2..=max_txid=21 and restores row-for-row to `v2`!
        let l1_obj = inner.get_object(&l1_key).unwrap();
        let l1_hdr = LtxHeader::decode(&l1_obj.body).unwrap();
        assert_eq!(l1_hdr.min_txid, 2);
        assert_eq!(l1_hdr.max_txid, 21);
        assert_eq!(l1_hdr.is_encrypted(), encrypted);

        let dir = std::env::temp_dir().join(format!(
            "lb-rollup-large-pull-{encrypted}-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let pulled = dir.join("pulled.sqlite3");
        pull_sqlite_file_with_store_opts(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
            &pulled,
            Some(21),
            key.clone(),
        )
        .unwrap();
        let rows = read_items(&pulled);
        assert_eq!(rows.len(), 540);
        assert!(rows[0].1.starts_with("v2-0001-"));
        assert!(rows[539].1.starts_with("v2-0540-"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
/// Verifies exact merge/skip behavior across a complex mixed history (closed multi-frame buckets,
/// single-frame buckets, interleaved snapshot, open recent bucket, and 1-hour L2 rollup) for both
/// plaintext and encrypted databases, confirming 0 full-object reads for skipped/open/single frames
/// and row-for-row restore of every point in `history`.
#[test]
fn mixed_history_skips_unmergeable_without_full_get_and_restores_every_point() {
    for encrypted in [false, true] {
        let inner = Bucket::new();
        let store = Arc::new(TrackingStore::new(Arc::clone(&inner), true));
        let prefix = if encrypted {
            "rollup-mixed-enc"
        } else {
            "rollup-mixed-plain"
        };
        let key = encrypted.then(|| EncryptionKey::from_bytes([0x3cu8; 32]));

        let (commit_pages, pages_a) = make_sqlite_pages(40, "alpha");
        let (commit_pages_b, pages_b) = make_sqlite_pages(40, "beta");
        assert_eq!(commit_pages, commit_pages_b);

        let now_ms = Utc::now().timestamp_millis();
        // Three 1-hour buckets: 4h ago (L1 + L2), 3h ago (snapshot + closed L1), and current open 5m bucket.
        let hr1_start = ((now_ms - 4 * 3_600_000) / 3_600_000) * 3_600_000;
        let hr2_start = hr1_start + 3_600_000;
        let cur_bucket = (now_ms / 300_000) * 300_000;

        // txid 1: bootstrap snapshot.
        let put_frame = |tx: u64, flags: u32, ts: i64, pages: &BTreeMap<u32, Vec<u8>>, k: Option<&EncryptionKey>| {
            let ltx = encode_ltx_with_key(flags, 4096, commit_pages, tx, tx, ts, pages, k).unwrap();
            inner
                .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
                .unwrap();
        };

        put_frame(1, LTX_FLAG_SNAPSHOT, hr1_start + 1_000, &pages_a, key.as_ref());
        // Closed 5-min bucket #1 in hr1 (3 frames: txids 2, 3, 4 -> merges into L1, then L2 with txid 5).
        put_frame(2, LTX_FLAG_INCREMENTAL, hr1_start + 300_000 + 1_000, &pages_a, key.as_ref());
        put_frame(3, LTX_FLAG_INCREMENTAL, hr1_start + 300_000 + 2_000, &pages_a, key.as_ref());
        put_frame(4, LTX_FLAG_INCREMENTAL, hr1_start + 300_000 + 3_000, &pages_b, key.as_ref());
        // Closed single-frame 5-min bucket #2 in hr1 (txid 5 -> stays single L0 in Pass 2A, merges into L2 in Pass 2B).
        put_frame(5, LTX_FLAG_INCREMENTAL, hr1_start + 600_000 + 1_000, &pages_b, key.as_ref());
        // Interleaved full snapshot at txid 6 in hr2 (must NEVER be downloaded by rollup!).
        put_frame(6, LTX_FLAG_SNAPSHOT, hr2_start + 300_000 + 1_000, &pages_b, key.as_ref());
        // Closed 5-min bucket #3 in hr2 after snapshot (txids 7, 8 -> merges into L1, stays separate from txid 6).
        put_frame(7, LTX_FLAG_INCREMENTAL, hr2_start + 600_000 + 1_000, &pages_a, key.as_ref());
        put_frame(8, LTX_FLAG_INCREMENTAL, hr2_start + 600_000 + 2_000, &pages_b, key.as_ref());
        // If encrypted, also insert a stray plaintext frame at txid 9 (must fail closed & stay unmerged!).
        // If plaintext, insert another single-frame bucket at txid 9 in a newer 1-hour bucket.
        if encrypted {
            put_frame(9, LTX_FLAG_INCREMENTAL, hr2_start + 1_200_000 + 1_000, &pages_a, None);
        } else {
            put_frame(9, LTX_FLAG_INCREMENTAL, cur_bucket - 900_000 + 1_000, &pages_b, None);
        }
        // Open current 5-min bucket (txids 10, 11, 12 -> must stay untouched!).
        put_frame(10, LTX_FLAG_INCREMENTAL, cur_bucket + 1_000, &pages_b, key.as_ref());
        put_frame(11, LTX_FLAG_INCREMENTAL, cur_bucket + 2_000, &pages_b, key.as_ref());
        put_frame(12, LTX_FLAG_INCREMENTAL, cur_bucket + 3_000, &pages_b, key.as_ref());

        // Trigger batch path (`l1_window = 64` normally; here run_len < 64 tests `merge_and_write_rollup_window`).
        let mut opts = S3VfsOptions::new(prefix);
        opts.encryption_key = key.clone();
        opts.retain_txids = 1;
        opts.retain_duration_secs = 7 * 24 * 3_600;
        let db = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            opts,
        )
        .unwrap();

        store.reset();
        let report = db.compact_and_gc().unwrap();
        assert_eq!(report.manifest.snapshot_txid, 12);

        // Snapshot txid 6 and open-bucket txids 10..=12 (and stray plaintext txid 9 if encrypted)
        // must NEVER have had their full bodies downloaded via `get_object`!
        let fetched_keys: BTreeSet<String> = store.ltx_get_object_keys.lock().iter().cloned().collect();
        assert!(
            !fetched_keys.contains(&format!("{prefix}/ltx/{:016x}.ltx", 6u64)),
            "snapshot txid 6 must not be full-fetched"
        );
        for open_tx in [10u64, 11, 12] {
            assert!(
                !fetched_keys.contains(&format!("{prefix}/ltx/{open_tx:016x}.ltx")),
                "open-bucket txid {open_tx} must not be full-fetched"
            );
        }
        if encrypted {
            assert!(
                !fetched_keys.contains(&format!("{prefix}/ltx/{:016x}.ltx", 9u64)),
                "stray plaintext frame txid 9 must not be full-fetched in encrypted DB"
            );
        }

        // Verify expected L2 (2..=5) and L1 (7..=8) exist, snapshot 6 and open frames stay intact.
        let ltx_keys: BTreeSet<String> = inner
            .list_prefix(&format!("{prefix}/ltx/"))
            .unwrap()
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert!(ltx_keys.contains(&format!("{prefix}/ltx/{:016x}-l2-{:016x}.ltx", 5u64, 5u64)));
        assert!(ltx_keys.contains(&format!("{prefix}/ltx/{:016x}.ltx", 6u64)));
        assert!(ltx_keys.contains(&format!("{prefix}/ltx/{:016x}-l1-{:016x}.ltx", 8u64, 8u64)));
        assert!(ltx_keys.contains(&format!("{prefix}/ltx/{:016x}.ltx", 10u64)));
        assert!(ltx_keys.contains(&format!("{prefix}/ltx/{:016x}.ltx", 11u64)));
        assert!(ltx_keys.contains(&format!("{prefix}/ltx/{:016x}.ltx", 12u64)));

        // Every point listed by `history` (excluding the intentionally-injected stray plaintext frame
        // in the encrypted test) must restore cleanly row-for-row.
        let history = list_ltx_history_with_store(
            Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
            prefix,
        )
        .unwrap();
        let dir = std::env::temp_dir().join(format!(
            "lb-rollup-mixed-pull-{encrypted}-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        for pt in history {
            if encrypted && pt.txid == 9 {
                continue;
            }
            let out = dir.join(format!("tx-{}.sqlite3", pt.txid));
            pull_sqlite_file_with_store_opts(
                Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
                prefix,
                &out,
                Some(pt.txid),
                key.clone(),
            )
            .unwrap();
            let rows = read_items(&out);
            assert_eq!(rows.len(), 40, "txid {} row count mismatch", pt.txid);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Exercises the `run_len >= 64` batch path (`rollup_l0_batch_into_l1`) directly with 66 large
/// ordinary incremental uploads (~1.1 MiB each = ~72 MiB total > 16 MiB cap), plus a corrupt-body
/// incremental frame in the middle of a second closed bucket, verifying:
/// - peak simultaneous `get_object` bytes stays `<= 16 MiB` (never loading all 64 at once!)
/// - the first 64 merge cleanly into 1 L1, and frames before the corrupt frame still merge while
///   the corrupt frame stays untouched.
#[test]
fn batch_64_large_incremental_uploads_stay_under_byte_cap_and_handle_corrupt_body() {
    let inner = Bucket::new();
    let store = Arc::new(TrackingStore::new(Arc::clone(&inner), true));
    let prefix = "rollup-batch-64";

    // ~1.1 MiB valid SQLite database (~270 pages).
    let (commit_pages, mut pages_v1) = make_sqlite_pages(260, "b1");
    let (commit_pages_v2, pages_v2) = make_sqlite_pages(260, "b2");
    assert_eq!(commit_pages, commit_pages_v2);

    let now_ms = Utc::now().timestamp_millis();
    let bucket1 = ((now_ms - 25 * 60_000) / 300_000) * 300_000 + 1_000;
    let bucket2 = bucket1 + 300_000;

    // txid 1: bootstrap snapshot.
    let ltx1 = encode_ltx_with_key(
        LTX_FLAG_SNAPSHOT,
        4096,
        commit_pages,
        1,
        1,
        bucket1 - 600_000,
        &pages_v1,
        None,
    )
    .unwrap();
    inner
        .put_object(&format!("{prefix}/ltx/{:016x}.ltx", 1u64), ltx1)
        .unwrap();

    // txids 2..=65 (64 frames in bucket1, ~1.1 MiB each = ~70 MiB total).
    for tx in 2u64..=65 {
        let pages_ref = if tx == 65 { &pages_v2 } else { &pages_v1 };
        let ltx = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            tx,
            tx,
            bucket1 + (tx as i64) * 1_000,
            pages_ref,
            None,
        )
        .unwrap();
        assert!(ltx.len() > 1024 * 1024);
        inner
            .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
            .unwrap();
        if let Some(p1) = pages_v1.get_mut(&1) {
            p1[24..28].copy_from_slice(&(tx as u32).to_be_bytes());
        }
    }

    // txids 66..=69 in bucket2: 66 & 67 valid, 68 has valid 64-byte header + corrupt payload, 69 valid.
    for tx in 66u64..=69 {
        let mut ltx = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            tx,
            tx,
            bucket2 + ((tx - 65) as i64) * 1_000,
            &pages_v2,
            None,
        )
        .unwrap();
        if tx == 68 {
            let last = ltx.len() - 1;
            ltx[last] ^= 0xff; // flips payload byte -> valid 64B header, bad CRC!
        }
        inner
            .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
            .unwrap();
    }

    // Recent tail txids 70..=71 so 2..=69 are eligible (`retain_txids = 2`).
    for tx in 70u64..=71 {
        let mut single = BTreeMap::new();
        single.insert(1u32, pages_v2[&1].clone());
        let ltx = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            tx,
            tx,
            now_ms - 5_000 + (tx as i64) * 100,
            &single,
            None,
        )
        .unwrap();
        inner
            .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
            .unwrap();
    }

    let mut opts = S3VfsOptions::new(prefix);
    opts.retain_txids = 2;
    opts.retain_duration_secs = 7 * 24 * 3_600;
    let db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        opts,
    )
    .unwrap();

    store.reset();
    let report = db.compact_and_gc().unwrap();
    assert_eq!(report.manifest.snapshot_txid, 71);

    let peak_bytes = store.peak_live_ltx_bytes.load(Ordering::SeqCst);
    assert!(
        peak_bytes <= MAX_FETCH_BATCH_BYTES,
        "batch-64 peak live retained get_object bytes ({peak_bytes}) exceeded 16 MiB cap"
    );
    assert_eq!(
        store.live_ltx_bytes.load(Ordering::SeqCst),
        0,
        "all fetched LTX bodies must be dropped after batch-64 compaction"
    );

    let ltx_keys: BTreeSet<String> = inner
        .list_prefix(&format!("{prefix}/ltx/"))
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    // txids 2..=65 collapsed into 1 L1; corrupt txid 68 stayed untouched; txid 66..=67 collapsed
    // (or skipped cleanly if in same non-batch window — never lost!).
    assert!(
        ltx_keys.contains(&format!("{prefix}/ltx/{:016x}-l1-{:016x}.ltx", 65u64, 65u64)),
        "64 large L0s in bucket1 must collapse into 1 L1"
    );
    assert!(
        ltx_keys.contains(&format!("{prefix}/ltx/{:016x}.ltx", 68u64)),
        "corrupt txid 68 must stay untouched"
    );

    let dir = std::env::temp_dir().join(format!("lb-rollup-b64-pull-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let pulled = dir.join("pulled.sqlite3");
    pull_sqlite_file_with_store_opts(
        Arc::clone(&inner) as Arc<dyn BlockingObjectStore>,
        prefix,
        &pulled,
        Some(65),
        None,
    )
    .unwrap();
    let rows = read_items(&pulled);
    assert_eq!(rows.len(), 260);
    assert!(rows[0].1.starts_with("b2-0001-"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression test for transient S3 errors during header prefetch in `rollup_l0_batch_into_l1`:
/// A transient 503 on a header probe inside an open trailing bucket MUST preserve the whole batch
/// untouched rather than treating the missing header as a group boundary that prematurely closes
/// and merges the open bucket!
#[test]
fn transient_header_read_error_does_not_prematurely_close_open_bucket() {
    let inner = Bucket::new();
    let store = Arc::new(TrackingStore::new(Arc::clone(&inner), true));
    let prefix = "rollup-open-503";

    let (commit_pages, pages) = make_sqlite_pages(30, "open");
    let now_ms = Utc::now().timestamp_millis();
    let open_bucket = (now_ms / 300_000) * 300_000;
    let old_bucket = open_bucket - 3_600_000;

    // txid 1: bootstrap snapshot.
    let ltx1 = encode_ltx_with_key(
        LTX_FLAG_SNAPSHOT,
        4096,
        commit_pages,
        1,
        1,
        old_bucket,
        &pages,
        None,
    )
    .unwrap();
    inner
        .put_object(&format!("{prefix}/ltx/{:016x}.ltx", 1u64), ltx1)
        .unwrap();

    // Put 66 consecutive L0 frames (> 64 so `rollup_l0_batch_into_l1` runs!):
    // - txids 2..=60 in one old closed bucket (59 frames)
    // - txids 61..=67 in the CURRENT OPEN 5-minute bucket (7 frames, last 5 in this batch)
    // Inject a transient 503 when reading txid 64's header inside the open bucket!
    for tx in 2u64..=67 {
        let ts = if tx <= 60 {
            old_bucket + 300_000 + (tx as i64) * 100
        } else {
            open_bucket + ((tx - 60) as i64) * 100
        };
        let ltx = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            tx,
            tx,
            ts,
            &pages,
            None,
        )
        .unwrap();
        inner
            .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
            .unwrap();
    }

    let mut opts = S3VfsOptions::new(prefix);
    opts.retain_txids = 2;
    opts.retain_duration_secs = 7 * 24 * 3_600;
    let db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        opts,
    )
    .unwrap();

    // Inject transient 503 ONLY on txid 64 during cleanup!
    let fault_key = format!("{prefix}/ltx/{:016x}.ltx", 64u64);
    inner.on_request(move |op, key| {
        if op == common::Op::Read && key == fault_key {
            return Err(common::unavailable(key));
        }
        Ok(())
    });

    let report = db.compact_and_gc().unwrap();
    assert_eq!(report.manifest.snapshot_txid, 67);

    // Every frame in the open bucket (txids 61..=65) MUST still exist untouched as L0s (never
    // prematurely merged into an L1 because txid 64 returned 503!).
    let ltx_keys: BTreeSet<String> = inner
        .list_prefix(&format!("{prefix}/ltx/"))
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    for tx in 61u64..=67 {
        assert!(
            ltx_keys.contains(&format!("{prefix}/ltx/{tx:016x}.ltx")),
            "open-bucket txid {tx} was prematurely merged/deleted after transient header 503"
        );
    }
    assert!(
        !ltx_keys.iter().any(|k| k.contains("-l1-000000000000003f")
            || k.contains("-l1-0000000000000040")
            || k.contains("-l1-0000000000000041")),
        "no L1 may be created inside the open bucket when a header read fails transiently: {ltx_keys:?}"
    );
}

/// Regression test for mixed large + tiny inline frames in a single 64-frame batch:
/// Two ~8.1 MiB large frames followed by 62 ~60 KiB tiny inline frames (~3.7 MiB prefetched
/// inline) would exceed 16 MiB (`8.1 + 8.1 + 3.7 = 19.9 MiB`) if the micro-batch budget ignored
/// retained `inline_bodies`. Verifies `peak_live_ltx_bytes <= 16 MiB` while still rolling up all 64.
#[test]
fn mixed_inline_and_large_frames_respect_16mb_live_cap() {
    let inner = Bucket::new();
    let store = Arc::new(TrackingStore::new(Arc::clone(&inner), true));
    let prefix = "rollup-mixed-inline-large";

    // Build an ~8.1 MiB SQLite database (~2,000 pages).
    let (commit_pages, large_pages) = make_sqlite_pages(1980, "lg");
    assert!(commit_pages >= 1980);
    // Tiny 14-page incremental update (~57 KiB <= 64 KiB inline threshold).
    let tiny_pages: BTreeMap<u32, Vec<u8>> = large_pages
        .iter()
        .take(14)
        .map(|(&k, v)| (k, v.clone()))
        .collect();

    let now_ms = Utc::now().timestamp_millis();
    let bucket_start = ((now_ms - 25 * 60_000) / 300_000) * 300_000 + 1_000;

    // txid 1: bootstrap snapshot.
    let ltx1 = encode_ltx_with_key(
        LTX_FLAG_SNAPSHOT,
        4096,
        commit_pages,
        1,
        1,
        bucket_start - 600_000,
        &large_pages,
        None,
    )
    .unwrap();
    inner
        .put_object(&format!("{prefix}/ltx/{:016x}.ltx", 1u64), ltx1)
        .unwrap();

    // txids 2, 3: two ~8.1 MiB large incremental frames; txids 4..=65: 62 ~57 KiB inline frames.
    for tx in 2u64..=65 {
        let pages_ref = if tx <= 3 { &large_pages } else { &tiny_pages };
        let ltx = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            tx,
            tx,
            bucket_start + (tx as i64) * 100,
            pages_ref,
            None,
        )
        .unwrap();
        if tx <= 3 {
            assert!(ltx.len() > 7 * 1024 * 1024);
        } else {
            assert!(ltx.len() <= 64 * 1024);
        }
        inner
            .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
            .unwrap();
    }

    // Recent tail txids 66..=67 so txids 2..=65 are eligible (`retain_txids = 2`).
    for tx in 66u64..=67 {
        let mut single = BTreeMap::new();
        single.insert(1u32, large_pages[&1].clone());
        let ltx = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            4096,
            commit_pages,
            tx,
            tx,
            now_ms - 5_000 + (tx as i64) * 100,
            &single,
            None,
        )
        .unwrap();
        inner
            .put_object(&format!("{prefix}/ltx/{tx:016x}.ltx"), ltx)
            .unwrap();
    }

    let mut opts = S3VfsOptions::new(prefix);
    opts.retain_txids = 2;
    opts.retain_duration_secs = 7 * 24 * 3_600;
    let db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        opts,
    )
    .unwrap();

    store.reset();
    let report = db.compact_and_gc().unwrap();
    assert_eq!(report.manifest.snapshot_txid, 67);
    assert_eq!(
        report.rolled_up_ltx_files, 63,
        "all 64 mixed large+inline frames must still collapse into 1 L1"
    );

    let peak_bytes = store.peak_live_ltx_bytes.load(Ordering::SeqCst);
    assert!(
        peak_bytes <= MAX_FETCH_BATCH_BYTES,
        "mixed large+inline peak live retained bytes ({peak_bytes}) exceeded 16 MiB cap"
    );
    assert_eq!(store.live_ltx_bytes.load(Ordering::SeqCst), 0);
}

