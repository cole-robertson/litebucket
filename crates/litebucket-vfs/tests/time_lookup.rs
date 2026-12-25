//! `--at` finds a frame by searching the timestamps instead of reading all of them. The answer must
//! be the one a full scan gives: the last point before the first commit stamped later.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::ltx::{LTX_HEADER_SIZE, LtxHeader, encode_ltx};
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, SnapshotChunk, SnapshotManifest, list_ltx_history_with_store,
    resolve_txid_at_timestamp_with_store, restore_in_place_with_store,
};
use parking_lot::Mutex;

const MINUTE: i64 = 60_000;
const START: i64 = 1_790_000_000_000;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    requests: AtomicUsize,
}

impl Bucket {
    fn frame(&self, key: String, min: u64, max: u64, time: i64) {
        let page = BTreeMap::from([(1u32, vec![0u8; 512])]);
        let body = encode_ltx(0, 512, 1, min, max, time, &page).unwrap();
        self.objects.lock().insert(key, body);
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.requests.fetch_add(1, SeqCst);
        let body = self.objects.lock().get(key).cloned();
        let body = body.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { etag: format!("\"{}\"", body.len()), body: body.into() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.objects.lock().insert(key.into(), body);
        Ok("\"e\"".into())
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.put_object(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, _: &str) -> Result<String, S3Error> {
        self.put_object(key, body)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.requests.fetch_add(1, SeqCst);
        let g = self.objects.lock();
        let hits = g.range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix));
        Ok(hits
            .map(|(k, b)| ListedObject { key: k.clone(), size: b.len() as u64, etag: "\"e\"".into() })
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

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

/// What the product did before it searched, written out from the raw objects: every point sorted by
/// txid, a frame hiding the snapshot of the same txid, up to the first point stamped later.
fn full_scan(b: &Bucket, target: i64) -> Option<(u64, String, i64)> {
    let g = b.objects.lock();
    let time = |key: &str| LtxHeader::decode(&g[key]).unwrap().timestamp_ms;
    let mut points: BTreeMap<u64, (String, i64)> = BTreeMap::new();
    if let Some(m) = g.get("db/manifest.json") {
        let m: SnapshotManifest = serde_json::from_slice(m).unwrap();
        let point = if m.chunks.is_empty() {
            (m.snapshot_key.clone(), time(&m.snapshot_key))
        } else {
            ("db/manifest.json".to_string(), m.updated_at_ms)
        };
        points.insert(m.snapshot_txid, point);
    }
    for key in g.keys().filter(|k| k.starts_with("db/ltx/")) {
        let txid = u64::from_str_radix(&key[7..23], 16).unwrap();
        points.insert(txid, (key.clone(), time(key)));
    }
    let until = points.into_iter().take_while(|(_, (_, t))| *t <= target);
    until.last().map(|(txid, (key, t))| (txid, key, t))
}

fn search(b: &Arc<Bucket>, target: i64) -> Option<(u64, String, i64)> {
    resolve_txid_at_timestamp_with_store(b.clone(), "db", target)
        .unwrap()
        .map(|f| (f.txid, f.key, f.timestamp_ms))
}

/// A random history. The writer changes now and then, and each node's clock is off by up to
/// `max_error` ms, drifting a little. Some runs of frames are rolled up, the oldest have expired, and
/// there may be a snapshot anywhere.
fn history(rng: &mut Rng, max_error: i64) -> (Arc<Bucket>, Vec<i64>) {
    let b = Arc::new(Bucket::default());
    let n = 1 + rng.below(400);
    let pace = [1, 1_000, 20_000, 10 * MINUTE as u64][rng.below(4) as usize];
    let mut offsets = [0i64; 3];
    for o in &mut offsets {
        *o = rng.below(2 * max_error as u64 + 1) as i64 - max_error;
    }
    let (mut now, mut node) = (START, 0);
    let mut times = vec![0; n as usize + 1];
    for t in &mut times[1..] {
        now += rng.below(2 * pace) as i64;
        if rng.one_in(30) {
            node = rng.below(3) as usize;
        }
        if max_error > 0 {
            offsets[node] = (offsets[node] + rng.below(21) as i64 - 10).clamp(-max_error, max_error);
        }
        *t = now + offsets[node];
    }
    let first = 1 + rng.below(n) * rng.below(2);
    let mut t = first;
    while t <= n {
        let last = (t + 1 + rng.below(20)).min(n);
        if rng.one_in(4) && last > t {
            let level = 1 + rng.below(2);
            b.frame(format!("db/ltx/{last:016x}-l{level}-{last:016x}.ltx"), t, last, times[last as usize]);
            // A rollup that was interrupted before it had deleted its sources.
            if rng.one_in(3) {
                b.frame(format!("db/ltx/{last:016x}.ltx"), last, last, times[last as usize]);
            }
            t = last + 1;
        } else {
            b.frame(format!("db/ltx/{t:016x}.ltx"), t, t, times[t as usize]);
            t += 1;
        }
    }
    if !rng.one_in(3) {
        let txid = first.saturating_sub(1).max(1) + rng.below(n - first + 2) * rng.below(2);
        if rng.one_in(2) {
            b.objects.lock().remove(&format!("db/ltx/{txid:016x}.ltx"));
        }
        // Compacted some time after the commit, and updated since by `ttl` or a key rotation.
        let updated_at_ms = times[txid.min(n) as usize].max(START) + rng.below(40 * pace) as i64;
        let key = format!("db/snapshots/c00000000-{txid:016x}-abcdefabcdef.ltx");
        let legacy = rng.one_in(4);
        b.frame(key.clone(), 1, txid, updated_at_ms);
        let mut m: SnapshotManifest = serde_json::from_value(serde_json::json!({
            "snapshot_txid": txid, "page_size": 512, "commit_pages": 1, "updated_at_ms": updated_at_ms,
        }))
        .unwrap();
        if legacy {
            m.snapshot_key = key;
        } else {
            m.chunks = vec![SnapshotChunk {
                chunk_idx: 0, key, txid, page_count: 1, data_offset: 68, encrypted: false, checksum: None,
            }];
        }
        b.objects.lock().insert("db/manifest.json".into(), serde_json::to_vec(&m).unwrap());
    }
    (b, times)
}

/// Targets worth asking for: around the stamps, before everything, and after everything.
fn targets(rng: &mut Rng, times: &[i64]) -> Vec<i64> {
    let mut out = vec![0, START - 60 * MINUTE, i64::MAX, i64::MIN];
    for _ in 0..12 {
        let t = times[1 + rng.below(times.len() as u64 - 1) as usize];
        out.extend([t - 1, t, t + 1, t + rng.below(MINUTE as u64) as i64]);
    }
    out
}

#[test]
fn the_search_gives_the_answer_of_a_full_scan() {
    // Clocks that only go forward, clocks a second apart, and clocks as far apart as S3 lets two
    // writers be (each within 15 minutes of S3's own).
    for max_error in [0, 500, 15 * MINUTE] {
        let mut rng = Rng(max_error as u64 + 1);
        for round in 0..50 {
            let (b, times) = history(&mut rng, max_error);
            for target in targets(&mut rng, &times) {
                assert_eq!(
                    search(&b, target),
                    full_scan(&b, target),
                    "round {round}, clocks off by {max_error} ms, target {target}"
                );
            }
        }
    }
}

/// Clocks further apart than S3 allows. The search can now miss an earlier frame stamped later than
/// the target, and only that: it never stops too early.
#[test]
fn with_impossible_clocks_the_search_errs_on_the_later_side_only() {
    let mut rng = Rng(77);
    let (mut asked, mut differ) = (0, 0);
    for _ in 0..50 {
        let (b, times) = history(&mut rng, 300 * MINUTE);
        for target in targets(&mut rng, &times) {
            let (new, old) = (search(&b, target), full_scan(&b, target));
            asked += 1;
            if new != old {
                differ += 1;
                let new = new.expect("the scan found a point, so the search must");
                assert!(old.is_none_or(|o| o.0 < new.0));
                assert!(new.2 <= target, "the point itself is never stamped later than the target");
            }
        }
    }
    println!("clocks up to 10 h apart: {differ} of {asked} answers differ");
    assert!(differ * 100 < asked, "{differ} of {asked}");
}

#[test]
fn the_search_reads_few_headers() {
    for (gap_ms, most) in [(MINUTE, 200), (10_000, 350), (1_000, 2_300), (100, 10_100)] {
        let b = Arc::new(Bucket::default());
        for t in 1..=10_000u64 {
            b.frame(format!("db/ltx/{t:016x}.ltx"), t, t, START + t as i64 * gap_ms);
        }
        b.requests.store(0, SeqCst);
        assert_eq!(search(&b, START + 5_000 * gap_ms + 1).unwrap().0, 5_000);
        let n = b.requests.load(SeqCst);
        println!("a commit every {gap_ms} ms: {n} requests");
        assert!(n <= most, "a commit every {gap_ms} ms: {n} requests");
    }
}

/// On a real database: every point the history offers is found again by its time, restores to what
/// was there, and reports when it was committed. A time before the oldest point finds nothing.
#[test]
fn restore_at_a_time_brings_back_that_state() {
    let b = Arc::new(Bucket::default());
    let mut opts = S3VfsOptions::new("db");
    opts.retain_txids = 20;
    let db = S3SqliteDb::open_with_store(b.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (v INTEGER); INSERT INTO t VALUES (0);").unwrap();
    let mut wrote = BTreeMap::new();
    for v in 1..=60i64 {
        db.conn().execute("UPDATE t SET v = ?1", [v]).unwrap();
        wrote.insert(db.current_txid(), v);
        if v == 40 {
            db.compact_and_gc().unwrap();
        }
    }
    drop(db);
    // One commit every 5 minutes.
    for (key, body) in b.objects.lock().iter_mut().filter(|(k, _)| k.starts_with("db/ltx/")) {
        let mut hdr = LtxHeader::decode(body).unwrap();
        hdr.timestamp_ms = START + u64::from_str_radix(&key[7..23], 16).unwrap() as i64 * 5 * MINUTE;
        body[..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
    }
    let head = *wrote.last_key_value().unwrap().0;
    for txid in [head - 15, head - 7, head] {
        let at = START + txid as i64 * 5 * MINUTE + MINUTE;
        let found = resolve_txid_at_timestamp_with_store(b.clone(), "db", at).unwrap().unwrap();
        assert_eq!(found.txid, txid);
        let copy = Arc::new(Bucket::default());
        *copy.objects.lock() = b.objects.lock().clone();
        let rep = restore_in_place_with_store(copy.clone(), "db", txid, None).unwrap();
        assert_eq!(rep.source_timestamp_iso, Some(found.timestamp_iso));
        let db = S3SqliteDb::open_with_store(copy, S3VfsOptions::new("db")).unwrap();
        let v: i64 = db.conn().query_row("SELECT v FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(v, wrote[&txid]);
    }
    let oldest = list_ltx_history_with_store(b.clone(), "db").unwrap()[0].timestamp_ms;
    assert!(oldest > START + 5 * MINUTE, "the first commits should have expired");
    assert!(resolve_txid_at_timestamp_with_store(b, "db", oldest - 1).unwrap().is_none());
}
