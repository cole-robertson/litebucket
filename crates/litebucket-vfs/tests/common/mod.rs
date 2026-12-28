//! An in-memory bucket and a writer that remembers what the database looked like at every txid.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::ltx::{LTX_HEADER_SIZE, LtxHeader};
use litebucket_vfs::{EncryptionKey, S3SqliteDb, S3VfsOptions, pull_sqlite_file_with_store_opts};
use parking_lot::Mutex;
use rusqlite::Connection;

pub const MINUTE: i64 = 60_000;
pub const HOUR: i64 = 60 * MINUTE;
pub const DAY: i64 = 24 * HOUR;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Op {
    Read,
    Put,
    Delete,
}

type Objects = BTreeMap<String, (Vec<u8>, String)>;
type Hook = Arc<dyn Fn(Op, &str) -> Result<(), S3Error> + Send + Sync>;

#[derive(Default)]
pub struct Bucket {
    pub objects: Mutex<Objects>,
    etags: AtomicU64,
    /// Runs before every request, and can fail it.
    pub hook: Mutex<Option<Hook>>,
    /// The next new object arrives, but its answer doesn't.
    pub loses_an_answer: AtomicBool,
    /// Takes several requests at once, as a real one does.
    pub is_parallel: AtomicBool,
    /// An overlay needs a bucket with a name.
    pub scope: Mutex<Option<String>>,
}

pub fn unavailable(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "SlowDown".into() }
}

impl Bucket {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// A copy that shares nothing with this one.
    pub fn fork(&self) -> Arc<Self> {
        let copy = Self::default();
        *copy.objects.lock() = self.objects.lock().clone();
        copy.etags.store(self.etags.load(Relaxed), Relaxed);
        Arc::new(copy)
    }

    pub fn on_request(&self, f: impl Fn(Op, &str) -> Result<(), S3Error> + Send + Sync + 'static) {
        *self.hook.lock() = Some(Arc::new(f));
    }

    fn before(&self, op: Op, key: &str) -> Result<(), S3Error> {
        let hook = self.hook.lock().clone();
        hook.map_or(Ok(()), |h| h(op, key))
    }

    fn put(&self, g: &mut Objects, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, Relaxed));
        g.insert(key.into(), (body, etag.clone()));
        etag
    }

    pub fn keys(&self, prefix: &str) -> Vec<String> {
        self.objects.lock().keys().filter(|k| k.starts_with(prefix)).cloned().collect()
    }

    /// Objects and bytes under `prefix` whose name contains `part`.
    pub fn usage(&self, prefix: &str, part: &str) -> (usize, usize) {
        let g = self.objects.lock();
        let hits = g.iter().filter(|(k, _)| k.starts_with(prefix) && k.contains(part));
        hits.fold((0, 0), |(n, bytes), (_, (b, _))| (n + 1, bytes + b.len()))
    }

    /// Let `ms` pass: everything already in the bucket gets that much older.
    pub fn age(&self, ms: i64) {
        for (key, (body, _)) in self.objects.lock().iter_mut() {
            age_object(key, body, -ms);
        }
    }

    /// Move one object's own timestamp, as if a node with a wrong clock had written it.
    pub fn skew(&self, key: &str, ms: i64) {
        shift_time(&mut self.objects.lock().get_mut(key).unwrap().0, ms);
    }

    /// The txids that still name a frame: the commits and rollup boundaries history offers.
    pub fn frames(&self, prefix: &str) -> BTreeSet<u64> {
        self.txids(&format!("{prefix}/ltx/"))
    }

    /// The txids of the old snapshots kept for restores.
    pub fn bases(&self, prefix: &str) -> BTreeSet<u64> {
        self.txids(&format!("{prefix}/snapshots/base-"))
    }

    fn txids(&self, start: &str) -> BTreeSet<u64> {
        let hex = |k: &String| u64::from_str_radix(&k[start.len()..start.len() + 16], 16).unwrap();
        self.keys(start).iter().map(hex).collect()
    }
}

/// Move the time that an upload or a manifest carries.
pub fn age_object(key: &str, body: &mut Vec<u8>, ms: i64) {
    if key.ends_with(".ltx") {
        shift_time(body, ms);
    } else if key.ends_with("manifest.json") || key.ends_with(".manifest") {
        let mut manifest: serde_json::Value = serde_json::from_slice(body).unwrap();
        manifest["updated_at_ms"] = (manifest["updated_at_ms"].as_i64().unwrap() + ms).into();
        *body = serde_json::to_vec(&manifest).unwrap();
    }
}

fn shift_time(body: &mut [u8], ms: i64) {
    let mut hdr = LtxHeader::decode(body).unwrap();
    hdr.timestamp_ms += ms;
    body[..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn supports_parallel_io(&self) -> bool {
        self.is_parallel.load(Relaxed)
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.before(Op::Read, key)?;
        match self.objects.lock().get(key) {
            Some((b, e)) => Ok(ObjectData { body: Bytes::copy_from_slice(b), etag: e.clone() }),
            None => Err(S3Error::NotFound(key.into())),
        }
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before(Op::Put, key)?;
        Ok(self.put(&mut self.objects.lock(), key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before(Op::Put, key)?;
        let mut g = self.objects.lock();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = self.put(&mut g, key, body);
        if self.loses_an_answer.swap(false, Relaxed) { Err(unavailable(key)) } else { Ok(etag) }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.before(Op::Put, key)?;
        let mut g = self.objects.lock();
        if g.get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(&mut g, key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.before(Op::Delete, key)?;
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.before(Op::Read, prefix)?;
        let g = self.objects.lock();
        let hits = g.range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix));
        Ok(hits
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
            .collect())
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
    fn bucket_scope(&self) -> Option<String> {
        self.scope.lock().clone()
    }
}

/// Schema and every value of every row.
pub fn digest(c: &Connection) -> u64 {
    let mut h = DefaultHasher::new();
    let mut tables = c.prepare("SELECT name, sql FROM sqlite_master ORDER BY name").unwrap();
    let tables: Vec<(String, Option<String>)> =
        tables.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
    for (name, sql) in tables {
        (&name, &sql).hash(&mut h);
        if !sql.is_some_and(|s| s.starts_with("CREATE TABLE")) {
            continue;
        }
        let mut rows = c.prepare(&format!("SELECT * FROM \"{name}\" ORDER BY rowid")).unwrap();
        let n = rows.column_count();
        let mut rows = rows.query([]).unwrap();
        while let Some(r) = rows.next().unwrap() {
            for i in 0..n {
                format!("{:?}", r.get_ref(i).unwrap()).hash(&mut h);
            }
        }
    }
    h.finish()
}

pub const SCHEMA: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, step INTEGER, body TEXT);
    CREATE INDEX items_step ON items (step);";

fn mix(n: u64) -> u64 {
    let n = (n ^ (n >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    (n ^ (n >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB) >> 7
}

/// One commit: mostly updates, some inserts and deletes, spread over the table.
pub fn write(c: &Connection, step: u64) {
    let id = mix(step + 1) % 400;
    let body = format!("{step}-{}", "x".repeat((id * 7) as usize % 900));
    let row = (id as i64, step as i64, body);
    c.execute("INSERT OR REPLACE INTO items VALUES (?1, ?2, ?3)", row).unwrap();
}

/// [`write`], with a commit larger than a snapshot chunk, a mass delete and a `VACUUM` now and then.
/// Each is one commit.
pub fn churn(c: &Connection, step: u64) {
    match step % 45 {
        13 => c.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 250)
             INSERT OR REPLACE INTO items SELECT 1000 + i, {step}, hex(zeroblob(400)) || i FROM n"
        )),
        30 => c.execute_batch("DELETE FROM items WHERE id > 700"),
        31 => c.execute_batch("VACUUM"),
        _ => return write(c, step),
    }
    .unwrap()
}

pub fn tmp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("litebucket-restore-window");
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(format!("{name}-{}.sqlite3", uuid::Uuid::new_v4()))
}

/// Restore `txid` and digest what comes back.
pub fn restore(
    s: &Arc<Bucket>,
    prefix: &str,
    txid: u64,
    key: Option<&EncryptionKey>,
) -> Result<u64, String> {
    let out = tmp("restored");
    let res = pull_sqlite_file_with_store_opts(s.clone(), prefix, &out, Some(txid), key.cloned());
    let got = res.map_err(|e| e.to_string()).map(|rep| {
        assert_eq!((rep.txid, rep.integrity_check.as_str()), (txid, "ok"));
        digest(&Connection::open(&out).unwrap())
    });
    let _ = std::fs::remove_file(&out);
    got
}

/// Restore every one of `txids` and compare it with what the writer had.
pub fn assert_restores(
    s: &Arc<Bucket>,
    prefix: &str,
    key: Option<&EncryptionKey>,
    wrote: &BTreeMap<u64, u64>,
    txids: impl IntoIterator<Item = u64>,
) {
    let (mut ok, mut bad) = (0, Vec::new());
    for t in txids {
        match restore(s, prefix, t, key) {
            Ok(d) if d == wrote[&t] => ok += 1,
            Ok(_) => bad.push(format!("txid {t}: wrong data")),
            Err(e) => bad.push(format!("txid {t}: {e}")),
        }
    }
    let tried = ok + bad.len();
    bad.truncate(3);
    assert!(tried > 0 && bad.is_empty(), "{ok} of {tried} points restored; {bad:#?}");
}

/// A Cloud VFS writer that notes the digest of every commit.
pub struct Writer {
    pub s: Arc<Bucket>,
    pub db: S3SqliteDb,
    pub wrote: BTreeMap<u64, u64>,
    pub step: u64,
}

impl Writer {
    pub fn open(s: &Arc<Bucket>, opts: S3VfsOptions) -> Self {
        let db = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
        let mut w = Self { s: s.clone(), db, wrote: BTreeMap::new(), step: 0 };
        if w.db.current_txid() == 0 {
            w.db.conn().execute_batch(&format!("BEGIN; {SCHEMA} COMMIT")).unwrap();
        }
        w.note();
        w
    }

    pub fn note(&mut self) {
        self.wrote.insert(self.db.current_txid(), digest(self.db.conn()));
    }

    /// `n` commits of one row each.
    pub fn small_commits(&mut self, n: u64) {
        for _ in 0..n {
            write(self.db.conn(), self.step);
            self.note();
            self.step += 1;
        }
    }

    /// `n` commits, with `pause` ms (on average) after each.
    pub fn commits(&mut self, n: u64, pause: i64) {
        for _ in 0..n {
            churn(self.db.conn(), self.step);
            self.note();
            self.s.age(pause * (mix(self.step) % 200) as i64 / 100);
            self.step += 1;
        }
    }
}
