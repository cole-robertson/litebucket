//! A process with the write lease shares its database with one that writes without it, as Python, Node and
//! plain URIs do by default. That one writes on, compacts and cleans up while the first is idle. The
//! number of the first one's next commit is used up then, but free again in the bucket.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{
    BlockingObjectStore, BlockingS3Client, ListedObject, ObjectData, S3Config, S3Error, S3MetricsSnapshot,
};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
}

/// Runs once, right before this node does `what` to a key that contains `key`.
struct Hook {
    what: &'static str,
    key: &'static str,
    run: Box<dyn FnOnce() + Send>,
}

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    before: Mutex<Option<Hook>>,
    /// So often S3 answers 503 to the next look at the manifest.
    outage: AtomicUsize,
}

impl Node {
    fn before(&self, what: &str, key: &str) {
        let hit = self.before.lock().unwrap().take_if(|h| h.what == what && key.contains(h.key));
        if let Some(hit) = hit {
            (hit.run)();
        }
    }
}

/// What the real S3 client makes of a server that answers 503 `times` times.
fn real_client_against_503(times: usize) -> Result<(), S3Error> {
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = S3Config::local_dev();
    config.endpoint = format!("http://{}", server.local_addr().unwrap());
    std::thread::spawn(move || {
        for status in std::iter::repeat_n("503 Slow Down", times).chain(["200 OK"]) {
            let (mut connection, _) = server.accept().unwrap();
            let _ = connection.read(&mut [0u8; 4096]);
            let answer = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = connection.write_all(answer.as_bytes());
        }
    });
    BlockingS3Client::new(config).unwrap().get_object("manifest.json").map(drop)
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.before("GET", key);
        if key.ends_with("manifest.json") {
            match self.outage.swap(0, SeqCst) {
                0 => {}
                times => real_client_against_503(times)?,
            }
        }
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before("PUT", key);
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.before("PUT", key);
        self.bucket.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.before("PUT", key);
        self.bucket.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.bucket.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

/// What Ruby on Rails gets by default. The long lease keeps the test independent of its renewal.
fn leased(sync_mode: SyncMode) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = sync_mode;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = 60_000;
    opts.flush_interval_ms = 0;
    opts.compact_every_txids = 16;
    opts.retain_txids = 32;
    opts
}

/// What Python, Node and plain URIs get by default.
fn without_a_lease() -> S3VfsOptions {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = SyncMode::Strict;
    opts.write_lease = false;
    opts
}

fn start(bucket: &Arc<Bucket>, opts: S3VfsOptions) -> (Arc<Node>, S3SqliteDb) {
    let node = Arc::new(Node { bucket: Arc::clone(bucket), ..Default::default() });
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as Arc<dyn BlockingObjectStore>, opts).unwrap();
    db.conn().busy_timeout(Duration::from_millis(200)).unwrap();
    (node, db)
}

fn insert(db: &S3SqliteDb, v: &str) -> Result<(), String> {
    db.conn().execute("INSERT INTO t VALUES(?1)", [v]).map(drop).map_err(|e| e.to_string())
}

/// Commit, and ask whether it is safe.
fn insert_and_flush(db: &S3SqliteDb, v: &str) -> Result<(), String> {
    insert(db, v)?;
    db.conn().execute_batch("PRAGMA litebucket_flush").map_err(|e| e.to_string())
}

fn is_there(bucket: &Arc<Bucket>, v: &str) -> bool {
    let (_, db) = start(bucket, without_a_lease());
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let others: i64 = db.conn().query_row("SELECT count(*) FROM t WHERE v LIKE 'other%'", [], |r| r.get(0)).unwrap();
    assert_eq!(others % 40, 0, "the other process's commits");
    db.conn().query_row("SELECT count(*) FROM t WHERE v = ?1", [v], |r| r.get::<_, i64>(0)).unwrap() == 1
}

/// The other process writes more than the clean-up keeps.
fn others_write(bucket: &Arc<Bucket>) {
    let (_, other) = start(bucket, without_a_lease());
    for i in 0..40 {
        insert(&other, &format!("other {i}")).unwrap();
        if i == 4 {
            other.compact().unwrap(); // a cleanup keeps every commit that comes after the oldest snapshot
        }
    }
}

/// `rake litebucket:compact`, `litebucket compact` for old commits, or `PRAGMA litebucket_compact`.
fn compact(bucket: &Arc<Bucket>) {
    start(bucket, without_a_lease()).1.compact_and_gc().unwrap();
}

/// The process with the lease, idle since its last commit.
fn app(sync_mode: SyncMode) -> (Arc<Bucket>, Arc<Node>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let (node, app) = start(&bucket, leased(sync_mode));
    app.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    insert_and_flush(&app, "first").unwrap();
    app.compact_and_gc().unwrap(); // so there is a manifest
    assert!(app.holds_write_lease());
    (bucket, node, app)
}

/// What the process was told is safe has to be in the bucket.
fn check(bucket: &Arc<Bucket>, app: &S3SqliteDb) {
    let mut lost = Vec::new();
    for v in ["mine 1", "mine 2", "mine 3"] {
        let told = insert_and_flush(app, v);
        if told.is_ok() && !is_there(bucket, v) {
            lost.push(v);
        }
    }
    assert!(lost.is_empty(), "the flush said OK, and they are gone: {lost:?}");
    // Nor may it be shut out for good.
    assert!((0..20).any(|_| insert_and_flush(app, "mine 4").is_ok()));
    assert!(is_there(bucket, "mine 4"));
}

#[test]
fn batched_commit_after_others_wrote_and_cleaned_up() {
    let (bucket, _, app) = app(SyncMode::Batched);
    others_write(&bucket);
    compact(&bucket);
    check(&bucket, &app);
}

#[test]
fn strict_commit_after_others_wrote_and_cleaned_up() {
    let (bucket, _, app) = app(SyncMode::Strict);
    others_write(&bucket);
    compact(&bucket);
    check(&bucket, &app);
}

/// The clean-up runs while the upload is on its way. Whatever was asked before it proves nothing.
#[test]
fn clean_up_during_the_upload() {
    for sync_mode in [SyncMode::Batched, SyncMode::Strict] {
        let (bucket, node, app) = app(sync_mode);
        others_write(&bucket);
        let shared = Arc::clone(&bucket);
        *node.before.lock().unwrap() =
            Some(Hook { what: "PUT", key: "/ltx/", run: Box::new(move || compact(&shared)) });
        check(&bucket, &app);
    }
}

/// Somebody compacts right after the upload, and nobody else has written. The commit is part of that
/// snapshot, and may not be taken for one that ended up in the past.
#[test]
fn compaction_right_after_a_good_upload() {
    for sync_mode in [SyncMode::Batched, SyncMode::Strict] {
        let (bucket, node, app) = app(sync_mode);
        for i in 0..40 {
            let shared = Arc::clone(&bucket);
            *node.before.lock().unwrap() =
                Some(Hook { what: "GET", key: "manifest.json", run: Box::new(move || compact(&shared)) });
            insert_and_flush(&app, &format!("mine {i}")).unwrap();
            assert!(is_there(&bucket, &format!("mine {i}")));
        }
        let (_, cold) = start(&bucket, without_a_lease());
        cold.verify_ltx_chain().expect("the check deleted a good frame");
    }
}

/// The upload went well, and then S3 has a hiccup. The S3 client asks four times before it gives up, so
/// that the commit isn't reported as failed, and the app doesn't write it twice.
#[test]
fn hiccup_right_after_a_good_upload() {
    for sync_mode in [SyncMode::Batched, SyncMode::Strict] {
        let (bucket, node, app) = app(sync_mode);
        let shared = Arc::clone(&node);
        *node.before.lock().unwrap() =
            Some(Hook { what: "PUT", key: "/ltx/", run: Box::new(move || shared.outage.store(3, SeqCst)) });
        insert_and_flush(&app, "mine").unwrap();
        assert_eq!(node.outage.load(SeqCst), 0, "nobody looked at the manifest");
        assert!(is_there(&bucket, "mine"));
    }
}
