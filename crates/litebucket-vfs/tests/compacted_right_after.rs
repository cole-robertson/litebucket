//! Somebody compacts right after a good upload, before its writer has looked at the manifest. The commit is
//! in that snapshot. It must not be taken for one that ended up under a txid of the past: that is reported
//! as lost, and its file is deleted.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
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

    fn has(&self, txid: u64) -> bool {
        self.objects.lock().unwrap().contains_key(&format!("app/ltx/{txid:016x}.ltx"))
    }
}

/// Runs once, when this node does `what` to a key that ends in `key`.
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
    after: Mutex<Option<Hook>>,
    manifest_gets: AtomicUsize,
    /// How long a request takes, half before and half after it takes effect.
    rtt_ms: AtomicUsize,
}

impl Node {
    fn run(hook: &Mutex<Option<Hook>>, what: &str, key: &str) {
        let hit = hook.lock().unwrap().take_if(|h| h.what == what && key.contains(h.key));
        if let Some(hit) = hit {
            (hit.run)();
        }
    }
    fn half(&self) {
        std::thread::sleep(Duration::from_micros(self.rtt_ms.load(SeqCst) as u64 * 500));
    }
    fn before(&self, what: &str, key: &str) {
        self.half();
        Self::run(&self.before, what, key);
    }
    fn after(&self, what: &str, key: &str) {
        self.manifest_gets.fetch_add(usize::from(key.ends_with("manifest.json")), SeqCst);
        Self::run(&self.after, what, key);
        self.half();
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.before("GET", key);
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        let found = ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() };
        drop(objects);
        self.after("GET", key);
        Ok(found)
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


fn start(bucket: &Arc<Bucket>, sync_mode: SyncMode, write_lease: bool) -> (Arc<Node>, S3SqliteDb) {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = sync_mode;
    opts.write_lease = write_lease;
    // Right after a renewal a writer trusts its lease and doesn't look. With this one it always looks.
    opts.write_lease_ttl_ms = 2_000;
    opts.flush_interval_ms = 0;
    opts.auto_refresh_on_lock = true; // the default everywhere but in Rust
    start_with(bucket, opts)
}

fn start_with(bucket: &Arc<Bucket>, opts: S3VfsOptions) -> (Arc<Node>, S3SqliteDb) {
    let node = Arc::new(Node { bucket: Arc::clone(bucket), ..Default::default() });
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as Arc<dyn BlockingObjectStore>, opts).unwrap();
    db.conn().busy_timeout(Duration::from_millis(200)).unwrap();
    (node, db)
}

fn insert_and_flush(db: &S3SqliteDb, v: &str) -> Result<(), String> {
    db.conn().execute("INSERT INTO t VALUES(?1)", [v]).map_err(|e| e.to_string())?;
    db.conn().execute_batch("PRAGMA litebucket_flush").map_err(|e| e.to_string())
}

fn compact(bucket: &Arc<Bucket>) {
    start(bucket, SyncMode::Strict, false).1.compact_and_gc().unwrap();
}

/// What a process that starts now finds. Its history has to be whole.
fn there(bucket: &Arc<Bucket>) -> Vec<String> {
    let (_, db) = start(bucket, SyncMode::Strict, false);
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut stmt = db.conn().prepare("SELECT v FROM t ORDER BY rowid").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn compacted_right_after_the_upload(sync_mode: SyncMode, write_lease: bool) {
    let bucket = Arc::new(Bucket::default());
    let (node, app) = start(&bucket, sync_mode, write_lease);
    app.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    app.flush().unwrap();
    for i in 0..40 {
        let shared = Arc::clone(&bucket);
        *node.before.lock().unwrap() =
            Some(Hook { what: "GET", key: "manifest.json", run: Box::new(move || compact(&shared)) });
        let v = format!("mine {i}");
        let told = insert_and_flush(&app, &v);
        let saved = there(&bucket).contains(&v);
        let txid = app.current_txid();
        assert!(told.is_ok(), "commit {i}: told {told:?}, saved: {saved}, file there: {}", bucket.has(txid + 1));
        assert!(saved && bucket.has(txid), "commit {i}");
    }
    start(&bucket, SyncMode::Strict, false).1.verify_ltx_chain().unwrap();
}

/// What Python, Node, Rust and plain URIs do by default.
#[test]
fn strict_without_the_lease() {
    compacted_right_after_the_upload(SyncMode::Strict, false);
}

#[test]
fn strict_with_the_lease() {
    compacted_right_after_the_upload(SyncMode::Strict, true);
}

#[test]
fn batched_without_the_lease() {
    compacted_right_after_the_upload(SyncMode::Batched, false);
}

/// What Ruby and Laravel do by default.
#[test]
fn batched_with_the_lease() {
    compacted_right_after_the_upload(SyncMode::Batched, true);
}

/// In batched mode, a commit that is made while another one is uploaded goes with it if that one is taken
/// for lost.
#[test]
fn commit_made_during_the_upload() {
    for write_lease in [true, false] {
        let bucket = Arc::new(Bucket::default());
        let (node, app) = start(&bucket, SyncMode::Batched, write_lease);
        app.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
        app.flush().unwrap();
        let second = Arc::new(Mutex::new(app.open_pooled_conn().unwrap()));
        app.conn().execute("INSERT INTO t VALUES('first')", []).unwrap();
        let (shared, conn) = (Arc::clone(&bucket), Arc::clone(&second));
        let run = move || {
            compact(&shared);
            conn.lock().unwrap().execute("INSERT INTO t VALUES('second')", []).expect("acknowledged");
        };
        *node.before.lock().unwrap() = Some(Hook { what: "GET", key: "manifest.json", run: Box::new(run) });
        let told = app.flush();
        let _ = app.flush();
        assert_eq!(there(&bucket), ["first", "second"], "write_lease={write_lease}: the flush said {told:?}");
    }
}

/// A version without this fix has deleted a good file, at the end of the history. A writer that hasn't
/// seen that commit doesn't notice, and the key is free. Its upload goes there, but is not what the
/// snapshot ends with. (Batched without the lease is left out: after a fence it stays locked anyway.)
#[test]
fn gap_that_an_older_version_left() {
    for (sync_mode, write_lease) in [(SyncMode::Strict, false), (SyncMode::Strict, true), (SyncMode::Batched, true)] {
        let bucket = Arc::new(Bucket::default());
        let (_, theirs) = start(&bucket, SyncMode::Strict, false);
        theirs.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
        let (_, mine) = start(&bucket, sync_mode, write_lease);
        mine.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
        insert_and_flush(&theirs, "theirs").unwrap();
        compact(&bucket);
        let file = format!("app/ltx/{:016x}.ltx", theirs.current_txid());
        assert!(bucket.objects.lock().unwrap().remove(&file).is_some());

        let told = (0..20).map(|_| insert_and_flush(&mine, "mine")).find(Result::is_ok);
        assert_eq!(there(&bucket), ["theirs", "mine"], "{sync_mode:?} {write_lease}: told {told:?}");
    }
}

/// The compactions of the writer's own handle, after every single commit.
#[test]
fn own_compactions() {
    for (sync_mode, write_lease) in [(SyncMode::Strict, false), (SyncMode::Batched, true)] {
        let bucket = Arc::new(Bucket::default());
        let mut opts = S3VfsOptions::new("app");
        opts.sync_mode = sync_mode;
        opts.write_lease = write_lease;
        opts.write_lease_ttl_ms = 2_000;
        opts.compact_every_txids = 1;
        opts.async_compact = true;
        let (node, app) = start_with(&bucket, opts);
        app.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
        node.rtt_ms.store(3, SeqCst);
        for i in 0..150 {
            insert_and_flush(&app, &format!("mine {i}")).unwrap();
        }
        node.rtt_ms.store(0, SeqCst);
        assert!(app.stats().compactions > 3, "{}", app.stats().compactions);
        assert_eq!(there(&bucket).len(), 150);
    }
}

/// `LiteBucket.compact!`, `rake litebucket:compact` or cron, over and over, next to a writer.
#[test]
fn another_handle_compacts_all_the_time() {
    let bucket = Arc::new(Bucket::default());
    let (node, app) = start(&bucket, SyncMode::Strict, false);
    next_to_a_cleaner(bucket, node, app);
}

/// With bare options, a Rust handle only catches up when it is told to.
#[test]
fn another_handle_compacts_all_the_time_next_to_a_bare_one() {
    let bucket = Arc::new(Bucket::default());
    let (node, app) = start_with(&bucket, S3VfsOptions::new("app"));
    next_to_a_cleaner(bucket, node, app);
}

fn next_to_a_cleaner(bucket: Arc<Bucket>, node: Arc<Node>, app: S3SqliteDb) {
    app.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    let (shared, done) = (Arc::clone(&bucket), Arc::new(AtomicUsize::new(0)));
    let stop = Arc::clone(&done);
    let compactions = std::thread::spawn(move || {
        while stop.load(SeqCst) == 0 {
            compact(&shared);
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    node.rtt_ms.store(10, SeqCst);
    let told = (0..100).filter(|i| insert_and_flush(&app, &format!("mine {i}")).is_err()).count();
    done.store(1, SeqCst);
    compactions.join().unwrap();
    assert_eq!((told, there(&bucket).len()), (0, 100), "commits reported as failed, and commits that are there");
}

/// Why the look at the manifest has to come after the upload, although both at the same moment would be twice as fast. While our upload is on
/// its way, others need a few requests to use our number and to free it again: a second server saves under it, a third saves on top of that
/// and compacts, and the second one takes its file back, because it can't prove that it is in the snapshot. Then our upload lands there, and
/// nobody ever reads it. A look before that has seen nothing of it, so the commit would say OK and be gone.
#[test]
fn a_number_that_is_freed_during_the_upload() {
    for sync_mode in [SyncMode::Strict, SyncMode::Batched] {
        let bucket = Arc::new(Bucket::default());
        let (_, first) = start(&bucket, SyncMode::Strict, false);
        first.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
        let (node, mine) = start(&bucket, sync_mode, false);
        mine.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
        let shared = Arc::clone(&bucket);
        let run = move || {
            let (_, others) = start(&shared, SyncMode::Strict, false);
            insert_and_flush(&others, "second").unwrap();
            let second = format!("app/ltx/{:016x}.ltx", others.current_txid());
            insert_and_flush(&others, "third").unwrap();
            drop(others);
            compact(&shared);
            // By hand, as every version up to now does it. So this test doesn't depend on how the others look.
            assert!(shared.objects.lock().unwrap().remove(&second).is_some());
        };
        *node.before.lock().unwrap() = Some(Hook { what: "PUT", key: "/ltx/", run: Box::new(run) });
        let told = insert_and_flush(&mine, "mine");
        assert_eq!(there(&bucket), ["second", "third"], "{sync_mode:?}: that isn't the order this is about");
        assert!(told.is_err(), "{sync_mode:?}: the commit said OK, and nobody will ever read it");
    }
}
