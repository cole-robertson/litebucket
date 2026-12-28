//! F uploads batched commits in the background and is refused, because others were there first. It drops everything
//! that waits here. Meanwhile, X makes a transaction on top of it. X must neither wait for F forever nor be saved.
//!
//! No dice: the store holds back one answer until the test says so.
use super::*;
use bytes::Bytes;
use litebucket_cas::{ListedObject, ObjectData, S3MetricsSnapshot};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{JoinHandle, sleep, spawn};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
}

/// The request, a way to say that it is there, and one to let its answer go.
type Hold = (String, Sender<()>, Receiver<()>);

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    hold: Mutex<Option<Hold>>,
    /// The upload of this key arrives, and its answer is lost.
    no_answer: Mutex<Option<String>>,
    no_lists: AtomicBool,
    /// The upload of this key doesn't arrive.
    lost: Mutex<Option<String>>,
}

impl Node {
    fn hold(&self, request: String) -> (Receiver<()>, Sender<()>) {
        let ((there, is_there), (go_on, may_go_on)) = (channel(), channel());
        *self.hold.lock() = Some((request, there, may_go_on));
        (is_there, go_on)
    }
    fn pass(&self, what: &str, key: &str) {
        let held = self.hold.lock().take_if(|(request, ..)| *request == format!("{what} {key}"));
        if let Some((_, there, go_on)) = held {
            there.send(()).unwrap();
            go_on.recv().unwrap();
        }
    }
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        self.pass("put", key);
        if self.lost.lock().take_if(|lost| lost == key).is_some() {
            return Err(S3Error::Status { status: 503, key: key.into(), body: String::new() });
        }
        let mut objects = self.bucket.objects.lock();
        if !allowed(objects.get(key).map(|(_, e)| e.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.bucket.etags.fetch_add(1, Ordering::SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        if self.no_answer.lock().take_if(|lost| lost == key).is_some() {
            return Err(S3Error::Status { status: 503, key: key.into(), body: String::new() });
        }
        Ok(etag)
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.bucket.objects.lock().get(key).cloned();
        self.pass("get", key); // the answer is on its way
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    /// Whoever asks right after an upload gets no answer either: here, it only turns out later what became of it.
    fn get_range_once(&self, key: &str, _: u64, _: u64, _: Duration) -> Result<(Bytes, Option<String>), S3Error> {
        Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() })
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.bucket.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        if self.no_lists.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: prefix.into(), body: String::new() });
        }
        let objects = self.bucket.objects.lock();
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

fn open(bucket: &Arc<Bucket>, set: impl FnOnce(&mut S3VfsOptions)) -> (Arc<Node>, S3SqliteDb) {
    let node = Arc::new(Node { bucket: Arc::clone(bucket), ..Default::default() });
    let mut o = S3VfsOptions::new("app");
    o.disk_cache_bytes = 0;
    set(&mut o);
    let db = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    db.conn().busy_timeout(Duration::from_secs(3)).unwrap();
    (node, db)
}

/// As Rails and Laravel open it. The test uploads by itself, and a commit is a large one from 8 pages on.
fn batched(o: &mut S3VfsOptions) {
    o.sync_mode = SyncMode::Batched;
    o.flush_interval_ms = 0;
    o.write_lease = true;
    o.write_lease_ttl_ms = 60_000; // on a slow machine too, it is still ours at the end
    o.snapshot_chunk_pages = 8;
}

fn add(rows: u32, who: &str, bytes: u32) -> String {
    format!(
        "INSERT INTO t (who, v) WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<{rows})
         SELECT '{who}', hex(randomblob({bytes})) FROM i"
    )
}
const TABLES: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, who TEXT, v TEXT); CREATE INDEX t_v ON t (v)";

type Inner = Arc<Mutex<DbInner>>;
type Upload = JoinHandle<Result<bool, VfsError>>;
type Committed = Receiver<(rusqlite::Result<()>, S3SqliteDb)>;

struct Case {
    bucket: Arc<Bucket>,
    app: S3SqliteDb,
    inner: Inner,
    /// Uploads the commit "first", and is held right before its answer.
    f: Upload,
    go_on: Sender<()>,
}

/// F's number is taken: a process without the lease has written.
fn refused() -> Case {
    refused_after("", &add(8, "first", 200))
}

fn refused_after(before: &str, first: &str) -> Case {
    let bucket = Arc::new(Bucket::default());
    let (node, app) = open(&bucket, batched);
    // A test that runs next to this one flushes every open database of the process. It must not do F's work.
    let ours = Arc::downgrade(&app.state.inner);
    open_dbs().lock().retain(|open| !open.db.ptr_eq(&ours));
    app.conn().execute_batch(TABLES).unwrap();
    app.conn().execute_batch(before).unwrap();
    app.flush().unwrap();
    let pages = std::mem::replace(&mut app.state.inner.lock().snapshot_chunk_pages, 1_000);
    app.conn().execute_batch(first).unwrap(); // waits for F, however large it is
    app.state.inner.lock().snapshot_chunk_pages = pages;
    app.state.inner.lock().snapshot_chunk_pages = 8;
    let inner = Arc::clone(&app.state.inner);
    let next = inner.lock().current_txid + 1;
    let (is_there, go_on) = node.hold(format!("put app/ltx/{next:016x}.ltx"));
    let f = upload(&inner);
    is_there.recv_timeout(Duration::from_secs(10)).expect("F uploads");
    let (_, other) = open(&bucket, |_| ());
    other.conn().execute_batch(&add(1, "other", 20)).unwrap();
    Case { bucket, app, inner, f, go_on }
}

/// F hears that somebody restores the database. By then, they have given up and written nothing: the number is free.
fn told_too_late() -> Case {
    let bucket = Arc::new(Bucket::default());
    let short = |o: &mut S3VfsOptions| {
        batched(o);
        o.write_lease_ttl_ms = 1_000;
    };
    let (node, app) = open(&bucket, short);
    app.conn().execute_batch(TABLES).unwrap();
    app.flush().unwrap();
    app.conn().execute_batch(&add(8, "first", 200)).unwrap();
    let inner = Arc::clone(&app.state.inner);
    inner.lock().paused_bg.store(true, Ordering::SeqCst); // this process stands still, and the lease runs out
    wait_until("the lease has run out", || inner.lock().lease_held_until.is_none_or(|t| t <= Instant::now()));
    let give_the_lease_to = |owner: &str| {
        let mut objects = bucket.objects.lock();
        let (body, etag) = objects.get_mut("app/write_lock.json").unwrap();
        let mut lease: WriteLockRecord = serde_json::from_slice(body).unwrap();
        (lease.owner, lease.epoch, lease.expires_at_ms) = (owner.into(), lease.epoch + 1, 0);
        (*body, *etag) = (serde_json::to_vec(&lease).unwrap().into(), format!("\"{}\"", bucket.etags.fetch_add(1, Ordering::SeqCst)));
    };
    give_the_lease_to("__ops_fence__");
    let (is_there, go_on) = node.hold("get app/write_lock.json".into());
    let f = upload(&inner);
    is_there.recv_timeout(Duration::from_secs(10)).expect("F asks who has the lease");
    give_the_lease_to("");
    inner.lock().paused_bg.store(false, Ordering::SeqCst);
    Case { bucket, app, inner, f, go_on }
}

fn upload(inner: &Inner) -> Upload {
    let inner = Arc::clone(inner);
    spawn(move || flush_staged_unlocked(&inner))
}

fn wait_until(what: &str, mut is_so: impl FnMut() -> bool) {
    let started = Instant::now();
    while !is_so() {
        assert!(started.elapsed() < Duration::from_secs(10), "still not: {what}");
        sleep(Duration::from_millis(1));
    }
}

/// X's `COMMIT` on a thread of its own, because it must not take the test with it if it hangs.
fn commit(app: S3SqliteDb) -> Committed {
    let (done, is_done) = channel();
    spawn(move || done.send((app.conn().execute_batch("COMMIT"), app)).unwrap());
    is_done
}

fn x_is_refused(bucket: &Arc<Bucket>, x: Committed, f: Upload, others: i64) {
    let (said, app) = x.recv_timeout(Duration::from_secs(20)).expect("COMMIT hangs");
    assert!(matches!(f.join().unwrap(), Err(VfsError::Fenced)), "F was not refused");
    assert!(said.is_err(), "COMMIT said OK");
    let _ = app.conn().execute_batch("ROLLBACK");
    let told = app.conn().execute_batch("PRAGMA litebucket_flush").unwrap_err().to_string();
    assert!(told.contains("LITEBUCKET_LOST_COMMIT"), "nobody says that the first commit is lost: {told}");
    app.conn().execute_batch(&add(1, "after", 20)).unwrap();
    app.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
    let (_, new) = open(bucket, |_| ());
    for db in [&app, &new] {
        let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        let mut rows = db.conn().prepare("SELECT who, count(*) FROM t NOT INDEXED GROUP BY who").unwrap();
        let rows: Vec<(String, i64)> = rows.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
        let all: Vec<_> = [("after", 1), ("other", others)].into_iter().filter(|(_, n)| *n > 0).collect();
        assert_eq!((ok.as_str(), rows.iter().map(|(who, n)| (who.as_str(), *n)).collect()), ("ok", all));
    }
}

/// X was a reader when F was refused, and F waits until nobody reads. X becomes the writer, and waits for F.
fn x_writes_while_f_waits_for_it(what: &str) {
    let Case { bucket, app, inner, f, go_on } = refused();
    app.conn().execute_batch("BEGIN").unwrap();
    app.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
    go_on.send(()).unwrap();
    wait_until("F waits for the reader", || inner.lock().publishing_commit);
    inner.lock().flush_max_pages = 1; // every commit uploads itself, as after SIGTERM
    // Too late for the write lock if F has gone on already.
    let _ = app.conn().execute_batch(what);
    x_is_refused(&bucket, commit(app), f, 1);
}

#[test]
fn a_small_commit_and_a_refused_upload_do_not_wait_for_each_other() {
    x_writes_while_f_waits_for_it(&add(1, "x", 20));
}

#[test]
fn a_large_commit_and_a_refused_upload_do_not_wait_for_each_other() {
    x_writes_while_f_waits_for_it(&add(20, "x", 1_900));
}

/// Until its `COMMIT`, X sees nothing of all this. Then it hears at once that it is refused, and not after its
/// `busy_timeout`.
#[test]
fn a_transaction_keeps_its_state_until_its_commit_is_refused() {
    let Case { app, inner, f, go_on, .. } = refused_after(&add(300, "old", 200), "UPDATE t SET who = 'first'");
    let sees = |app: &S3SqliteDb| -> Vec<(String, i64)> {
        let mut rows = app.conn().prepare("SELECT who, count(*) FROM t NOT INDEXED GROUP BY who").unwrap();
        rows.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
    };
    // Few enough pages in SQLite's own cache that it has to read the others again.
    app.conn().execute_batch("PRAGMA cache_size = 10; PRAGMA busy_timeout = 60000; BEGIN").unwrap();
    assert_eq!(sees(&app), [("first".into(), 300)]);
    go_on.send(()).unwrap();
    wait_until("F waits for the reader", || inner.lock().publishing_commit);
    app.conn().execute_batch(&add(1, "x", 20)).unwrap();
    for _ in 0..3 {
        sleep(Duration::from_millis(100));
        assert_eq!(sees(&app), [("first".into(), 300), ("x".into(), 1)], "a mix of old and new pages");
    }
    inner.lock().flush_max_pages = 1;
    let (said, app) = commit(app).recv_timeout(Duration::from_secs(20)).expect("COMMIT hangs");
    assert!(said.is_err(), "COMMIT said OK");
    assert!(matches!(f.join().unwrap(), Err(VfsError::Fenced)), "F was not refused");
    // SQLite has done it already if F went on while the COMMIT was writing its pages.
    let _ = app.conn().execute_batch("ROLLBACK");
    assert_eq!(sees(&app), [("old".into(), 300), ("other".into(), 1)]);
}

/// With SQLite's own cache full, X writes pages long before its `COMMIT`, and F doesn't wait any longer. X can see old
/// and new pages then, but none of it is saved.
#[test]
fn a_transaction_that_fills_the_cache_is_refused() {
    let Case { bucket, app, inner, f, go_on } = refused();
    app.conn().execute_batch("PRAGMA cache_size = 2; BEGIN").unwrap();
    app.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
    go_on.send(()).unwrap();
    wait_until("F waits for the reader", || inner.lock().publishing_commit);
    let _ = app.conn().execute_batch(&add(20, "x", 1_900)); // fails if F goes on in the middle of it
    assert_eq!(inner.lock().writer_lock_level, ffi::SQLITE_LOCK_EXCLUSIVE, "X has written pages already");
    wait_until("F has gone on", || f.is_finished());
    x_is_refused(&bucket, commit(app), f, 1);
}

/// X was writing already when F was refused, so F doesn't wait for it.
#[test]
fn a_flush_inside_a_write_transaction_does_not_wait_forever() {
    for begin in ["BEGIN IMMEDIATE", "BEGIN; SELECT count(*) FROM t"] {
        let Case { bucket, app, f, go_on, .. } = refused();
        app.conn().execute_batch(begin).unwrap();
        app.conn().execute_batch(&add(1, "x", 20)).unwrap();
        go_on.send(()).unwrap();
        let (done, is_done) = channel();
        spawn(move || done.send((app.conn().execute_batch("PRAGMA litebucket_flush"), app)).unwrap());
        let (said, app) = is_done.recv_timeout(Duration::from_secs(20)).expect("the flush hangs");
        assert!(said.unwrap_err().to_string().contains("LITEBUCKET_LOST_COMMIT"));
        assert!(matches!(f.join().unwrap(), Err(VfsError::Fenced)), "F was not refused");
        let _ = app.conn().execute_batch("ROLLBACK");
        app.conn().execute_batch(&add(1, "after", 20)).unwrap();
        app.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
        let (_, new) = open(&bucket, |_| ());
        let x: i64 = new.conn().query_row("SELECT count(*) FROM t WHERE who = 'x'", [], |r| r.get(0)).unwrap();
        assert_eq!(x, 0);
    }
}

/// X waits in its `COMMIT` for the upload of what it was made on, and that is dropped.
fn x_waits_for_what_it_is_made_on(case: Case, rows: u32, others: i64) {
    let Case { bucket, app, inner, f, go_on } = case;
    app.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    app.conn().execute_batch(&add(rows, "x", 1_900)).unwrap();
    inner.lock().flush_max_pages = 1;
    let x = commit(app);
    sleep(Duration::from_millis(100)); // now it waits for F
    go_on.send(()).unwrap();
    x_is_refused(&bucket, x, f, others);
}

#[test]
fn a_small_commit_is_not_saved_without_what_it_is_made_on() {
    x_waits_for_what_it_is_made_on(refused(), 1, 1);
    x_waits_for_what_it_is_made_on(told_too_late(), 1, 0);
}

#[test]
fn a_large_commit_is_not_saved_without_what_it_is_made_on() {
    x_waits_for_what_it_is_made_on(refused(), 20, 1);
    x_waits_for_what_it_is_made_on(told_too_late(), 20, 0);
}

/// Other connections started to read while X was writing. X waits for them, and so does F. Either of the two can go on first.
#[test]
fn a_commit_that_waited_for_readers_is_not_saved_without_what_it_is_made_on() {
    for x_first in [false, true] {
        let Case { bucket, app, inner, f, go_on } = told_too_late();
        app.conn().execute_batch("PRAGMA cache_size = 2; BEGIN IMMEDIATE").unwrap();
        app.conn().execute_batch(&add(3, "x", 1_900)).unwrap();
        let reader = usize::MAX;
        {
            let mut g = inner.lock();
            assert_eq!(g.writer_lock_level, ffi::SQLITE_LOCK_EXCLUSIVE, "X has written pages already");
            g.shared_readers.insert(reader);
            g.snapshot_chunk_pages = 1_000; // large commits don't wait for readers
            g.flush_max_pages = 1; // it uploads itself: otherwise it may say OK, and is lost with the one before it
        }
        let x = commit(app);
        wait_until("X waits for the reader", || inner.lock().publishing_commit);
        if x_first {
            inner.lock().shared_readers.remove(&reader);
            sleep(Duration::from_millis(100)); // X waits for F
            go_on.send(()).unwrap();
        } else {
            go_on.send(()).unwrap();
            sleep(Duration::from_millis(100)); // F waits for the reader too
            inner.lock().shared_readers.remove(&reader);
        }
        x_is_refused(&bucket, x, f, 0);
    }
}

/// X's pages wait here already, and X for its turn to upload them. F takes them along, and is refused.
#[test]
fn a_commit_that_another_upload_took_along_fails_with_it() {
    let bucket = Arc::new(Bucket::default());
    let (_, app) = open(&bucket, batched);
    app.conn().execute_batch(TABLES).unwrap();
    app.flush().unwrap();
    let inner = Arc::clone(&app.state.inner);
    let gate = Arc::clone(&inner.lock().flush_gate);
    let held = gate.lock();
    let f = upload(&inner); // has to wait, and comes first
    sleep(Duration::from_millis(100));
    let (_, other) = open(&bucket, |_| ());
    other.conn().execute_batch(&add(1, "other", 20)).unwrap();
    app.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    app.conn().execute_batch(&add(1, "x", 20)).unwrap();
    inner.lock().flush_max_pages = 1;
    let x = commit(app);
    wait_until("X's pages wait", || inner.lock().has_staged());
    drop(held);
    let (said, app) = x.recv_timeout(Duration::from_secs(20)).expect("COMMIT hangs");
    assert!(matches!(f.join().unwrap(), Err(VfsError::Fenced)), "F didn't take X along");
    assert!(said.is_err(), "COMMIT said OK");
    let _ = app.conn().execute_batch("ROLLBACK");
    app.conn().execute_batch(&add(1, "after", 20)).unwrap();
    app.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
    let (_, new) = open(&bucket, |_| ());
    let x: i64 = new.conn().query_row("SELECT count(*) FROM t WHERE who = 'x'", [], |r| r.get(0)).unwrap();
    assert_eq!(x, 0);
}

/// X has the write lock, or has even written all its pages, when F goes on. It commits later.
#[test]
fn a_commit_long_after_the_refused_upload_fails() {
    for written in [false, true] {
        let Case { bucket, app, inner, f, go_on } = refused();
        if written {
            app.conn().execute_batch("PRAGMA cache_size = 2").unwrap();
        }
        app.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
        app.conn().execute_batch(&add(3, "x", 1_900)).unwrap();
        assert_eq!(inner.lock().writer_lock_level == ffi::SQLITE_LOCK_EXCLUSIVE, written);
        go_on.send(()).unwrap();
        wait_until("F has gone on", || f.is_finished());
        inner.lock().fenced = false; // as after a refresh
        x_is_refused(&bucket, commit(app), f, 1);
    }
}

/// X waits in its `COMMIT` for a reader, and so does `catch_up` on another thread. That goes first and loads the version
/// that others have written. Nothing of ours is dropped, so only the generation says that X's pages are old.
#[test]
fn a_commit_is_not_saved_on_a_version_that_was_loaded_meanwhile() {
    let bucket = Arc::new(Bucket::default());
    let (_, app) = open(&bucket, batched);
    app.conn().execute_batch(TABLES).unwrap();
    app.conn().execute_batch(&add(20, "old", 200)).unwrap();
    app.flush().unwrap();
    app.conn().execute_batch("PRAGMA cache_size = 2; BEGIN IMMEDIATE").unwrap();
    app.conn().execute_batch(&add(3, "x", 1_900)).unwrap();
    let (_, other) = open(&bucket, |_| ());
    other.conn().execute_batch(&add(30, "other", 200)).unwrap();
    let (inner, reader) = (Arc::clone(&app.state.inner), usize::MAX);
    {
        let mut g = inner.lock();
        assert_eq!(g.writer_lock_level, ffi::SQLITE_LOCK_EXCLUSIVE, "X has written pages already");
        g.shared_readers.insert(reader);
        g.snapshot_chunk_pages = 1_000; // large commits don't wait for readers
        g.flush_max_pages = 1;
    }
    let x = commit(app);
    wait_until("X waits for the reader", || inner.lock().publishing_commit);
    {
        // The reader is done. Who gets the lock first is chance, so this is what `catch_up` does with it.
        let mut g = inner.lock();
        g.shared_readers.remove(&reader);
        assert!(g.catch_up_inner().unwrap() > 0 && !g.fenced);
    }
    let (said, app) = x.recv_timeout(Duration::from_secs(20)).expect("COMMIT hangs");
    assert!(said.is_err(), "COMMIT said OK");
    app.conn().execute_batch("ROLLBACK").unwrap();
    can_go_on(&bucket, app.conn(), &[("after", 1), ("old", 20), ("other", 30)]);
}

/// X's `COMMIT` was refused after it had waited, and the transaction is still open. Somebody catches up, and then nothing
/// says any more that others were first. X tries again: there is nothing left that it could save.
#[test]
fn a_refused_commit_does_not_say_ok_the_second_time() {
    let Case { bucket, mut app, inner, f, go_on } = refused();
    let x = app.open_pooled_conn().unwrap();
    x.execute_batch("BEGIN IMMEDIATE").unwrap();
    x.execute_batch(&add(1, "x", 20)).unwrap();
    inner.lock().flush_max_pages = 1;
    let (done, is_done) = channel();
    spawn(move || done.send((x.execute_batch("COMMIT"), x)).unwrap());
    wait_until("X commits", || inner.lock().writer_lock_level == ffi::SQLITE_LOCK_EXCLUSIVE);
    sleep(Duration::from_millis(100)); // now it waits for F
    go_on.send(()).unwrap();
    let (said, x) = is_done.recv_timeout(Duration::from_secs(20)).expect("COMMIT hangs");
    assert!(said.is_err(), "COMMIT said OK");
    assert!(matches!(f.join().unwrap(), Err(VfsError::Fenced)), "F was not refused");
    assert!(app.catch_up().unwrap() > 0 && !inner.lock().fenced);
    assert!(x.execute_batch("COMMIT").is_err(), "the second COMMIT said OK, and nothing was saved");
    let _ = x.execute_batch("ROLLBACK");
    can_go_on(&bucket, &x, &[("after", 1), ("other", 1)]);
}

/// This connection can write again, and a new process finds exactly these rows.
fn can_go_on(bucket: &Arc<Bucket>, c: &Connection, all: &[(&str, i64)]) {
    c.execute_batch(&add(1, "after", 20)).unwrap();
    c.execute_batch("PRAGMA litebucket_flush").unwrap();
    let (_, new) = open(bucket, |_| ());
    let ok: String = new.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    let mut rows = new.conn().prepare("SELECT who, count(*) FROM t NOT INDEXED GROUP BY who").unwrap();
    let rows: Vec<(String, i64)> = rows.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
    assert_eq!((ok.as_str(), rows.iter().map(|(who, n)| (who.as_str(), *n)).collect()), ("ok", all.to_vec()));
}

/// `catch_up` loads what others have written. Whoever started to read before that may write now, on the old version:
/// it must keep it to the end.
#[test]
fn catching_up_waits_for_a_reader_that_becomes_the_writer() {
    let bucket = Arc::new(Bucket::default());
    let (_, mut app) = open(&bucket, batched);
    app.conn().execute_batch(TABLES).unwrap();
    app.conn().execute_batch(&add(8, "first", 200)).unwrap();
    app.flush().unwrap();
    let y = app.open_pooled_conn().unwrap();
    let count = |who: &str| y.query_row("SELECT count(*) FROM t NOT INDEXED WHERE who = ?1", [who], |r| r.get::<_, i64>(0));
    y.execute_batch("PRAGMA cache_size = 0; BEGIN").unwrap();
    assert_eq!(count("first").unwrap(), 8);
    let (_, other) = open(&bucket, |_| ());
    other.conn().execute_batch("DELETE FROM t").unwrap();
    other.conn().execute_batch(&add(300, "other", 200)).unwrap();
    let inner = Arc::clone(&app.state.inner);
    let before = inner.lock().current_txid;
    let catching_up = spawn(move || app.catch_up());
    wait_until("it waits for the reader", || inner.lock().publishing_commit);
    y.execute_batch(&add(1, "y", 20)).unwrap();
    sleep(Duration::from_millis(200));
    assert_eq!(inner.lock().current_txid, before, "loaded under an open transaction");
    assert_eq!((count("first").unwrap(), count("other").unwrap(), count("y").unwrap()), (8, 0, 1));
    y.execute_batch("ROLLBACK").unwrap();
    assert!(catching_up.join().unwrap().unwrap() > 0);
    assert_eq!((count("first").unwrap(), count("other").unwrap(), count("y").unwrap()), (0, 300, 0));
}

/// A `COMMIT` uploads itself, and no answer comes. While F asks the bucket whether it has arrived, the `COMMIT` gives up,
/// says that it has failed, and its pages are gone. Then F gets its answer.
struct GivenUp {
    bucket: Arc<Bucket>,
    node: Arc<Node>,
    app: S3SqliteDb,
    f: Upload,
    go_on: Sender<()>,
    /// To close it would wait for F.
    _reader: Connection,
}

/// `arrives`: the upload does. `before`: what others do before F asks. `asks`: the request of F that waits, with `{key}` for
/// the one of the upload.
fn given_up(set: impl Fn(&mut S3VfsOptions), arrives: bool, before: impl FnOnce(&Arc<Bucket>, &Inner), asks: &str) -> GivenUp {
    let bucket = Arc::new(Bucket::default());
    let (node, app) = open(&bucket, |o| {
        batched(o);
        (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 60_000);
        set(o);
    });
    let ours = Arc::downgrade(&app.state.inner);
    open_dbs().lock().retain(|open| !open.db.ptr_eq(&ours));
    app.conn().execute_batch(&format!("{TABLES}; CREATE TABLE c (n INT); INSERT INTO c VALUES (0)")).unwrap();
    app.flush().unwrap();
    let inner = Arc::clone(&app.state.inner);
    inner.lock().flush_max_pages = 1; // every commit uploads itself, as after a takeover
    let reader = app.open_pooled_conn().unwrap();
    let key = { let g = inner.lock(); g.ltx_key(g.current_txid + 1) };
    *if arrives { &node.no_answer } else { &node.lost }.lock() = Some(key.clone());
    let (is_there, upload_goes_on) = node.hold(format!("put {key}"));
    app.conn().execute_batch(&format!("BEGIN IMMEDIATE; {}; UPDATE c SET n = n + 1", add(1, "given up", 20))).unwrap();
    let x = commit(app);
    is_there.recv_timeout(Duration::from_secs(10)).expect("COMMIT uploads");
    // The `COMMIT` has to wait for this one before it throws its pages away.
    reader.execute_batch("BEGIN").unwrap();
    counted(&reader);
    upload_goes_on.send(()).unwrap();
    wait_until("COMMIT has no answer", || inner.lock().pending_ambiguous_flush.is_some());
    before(&bucket, &inner);
    let (is_there, go_on) = node.hold(asks.replace("{key}", &key));
    let f = upload(&inner);
    is_there.recv_timeout(Duration::from_secs(10)).expect("F asks");
    reader.execute_batch("ROLLBACK").unwrap();
    let (said, app) = x.recv_timeout(Duration::from_secs(20)).expect("COMMIT hangs");
    assert!(said.is_err(), "COMMIT said OK");
    let _ = app.conn().execute_batch("ROLLBACK");
    inner.lock().flush_max_pages = 0;
    GivenUp { bucket, node, app, f, go_on, _reader: reader }
}

fn counted(c: &Connection) -> i64 {
    c.query_row("SELECT n FROM c", [], |r| r.get(0)).unwrap()
}
fn rows(c: &Connection) -> i64 {
    c.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
}

#[test]
fn a_commit_that_was_given_up_does_not_come_back_under_a_query() {
    let GivenUp { bucket, node, app, f, go_on, _reader } = given_up(|_| (), true, |_, _| (), "get {key}");
    let reader = app.open_pooled_conn().unwrap();
    // It would look for newer commits first, but the bucket doesn't answer that at this moment.
    node.no_lists.store(true, Ordering::SeqCst);
    reader.execute_batch("BEGIN").unwrap();
    let before = counted(&reader);
    node.no_lists.store(false, Ordering::SeqCst);
    go_on.send(()).unwrap();
    f.join().unwrap().unwrap();
    assert_eq!(rows(&reader), before, "a query reads two states");
    reader.execute_batch("COMMIT").unwrap();
    // It is in the bucket, so everybody sees it in the end.
    let mut app = app;
    app.catch_up().unwrap();
    assert_eq!((counted(app.conn()), rows(app.conn())), (1, 1));
    app.conn().execute_batch(&format!("{}; UPDATE c SET n = n + 1", add(1, "after", 20))).unwrap();
    app.flush().unwrap();
    let (_, new) = open(&bucket, |_| ());
    let ok: String = new.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!((ok.as_str(), counted(new.conn()), rows(new.conn())), ("ok", 2, 2));
}

/// Others have written meanwhile, and we have loaded it.
#[test]
fn a_commit_that_was_given_up_does_not_bring_back_an_older_version() {
    let GivenUp { bucket, app, f, go_on, _reader, .. } = given_up(|_| (), true, |_, _| (), "get {key}");
    let (_, other) = open(&bucket, |_| ());
    for _ in 0..3 {
        other.conn().execute_batch(&format!("BEGIN; {}; UPDATE c SET n = n + 1; COMMIT", add(1, "other", 20))).unwrap();
    }
    let newest = other.current_txid();
    run_background_catch_up(Arc::clone(&app.state.inner), Arc::new(AtomicBool::new(true)));
    assert_eq!(app.current_txid(), newest);
    assert_eq!((counted(app.conn()), rows(app.conn())), (4, 4));
    go_on.send(()).unwrap();
    f.join().unwrap().unwrap();
    assert_eq!(app.current_txid(), newest);
    let again = app.open_pooled_conn().unwrap();
    assert_eq!((counted(&again), rows(&again)), (4, 4));
}

fn others_write(bucket: &Arc<Bucket>, commits: u32) -> S3SqliteDb {
    let (_, other) = open(bucket, |_| ());
    for _ in 0..commits {
        other.conn().execute_batch(&add(1, "other", 20)).unwrap();
    }
    other
}

/// The next commit is made on the newest version, says OK and waits. An answer about the one before must not cost it,
/// whatever it is.
fn the_next_commit_stays(what: &str, case: GivenUp) {
    let GivenUp { bucket, app, f, go_on, _reader, .. } = case;
    let inner = Arc::clone(&app.state.inner);
    run_background_catch_up(Arc::clone(&inner), Arc::new(AtomicBool::new(true)));
    app.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    // As if whoever had the lease had been gone for a while. Otherwise, this commit would upload itself.
    inner.lock().lease_shared_at = None;
    app.conn().execute_batch(&format!("{}; COMMIT", add(1, "next", 20))).unwrap();
    assert!(inner.lock().has_staged(), "{what}: it doesn't wait");
    go_on.send(()).unwrap();
    f.join().unwrap().unwrap_or_else(|e| panic!("{what}: F says {e}"));
    app.conn().execute_batch("PRAGMA litebucket_flush").unwrap_or_else(|e| panic!("{what}: {e}"));
    let (_, new) = open(&bucket, |_| ());
    let next: i64 = new.conn().query_row("SELECT count(*) FROM t WHERE who = 'next'", [], |r| r.get(0)).unwrap();
    assert_eq!(next, 1, "{what}: it said OK and is gone");
    // It has let everybody in again.
    app.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    app.conn().execute_batch(&add(1, "after that", 20)).unwrap_or_else(|e| panic!("{what}: {e}"));
    let again = app.open_pooled_conn().unwrap();
    let after: i64 = again.query_row("SELECT count(*) FROM t WHERE who = 'after that'", [], |r| r.get(0)).unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(after, 1, "{what}");
}

#[test]
fn the_commit_after_one_that_was_given_up_stays() {
    for lease in [true, false] {
        let set = |o: &mut S3VfsOptions| o.write_lease = lease;
        the_next_commit_stays("somebody else has the number", given_up(set, false, |b, _| drop(others_write(b, 1)), "get {key}"));
        let compacted = |b: &Arc<Bucket>, _: &Inner| drop(others_write(b, 3).compact().unwrap());
        the_next_commit_stays("a snapshot has passed it", given_up(set, true, compacted, "get app/manifest.json"));
    }
    // F hears that somebody else has the lease. By then, they have given it back.
    let lease_is = |b: &Arc<Bucket>, owner: &str| {
        let mut objects = b.objects.lock();
        let (body, etag) = objects.get_mut("app/write_lock.json").unwrap();
        let mut record: WriteLockRecord = serde_json::from_slice(body).unwrap();
        (record.owner, record.epoch) = (owner.into(), record.epoch + 1);
        (*body, *etag) = (serde_json::to_vec(&record).unwrap().into(), format!("\"{owner}-{}\"", record.epoch));
    };
    let taken = |b: &Arc<Bucket>, inner: &Inner| {
        lease_is(b, "other");
        drop(others_write(b, 1));
        inner.lock().lease_held_until = None;
    };
    let case = given_up(|_| (), false, taken, "get app/write_lock.json");
    lease_is(&case.bucket, "");
    the_next_commit_stays("somebody else had the lease", case);
}
