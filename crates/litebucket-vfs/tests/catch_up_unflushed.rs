//! Catching up loads what other writers have committed. Batched commits that are not in the bucket yet
//! were built on what was there before, so the state under them must never move: the next flush would
//! upload pages of two histories as one.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::Connection;

#[derive(Default)]
struct Bucket {
    /// Its own for each case: `catch_up_prefix` takes every open database of that name.
    prefix: String,
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
    /// The next LTX that lands gets no answer, and neither does anything after it until this is over.
    lose_the_answer: AtomicBool,
    outage: AtomicBool,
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

/// One process's view of the bucket. Only a `faulty` one sees the outage.
struct Node {
    bucket: Arc<Bucket>,
    faulty: bool,
}

impl Node {
    fn answer(&self, what: &str) -> Result<(), S3Error> {
        if self.faulty && self.bucket.outage.load(SeqCst) {
            return Err(S3Error::Status { status: 503, key: what.into(), body: "no answer".into() });
        }
        Ok(())
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.answer(key)?;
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
        self.answer(key)?;
        self.bucket.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.answer(key)?;
        let landed = self.bucket.put(key, body, |there| there.is_none())?;
        if self.faulty && key.contains("/ltx/") && self.bucket.lose_the_answer.swap(false, SeqCst) {
            self.bucket.outage.store(true, SeqCst);
        }
        self.answer(key)?;
        Ok(landed)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.answer(key)?;
        self.bucket.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.answer(key)?;
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.answer(prefix)?;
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

const TTL_MS: i64 = 1_500;

/// Batched, and nothing is uploaded unless the test says so: the moment between COMMIT and the
/// background upload, held still.
fn open(bucket: &Arc<Bucket>, faulty: bool, write_lease: bool) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new(&bucket.prefix);
    opts.sync_mode = SyncMode::Batched;
    opts.flush_interval_ms = 0;
    opts.write_lease = write_lease;
    opts.write_lease_ttl_ms = TTL_MS;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 60_000;
    opts.snapshot_chunk_pages = 64; // a transaction over 256 KB (default: 16 MB) uploads inside COMMIT
    let db = S3SqliteDb::open_with_store(Arc::new(Node { bucket: Arc::clone(bucket), faulty }), opts).unwrap();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db
}

fn insert(conn: &Connection, who: &str, first: i64, count: i64) -> rusqlite::Result<usize> {
    conn.execute(
        "WITH RECURSIVE s(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM s WHERE i + 1 < ?3)
         INSERT INTO t SELECT ?2 + i * 10, ?1, hex(randomblob(100)) FROM s",
        rusqlite::params![who, first, count],
    )
}

/// 400 rows in the bucket, and a process that has them.
fn seeded(write_lease: bool) -> (Arc<Bucket>, S3SqliteDb) {
    static CASES: AtomicUsize = AtomicUsize::new(0);
    let prefix = format!("app{}", CASES.fetch_add(1, SeqCst));
    let bucket = Arc::new(Bucket { prefix, ..Default::default() });
    let here = open(&bucket, true, write_lease);
    here.conn()
        .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT, v TEXT); CREATE INDEX t_who ON t(who)")
        .unwrap();
    insert(here.conn(), "seed", 0, 400).unwrap();
    here.flush().unwrap();
    (bucket, here)
}

/// What a process that starts now finds: (integrity_check, rows of each writer).
fn found(bucket: &Arc<Bucket>) -> (String, BTreeMap<String, i64>) {
    let cold = open(bucket, false, false);
    let ok = cold.conn().query_row("PRAGMA integrity_check(1)", [], |r| r.get::<_, String>(0));
    let mut stmt = cold.conn().prepare("SELECT who, count(*) FROM t NOT INDEXED GROUP BY +who").unwrap();
    let rows = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap_or_default();
    (ok.unwrap_or_else(|e| e.to_string()), rows)
}

fn rows(expected: &[(&str, i64)]) -> (String, BTreeMap<String, i64>) {
    ("ok".into(), expected.iter().map(|&(who, n)| (who.into(), n)).collect())
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum How {
    /// What `LiteBucket.with_retry` (Ruby), `with_retry` (Laravel) and
    /// `LiteBucket.catch_up_prefix!(connection:)` run.
    Pragma,
    Handle,
    WriteWithRetry,
    /// What `catch_up_prefix` in Python, Node and Ruby calls.
    Prefix,
}

const EVERY_WAY: [How; 4] = [How::Pragma, How::Handle, How::WriteWithRetry, How::Prefix];

/// `Err`: the caller was told that it has not caught up, or that something was lost.
fn catch_up(db: &mut S3SqliteDb, how: How) -> Result<(), String> {
    let prefix = db.stats().prefix;
    match how {
        How::Pragma => db.conn().execute_batch("PRAGMA litebucket_catch_up").map_err(|e| e.to_string()),
        How::Handle => db.catch_up().map(drop).map_err(|e| e.to_string()),
        How::WriteWithRetry => {
            static ID: AtomicUsize = AtomicUsize::new(1);
            let id = -(ID.fetch_add(1, SeqCst) as i64);
            db.write_with_retry(3, |c| insert(c, "retry", id, 1)).map(drop).map_err(|e| e.to_string())
        }
        How::Prefix => litebucket_vfs::catch_up_prefix(Some(&prefix)).map(drop).map_err(|e| e.to_string()),
    }
}

/// Runs every case, also after one failed, so that a failure says which ones are affected.
fn every_case(leases: &[bool], case: impl Fn(bool, How) + std::panic::RefUnwindSafe) {
    let mut failed = Vec::new();
    for &lease in leases {
        for how in EVERY_WAY {
            if let Err(panic) = std::panic::catch_unwind(|| case(lease, how)) {
                let why = panic.downcast_ref::<String>().cloned().unwrap_or_else(|| "panicked".into());
                failed.push(format!("lease={lease}, {how:?}: {why}"));
            }
        }
    }
    assert!(failed.is_empty(), "{} cases failed:\n{}", failed.len(), failed.join("\n"));
}

/// Another process commits 300 rows and uploads them while a commit here waits for its upload.
#[test]
fn another_process_keeps_its_commits() {
    every_case(&[false], |_, how| {
        let (bucket, mut here) = seeded(false);
        let there = open(&bucket, false, false);
        insert(here.conn(), "here", 2, 40).unwrap();
        insert(there.conn(), "there", 1, 300).unwrap();
        there.flush().unwrap();
        drop(there);

        let told = catch_up(&mut here, how);
        let flushed = here.flush().map_err(|e| e.to_string());
        let (integrity, mut there_now) = found(&bucket);
        there_now.remove("retry");
        assert_eq!(
            (integrity, there_now),
            rows(&[("seed", 400), ("there", 300)]),
            "{how:?}: catching up said {told:?}, the flush said {flushed:?}"
        );
        assert!(told.is_err() || flushed.is_err(), "{how:?}: nobody was told that the commit here is lost");

        // One error, then it works, and on the other process's state.
        catch_up(&mut here, how).unwrap();
        insert(here.conn(), "again", 3, 5).unwrap();
        here.flush().unwrap();
        let (integrity, mut there_now) = found(&bucket);
        there_now.remove("retry");
        assert_eq!((integrity, there_now), rows(&[("again", 5), ("seed", 400), ("there", 300)]), "{how:?}");
    });
}

/// With the write lease: this process stalls past its lease with a commit still waiting. Another one
/// takes the lease, commits and exits, which gives the lease back.
#[test]
fn another_process_keeps_its_commits_after_our_lease_ran_out() {
    every_case(&[true], |_, how| {
        let (bucket, mut here) = seeded(true);
        insert(here.conn(), "here", 2, 40).unwrap();
        here.set_simulated_sigstop(true);
        std::thread::sleep(Duration::from_millis(TTL_MS as u64 + 200));
        let there = open(&bucket, false, true);
        insert(there.conn(), "there", 1, 300).unwrap();
        there.flush().unwrap();
        there.release_write_lease();
        drop(there);
        here.set_simulated_sigstop(false);

        let told = catch_up(&mut here, how);
        let flushed = here.flush().map_err(|e| e.to_string());
        let (integrity, mut there_now) = found(&bucket);
        there_now.remove("retry");
        assert_eq!(
            (integrity, there_now),
            rows(&[("seed", 400), ("there", 300)]),
            "{how:?}: catching up said {told:?}, the flush said {flushed:?}"
        );
        assert!(told.is_err() || flushed.is_err(), "{how:?}: nobody was told that the commit here is lost");
    });
}

/// One process, nobody else. The upload of a big transaction lands, but its answer is lost, so COMMIT
/// says it failed. The next commits are built on the state before it.
#[test]
fn one_process_after_a_big_commit_whose_answer_was_lost() {
    every_case(&[false, true], |write_lease, how| {
        let (bucket, mut here) = seeded(write_lease);
        bucket.lose_the_answer.store(true, SeqCst);
        insert(here.conn(), "failed", 5, 2_000).unwrap_err();
        bucket.outage.store(false, SeqCst);
        let acknowledged = insert(here.conn(), "here", 2, 40).is_ok();

        let told = catch_up(&mut here, how);
        let flushed = here.flush().map_err(|e| e.to_string());
        let (integrity, mut there_now) = found(&bucket);
        there_now.remove("retry");
        let kept = there_now.remove("here");
        let case = format!(
            "lease={write_lease}, {how:?}: commit after the failed one ok={acknowledged}, \
             catching up said {told:?}, the flush said {flushed:?}, rows here {kept:?}"
        );
        assert_eq!((integrity, there_now), rows(&[("failed", 2_000), ("seed", 400)]), "{case}");
        if acknowledged && kept != Some(40) {
            assert!(told.is_err() || flushed.is_err(), "lost without a word: {case}");
        }
    });
}

/// One process, nobody else. An ordinary flush lands without an answer, and commits go on.
#[test]
fn one_process_after_a_flush_whose_answer_was_lost() {
    every_case(&[false, true], |write_lease, how| {
        let (bucket, mut here) = seeded(write_lease);
        insert(here.conn(), "first", 1, 300).unwrap();
        bucket.lose_the_answer.store(true, SeqCst);
        here.flush().unwrap_err();
        bucket.outage.store(false, SeqCst);
        here.conn().execute("DELETE FROM t WHERE who = 'first' AND id > 1000", []).unwrap();
        insert(here.conn(), "here", 2, 40).unwrap();

        let told = catch_up(&mut here, how);
        here.flush().unwrap();
        let (integrity, mut there_now) = found(&bucket);
        there_now.remove("retry");
        assert_eq!(
            (integrity, there_now),
            rows(&[("first", 100), ("here", 40), ("seed", 400)]),
            "lease={write_lease}, {how:?}: catching up said {told:?}"
        );
    });
}

/// Nobody else writes: catching up costs nothing that was committed. The pragma refuses until the upload
/// is done; in Rust, a write right after another one has to work.
#[test]
fn commits_that_wait_for_their_upload_survive() {
    every_case(&[false], |_, how| {
        let (bucket, mut here) = seeded(false);
        insert(here.conn(), "here", 2, 40).unwrap();
        let told = catch_up(&mut here, how);
        assert!(told.is_ok() || how == How::Pragma, "{how:?}: {told:?}");
        here.flush().unwrap();
        catch_up(&mut here, how).unwrap();
        insert(here.conn(), "more", 3, 10).unwrap();
        here.flush().unwrap();
        let (integrity, mut there_now) = found(&bucket);
        there_now.remove("retry");
        assert_eq!((integrity, there_now), rows(&[("here", 40), ("more", 10), ("seed", 400)]), "{how:?}");
    });
}

/// While the bucket is down nothing moves, nothing is lost, and nobody is told that it caught up.
#[test]
fn an_outage_is_an_error_and_loses_nothing() {
    every_case(&[false], |_, how| {
        if how == How::Prefix {
            return; // It answers with the txid that it has, and leaves the rest to the caller.
        }
        let (bucket, mut here) = seeded(false);
        insert(here.conn(), "here", 2, 40).unwrap();
        bucket.outage.store(true, SeqCst);
        catch_up(&mut here, how).unwrap_err();
        bucket.outage.store(false, SeqCst);
        here.flush().unwrap();
        catch_up(&mut here, how).unwrap();
        here.flush().unwrap();
        let (integrity, mut there_now) = found(&bucket);
        there_now.remove("retry");
        assert_eq!((integrity, there_now), rows(&[("here", 40), ("seed", 400)]), "{how:?}");
    });
}

/// Another connection is in the middle of a query, so the state cannot move now.
#[test]
fn the_pragma_does_not_say_yes_while_a_query_holds_it_back() {
    for staged in [false, true] {
        let (bucket, here) = seeded(false);
        let there = open(&bucket, false, false);
        insert(there.conn(), "there", 1, 300).unwrap();
        there.flush().unwrap();
        if staged {
            insert(here.conn(), "here", 2, 40).unwrap();
        }
        let reading = here.open_pooled_conn().unwrap();
        reading.execute_batch("BEGIN").unwrap();
        let before: i64 = reading.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();

        let told = here.conn().execute_batch("PRAGMA litebucket_catch_up");
        let sees: i64 = here.conn().query_row("SELECT count(*) FROM t WHERE who = 'there'", [], |r| r.get(0)).unwrap();
        assert!(told.is_err() || sees == 300, "staged={staged}: said {told:?}, but sees {sees} of 300 rows");
        let after: i64 = reading.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(after, before, "staged={staged}: the open transaction still sees what it saw");
        reading.execute_batch("COMMIT").unwrap();
    }
}

/// The same handle has a transaction open. The upload can wait for open reads, so it must not start.
#[test]
fn an_open_transaction_on_the_same_handle_is_an_error_and_not_a_hang() {
    every_case(&[false, true], |write_lease, how| {
        if how == How::Prefix {
            return; // It has no handle of its own, and stops waiting after 500 ms.
        }
        for (staged, begin) in [(false, "BEGIN"), (true, "BEGIN"), (true, "BEGIN IMMEDIATE")] {
            let case = format!("staged={staged}, {begin}");
            let (bucket, mut here) = seeded(write_lease);
            if staged {
                insert(here.conn(), "here", 2, 40).unwrap();
            }
            here.conn().execute_batch(begin).unwrap();
            let count = |db: &S3SqliteDb| db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
            let before = count(&here);

            let (done, answer) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let told = catch_up(&mut here, how);
                let _ = done.send((told, here));
            });
            let Ok((told, mut here)) = answer.recv_timeout(Duration::from_secs(5)) else {
                panic!("{case}: still waiting after 5 s");
            };
            told.expect_err(&case);
            assert_eq!(count(&here), before, "{case}: the transaction is still there");
            here.conn().execute_batch("COMMIT").unwrap();

            here.flush().unwrap();
            catch_up(&mut here, how).unwrap();
            here.flush().unwrap();
            let (integrity, mut there_now) = found(&bucket);
            there_now.remove("retry");
            let kept: &[_] = if staged { &[("here", 40), ("seed", 400)] } else { &[("seed", 400)] };
            assert_eq!((integrity, there_now), rows(kept), "{case}");
        }
    });
}
