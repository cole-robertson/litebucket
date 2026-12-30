//! A batched upload got no answer. Later the process looks whether it is there after all. Another process may have made
//! the same change on the same version meanwhile, and SQLite writes the same pages for that, even in the same millisecond.
use super::*;
use bytes::Bytes;
use litebucket_cas::{ListedObject, ObjectData, S3MetricsSnapshot};
use std::thread::{sleep, spawn};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
}

/// What happens to the next upload of a commit.
enum Fault {
    /// No answer, and it never arrives.
    NotStored(Box<dyn FnOnce() + Send>),
    /// No answer, but it is there.
    Stored,
    /// The one before it was still on its way, and arrives first.
    Overtaken,
    /// The bucket says no.
    Refused,
}

/// One process's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    fault: Mutex<Option<Fault>>,
    /// Everything that was sent as a commit.
    sent: Mutex<Vec<Vec<u8>>>,
    /// Whoever asks who has the write lease gets no answer.
    hides_the_lease: AtomicBool,
    asked_for_the_lease: AtomicUsize,
    /// Neither to an upload of a commit nor to a question about it.
    says_nothing: AtomicBool,
    /// With HTTP/2, a question goes out as every other request.
    asks_once: AtomicBool,
}

impl Node {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.bucket.objects.lock();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.bucket.etags.fetch_add(1, Ordering::SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.bucket.objects.lock().get(key).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn asks_beside(&self) -> bool {
        !self.asks_once.load(Ordering::SeqCst)
    }
    fn ask(&self, key: &str, range: Option<(u64, u64)>, _: Option<&str>, until: Option<Instant>) -> Result<Option<ObjectData>, S3Error> {
        if self.says_nothing.load(Ordering::SeqCst) {
            return Err(S3Error::TooSlow("no answer".into()));
        }
        if key.ends_with("/write_lock.json") {
            self.asked_for_the_lease.fetch_add(1, Ordering::SeqCst);
            if self.hides_the_lease.load(Ordering::SeqCst) {
                sleep(until.map_or(Duration::from_secs(5), |until| until.saturating_duration_since(Instant::now())).min(Duration::from_secs(5)));
                return Err(S3Error::TooSlow("no answer".into()));
            }
        }
        let mut found = self.get_object(key)?;
        if let Some((start, end)) = range {
            found.body = self.get_range(key, start, end)?;
        }
        Ok(Some(found))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if !key.contains("/ltx/") {
            return self.put(key, body, |there| there.is_none());
        }
        self.sent.lock().push(body.clone());
        if self.says_nothing.load(Ordering::SeqCst) {
            return Err(S3Error::TooSlow("no answer".into()));
        }
        let fault = self.fault.lock().take();
        match fault {
            None => return self.put(key, body, |there| there.is_none()),
            Some(Fault::NotStored(meanwhile)) => meanwhile(),
            Some(Fault::Stored) => drop(self.put(key, body, |there| there.is_none())?),
            Some(Fault::Overtaken) => {
                let earlier = self.sent.lock().iter().nth_back(1).unwrap().clone();
                self.put(key, earlier, |there| there.is_none())?;
                return self.put(key, body, |there| there.is_none());
            }
            Some(Fault::Refused) => return Err(S3Error::Status { status: 403, key: key.into(), body: "no".into() }),
        }
        Err(S3Error::Status { status: 503, key: key.into(), body: "no answer".into() })
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.bucket.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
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

const ADD_ONE: &str = "UPDATE c SET n = n + 1";

fn open(bucket: &Arc<Bucket>, write_lease: bool, key: Option<&EncryptionKey>) -> (Arc<Node>, S3SqliteDb) {
    let node = Arc::new(Node { bucket: Arc::clone(bucket), ..Default::default() });
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Batched;
    o.flush_interval_ms = 0; // the test uploads by itself
    o.write_lease = write_lease;
    o.write_lease_ttl_ms = 60_000;
    o.auto_refresh_on_lock = true;
    o.disk_cache_bytes = 0;
    o.encryption_key = key.cloned();
    let db = S3SqliteDb::open_with_store(node.clone(), o).unwrap();
    // Other tests flush every open database of the process, and some keep the lease afterwards.
    let inner = Arc::downgrade(&db.state.inner);
    open_dbs().lock().retain(|open| !open.db.ptr_eq(&inner));
    db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
    (node, db)
}

fn first_process(write_lease: bool, key: Option<&EncryptionKey>) -> (Arc<Bucket>, Arc<Node>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let (node, db) = open(&bucket, write_lease, key);
    db.conn().execute_batch("CREATE TABLE c(n INTEGER); INSERT INTO c VALUES(0)").unwrap();
    db.flush().unwrap();
    (bucket, node, db)
}

/// Our process stands still until its lease has run out.
fn lease_runs_out(bucket: &Bucket, db: &S3SqliteDb) {
    db.state.inner.lock().paused_bg.store(true, Ordering::SeqCst);
    let mut objects = bucket.objects.lock();
    let (body, etag) = objects.get_mut("app/write_lock.json").unwrap();
    let mut lock: WriteLockRecord = serde_json::from_slice(body).unwrap();
    lock.expires_at_ms = 1;
    (*body, *etag) = (serde_json::to_vec(&lock).unwrap().into(), "\"expired\"".into());
    db.expire_local_lease_for_sim();
}

/// Our process goes on. A write waits until its uploader has settled what still waits.
fn write_again(ours: &S3SqliteDb) {
    {
        let mut g = ours.state.inner.lock();
        g.flush_interval_ms = 20;
        g.paused_bg.store(false, Ordering::SeqCst);
    }
    let db = Arc::downgrade(&ours.state.inner);
    open_dbs().lock().push(OpenDb { prefix: "app".into(), disk_cache: None, db }); // the uploader goes through this list
    ours.conn().execute_batch(ADD_ONE).unwrap();
}

fn counter(bucket: &Arc<Bucket>, key: Option<&EncryptionKey>) -> i64 {
    let (_, new) = open(bucket, false, key);
    let ok: String = new.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    new.conn().query_row("SELECT n FROM c", [], |r| r.get(0)).unwrap()
}

/// The others' last commit is the same change as ours. Now it was also made in the same millisecond.
fn in_the_same_millisecond(node: &Node) {
    let mut objects = node.bucket.objects.lock();
    let theirs = &mut objects.iter_mut().rfind(|(key, _)| key.contains("/ltx/")).unwrap().1.0;
    let (hdr, pages) = decode_ltx_pages_with_key(theirs, None).unwrap();
    let ours = LtxHeader::decode(node.sent.lock().last().unwrap()).unwrap();
    assert_eq!(hdr.payload_crc64, ours.payload_crc64, "the test needs the same pages");
    let pages = pages.into_iter().collect();
    let same = encode_ltx_with_key(hdr.flags, hdr.page_size, hdr.commit_pages, hdr.min_txid, hdr.max_txid, ours.timestamp_ms, &pages, None);
    *theirs = same.unwrap().into();
}

/// We said OK, nothing was stored, and another process has made the same change. Ours is lost, and we have to say so.
fn the_same_change(write_lease: bool, next_write: bool) {
    let (bucket, node, ours) = first_process(write_lease, None);
    let (_, theirs) = open(&bucket, write_lease, None);
    theirs.conn().query_row("SELECT n FROM c", [], |r| r.get::<_, i64>(0)).unwrap();
    ours.conn().execute_batch(ADD_ONE).unwrap();
    *node.fault.lock() = Some(Fault::NotStored(Box::new(|| ())));
    ours.flush().unwrap_err();
    if write_lease {
        lease_runs_out(&bucket, &ours);
    }
    theirs.conn().execute_batch(ADD_ONE).unwrap();
    theirs.flush().unwrap();
    theirs.release_write_lease();
    in_the_same_millisecond(&node);

    let mut expected = 1;
    if next_write {
        write_again(&ours);
        expected += 1;
    }
    let told = ours.flush();
    assert_eq!(counter(&bucket, None), expected);
    assert!(matches!(told, Err(VfsError::Fenced)), "one of our changes is gone, and the flush says {told:?}");
}

#[test]
fn a_flush_does_not_take_the_same_change_of_another_process_for_ours() {
    the_same_change(true, false);
}

#[test]
fn the_next_write_does_not_take_the_same_change_of_another_process_for_ours() {
    the_same_change(true, true);
}

#[test]
fn without_the_lease_a_flush_does_not_take_the_same_change_of_another_process_for_ours() {
    the_same_change(false, false);
}

/// The others still have the lease when we come back, so the flush looks before it tries anything. There may not be a
/// snapshot yet.
#[test]
fn a_flush_knows_whose_change_it_is_while_the_others_have_the_lease() {
    for snapshot in [true, false] {
        for ours_is_there in [true, false] {
            let case = format!("snapshot {snapshot}, ours is there {ours_is_there}");
            let (bucket, node, ours) = first_process(true, None);
            if snapshot {
                ours.compact_and_gc().unwrap();
            }
            assert_eq!(bucket.objects.lock().contains_key("app/manifest.json"), snapshot, "{case}");
            ours.conn().execute_batch(ADD_ONE).unwrap();
            *node.fault.lock() = Some(if ours_is_there { Fault::Stored } else { Fault::NotStored(Box::new(|| ())) });
            ours.flush().unwrap_err();
            sleep(Duration::from_millis(5));
            lease_runs_out(&bucket, &ours);
            let (_, theirs) = open(&bucket, true, None);
            theirs.conn().execute_batch(ADD_ONE).unwrap();
            theirs.flush().unwrap();
            assert!(theirs.holds_write_lease(), "{case}");
            if !ours_is_there {
                in_the_same_millisecond(&node);
            }
            let told = ours.flush();
            assert_eq!(counter(&bucket, None), 1 + i64::from(ours_is_there), "{case}");
            if ours_is_there {
                assert!(told.is_ok(), "{case}: nothing is lost, and the flush says {told:?}");
            } else {
                assert!(matches!(told, Err(VfsError::Fenced)), "{case}: our change is gone, and the flush says {told:?}");
            }
        }
    }
}

/// The others have put their change into a snapshot, too. It names its last commit by its content and time, and both are the same as ours.
#[test]
fn a_flush_knows_whose_change_is_in_the_snapshot() {
    let (bucket, node, ours) = first_process(true, None);
    ours.conn().execute_batch(ADD_ONE).unwrap();
    *node.fault.lock() = Some(Fault::NotStored(Box::new(|| ())));
    ours.flush().unwrap_err();
    lease_runs_out(&bucket, &ours);
    let (_, theirs) = open(&bucket, true, None);
    theirs.conn().execute_batch(ADD_ONE).unwrap();
    theirs.flush().unwrap();
    theirs.compact_and_gc().unwrap();
    in_the_same_millisecond(&node);
    {
        let mut objects = bucket.objects.lock();
        let (body, etag) = objects.get_mut("app/manifest.json").unwrap();
        let mut manifest: SnapshotManifest = serde_json::from_slice(body).unwrap();
        manifest.last_ltx = Some(LtxHeader::decode(node.sent.lock().last().unwrap()).unwrap().tag());
        (*body, *etag) = (serde_json::to_vec(&manifest).unwrap().into(), "\"same millisecond\"".into());
    }
    let told = ours.flush();
    assert_eq!(counter(&bucket, None), 1);
    assert!(matches!(told, Err(VfsError::Fenced)), "our change is gone, and the flush says {told:?}");
}

/// A `COMMIT` uploads itself, and gets no answer. Another flush of this process is there first, and leaves it alone.
#[test]
fn a_commit_does_not_take_the_same_change_of_another_process_for_ours() {
    let (bucket, node, ours) = first_process(true, None);
    let inner = Arc::clone(&ours.state.inner);
    inner.lock().flush_max_pages = 1;
    let (_, theirs) = open(&bucket, false, None);
    theirs.conn().query_row("SELECT n FROM c", [], |r| r.get::<_, i64>(0)).unwrap();
    *node.fault.lock() = Some(Fault::NotStored(Box::new(move || {
        sleep(Duration::from_millis(5));
        theirs.conn().execute_batch(ADD_ONE).unwrap();
        theirs.flush().unwrap();
    })));
    let gate = Arc::clone(&inner.lock().flush_gate);
    let held = gate.lock();
    let flush = spawn({ let inner = Arc::clone(&inner); move || flush_staged_unlocked(&inner) });
    sleep(Duration::from_millis(20));
    let commit = spawn(move || (ours.conn().execute_batch(ADD_ONE), ours));
    while !inner.lock().has_staged() {
        sleep(Duration::from_millis(1));
    }
    drop(held);
    assert!(matches!(flush.join().unwrap(), Ok(false)), "it uploads a COMMIT that has said nothing yet");
    let (told, _ours) = commit.join().unwrap();
    assert_eq!(counter(&bucket, None), 1);
    assert!(told.is_err(), "our change is gone, and COMMIT says OK");
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Meanwhile {
    /// It is there, and only its answer was lost.
    Nothing,
    /// It is not there. The next flush sends it again.
    SentAgain,
    /// It is not there when the next flush looks, but arrives before that one's second try.
    ArrivesLate,
    /// The lease runs out, and another process commits on top of ours.
    TheyCommit,
    /// The same, and we hear of it from our next write.
    TheyCommitAndWeWrite,
    /// The lease runs out, and another process puts ours into a snapshot.
    TheyCompact,
}

/// The other way round: an upload of ours that did land is ours, whatever has happened since.
#[test]
fn our_own_upload_is_recognised() {
    use Meanwhile::*;
    let secret = EncryptionKey::from_bytes([7; 32]);
    for key in [None, Some(&secret)] {
        for commits in [1, 3] {
            for meanwhile in [Nothing, SentAgain, ArrivesLate, TheyCommit, TheyCommitAndWeWrite, TheyCompact] {
                let case = format!("encrypted {}, {commits} commits in one upload, {meanwhile:?}", key.is_some());
                let (bucket, node, ours) = first_process(true, key);
                (0..commits).for_each(|_| ours.conn().execute_batch(ADD_ONE).unwrap());
                let mut expected = commits;
                let before = node.sent.lock().len();
                let sends_again = matches!(meanwhile, SentAgain | ArrivesLate);
                *node.fault.lock() = Some(if sends_again { Fault::NotStored(Box::new(|| ())) } else { Fault::Stored });
                ours.flush().unwrap_err();
                sleep(Duration::from_millis(5)); // whatever is made anew now has another time in it
                if matches!(meanwhile, TheyCommit | TheyCommitAndWeWrite | TheyCompact) {
                    lease_runs_out(&bucket, &ours);
                    let (_, theirs) = open(&bucket, true, key);
                    if meanwhile == TheyCompact {
                        theirs.compact_and_gc().unwrap();
                    } else {
                        theirs.conn().execute_batch(ADD_ONE).unwrap();
                        theirs.flush().unwrap();
                        expected += 1;
                    }
                    theirs.release_write_lease();
                }
                if meanwhile == TheyCommitAndWeWrite {
                    write_again(&ours);
                    expected += 1;
                }
                if meanwhile == ArrivesLate {
                    *node.fault.lock() = Some(Fault::Overtaken);
                }
                let told = ours.flush();
                assert!(told.is_ok(), "{case}: nothing is lost, and the flush says {told:?}");
                assert_eq!(counter(&bucket, key), expected, "{case}");
                if sends_again {
                    let sent = node.sent.lock();
                    assert_eq!(sent.len() - before, 2, "{case}");
                    assert!(sent[before] == sent[before + 1], "{case}: not the same bytes, so nobody could recognise the first one");
                }
            }
        }
    }
}

/// It may still arrive while a `COMMIT` looks for it. But not after the last look, when `COMMIT` says that it has failed.
#[test]
fn an_upload_is_sent_no_further_than_until_the_last_look() {
    struct Upload(Arc<AtomicBool>);
    impl Drop for Upload {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let ltx = crate::ltx::encode_ltx(crate::ltx::LTX_FLAG_INCREMENTAL, 4096, 1, 2, 2, 1000, &BTreeMap::from([(1, vec![0; 4096])])).unwrap();
    let (ended, mut on_the_way) = (Arc::new(AtomicBool::new(false)), StillOnTheWay::default());
    on_the_way.keep(Upload(Arc::clone(&ended)), Duration::from_secs(5));
    let meanwhile = Arc::clone(&ended);
    let has_ended_at_first = spawn(move || {
        sleep(Duration::from_millis(100));
        meanwhile.load(Ordering::SeqCst)
    });
    let found = find_own_upload(&Node::default(), "app/manifest.json", "app/ltx/0000000000000002.ltx", &ltx, &mut None, &mut on_the_way);
    assert!(found.is_none());
    assert_eq!((has_ended_at_first.join().unwrap(), ended.load(Ordering::SeqCst)), (false, true));
}

/// The first `COMMIT` of a process asks whether somebody else uses the write lease. That's only for a warning. So it doesn't wait for a silent bucket, and
/// the next one asks again.
#[test]
fn nobody_waits_long_for_the_warning_about_the_lease() {
    let node = Arc::new(Node::default());
    // Each name is asked for once per process.
    let mut o = S3VfsOptions::new("asks-for-the-lease");
    o.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as _, o).unwrap();
    // As for a database that an app opens by its address.
    db.state.inner.lock().look_for_lease = true;
    node.hides_the_lease.store(true, Ordering::SeqCst);
    let began = Instant::now();
    db.conn().execute_batch("CREATE TABLE c (n); INSERT INTO c VALUES (1)").unwrap();
    // Two of them.
    assert!((4..6).contains(&began.elapsed().as_secs()), "{:?}", began.elapsed());
    assert_eq!(node.asked_for_the_lease.load(Ordering::SeqCst), 2);
    node.hides_the_lease.store(false, Ordering::SeqCst);
    db.conn().execute_batch(&format!("{ADD_ONE}; {ADD_ONE}")).unwrap();
    assert_eq!(node.asked_for_the_lease.load(Ordering::SeqCst), 3, "it has its answer now");
}

/// It's always so slow then, and each `COMMIT` would wait two seconds more, for good.
#[test]
fn a_bucket_that_never_says_who_has_the_lease_is_asked_three_times() {
    let node = Arc::new(Node::default());
    let mut o = S3VfsOptions::new("never-says-who-has-the-lease");
    o.sync_mode = SyncMode::Strict;
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as _, o).unwrap();
    db.state.inner.lock().look_for_lease = true;
    node.hides_the_lease.store(true, Ordering::SeqCst);
    *node.fault.lock() = Some(Fault::Refused);
    db.conn().execute_batch("CREATE TABLE c (n)").unwrap_err();
    assert_eq!(node.asked_for_the_lease.load(Ordering::SeqCst), 1, "a `COMMIT` that fails asks once, too");
    db.conn().execute_batch(&format!("CREATE TABLE c (n); INSERT INTO c VALUES (1); {}", format!("{ADD_ONE}; ").repeat(4))).unwrap();
    assert_eq!(node.asked_for_the_lease.load(Ordering::SeqCst), 3);
    // And if somebody else opens the database here.
    db.state.inner.lock().look_for_lease = true;
    db.conn().execute_batch(ADD_ONE).unwrap();
    assert_eq!(node.asked_for_the_lease.load(Ordering::SeqCst), 3);
}

/// Each answer takes a second, and somebody waits for it with a limit of 0.3 s. But whether our upload is part of the history decides something for good:
/// after a no, its commits are given up. So this question waits until it knows.
#[test]
fn a_slow_answer_does_not_mean_that_our_upload_is_lost() {
    use std::io::{Read, Write};
    let ltx = crate::ltx::encode_ltx(0, 4096, 1, 5, 5, 1, &BTreeMap::from([(1, vec![7; 4096])])).unwrap();
    let flush = AmbiguousFlush { txid: 5, hdr: LtxHeader::decode(&ltx).unwrap(), ltx: Arc::new(ltx.clone()), on_the_way: Arc::default() };
    let bucket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = S3Config::local_dev();
    config.endpoint = format!("http://{}", bucket.local_addr().unwrap());
    spawn(move || {
        for mut stream in bucket.incoming().map_while(Result::ok) {
            let ltx = ltx.clone();
            spawn(move || {
                let mut head = [0; 4096];
                let n = stream.read(&mut head).unwrap();
                sleep(Duration::from_secs(1));
                let (status, body) = if String::from_utf8_lossy(&head[..n]).contains(".ltx") { (206, &ltx[..4096]) } else { (404, &[][..]) };
                let range = if status == 206 { format!("content-range: bytes 0-4095/{}\r\n", ltx.len()) } else { String::new() };
                let _ = stream.write_all(format!("HTTP/1.1 {status} X\r\nconnection: close\r\netag: \"v\"\r\n{range}content-length: {}\r\n\r\n", body.len()).as_bytes());
                let _ = stream.write_all(body);
            });
        }
    });
    let s3 = BlockingS3Client::new(config).unwrap();
    let limited = Patience::of(Duration::from_millis(300), &Arc::default());
    assert!(flush.landed(&s3, "app/manifest.json", "app/ltx/0000000000000005.ltx"));
    assert!(!limited.got_no_answer());
}

/// If the question got no answer for 30 s, although it went out again and again, that's the end. If it only goes out as every other one, as with HTTP/2, it isn't:
/// then a commit has its four tries, as always.
#[test]
fn only_a_question_that_was_repeated_ends_a_commit() {
    for (asks_once, tries) in [(false, 1), (true, 4)] {
        let node = Node { says_nothing: AtomicBool::new(true), asks_once: AtomicBool::new(asks_once), ..Node::default() };
        let e = put_commit(&node, "app", "app/ltx/0000000000000002.ltx", vec![7; 100]).unwrap_err();
        assert!(e.is_retryable() && node.sent.lock().len() == tries, "{e}: {} uploads", node.sent.lock().len());
    }
}
