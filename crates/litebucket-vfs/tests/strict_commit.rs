//! A strict `COMMIT` and a bucket that doesn't answer. It sends its upload again, and it has an end.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
}

impl Bucket {
    fn put(&self, key: &str, body: &[u8], allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (Bytes::copy_from_slice(body), etag.clone()));
        Ok(etag)
    }
}

/// What becomes of the next uploads of a commit, one after the other.
enum Next {
    /// It arrives, but there is never an answer.
    ArrivesUnanswered,
    /// It is on its way until the test lets it go on, and says then what the bucket has said.
    Late(Receiver<()>, Sender<Result<String, S3Error>>),
    /// Never seen again.
    Vanishes,
    /// It arrives after so many seconds, and there is never an answer.
    SlowUnanswered(u64),
    /// It arrives, and the line breaks after so many seconds.
    Breaks(u64),
    /// A no after so many seconds.
    SlowlyRefused(u64, u16),
    /// There's never an answer. For so many seconds, the bucket says 409 to every other one. Then it arrives, or it's never seen again.
    Crawls(u64, bool),
    /// The same, but its line breaks at once.
    CrawlsAlone(u64, bool),
    /// It arrives. After that, the key may not read `manifest.json` any more.
    TheKeyRunsOut,
    /// It arrives. Before anybody looks, others have gone on from there, see [`others_go_on`]. It hears a 503, or `OK`.
    OthersGoOn { retained: u64, says_ok: bool },
    /// It arrives. Before anybody looks, others have gone on from there and cleaned it up, and somebody far behind them has taken its number. It hears a 503.
    OthersTakeItsNumber,
    /// It arrives twice. The second one hears that something is there, and whoever looks whose it is hears this status.
    ArrivesTwiceUnseen(u16),
    /// After so many seconds, it arrives, or hears that something is there. Then somebody else cleans it up.
    IsCleanedUp(u64),
    Refused(u16),
    /// Another server has written its own commit there just before.
    OthersAreFaster,
    /// It arrives twice. The answer is the one to the second.
    ArrivesTwice,
    /// It arrives, and says so if `answers`, after four seconds. From then on, nothing gets an answer.
    TheLast { answers: bool },
    /// It arrives twice, and the second one hears that something is there. From then on, nothing gets an answer.
    TheLastTwice,
    /// The same, but the second one hears that the bucket is busy with the first.
    TheLastTwiceBusy,
}

/// One server's way to the bucket.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    next: Mutex<Vec<Next>>,
    on_their_way: AtomicUsize,
    most: AtomicUsize,
    over: (Mutex<bool>, Condvar),
    /// Nothing gets an answer.
    silent: AtomicBool,
    /// The next `manifest.json` never arrives.
    loses_the_manifest: AtomicBool,
    /// Whoever asks for `manifest.json` hears a 403.
    forbidden: AtomicBool,
    /// Whoever asks for more than a single byte of a commit hears this status, unless it's 0.
    reads_fail: AtomicU16,
    /// It's still busy with an upload of a commit.
    is_busy: Arc<AtomicBool>,
    /// So many uploads of a `manifest.json` hear a 409.
    conflicts: AtomicUsize,
    /// How long each answer takes, in ms.
    answers_after: AtomicU64,
}

impl Node {
    /// As long as a client would wait.
    fn no_answer(&self, key: &str, limit: Duration) -> S3Error {
        let over = self.over.0.lock().unwrap();
        drop(self.over.1.wait_timeout_while(over, limit, |over| !*over).unwrap());
        S3Error::TooSlow(format!("{key}: no answer"))
    }
    /// A bucket that's slow, but healthy.
    fn takes_its_time(&self, key: &str, limit: Duration) -> Result<(), S3Error> {
        let takes = Duration::from_millis(self.answers_after.load(SeqCst));
        if takes > limit {
            return Err(self.no_answer(key, limit));
        }
        std::thread::sleep(takes);
        Ok(())
    }
    fn end(&self) {
        *self.over.0.lock().unwrap() = true;
        self.over.1.notify_all();
    }
}

const CLIENTS_LIMIT: Duration = Duration::from_secs(30);

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        if self.silent.load(SeqCst) {
            return Err(self.no_answer(key, CLIENTS_LIMIT));
        }
        if self.forbidden.load(SeqCst) && key.ends_with("manifest.json") {
            return Err(S3Error::Status { status: 403, key: key.into(), body: "AccessDenied".into() });
        }
        let found = self.bucket.objects.lock().unwrap().get(key).cloned();
        found.map(|(body, etag)| ObjectData { body, etag }).ok_or_else(|| S3Error::NotFound(key.into()))
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let status = self.reads_fail.load(SeqCst);
        if status > 0 && key.contains("/ltx/") && end_inclusive > start {
            return Err(S3Error::Status { status, key: key.into(), body: "no".into() });
        }
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    /// As the real client does it: the same question goes out again every two seconds. What reaches the bucket in a silence is lost, and the first answer counts.
    fn ask(&self, key: &str, range: Option<(u64, u64)>, if_none_match: Option<&str>, until: Option<Instant>) -> Result<Option<ObjectData>, S3Error> {
        let end = until.unwrap_or_else(|| Instant::now() + CLIENTS_LIMIT);
        let left = || end.saturating_duration_since(Instant::now());
        while self.silent.load(SeqCst) {
            let e = self.no_answer(key, left().min(Duration::from_secs(2)));
            if left().is_zero() || *self.over.0.lock().unwrap() {
                return Err(e);
            }
        }
        self.takes_its_time(key, left())?;
        if let Some((start, end)) = range {
            return Ok(Some(ObjectData { body: self.get_range(key, start, end)?, etag: String::new() }));
        }
        self.get_object(key).map(|found| Some(found).filter(|found| if_none_match != Some(found.etag.as_str())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.bucket.put(key, &body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let clients_limit = CLIENTS_LIMIT + Duration::from_secs(body.len() as u64 / (128 * 1024));
        self.put_if_none_match_with_timeout(key, body, clients_limit)
    }
    fn put_if_none_match_with_timeout(&self, key: &str, body: Vec<u8>, limit: Duration) -> Result<String, S3Error> {
        let put = || self.bucket.put(key, &body, |there| there.is_none());
        if key.ends_with("manifest.json") && self.loses_the_manifest.swap(false, SeqCst) {
            return Err(self.no_answer(key, limit));
        }
        let conflict = || S3Error::Status { status: 409, key: key.into(), body: "ConditionalRequestConflict".into() };
        if key.ends_with("manifest.json") && self.conflicts.load(SeqCst) > 0 {
            self.conflicts.fetch_sub(1, SeqCst);
            return Err(conflict());
        }
        if !key.contains("/ltx/") {
            return put();
        }
        if self.is_busy.load(SeqCst) {
            return Err(conflict());
        }
        if self.silent.load(SeqCst) {
            return Err(self.no_answer(key, limit));
        }
        let next = {
            let mut next = self.next.lock().unwrap();
            if next.is_empty() { None } else { Some(next.remove(0)) }
        };
        self.most.fetch_max(self.on_their_way.fetch_add(1, SeqCst) + 1, SeqCst);
        // It goes on, and nobody hears any more what becomes of it.
        let arrives_after = |seconds: u64, arrives: bool| {
            let (bucket, is_busy, name, body) = (Arc::clone(&self.bucket), Arc::clone(&self.is_busy), key.to_string(), body.clone());
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_secs(seconds));
                let _ = arrives.then(|| bucket.put(&name, &body, |there| there.is_none()));
                is_busy.store(false, SeqCst);
            });
        };
        let said = match next {
            None => put(),
            Some(Next::ArrivesUnanswered) => put().and_then(|_| Err(self.no_answer(key, limit))),
            Some(Next::Vanishes) => Err(self.no_answer(key, limit)),
            Some(Next::SlowUnanswered(seconds)) => {
                arrives_after(seconds, true);
                Err(self.no_answer(key, limit))
            }
            Some(Next::Breaks(seconds)) => {
                let _ = put();
                self.reads_fail.store(503, SeqCst); // so that no look finds it before that
                std::thread::sleep(Duration::from_secs(seconds));
                Err(self.no_answer(key, Duration::ZERO))
            }
            Some(Next::SlowlyRefused(seconds, status)) => {
                std::thread::sleep(Duration::from_secs(seconds));
                self.reads_fail.store(0, SeqCst);
                Err(S3Error::Status { status, key: key.into(), body: "no".into() })
            }
            Some(Next::Crawls(seconds, arrives)) => {
                self.is_busy.store(true, SeqCst);
                arrives_after(seconds, arrives);
                Err(self.no_answer(key, limit))
            }
            Some(Next::CrawlsAlone(seconds, arrives)) => {
                self.is_busy.store(true, SeqCst);
                arrives_after(seconds, arrives);
                Err(self.no_answer(key, Duration::ZERO))
            }
            Some(Next::TheKeyRunsOut) => {
                self.forbidden.store(true, SeqCst);
                put()
            }
            Some(Next::OthersGoOn { retained, says_ok }) => put().and_then(|etag| {
                others_go_on(&self.bucket, retained);
                if says_ok {
                    return Ok(etag);
                }
                Err(S3Error::Status { status: 503, key: key.into(), body: "no".into() })
            }),
            Some(Next::OthersTakeItsNumber) => put().and_then(|_| {
                others_go_on(&self.bucket, 1);
                self.bucket.put(key, b"from somebody else", |there| there.is_none())?;
                Err(S3Error::Status { status: 503, key: key.into(), body: "no".into() })
            }),
            Some(Next::ArrivesTwiceUnseen(status)) => put().and_then(|_| {
                self.reads_fail.store(status, SeqCst);
                put()
            }),
            Some(Next::IsCleanedUp(seconds)) => {
                std::thread::sleep(Duration::from_secs(seconds));
                let said = put();
                self.bucket.objects.lock().unwrap().remove(key);
                said
            }
            Some(Next::ArrivesTwice) => put().and_then(|_| put()),
            Some(Next::TheLast { answers }) => {
                let said = put();
                self.silent.store(true, SeqCst);
                if !answers {
                    return Err(self.no_answer(key, limit));
                }
                std::thread::sleep(Duration::from_secs(4));
                said
            }
            Some(Next::TheLastTwice) => put().and_then(|_| {
                self.silent.store(true, SeqCst);
                put()
            }),
            Some(Next::TheLastTwiceBusy) => put().and_then(|_| {
                self.silent.store(true, SeqCst);
                Err(conflict())
            }),
            Some(Next::Refused(status)) => Err(S3Error::Status { status, key: key.into(), body: "slow down".into() }),
            Some(Next::OthersAreFaster) => {
                insert(&open(&self.bucket, true).1, "theirs");
                put()
            }
            Some(Next::Late(go_on, tell)) => {
                let (bucket, name) = (Arc::clone(&self.bucket), key.to_string());
                std::thread::spawn(move || {
                    let _ = go_on.recv();
                    let _ = tell.send(bucket.put(&name, &body, |there| there.is_none()));
                });
                Err(self.no_answer(key, limit))
            }
        };
        self.on_their_way.fetch_sub(1, SeqCst);
        if !said.as_ref().is_err_and(S3Error::is_no_answer) {
            self.takes_its_time(key, limit)?;
        }
        said
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.bucket.put(key, &body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.bucket.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found.map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn bucket_scope(&self) -> Option<String> {
        Some(format!("{:p}", Arc::as_ptr(&self.bucket)))
    }
}

/// One server, and its way to the bucket. `looks`: whether each transaction begins with a look for others' commits.
fn open(bucket: &Arc<Bucket>, looks: bool) -> (Arc<Node>, S3SqliteDb) {
    let node = Arc::new(Node { bucket: Arc::clone(bucket), ..Default::default() });
    let mut opts = S3VfsOptions::new("app");
    (opts.sync_mode, opts.auto_refresh_on_lock) = (SyncMode::Strict, looks);
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as _, opts).unwrap();
    (node, db)
}

fn insert(db: &S3SqliteDb, v: &str) {
    db.conn().execute("INSERT INTO t (v) VALUES (?1)", [v]).unwrap();
}

/// Another server writes eight rows, compacts, and cleans up all but the last so many versions.
fn others_go_on(bucket: &Arc<Bucket>, retained: u64) {
    let node = Arc::new(Node { bucket: Arc::clone(bucket), ..Default::default() });
    let mut opts = S3VfsOptions::new("app");
    (opts.compact_every_txids, opts.retain_txids, opts.retain_duration_secs, opts.async_compact) = (3, retained, 0, false);
    let db = S3SqliteDb::open_with_store(node, opts).unwrap();
    (0..8).for_each(|_| insert(&db, "b"));
}

/// What a server that starts now finds.
fn rows(bucket: &Arc<Bucket>) -> Vec<String> {
    let (_, db) = open(bucket, true);
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut query = db.conn().prepare("SELECT v FROM t ORDER BY rowid").unwrap();
    query.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// A strict `COMMIT` of so many bytes whose upload meets this bucket: what it said, after how long, and why.
fn a_strict_commit(node: &Arc<Node>, db: &S3SqliteDb, bytes: u32, silent: bool, next: Vec<Next>) -> (bool, Duration, String) {
    db.conn().execute_batch(&format!("BEGIN; INSERT INTO t VALUES ('a', randomblob({bytes}))")).unwrap();
    *node.next.lock().unwrap() = next;
    node.silent.store(silent, SeqCst);
    let began = Instant::now();
    let ok = db.conn().execute_batch("COMMIT").is_ok();
    (ok, began.elapsed(), litebucket_vfs::last_vfs_error().unwrap_or_default())
}

fn start_strict() -> (Arc<Bucket>, Arc<Node>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    let (node, db) = open(&bucket, true);
    db.conn().execute_batch("CREATE TABLE t (v TEXT, pad BLOB)").unwrap();
    (bucket, node, db)
}

/// Others wait for a strict `COMMIT`, so it has an end: 30 s without any answer. What nobody knows then, the app hears, and the next `COMMIT` looks first.
#[test]
fn a_strict_commit_gives_up_after_thirty_seconds_without_an_answer() {
    let ((go_on, late), (tell, said)) = (channel(), channel());
    let ((go_on_too, late_too), (tell_too, said_too)) = (channel(), channel());
    // Until when the bucket answers, what becomes of the uploads, when it's over, and what is there after the next `COMMIT`.
    let cases = [
        ("nothing arrives", Some(0), vec![], 35, vec!["b"]),
        ("it is still on its way", Some(1), vec![Next::Late(late, tell)], 35, vec!["b"]),
        ("it has arrived", None, vec![Next::TheLast { answers: false }], 35, vec!["a", "b"]),
        ("only the look afterwards gets no answer", None, vec![Next::TheLast { answers: true }], 34, vec!["a", "b"]),
        ("it arrives twice, and nobody says whose file is there", None, vec![Next::TheLastTwice], 30, vec!["a", "b"]),
        ("it arrives twice, the bucket is busy with the first one, and nobody says whose it is", None, vec![Next::TheLastTwiceBusy], 30, vec!["a", "b"]),
        ("the second try has arrived", None, vec![Next::Late(late_too, tell_too), Next::TheLast { answers: false }], 40, vec!["a", "b"]),
    ];
    std::thread::scope(|all| {
        for (what, silent_after, next, over_after, there) in cases {
            all.spawn(move || {
                let (bucket, node, db) = start_strict();
                if silent_after == Some(1) {
                    let falls_silent = Arc::clone(&node);
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_secs(1));
                        falls_silent.silent.store(true, SeqCst);
                    });
                }
                let (ok, took, why) = a_strict_commit(&node, &db, 0, silent_after == Some(0), next);
                assert!(!ok && (over_after..over_after + 2).contains(&took.as_secs()), "{what}: {ok} after {took:?}");
                assert!(why.contains("may have been saved"), "{what}: {why}");
                node.silent.store(false, SeqCst);
                node.end();
                if !db.conn().is_autocommit() {
                    db.conn().execute_batch("ROLLBACK").unwrap();
                }
                // At once, and without an error.
                let said = db.conn().execute("INSERT INTO t (v) VALUES ('b')", []);
                assert_eq!(said, Ok(1), "{what}: {:?}", litebucket_vfs::last_vfs_error());
                assert_eq!(rows(&bucket), there, "{what}");
            });
        }
    });
    for (go_on, said) in [(go_on, said), (go_on_too, said_too)] {
        go_on.send(()).unwrap();
        assert!(matches!(said.recv().unwrap(), Err(S3Error::PreconditionFailed(_))), "it took a number that others have");
    }
}

/// Up to four times, one after the other. An upload into a silence is lost, so the next one waits until the bucket answers. And it never says "no"
/// because of itself.
#[test]
fn a_strict_commit_sends_its_upload_again() {
    let hang = |uploads: usize| (0..uploads).map(|_| Next::Vanishes).collect::<Vec<_>>();
    let refused = |status| vec![Next::Vanishes, Next::Refused(status)];
    // Until when the bucket is silent, how large the upload is, what becomes of it, and how many tenths of a second it takes.
    let cases = [
        ("a silence of 3 s", 3, 0, vec![], 48..65),
        ("a silence of 8 s", 8, 0, vec![], 80..105),
        ("a silence of 20 s", 20, 0, vec![], 200..225),
        ("only this one hangs", 0, 0, hang(1), 48..65),
        ("only this one hangs, 5 MB", 0, 5_000_000, hang(1), 88..115),
        ("two of them hang", 0, 0, hang(2), 98..120),
        ("three of them hang", 0, 0, hang(3), 148..175),
        ("it arrives unanswered", 0, 0, vec![Next::ArrivesUnanswered], 48..65),
        ("it arrives twice", 0, 0, vec![Next::ArrivesTwice], 0..10),
        ("two clear errors", 0, 0, vec![Next::Refused(503), Next::Refused(503)], 0..20),
        ("one hangs, and then a 503", 0, 0, refused(503), 48..65),
        ("one hangs, and then a 429", 0, 0, refused(429), 48..65),
    ];
    std::thread::scope(|all| {
        for (what, silent, bytes, next, takes) in cases {
            all.spawn(move || {
                let (bucket, node, db) = start_strict();
                let back = Arc::clone(&node);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_secs(silent));
                    back.silent.store(false, SeqCst);
                });
                let (ok, took, why) = a_strict_commit(&node, &db, bytes, silent > 0, next);
                assert!(ok && takes.contains(&(took.as_millis() / 100)), "{what}: {ok} after {took:?}, {why}");
                assert_eq!(node.most.load(SeqCst), 1, "{what}: uploads at once");
                node.end();
                insert(&db, "b");
                assert_eq!(rows(&bucket), ["a", "b"], "{what}");
            });
        }
    });
}

/// Whoever has asked first is the furthest, so a look waits for as long as it takes. Nobody has to know how slow the bucket is.
#[test]
fn a_slow_bucket_is_not_a_silent_one() {
    let cases = [
        ("healthy", 2_500, vec![], true, 50..56),
        ("a 503", 2_500, vec![Next::Refused(503)], true, 100..110),
        ("a lost answer", 2_500, vec![Next::ArrivesUnanswered], true, 100..110),
        ("somebody else was faster", 2_500, vec![Next::OthersAreFaster], false, 50..56),
        ("no answer", 2_500, vec![Next::Vanishes], true, 125..135),
        ("5.5 s", 5_500, vec![], true, 160..170),
        ("5.5 s, and the first upload is lost", 5_500, vec![Next::Vanishes], true, 265..275),
        ("8 s, and the first upload is lost", 8_000, vec![Next::Vanishes], true, 340..350),
        ("12 s", 12_000, vec![], true, 290..300),
        ("20 s", 20_000, vec![], true, 450..460),
    ];
    std::thread::scope(|all| {
        for (what, slow, next, saved, takes) in cases {
            all.spawn(move || {
                let (bucket, node, db) = start_strict();
                node.answers_after.store(slow, SeqCst);
                let (ok, took, why) = a_strict_commit(&node, &db, 0, false, next);
                assert!(ok == saved && takes.contains(&(took.as_millis() / 100)), "{what}: {ok} after {took:?}, {why}");
                assert!(ok || !why.contains("may have been saved"), "{what}: {why}");
                node.answers_after.store(0, SeqCst);
                node.end();
                assert_eq!(rows(&bucket), if ok { ["a"] } else { ["theirs"] }, "{what}");
            });
        }
    });
}

/// It's silent for 3 to 9 s, back for a moment, silent again. Each answer begins the 30 s anew, so this takes longer than that, and is OK in the end.
#[test]
fn short_silences_one_after_the_other_have_no_end_of_their_own() {
    let (bucket, node, db) = start_strict();
    let on_and_off = Arc::clone(&node);
    std::thread::spawn(move || {
        for (silent_ms, back_ms) in [(9_500, 1_200), (6_000, 2_300), (9_000, 2_300), (8_000, 60_000)] {
            on_and_off.silent.store(true, SeqCst);
            std::thread::sleep(Duration::from_millis(silent_ms));
            on_and_off.silent.store(false, SeqCst);
            std::thread::sleep(Duration::from_millis(back_ms));
        }
    });
    let hang = |uploads: usize| (0..uploads).map(|_| Next::Vanishes).collect::<Vec<_>>();
    let (ok, took, why) = a_strict_commit(&node, &db, 0, true, hang(2));
    assert!(ok && took > Duration::from_secs(20), "{ok} after {took:?}, {why}");
    node.end();
    assert_eq!(rows(&bucket), ["a"]);
}

/// The bucket answers everything else, so after the fourth try, there's no reason to wait any longer.
#[test]
fn a_strict_commit_gives_up_after_four_uploads_without_an_answer() {
    let (_, node, db) = start_strict();
    let (ok, took, why) = a_strict_commit(&node, &db, 0, false, (0..5).map(|_| Next::Vanishes).collect());
    assert!(!ok && (20..23).contains(&took.as_secs()) && why.contains("may have been saved"), "{ok} after {took:?}, {why}");
    assert_eq!(node.next.lock().unwrap().len(), 1);
}

/// The bucket is back just before the end. Either the upload has arrived before the silence, and the last look finds it. Or it only goes out now, and
/// hears no answer. Then there's still time left to look.
#[test]
fn a_silence_that_ends_just_before_the_end_is_noticed() {
    std::thread::scope(|all| {
        for (what, silent, until_ms, next) in [
            ("it's there", false, 32_300, Next::TheLast { answers: false }),
            ("it only goes out now", true, 32_300, Next::ArrivesUnanswered),
        ] {
            all.spawn(move || {
                let (bucket, node, db) = start_strict();
                let back = Arc::clone(&node);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(until_ms));
                    back.silent.store(false, SeqCst);
                });
                let (ok, took, why) = a_strict_commit(&node, &db, 0, silent, vec![next]);
                assert!(ok && took > Duration::from_secs(32) && took < Duration::from_secs(40), "{what}: {ok} after {took:?}, {why}");
                assert_eq!(rows(&bucket), ["a"], "{what}");
            });
        }
    });
}

/// Amazon says 409 while it's busy with another request for the same file. Here that's our own first try. However many tries hear that, one more goes
/// out once the bucket isn't busy any more, because the first one may never arrive.
#[test]
fn a_bucket_that_is_busy_with_the_first_try_uses_up_none_of_the_others() {
    std::thread::scope(|all| {
        for (what, next, seconds) in [
            ("it crawls", vec![Next::Crawls(22, true)], 22..24),
            ("it crawls for nothing", vec![Next::Crawls(22, false)], 22..24),
            ("its line breaks", vec![Next::CrawlsAlone(6, true)], 6..8),
            ("its line breaks, for nothing, and then a 503", vec![Next::CrawlsAlone(3, false), Next::Refused(503)], 3..5),
        ] {
            all.spawn(move || {
                let (bucket, node, db) = start_strict();
                let (ok, took, why) = a_strict_commit(&node, &db, 0, false, next);
                node.end();
                assert!(ok && seconds.contains(&took.as_secs()), "{what}: {ok} after {took:?}, {why}");
                assert_eq!(rows(&bucket), ["a"], "{what}");
            });
        }
    });
}

/// The lock of some store is stuck, so it says 409 for good. One of ours was sent before that, so nobody knows. That has an end, too: 30 s after the first 409. Another
/// error in between doesn't begin that time anew.
#[test]
fn a_bucket_that_is_busy_for_good_ends_a_commit() {
    let conflicts = |n: usize| (0..n).map(|_| Next::Refused(409));
    std::thread::scope(|all| {
        for (what, next) in [
            ("only conflicts", [Next::Vanishes].into_iter().chain(conflicts(200)).collect::<Vec<_>>()),
            ("a 503 after 20 s", [Next::Vanishes].into_iter().chain(conflicts(40)).chain([Next::Refused(503)]).chain(conflicts(200)).collect()),
        ] {
            all.spawn(move || {
                let (_, node, db) = start_strict();
                let (ok, took, why) = a_strict_commit(&node, &db, 0, false, next);
                node.end();
                assert!(!ok && why.contains("may have been saved") && (35..38).contains(&took.as_secs()), "{what}: {ok} after {took:?}, {why}");
            });
        }
    });
}

/// Every try hears a 409: somebody else's upload takes a while. None of ours can arrive any more, so the app hears "database is locked" and can simply
/// try again. That's no other if the bucket takes its time to say so, or if it's about the first `manifest.json`.
#[test]
fn nothing_but_conflicts_means_that_nothing_is_saved() {
    let (bucket, node, db) = start_strict();
    let (ok, _, why) = a_strict_commit(&node, &db, 0, false, (0..4).map(|_| Next::SlowlyRefused(2, 409)).collect());
    assert!(!ok && why.contains("fenced by concurrent commit"), "{ok}, {why}");
    if !db.conn().is_autocommit() {
        db.conn().execute_batch("ROLLBACK").unwrap();
    }
    insert(&db, "b");
    assert_eq!(rows(&bucket), ["b"]);

    let node = Arc::new(Node { conflicts: AtomicUsize::new(4), ..Default::default() });
    let mut opts = S3VfsOptions::new("app");
    (opts.sync_mode, opts.encryption_key) = (SyncMode::Strict, Some(litebucket_vfs::EncryptionKey::from_bytes([7; 32])));
    let db = S3SqliteDb::open_with_store(Arc::clone(&node) as _, opts).unwrap();
    let e = db.conn().execute_batch("CREATE TABLE t (v TEXT, pad BLOB)").unwrap_err();
    assert_eq!((e.sqlite_error_code(), node.conflicts.load(SeqCst)), (Some(rusqlite::ErrorCode::DatabaseBusy), 0), "{e}");
    db.conn().execute_batch("CREATE TABLE t (v TEXT, pad BLOB)").unwrap();
}

/// The first try has arrived, and its line breaks. The second one hears a clear no. That says nothing about the first.
#[test]
fn a_clear_no_after_a_broken_line_does_not_mean_that_nothing_is_saved() {
    let (bucket, node, db) = start_strict();
    let (ok, took, why) = a_strict_commit(&node, &db, 0, false, vec![Next::Breaks(7), Next::SlowlyRefused(4, 403)]);
    assert!(ok && took > Duration::from_secs(8), "{ok} after {took:?}, {why}");
    assert_eq!(rows(&bucket), ["a"]);
}

/// We look after 5 s, and nothing is there. The first try arrives after 6 s. The second one hears after 7 s that something is there, and then it's gone:
/// others have compacted. So nobody knows whose it was.
#[test]
fn what_is_cleaned_up_before_anybody_has_looked_may_have_been_saved() {
    let (_, node, db) = start_strict();
    let next = vec![Next::SlowUnanswered(6), Next::IsCleanedUp(2)];
    let (ok, _, why) = a_strict_commit(&node, &db, 0, false, next);
    node.end();
    assert!(!ok && why.contains("may have been saved"), "{ok}, {why}");
}

/// The upload is through, and only the look afterwards hears a clear no. The app has to hear that its rows may be there.
#[test]
fn a_clear_no_to_the_look_afterwards_does_not_mean_that_nothing_is_saved() {
    let (bucket, node, db) = start_strict();
    let (ok, _, why) = a_strict_commit(&node, &db, 0, false, vec![Next::TheKeyRunsOut]);
    assert!(!ok && why.contains("may have been saved"), "{ok}, {why}");
    assert_eq!(rows(&bucket), ["a"]);
}

/// Before the first commit of a new database with a key, `manifest.json` says which one. That's a part of the `COMMIT`, in batched mode as well.
#[test]
fn the_first_manifest_goes_out_again_too() {
    std::thread::scope(|all| {
        for sync_mode in [SyncMode::Strict, SyncMode::Batched] {
            all.spawn(move || {
                let node = Arc::new(Node { loses_the_manifest: AtomicBool::new(true), ..Default::default() });
                let mut opts = S3VfsOptions::new("app");
                opts.sync_mode = sync_mode;
                opts.encryption_key = Some(litebucket_vfs::EncryptionKey::from_bytes([7; 32]));
                let db = S3SqliteDb::open_with_store(Arc::clone(&node) as _, opts).unwrap();
                let began = Instant::now();
                db.conn().execute_batch("CREATE TABLE t (v TEXT, pad BLOB)").unwrap_or_else(|e| panic!("{sync_mode:?}: {e}"));
                db.flush().unwrap_or_else(|e| panic!("{sync_mode:?}: {e}"));
                let took = began.elapsed();
                node.end();
                assert!(!node.loses_the_manifest.load(SeqCst), "{sync_mode:?}: there was none, so this shows nothing");
                assert!(took > Duration::from_secs(4) && took < Duration::from_secs(9), "{sync_mode:?}: {took:?}");
            });
        }
    });
}

/// 5 MB arrive, and the answer gets lost. We look after 9 s. Another server goes on from there, compacts and cleans up. Then our file is gone, and the
/// snapshot says nothing about us. After 12 s, we have looked before that, and know that it's saved. After 2 s, nobody can tell, and the app has to hear that:
/// "database is locked" would mean that nothing is saved.
#[test]
fn others_compact_before_a_strict_commit_knows_that_it_is_saved() {
    for after in [2, 12] {
        let (bucket, node, db) = start_strict();
        let there = Arc::clone(&bucket);
        let others = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(after));
            others_go_on(&there, 1);
        });
        let (ok, _, why) = a_strict_commit(&node, &db, 5_000_000, false, vec![Next::ArrivesUnanswered]);
        others.join().unwrap();
        node.end();
        assert!(ok == (after > 5) && (ok || why.contains("may have been saved")), "compacts after {after} s: {ok}, {why}");
        if !db.conn().is_autocommit() {
            db.conn().execute_batch("ROLLBACK").unwrap();
        }
        insert(&db, "c");
        let there = rows(&bucket);
        assert_eq!((there.len(), there[0].as_str(), there[9].as_str()), (10, "a", "c"), "compacts after {after} s: {there:?}");
    }
}

/// The same if it hears a 503 at once. Then its file is gone, and the next try takes the number that's free again. Or it's still there, but the snapshot
/// is past it, and doesn't say whether it's in there. And the same after a good answer, however fast that was: others can be faster than our look.
/// Or somebody else has taken the number that was free again: then it's another file, and that says nothing about ours.
#[test]
fn others_compact_right_after_a_strict_commit_has_arrived() {
    let go_on = |retained, says_ok| Next::OthersGoOn { retained, says_ok };
    for (what, next) in [("a 503", go_on(1, false)), ("it's still there", go_on(32, false)), ("OK", go_on(1, true)), ("another file", Next::OthersTakeItsNumber)] {
        let (bucket, node, db) = start_strict();
        let (ok, _, why) = a_strict_commit(&node, &db, 0, false, vec![next]);
        assert!(!ok && why.contains("may have been saved"), "{what}: {ok}, {why}");
        if !db.conn().is_autocommit() {
            db.conn().execute_batch("ROLLBACK").unwrap();
        }
        insert(&db, "c");
        let there = rows(&bucket);
        assert_eq!((there.len(), there[0].as_str(), there[9].as_str()), (10, "a", "c"), "{what}: {there:?}");
    }
}

/// The first upload is lost, and then somebody else is faster. Nobody has compacted, so ours was never there: that's "database is locked".
#[test]
fn a_lost_upload_and_somebody_else_who_is_faster_means_locked() {
    for lost in [Next::Vanishes, Next::Refused(503)] {
        let (bucket, node, db) = start_strict();
        let (ok, _, why) = a_strict_commit(&node, &db, 0, false, vec![lost, Next::OthersAreFaster]);
        node.end();
        assert!(!ok && !why.contains("may have been saved"), "{ok}, {why}");
        assert_eq!(rows(&bucket), ["theirs"]);
    }
}

/// The app looks for others' commits only every ten minutes. After a `COMMIT` in doubt, the next transaction looks all the same, so it's no error.
/// And if the write lease is given back before that, its file says that an upload may still arrive.
#[test]
fn after_a_strict_commit_in_doubt_the_next_one_looks_and_the_lease_says_so() {
    for (lease, look_hears) in [(false, 503), (true, 403)] {
        let bucket = Arc::new(Bucket::default());
        let node = Arc::new(Node { bucket: Arc::clone(&bucket), ..Default::default() });
        let mut opts = S3VfsOptions::new("app");
        (opts.sync_mode, opts.write_lease, opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (SyncMode::Strict, lease, true, 600_000);
        let db = S3SqliteDb::open_with_store(Arc::clone(&node) as _, opts).unwrap();
        db.conn().execute_batch("CREATE TABLE t (v TEXT, pad BLOB)").unwrap();
        let (ok, _, why) = a_strict_commit(&node, &db, 0, false, vec![Next::ArrivesTwiceUnseen(look_hears)]);
        assert!(!ok && why.contains("may have been saved"), "{why}");
        node.reads_fail.store(0, SeqCst);
        if !db.conn().is_autocommit() {
            db.conn().execute_batch("ROLLBACK").unwrap();
        }
        if lease {
            db.release_write_lease();
            let file = bucket.objects.lock().unwrap()["app/write_lock.json"].0.clone();
            let file: serde_json::Value = serde_json::from_slice(&file).unwrap();
            assert_ne!(file["owner"], "", "{file}");
        } else {
            let said = db.conn().execute("INSERT INTO t (v) VALUES ('b')", []);
            assert_eq!(said, Ok(1), "{:?}", litebucket_vfs::last_vfs_error());
            assert_eq!(rows(&bucket), ["a", "b"]);
        }
    }
}

/// Nobody looks at the start of a transaction here, and one connection keeps its lock. After an error they can go on all the same.
#[test]
fn after_a_strict_commit_in_doubt_every_connection_goes_on() {
    for (exclusive, looks, arrives) in [(true, true, false), (true, false, false), (false, false, false), (false, true, true)] {
        let bucket = Arc::new(Bucket::default());
        let (node, db) = open(&bucket, looks);
        db.conn().execute_batch(if exclusive { "PRAGMA locking_mode = EXCLUSIVE" } else { "" }).unwrap();
        db.conn().execute_batch("CREATE TABLE t (v TEXT, pad BLOB)").unwrap();
        let refused = || Next::Refused(503);
        let last = if arrives { Next::ArrivesTwice } else { refused() };
        let (ok, _, why) = a_strict_commit(&node, &db, 0, false, vec![refused(), refused(), refused(), last]);
        let _ = db.conn().execute_batch("ROLLBACK");
        assert_eq!(ok, arrives, "{why}");
        insert(&db, "b");
        insert(&db, "c");
        assert_eq!(rows(&bucket), if arrives { vec!["a", "b", "c"] } else { vec!["b", "c"] }, "exclusive {exclusive}, looks {looks}");
    }
}
