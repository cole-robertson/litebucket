//! A transaction asks the bucket first: for the write lease, or in strict mode without it, whether others have written. If the bucket says nothing, that
//! ends after 3 s. Then a read goes on with the last good version, and for a write, the app's `busy_timeout` decides whether to ask again. In Ruby, no
//! other thread of the process runs meanwhile. A slow bucket isn't a silent one.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, CredentialProvider, DynamicCredentialSource, S3Config};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, WarmupMode, last_vfs_error, number_of_lost_commits};
use rusqlite::{Connection, ErrorCode};

/// By key, with its ETag.
type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, String)>>>;

/// A small S3 server for the real client. Each process has its own way to the same objects.
struct Server {
    address: String,
    objects: Objects,
    etags: Arc<AtomicU64>,
    /// For each request.
    delay_ms: AtomicU64,
    /// Requests with this in their first line get no answer. Empty: all of them. `None`: it answers.
    silent: Mutex<Option<&'static str>>,
    /// Whoever asks hears a 503.
    fails: AtomicBool,
    /// Whoever uses these credentials hears that they have run out.
    refuses: Mutex<Option<&'static str>>,
    /// So many more requests get an answer, and then a single one doesn't.
    loses_after: AtomicU64,
    /// The next commit arrives. From then on, nothing gets an answer.
    then_silent: AtomicBool,
    /// The next claim only arrives after that.
    claim_takes_ms: AtomicU64,
    /// The next commit only arrives after that, and there's never an answer.
    commit_takes_ms: AtomicU64,
    /// An answer to a question is ready at once, but only arrives after that.
    holds_up_ms: AtomicU64,
    asked: AtomicU64,
    /// Nobody needs it any more, so its connections end.
    over: AtomicBool,
}

/// Both ends of each connection are in this process, and the client keeps one for 20 s after its last request. Many systems allow only 1,024 open files. So a
/// server ends with its test.
struct Running(Arc<Server>);

impl std::ops::Deref for Running {
    type Target = Server;
    fn deref(&self) -> &Server {
        &self.0
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.over.store(true, SeqCst);
        let _ = TcpStream::connect(self.address.trim_start_matches("http://")); // so that it notices
    }
}

impl Server {
    fn start(objects: &Objects, etags: &Arc<AtomicU64>) -> Running {
        allow_many_open_files();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Arc::new(Self {
            address: format!("http://{}", listener.local_addr().unwrap()),
            objects: Arc::clone(objects),
            etags: Arc::clone(etags),
            delay_ms: AtomicU64::new(0),
            silent: Mutex::new(None),
            fails: AtomicBool::new(false),
            refuses: Mutex::new(None),
            loses_after: AtomicU64::new(u64::MAX),
            then_silent: AtomicBool::new(false),
            claim_takes_ms: AtomicU64::new(0),
            commit_takes_ms: AtomicU64::new(0),
            holds_up_ms: AtomicU64::new(0),
            asked: AtomicU64::new(0),
            over: AtomicBool::new(false),
        });
        let of = Arc::clone(&server);
        std::thread::spawn(move || {
            // After an error, for example because of too many open files, it goes on.
            for stream in listener.incoming().filter_map(|stream| stream.map_err(|_| std::thread::sleep(Duration::from_millis(20))).ok()) {
                if of.over.load(SeqCst) {
                    return;
                }
                let of = Arc::clone(&of);
                std::thread::spawn(move || of.talk(stream));
            }
        });
        Running(server)
    }

    fn talk(&self, stream: TcpStream) -> Option<()> {
        stream.set_nodelay(true).ok()?;
        let (mut from, mut to) = (BufReader::new(&stream), &stream);
        loop {
            let (mut line, mut headers) = (String::new(), BTreeMap::new());
            stream.set_read_timeout(Some(Duration::from_millis(200))).ok()?;
            while let Err(e) = stream.peek(&mut [0]) {
                let waits = matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut);
                Some(()).filter(|()| waits && !self.over.load(SeqCst))?;
            }
            stream.set_read_timeout(None).ok()?;
            from.read_line(&mut line).ok().filter(|n| *n > 0)?;
            loop {
                let mut header = String::new();
                from.read_line(&mut header).ok()?;
                let Some((name, value)) = header.trim_end().split_once(':') else { break };
                headers.insert(name.to_lowercase(), value.trim().to_string());
            }
            let mut body = vec![0; headers.get("content-length").map_or(0, |n| n.parse().unwrap())];
            from.read_exact(&mut body).ok()?;
            self.asked.fetch_add(1, SeqCst);
            std::thread::sleep(Duration::from_millis(self.delay_ms.load(SeqCst)));
            let is_lost = self.loses_after.load(SeqCst) != u64::MAX && self.loses_after.fetch_sub(1, SeqCst) == 0;
            if is_lost || self.silent.lock().unwrap().is_some_and(|only| line.contains(only)) {
                let _ = from.read(&mut [0]); // until the other side gives up
                return None;
            }
            if line.starts_with("PUT") && line.contains("write_lock") {
                std::thread::sleep(Duration::from_millis(self.claim_takes_ms.swap(0, SeqCst)));
            }
            let is_commit = line.starts_with("PUT") && line.contains("/ltx/");
            let takes = if is_commit { self.commit_takes_ms.swap(0, SeqCst) } else { 0 };
            std::thread::sleep(Duration::from_millis(takes));
            let signed = headers.get("authorization").cloned().unwrap_or_default();
            if self.refuses.lock().unwrap().is_some_and(|key| signed.contains(&format!("Credential={key}/"))) {
                let why = "<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>";
                to.write_all(format!("HTTP/1.1 403 X\r\ncontent-length: {}\r\n\r\n{why}", why.len()).as_bytes()).ok()?;
                continue;
            }
            if line.starts_with("GET") && self.fails.load(SeqCst) {
                to.write_all(b"HTTP/1.1 503 X\r\ncontent-length: 0\r\n\r\n").ok()?;
                continue;
            }
            let (method, target) = line.split_once(' ')?;
            let (status, etag, answer) = self.answer(method, target.split(' ').next()?, &headers, body);
            if takes > 0 {
                let _ = from.read(&mut [0]);
                return None;
            }
            if is_commit && self.then_silent.swap(false, SeqCst) {
                *self.silent.lock().unwrap() = Some("");
                let _ = from.read(&mut [0]);
                return None;
            }
            if line.starts_with("GET") {
                std::thread::sleep(Duration::from_millis(self.holds_up_ms.load(SeqCst)));
            }
            let head = format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\netag: {etag}\r\n\r\n", answer.len());
            to.write_all(&[head.as_bytes(), &answer].concat()).ok()?;
        }
    }

    fn answer(&self, method: &str, target: &str, headers: &BTreeMap<String, String>, body: Vec<u8>) -> (u16, String, Vec<u8>) {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let key = path.trim_start_matches('/').split_once('/').map_or("", |(_, key)| key).to_string();
        let mut objects = self.objects.lock().unwrap();
        let there = objects.get(&key).cloned();
        match method {
            "GET" if key.is_empty() => {
                let of = |name: &str| query.split('&').find_map(|part| part.strip_prefix(name)).unwrap_or_default().replace("%2F", "/");
                let (prefix, after) = (of("prefix="), of("start-after="));
                let found = objects.iter().filter(|(key, _)| key.starts_with(&prefix) && **key > after);
                let found = found.map(|(key, (body, etag))| format!("<Contents><Key>{key}</Key><Size>{}</Size><ETag>{etag}</ETag></Contents>", body.len()));
                (200, String::new(), format!("<ListBucketResult>{}<IsTruncated>false</IsTruncated></ListBucketResult>", found.collect::<String>()).into())
            }
            "PUT" => {
                let is_wrong = |etag: &String| there.as_ref().is_none_or(|(_, is)| is != etag);
                if headers.contains_key("if-none-match") && there.is_some() || headers.get("if-match").is_some_and(is_wrong) {
                    return (412, String::new(), Vec::new());
                }
                let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
                objects.insert(key, (body, etag.clone()));
                (200, etag, Vec::new())
            }
            "DELETE" => {
                objects.remove(&key);
                (204, String::new(), Vec::new())
            }
            _ => match there {
                None => (404, String::new(), Vec::new()),
                Some((_, etag)) if headers.get("if-none-match") == Some(&etag) => (304, etag, Vec::new()),
                Some((body, etag)) => match headers.get("range").and_then(|range| range.strip_prefix("bytes=")?.split_once('-')) {
                    None => (200, etag, body),
                    Some((from, to)) => (206, etag, body[from.parse().unwrap()..to.parse().map_or(body.len(), |to: usize| (to + 1).min(body.len()))].to_vec()),
                },
            },
        }
    }

    /// As the packages for Ruby and Laravel open it.
    fn open(&self) -> S3SqliteDb {
        self.open_as("app/db", 30_000)
    }

    fn open_as(&self, name: &str, request_timeout_ms: u64) -> S3SqliteDb {
        let mut o = S3VfsOptions::new(name);
        (o.sync_mode, o.write_lease, o.flush_interval_ms, o.auto_refresh_on_lock, o.refresh_interval_ms) = (SyncMode::Batched, true, 100, true, 500);
        let mut config = S3Config::local_dev();
        (config.endpoint, config.request_timeout_ms) = (self.address.clone(), request_timeout_ms);
        let db = S3SqliteDb::open_with_store(Arc::new(BlockingS3Client::new(config).unwrap()), o).unwrap();
        db.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap();
        db
    }

    /// As the packages for Python and Node open it: strict, and every query looks first whether others have written.
    fn open_strict(&self) -> S3SqliteDb {
        self.open_strict_as(CredentialProvider::static_creds("k".into(), "s".into(), None))
    }

    fn open_strict_as(&self, who: CredentialProvider) -> S3SqliteDb {
        let mut o = S3VfsOptions::new("app/db");
        (o.sync_mode, o.auto_refresh_on_lock, o.disk_cache_bytes, o.warmup_mode) = (SyncMode::Strict, true, 0, WarmupMode::Auto);
        let mut config = S3Config::local_dev();
        config.endpoint = self.address.clone();
        let db = S3SqliteDb::open_with_store(Arc::new(BlockingS3Client::with_credential_provider(config, who).unwrap()), o).unwrap();
        db.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap();
        db
    }
}

/// Both ends of each connection are in this process, and many systems only allow 1,024 open files, or 256.
fn allow_many_open_files() {
    #[cfg(unix)]
    // SAFETY: it only reads and writes this struct.
    unsafe {
        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit);
        limit.rlim_cur = limit.rlim_max.min(10_240);
        libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
    }
}

/// How long a query took, and which rows it has seen.
fn read(c: &Connection) -> (Duration, Vec<i64>) {
    let began = Instant::now();
    let mut query = c.prepare("SELECT id FROM t ORDER BY id").unwrap();
    let rows = query.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    (began.elapsed(), rows)
}

/// Two servers with the same bucket. The first one has written, and has given the lease back.
fn two() -> [Running; 2] {
    let (objects, etags) = (Objects::default(), Arc::default());
    let servers = [0, 1].map(|_| Server::start(&objects, &etags));
    let db = servers[0].open();
    db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)").unwrap();
    db.flush().unwrap();
    db.release_write_lease();
    servers
}

/// How long it took, and whether it said "database is locked".
fn write(c: &Connection, id: i64) -> (Duration, bool) {
    let began = Instant::now();
    let said = c.execute_batch(&format!("BEGIN IMMEDIATE; INSERT INTO t VALUES ({id}); COMMIT"));
    let took = began.elapsed();
    if let Err(e) = &said {
        assert_eq!(e.sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{e}");
        let _ = c.execute_batch("ROLLBACK");
    }
    (took, said.is_err())
}

fn seconds(from: f64, to: f64) -> std::ops::Range<Duration> {
    Duration::from_secs_f64(from)..Duration::from_secs_f64(to)
}

/// One question takes 3 s. SQLite comes back until `busy_timeout` is over, and counts only its own pauses for that. So there's one of 3 s after each
/// question, and then the next one. With 4 s, that's 3 s, a pause of 3 s, 3 s, and a pause of 1 s. (Without pauses, it was 154 s.)
#[test]
fn a_silent_bucket_is_a_lock_like_any_other() {
    std::thread::scope(|threads| {
        for (busy_timeout, waits) in [(0, seconds(2.9, 4.5)), (1_000, seconds(3.9, 5.5)), (4_000, seconds(9.9, 13.0))] {
            threads.spawn(move || {
                let [server, _] = two();
                let db = server.open();
                db.conn().execute_batch(&format!("PRAGMA busy_timeout = {busy_timeout}")).unwrap();
                *server.silent.lock().unwrap() = Some("");
                let (took, locked) = write(db.conn(), 1);
                assert!(locked && waits.contains(&took), "{busy_timeout}: {locked} after {took:?}");
                *server.silent.lock().unwrap() = None;
                // That's somebody new, and not SQLite, which comes back at once.
                std::thread::sleep(Duration::from_millis(300));
                let (took, locked) = write(db.conn(), 2);
                assert!(!locked && took < Duration::from_secs(1), "{busy_timeout}: {locked} {took:?} after the silence");
            });
        }
    });
}

/// It needs five requests for the first write, and each answer comes in time. So nobody gives up, also without a `busy_timeout`.
#[test]
fn a_slow_bucket_is_no_silent_one() {
    let [server, _] = two();
    let db = server.open();
    server.delay_ms.store(2_000, SeqCst);
    let (took, locked) = write(db.conn(), 1);
    assert!(!locked && took > Duration::from_secs(6), "{locked} after {took:?}");
    server.delay_ms.store(0, SeqCst);
}

/// With the lease, an answer after 3.5 s is of no use, and a write never gets through. It hears that after the same time as in a silence: the answer that comes
/// too late doesn't end the pause.
#[test]
fn a_bucket_that_is_too_slow_for_the_lease_is_a_lock_too() {
    let [server, _] = two();
    let db = server.open();
    db.conn().execute_batch("PRAGMA busy_timeout = 4000").unwrap();
    server.delay_ms.store(3_500, SeqCst);
    let (took, locked) = write(db.conn(), 1);
    assert!(locked && seconds(9.9, 13.0).contains(&took), "{locked} after {took:?}");
}

/// Another server has written. That has to be loaded first, several files at once, and just then the bucket falls silent. Or already when we look for it.
#[test]
fn loading_what_others_have_written_ends_in_time_too() {
    std::thread::scope(|threads| {
        for (silent, asks) in [("/ltx/0", 2), ("list-type", 1)] {
            threads.spawn(move || {
                let [server, other] = two();
                let db = server.open();
                {
                    let other = other.open();
                    for id in 10..20 {
                        other.conn().execute_batch(&format!("INSERT INTO t VALUES ({id})")).unwrap();
                        other.flush().unwrap();
                    }
                    other.release_write_lease();
                }
                *server.silent.lock().unwrap() = Some(silent);
                let most = Duration::from_millis(3_000 * asks + 1_500);
                let (took, locked) = write(db.conn(), 1);
                assert!(locked && took < most, "{silent}: {locked} after {took:?}");
                *server.silent.lock().unwrap() = None;
                db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                assert!(!write(db.conn(), 1).1, "{silent}");
                assert_eq!(db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 11, "{silent}");
            });
        }
    });
}

/// We have given up a claim, and then it arrives. It's still ours, and it has run out 4 s after we sent it. So nobody waits for a whole lease.
#[test]
fn a_claim_that_was_given_up_and_arrives_later_holds_up_nobody() {
    std::thread::scope(|threads| {
        for next in ["the same process", "another server", "another server, and the first process is gone"] {
            threads.spawn(move || {
                let [server, other] = two();
                let (db, other) = (server.open(), other.open());
                let first = write(other.conn(), 5); // so that it has everything
                assert!(!first.1);
                other.flush().unwrap();
                other.release_write_lease();
                db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                assert!(!write(db.conn(), 6).1);
                db.flush().unwrap();
                db.release_write_lease();
                db.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap();
                server.claim_takes_ms.store(3_300, SeqCst);
                let (took, locked) = write(db.conn(), 1);
                assert!(locked && seconds(2.9, 3.3).contains(&took), "{next}: {locked} after {took:?}, so nobody has given up");
                let db = if next.ends_with("gone") { None } else { Some(db) };
                std::thread::sleep(Duration::from_millis(400));
                let has_it = server.objects.lock().unwrap().iter().any(|(key, (body, _))| key.ends_with("write_lock.json") && !String::from_utf8_lossy(body).contains("\"owner\":\"\""));
                assert!(has_it, "{next}: the claim hasn't arrived");
                match db.filter(|_| next == "the same process") {
                    Some(db) => {
                        let (took, locked) = write(db.conn(), 2);
                        assert!(!locked && took < Duration::from_millis(500), "{next}: {locked} after {took:?}");
                    }
                    None => {
                        other.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                        let (took, locked) = write(other.conn(), 2);
                        assert!(!locked && took < Duration::from_millis(1_500), "{next}: {locked} after {took:?}");
                    }
                }
            });
        }
    });
}

/// A read has the last good version after 3 s, and the ones right after that wait 0.2 s each. A write hears that it's locked: on an older version, it would only
/// find out in its `COMMIT` that others have written, or that the bucket still says nothing.
#[test]
fn in_strict_mode_a_read_goes_on_and_a_write_is_locked() {
    let [server, other] = two();
    let (db, other) = (server.open_strict(), other.open_strict());
    assert!(!write(db.conn(), 1).1);
    *server.silent.lock().unwrap() = Some("");
    assert!(!write(other.conn(), 2).1, "the other server doesn't notice anything");
    let (took, rows) = read(db.conn());
    assert!(rows == [1] && seconds(2.9, 4.5).contains(&took), "{rows:?} after {took:?}");
    assert!(last_vfs_error().is_some_and(|why| why.contains("refresh before read failed")), "nobody hears why it's old: {:?}", last_vfs_error());
    let (took, rows) = read(db.conn());
    assert!(rows == [1] && seconds(0.1, 0.6).contains(&took), "{rows:?} after {took:?}, right after that");
    for (busy_timeout, waits) in [(0, seconds(0.1, 0.6)), (4_000, seconds(5.5, 8.5))] {
        std::thread::sleep(Duration::from_millis(300));
        db.conn().execute_batch(&format!("PRAGMA busy_timeout = {busy_timeout}")).unwrap();
        let (took, locked) = write(db.conn(), 3);
        assert!(locked && waits.contains(&took), "{busy_timeout}: {locked} after {took:?}");
    }
    // It has read already, so SQLite can't begin anew.
    std::thread::sleep(Duration::from_millis(300));
    db.conn().execute_batch("BEGIN").unwrap();
    assert_eq!(read(db.conn()).1, [1]);
    let began = Instant::now();
    assert_eq!(db.conn().execute_batch("INSERT INTO t VALUES (3)").unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
    assert!(began.elapsed() < Duration::from_secs(1), "{:?}", began.elapsed());
    db.conn().execute_batch("ROLLBACK").unwrap();
    // Nothing of that is saved, and the next one goes on from what the other server has written.
    *server.silent.lock().unwrap() = None;
    std::thread::sleep(Duration::from_millis(300));
    let (took, locked) = write(db.conn(), 4);
    assert!(!locked && took < Duration::from_secs(1), "{locked} {took:?} after the silence");
    assert_eq!([read(db.conn()).1, read(other.conn()).1], [[1, 2, 4], [1, 2, 4]]);
}

/// Where a role's credentials come from, for example on EC2, ECS or EKS. These are called `OLD` and run out after so many seconds. While `silent`, nobody answers. After
/// that, there are others.
struct Role {
    address: String,
    silent: AtomicBool,
}

impl Role {
    fn start(old_ones_last: i64) -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let role = Arc::new(Self { address: format!("http://{}/creds", listener.local_addr().unwrap()), silent: AtomicBool::new(false) });
        let (of, ends) = (Arc::clone(&role), chrono::Utc::now() + chrono::Duration::seconds(old_ones_last));
        std::thread::spawn(move || {
            let mut has_been_silent = false;
            for mut stream in listener.incoming().filter_map(Result::ok) {
                let _ = stream.read(&mut [0; 4096]);
                if of.silent.load(SeqCst) {
                    has_been_silent = true;
                    std::thread::spawn(move || {
                        let _ = stream.read(&mut [0]); // until the other side gives up
                    });
                    continue;
                }
                let (name, ends) = if has_been_silent { ("NEW", ends + chrono::Duration::days(1)) } else { ("OLD", ends) };
                let body = format!(r#"{{"AccessKeyId":"{name}","SecretAccessKey":"s","Token":"t","Expiration":"{}"}}"#, ends.to_rfc3339());
                let _ = stream.write_all(format!("HTTP/1.1 200 X\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}", body.len()).as_bytes());
            }
        });
        role
    }

    fn provider(&self) -> CredentialProvider {
        CredentialProvider::dynamic(DynamicCredentialSource::EcsContainer { url: self.address.clone(), auth_token: None, auth_token_file: None }).unwrap()
    }
}

/// The credentials have run out, and where new ones come from, nobody answers either. That's tried three times, for 5 s each. For a transaction, it's as if the bucket
/// said nothing: a read has the last good version after 15 s, and a write is locked once `busy_timeout` is over, too. A `COMMIT` that's under way needs them twice, for its
/// upload and for the look after it. And as soon as both are back, the next one gets through.
#[test]
fn credentials_that_nobody_can_renew_are_a_silence_too() {
    std::thread::scope(|threads| {
        for (what, old_ones_last) in [("both are silent", 4), ("the bucket says that they have run out", 86_400), ("a COMMIT is under way", 4)] {
            threads.spawn(move || {
                let (began, [server, _], role) = (Instant::now(), two(), Role::start(old_ones_last));
                let db = server.open_strict_as(role.provider());
                assert!(!write(db.conn(), 1).1, "{what}");
                let is_under_way = what == "a COMMIT is under way";
                if is_under_way {
                    db.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (2)").unwrap();
                }
                role.silent.store(true, SeqCst);
                if old_ones_last > 100 {
                    *server.refuses.lock().unwrap() = Some("OLD");
                } else {
                    *server.silent.lock().unwrap() = Some("");
                    std::thread::sleep(Duration::from_millis(4_300).saturating_sub(began.elapsed()));
                }
                if is_under_way {
                    let began = Instant::now();
                    let said = db.conn().execute_batch("COMMIT").unwrap_err();
                    assert_eq!(said.sqlite_error_code(), Some(ErrorCode::SystemIoFailure), "{said}");
                    assert!(last_vfs_error().is_some_and(|why| why.contains("may have been saved")), "{:?}", last_vfs_error());
                    assert!(seconds(29.0, 34.0).contains(&began.elapsed()), "{what}: {:?}", began.elapsed());
                    let _ = db.conn().execute_batch("ROLLBACK");
                } else {
                    let (took, rows) = read(db.conn());
                    assert!(rows == [1] && seconds(14.5, 17.0).contains(&took), "{what}: {rows:?} after {took:?}");
                    let (took, rows) = read(db.conn());
                    assert!(rows == [1] && took < Duration::from_secs(1), "{what}: {rows:?} after {took:?}, right after that");
                    std::thread::sleep(Duration::from_millis(3_200));
                    db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                    let (took, locked) = write(db.conn(), 2);
                    assert!(locked && seconds(19.5, 23.0).contains(&took), "{what}: {locked} after {took:?}");
                }
                role.silent.store(false, SeqCst);
                *server.silent.lock().unwrap() = None;
                std::thread::sleep(Duration::from_millis(300));
                db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                let (took, locked) = write(db.conn(), 3);
                assert!(!locked && took < Duration::from_secs(5), "{what}: {locked} after {took:?}, and both are back");
                assert_eq!(read(db.conn()).1, [1, 3], "{what}");
            });
        }
    });
}

/// An error is no silence, also if it's our own, for example because of too many open files. Then a transaction goes on from the version that's there, as always. If
/// others have written meanwhile, its `COMMIT` is refused, and nothing of either is lost.
#[test]
fn in_strict_mode_a_write_after_an_error_finds_out_in_its_commit() {
    let [server, other] = two();
    let (db, other) = (server.open_strict(), other.open_strict());
    assert!(!write(db.conn(), 1).1);
    assert!(!write(other.conn(), 2).1);
    server.fails.store(true, SeqCst);
    db.conn().execute_batch("BEGIN").unwrap();
    assert_eq!(read(db.conn()).1, [1]);
    db.conn().execute_batch("INSERT INTO t VALUES (3)").unwrap();
    server.fails.store(false, SeqCst);
    let said = db.conn().execute_batch("COMMIT").unwrap_err();
    assert_eq!(said.sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{said}");
    let _ = db.conn().execute_batch("ROLLBACK");
    assert_eq!([read(db.conn()).1, read(other.conn()).1], [[1, 2], [1, 2]]);
    assert!(!write(db.conn(), 3).1);
    assert_eq!(read(other.conn()).1, [1, 2, 3]);
}

/// Each answer takes 3.5 s. If that's always so, every query waits for it and has the newest version. If the bucket has only just become slow, the first
/// one doesn't. But as soon as its answer is there, the next ones know how slow the bucket is, and wait for theirs. A write doesn't hear that it's locked.
/// With 7 s for each answer, the second one asks in vain, too, and the answer to the first question comes after that.
#[test]
fn in_strict_mode_a_slow_bucket_is_no_silent_one() {
    std::thread::scope(|threads| {
        for (always, takes, old_for) in [(true, 3_500, 0), (false, 3_500, 8), (false, 7_000, 12)] {
            threads.spawn(move || {
                let [server, other] = two();
                let slow = || server.delay_ms.store(takes, SeqCst);
                if always {
                    slow();
                }
                let (db, other) = (server.open_strict(), other.open_strict());
                slow();
                assert!(!write(other.conn(), 1).1);
                let began = Instant::now();
                while read(db.conn()).1 != [1] {
                    assert!(began.elapsed() < Duration::from_secs(old_for), "always {always}, {takes} ms: old after {:?}", began.elapsed());
                    std::thread::sleep(Duration::from_millis(300));
                }
                println!("always {always}, {takes} ms: the newest version after {:?}", began.elapsed());
                if takes < 5_000 {
                    let (took, locked) = write(db.conn(), 2);
                    assert!(!locked, "always {always}: {took:?}");
                    assert_eq!(read(other.conn()).1, [1, 2]);
                }
            });
        }
    });
}

/// The same for a write, with the usual `busy_timeout`.
#[test]
fn a_bucket_that_has_just_become_slow_locks_nobody_out() {
    let [server, _] = two();
    let db = server.open_strict();
    db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
    server.delay_ms.store(3_500, SeqCst);
    let (took, locked) = write(db.conn(), 1);
    assert!(!locked && took < Duration::from_secs(16), "{locked} after {took:?}"); // four requests: the look, two for the first commit, and the upload
}

/// A transaction of another connection is open, so this one doesn't look, and goes on from the same version. What it didn't hear before doesn't count.
#[test]
fn a_silence_that_is_over_locks_nobody_out() {
    let [server, _] = two();
    let db = server.open_strict();
    *server.silent.lock().unwrap() = Some("");
    assert!(read(db.conn()).0 > Duration::from_secs(2));
    *server.silent.lock().unwrap() = None;
    let other = db.open_pooled_conn().unwrap();
    other.execute_batch("BEGIN").unwrap();
    assert!(read(&other).1.is_empty());
    db.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1)").unwrap();
    other.execute_batch("ROLLBACK").unwrap(); // as in every SQLite database, `COMMIT` waits for the queries of others
    db.conn().execute_batch("COMMIT").unwrap();
    assert_eq!(read(&other).1, [1]);
}

/// Others have compacted and cleaned up, so this one has to load everything anew, and just then the bucket falls silent. Until it has, a query is locked.
#[test]
fn a_reload_in_a_silence_ends_in_time_too() {
    let [server, other] = two();
    let (db, other) = (server.open_strict(), other.open_strict());
    assert!(read(db.conn()).1.is_empty());
    (1..6).for_each(|id| assert!(!write(other.conn(), id).1));
    other.compact().unwrap();
    assert!(!write(other.conn(), 6).1);
    server.objects.lock().unwrap().retain(|key, _| !key.contains("/ltx/") || key.ends_with("7.ltx")); // as a cleanup leaves it
    *server.silent.lock().unwrap() = Some("manifest.json");
    for takes in [seconds(2.9, 4.5), seconds(0.1, 0.6)] {
        std::thread::sleep(Duration::from_millis(300));
        let began = Instant::now();
        let said = db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0));
        assert_eq!(said.unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
        assert!(takes.contains(&began.elapsed()), "{takes:?}: {:?}", began.elapsed());
    }
    *server.silent.lock().unwrap() = None;
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(read(db.conn()).1, [1, 2, 3, 4, 5, 6]);
}

/// A reload also fetches a file that only saves time later (`.lbp`). If just that answer gets lost, everything that's needed is there. So this is the newest
/// version, and nobody hears "locked" because of it. The same if the reload had to be tried twice.
#[test]
fn a_lost_answer_that_nobody_needs_locks_nobody_out() {
    std::thread::scope(|threads| {
        for twice in [false, true] {
            threads.spawn(move || {
                let [server, other] = two();
                let (db, other) = (server.open_strict(), other.open_strict());
                assert!(read(db.conn()).1.is_empty());
                // Too large for the manifest itself, and its first pages are small enough for that file.
                let large = "CREATE TABLE large(v, w); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) \
                             INSERT INTO large SELECT randomblob(1000), zeroblob(2000) FROM n";
                other.conn().execute_batch(large).unwrap();
                other.compact().unwrap();
                assert!(!write(other.conn(), 1).1);
                server.objects.lock().unwrap().retain(|key, _| !key.contains("/ltx/") || key.ends_with("4.ltx")); // as a cleanup leaves it
                assert!(server.objects.lock().unwrap().keys().any(|key| key.ends_with(".lbp")), "there's no such file");
                if twice {
                    *server.silent.lock().unwrap() = Some("manifest.json");
                    assert!(db.conn().query_row("SELECT count(*) FROM t", [], |_| Ok(())).is_err());
                    std::thread::sleep(Duration::from_millis(300)); // or it would only look whether the answer is there
                }
                *server.silent.lock().unwrap() = Some(".lbp");
                let (took, locked) = write(db.conn(), 2);
                let has_waited = Duration::from_millis(if twice { 150 } else { 2_500 }); // right after a silence, nobody waits longer
                assert!(!locked && took > has_waited, "twice {twice}: {locked} after {took:?}");
                assert_eq!(read(other.conn()).1, [1, 2]);
                // And the next one waits for its answers as always.
                *server.silent.lock().unwrap() = None;
                server.delay_ms.store(500, SeqCst);
                assert!(!write(other.conn(), 3).1);
                assert_eq!(read(db.conn()).1, [1, 2, 3], "twice {twice}: that was no silence");
            });
        }
    });
}

/// Another server has the lease. Our wish to get it is lost, but we know who has it. That was no silence, so we notice as soon as it's free.
#[test]
fn a_lost_wish_for_the_lease_holds_up_nobody() {
    let [server, other] = two();
    let (db, other) = (server.open(), other.open());
    other.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (5)").unwrap();
    db.conn().execute_batch("PRAGMA busy_timeout = 8000").unwrap();
    *server.silent.lock().unwrap() = Some("PUT");
    let waits = std::thread::spawn(move || (write(db.conn(), 1), db));
    std::thread::sleep(Duration::from_millis(1_000));
    *server.silent.lock().unwrap() = None; // so only the first wish is lost, and we know that after 3 s
    std::thread::sleep(Duration::from_millis(2_400));
    other.conn().execute_batch("COMMIT").unwrap();
    other.flush().unwrap();
    other.release_write_lease();
    let ((took, locked), _db) = waits.join().unwrap();
    assert!(!locked && seconds(3.3, 5.0).contains(&took), "{locked} after {took:?}");
}

/// Our upload arrives, its answer doesn't, and the bucket falls silent. Our lease runs out, and another server goes on from that commit. Then the bucket is
/// back, and a single answer gets lost, whichever. That's no "no": our commit is part of the history, and nobody may say that it's lost.
#[test]
fn a_lost_answer_is_no_lost_commit() {
    // With more databases at once than there are threads for uploads, each COMMIT uploads itself.
    for some in [0..4, 4..8, 8..12] {
        std::thread::scope(|threads| some.for_each(|nth| drop(threads.spawn(move || loses_the_answer(nth)))));
    }
}

fn loses_the_answer(nth: u64) {
    let (objects, etags) = (Objects::default(), Arc::default());
    let [server, other] = [0, 1].map(|_| Server::start(&objects, &etags));
    let name = format!("app/lost{nth}");
    let db = server.open_as(&name, 2_000);
    db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); PRAGMA busy_timeout = 20000").unwrap();
    assert!(!write(db.conn(), 1).1);
    db.flush().unwrap();
    server.then_silent.store(true, SeqCst);
    assert!(!write(db.conn(), 2).1, "OK from memory");
    let other = other.open_as(&name, 2_000);
    other.conn().execute_batch("PRAGMA busy_timeout = 20000").unwrap();
    assert!(!write(other.conn(), 3).1);
    assert_eq!(read(other.conn()).1, [1, 2, 3], "it hasn't arrived");
    other.flush().unwrap();
    other.release_write_lease();
    server.loses_after.store(nth, SeqCst);
    *server.silent.lock().unwrap() = None;
    // If just the answer to its upload gets lost, it says so, and the app looks for its row.
    let began = Instant::now();
    while let Err(e) = db.conn().execute_batch("BEGIN IMMEDIATE; INSERT OR IGNORE INTO t VALUES (4); COMMIT") {
        let why = last_vfs_error().unwrap_or_default();
        assert!(why.contains("may have been saved") && began.elapsed() < Duration::from_secs(60), "{nth}: {e} after {:?}: {why}", began.elapsed());
        let _ = db.conn().execute_batch("ROLLBACK");
    }
    db.flush().unwrap();
    assert!(server.loses_after.load(SeqCst) > 1_000, "{nth}: no answer was lost");
    assert_eq!((read(db.conn()).1, number_of_lost_commits(&name)), (vec![1, 2, 3, 4], 0), "the answer to request {nth} was lost");
    drop(db);
    let server = Server::start(&objects, &etags);
    let cold = server.open_as(&name, 2_000);
    assert_eq!(read(cold.conn()).1, [1, 2, 3, 4], "{nth}");
}

/// The answer to a question says how the bucket was when that question got there. These are ready, and held up on their way back. Meanwhile, another server
/// writes. Whoever asks after that has to see it, also if an old answer comes first, and a transaction may not begin on that one either. And an old answer
/// that comes after a newer one says nothing about what has been written since.
#[test]
fn an_answer_that_was_held_up_is_only_for_whoever_has_asked() {
    // How long they are held up, and when the next one asks. A look waits 3 s, so nobody waits for the first ones any longer, except in the last case.
    for writes in [false, true] {
        std::thread::scope(|threads| {
            for (held_up, asks_at) in [(3_600, 3_300), (3_600, 3_500), (3_600, 3_700), (4_500, 3_300), (4_500, 4_400), (6_500, 6_600), (1_500, 1_600)] {
                threads.spawn(move || {
                    let what = format!("held up for {held_up} ms, asked after {asks_at} ms, writes {writes}");
                    let [server, other] = two();
                    let (db, other) = (server.open_strict(), other.open_strict());
                    assert!(!write(db.conn(), 1).1);
                    assert_eq!(read(db.conn()).1, [1]);
                    let began = Instant::now();
                    server.holds_up_ms.store(held_up, SeqCst);
                    let writes_meanwhile = std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(500)); // the first answer is ready by then
                        assert!(!write(other.conn(), 2).1);
                        other
                    });
                    let first = read(db.conn());
                    let other = writes_meanwhile.join().unwrap();
                    assert_eq!(first.1, [1], "{what}: it has asked before that");
                    std::thread::sleep(Duration::from_millis(asks_at).saturating_sub(began.elapsed()));
                    server.holds_up_ms.store(0, SeqCst); // only for the new ones
                    if writes {
                        db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                        assert!(!write(db.conn(), 3).1, "{what}");
                    }
                    let (took, rows) = read(db.conn());
                    assert_eq!(rows[..], [1, 2, 3][..2 + usize::from(writes)], "{what}: an old answer counts, after {took:?}");
                    assert!(took < Duration::from_secs(1), "{what}: {took:?}");
                    assert_eq!(read(other.conn()).1, rows, "{what}");
                    assert!(!write(other.conn(), 4).1);
                    std::thread::sleep(Duration::from_millis(held_up + 200).saturating_sub(began.elapsed())); // the first one is there by then
                    assert_eq!(read(db.conn()).1, [rows, vec![4]].concat(), "{what}: an old answer has replaced a newer one");
                });
            }
        });
    }
}

/// We look for our upload after 5 s, and it isn't there. That answer is held up, and meanwhile the upload arrives. So "not found" says nothing about it.
#[test]
fn a_look_for_our_upload_only_says_how_it_was_when_we_asked() {
    let [server, other] = two();
    let (db, other) = (server.open_strict(), other.open_strict());
    assert!(!write(db.conn(), 1).1);
    db.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (2)").unwrap();
    server.commit_takes_ms.store(5_500, SeqCst);
    server.holds_up_ms.store(1_200, SeqCst);
    let began = Instant::now();
    let said = db.conn().execute_batch("COMMIT");
    assert!(said.is_ok() && seconds(6.0, 11.0).contains(&began.elapsed()), "{said:?} after {:?}: {:?}", began.elapsed(), last_vfs_error());
    server.holds_up_ms.store(0, SeqCst);
    assert_eq!([read(db.conn()).1, read(other.conn()).1], [[1, 2], [1, 2]]);
}
