//! Whoever wants to write asks the bucket for the write lease. While it didn't answer, one `BEGIN IMMEDIATE` waited for four minutes, and in Ruby the
//! whole process stood still meanwhile. With the real client, because the waiting is in there, and a small S3 server that can fall silent.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, S3Config};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::{Connection, ErrorCode};

const TTL: i64 = 4_000;

#[derive(Default)]
struct Server {
    address: String,
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    tag: AtomicU64,
    delay_ms: AtomicU64,
    /// Requests are read, and nobody ever hears of them again.
    silent: AtomicBool,
    /// Each request gets this status. 0: it works.
    fails: AtomicU64,
    /// Both only for keys with this in them.
    only: Mutex<String>,
    /// The next claim is written down, but the answer gets lost.
    loses_a_claim: AtomicBool,
    /// The next claim gets a 503.
    refuses_a_claim: AtomicBool,
    began: OnceLock<Instant>,
}

impl Server {
    fn start() -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Arc::new(Server { address: format!("http://{}", listener.local_addr().unwrap()), ..Default::default() });
        let of = server.clone();
        std::thread::spawn(move || {
            for connection in listener.incoming().map_while(Result::ok) {
                let of = of.clone();
                std::thread::spawn(move || of.talk(connection));
            }
        });
        server
    }
    fn talk(&self, mut connection: TcpStream) -> Option<()> {
        connection.set_nodelay(true).ok()?;
        let mut from = BufReader::new(connection.try_clone().ok()?);
        loop {
            let mut line = String::new();
            from.read_line(&mut line).ok().filter(|n| *n > 0)?;
            let (method, target) = line.split_once(' ').map(|(m, t)| (m.to_string(), t.split(' ').next().unwrap().to_string()))?;
            let mut headers = BTreeMap::new();
            loop {
                let mut line = String::new();
                from.read_line(&mut line).ok()?;
                let Some((name, value)) = line.trim_end().split_once(':') else { break };
                headers.insert(name.to_lowercase(), value.trim().to_string());
            }
            let mut body = vec![0; headers.get("content-length").map_or(0, |n| n.parse().unwrap())];
            from.read_exact(&mut body).ok()?;
            std::thread::sleep(Duration::from_millis(self.delay_ms.load(SeqCst)));
            // Every outage ends some time, or a red test would wait for its databases to close.
            let away = self.began.get_or_init(Instant::now).elapsed() < Duration::from_secs(60);
            let away = away && target.contains(self.only.lock().unwrap().as_str());
            if away && self.silent.load(SeqCst) {
                let _ = from.read(&mut [0]); // until the other side gives up
                return None;
            }
            if method == "PUT" && target.contains("write_lock") && self.refuses_a_claim.swap(false, SeqCst) {
                connection.write_all(b"HTTP/1.1 503 X\r\ncontent-length: 0\r\n\r\n").ok()?;
                continue;
            }
            let (status, etag, answer) = match self.fails.load(SeqCst) * u64::from(away) {
                0 => self.answer(&method, &target, &headers, body),
                status => (status as u16, None, Vec::new()),
            };
            if status == 200 && method == "PUT" && target.contains("write_lock") && self.loses_a_claim.swap(false, SeqCst) {
                let _ = from.read(&mut [0]);
                return None;
            }
            let etag = etag.map(|etag| format!("etag: {etag}\r\n")).unwrap_or_default();
            let head = format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\n{etag}\r\n", answer.len());
            connection.write_all(&[head.as_bytes(), if method == "HEAD" { &[] } else { &answer }].concat()).ok()?;
        }
    }
    fn answer(&self, method: &str, target: &str, headers: &BTreeMap<String, String>, body: Vec<u8>) -> (u16, Option<String>, Vec<u8>) {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let key = path.trim_start_matches('/').split_once('/').map_or("", |(_, key)| key).to_string();
        let mut objects = self.objects.lock().unwrap();
        let there = objects.get(&key).cloned();
        match method {
            "GET" if key.is_empty() => {
                let of = |name: &str| query.split('&').find_map(|part| part.strip_prefix(name)).map(|v| v.replace("%2F", "/")).unwrap_or_default();
                let (prefix, after) = (of("prefix="), of("start-after="));
                let found = objects.iter().filter(|(key, _)| key.starts_with(&prefix) && **key > after);
                let found = found.map(|(key, (body, etag))| format!("<Contents><Key>{key}</Key><Size>{}</Size><ETag>{etag}</ETag></Contents>", body.len()));
                (200, None, format!("<ListBucketResult>{}<IsTruncated>false</IsTruncated></ListBucketResult>", found.collect::<String>()).into())
            }
            "PUT" if !key.is_empty() => {
                let (new, same) = (headers.contains_key("if-none-match"), headers.get("if-match"));
                if new && there.is_some() || same.is_some_and(|etag| there.is_none_or(|(_, is)| is != *etag)) {
                    return (412, None, Vec::new());
                }
                let etag = format!("\"{}\"", self.tag.fetch_add(1, SeqCst));
                objects.insert(key, (body, etag.clone()));
                (200, Some(etag), Vec::new())
            }
            "GET" => match there {
                None => (404, None, Vec::new()),
                Some((_, etag)) if headers.get("if-none-match") == Some(&etag) => (304, Some(etag), Vec::new()),
                Some((body, etag)) => match headers.get("range").and_then(|range| range.strip_prefix("bytes=")?.split_once('-')) {
                    None => (200, Some(etag), body),
                    Some((from, to)) => {
                        let (from, to): (usize, usize) = (from.parse().unwrap(), to.parse::<usize>().map_or(body.len(), |to| (to + 1).min(body.len())));
                        (206, Some(etag), body[from.min(to)..to].to_vec())
                    }
                },
            },
            "DELETE" => {
                objects.remove(&key);
                (204, None, Vec::new())
            }
            _ => (200, None, Vec::new()),
        }
    }
    /// As the Ruby and Laravel packages open it, with one row.
    fn open(&self, name: &str) -> S3SqliteDb {
        let mut config = S3Config::local_dev();
        config.endpoint = self.address.clone();
        let mut o = S3VfsOptions::new(name);
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 100);
        (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 500);
        let db = S3SqliteDb::open_with_store(Arc::new(BlockingS3Client::new(config).unwrap()), o).unwrap();
        db.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap(); // it's 15 s otherwise
        db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)").unwrap();
        db.flush().unwrap();
        db
    }
}

/// How long it took, and whether we could have written.
fn begin(c: &Connection) -> (Duration, bool) {
    let began = Instant::now();
    let good = match c.execute_batch("BEGIN IMMEDIATE") {
        Ok(()) => {
            c.execute_batch("ROLLBACK").unwrap();
            true
        }
        Err(e) => {
            assert_eq!(e.sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{e}");
            false
        }
    };
    (began.elapsed(), good)
}

fn fails_or_not(c: &Connection) -> bool {
    let fails = c.execute_batch("BEGIN IMMEDIATE").is_err();
    fails || c.execute_batch("ROLLBACK").is_err()
}

fn until_it_works(c: &Connection, most: Duration) -> Duration {
    let began = Instant::now();
    while fails_or_not(c) {
        assert!(began.elapsed() < most, "nobody can write after {:?}", began.elapsed());
        std::thread::sleep(Duration::from_millis(10));
    }
    began.elapsed()
}

/// How many threads of this process ask on whether a bucket answers again.
#[cfg(target_os = "linux")]
fn who_ask() -> usize {
    let tasks = std::fs::read_dir("/proc/self/task").unwrap().map_while(Result::ok);
    tasks.filter(|task| std::fs::read_to_string(task.path().join("comm")).is_ok_and(|name| name.starts_with("litebucket-sile"))).count()
}
#[cfg(not(target_os = "linux"))]
fn who_ask() -> usize {
    1
}

/// A thread has its name only a moment after its start.
#[cfg(target_os = "linux")]
fn until_so_many_ask(n: usize) {
    let began = Instant::now();
    while who_ask() != n {
        assert!(began.elapsed() < Duration::from_secs(5), "{} ask instead of {n}", who_ask());
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The threads are counted, so one test after the other.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

const AT_ONCE: Duration = Duration::from_millis(250);

/// The lease of 4 s is over, nobody answers, and 21 databases want to write, five of them at the same moment. Their questions wait for 3 s. After
/// that everybody knows.
#[test]
fn a_silent_bucket_holds_up_one_write_for_three_seconds() {
    let _alone = alone();
    let (server, other_server) = (Server::start(), Server::start());
    let mut dbs: Vec<_> = (0..21).map(|i| server.open(&format!("a{i}/db"))).collect();
    let elsewhere = other_server.open("b/db");
    server.silent.store(true, SeqCst);
    std::thread::sleep(Duration::from_millis(3_500));

    std::thread::scope(|threads| {
        for db in &mut dbs[..5] {
            threads.spawn(move || {
                let (took, good) = begin(db.conn());
                assert!(!good && took < Duration::from_millis(3_700), "one of the first took {took:?}");
            });
        }
    });
    for db in &dbs {
        let (took, good) = begin(db.conn());
        assert!(!good && took < AT_ONCE, "a later one took {took:?}");
        let began = Instant::now();
        assert_eq!(db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
        assert!(began.elapsed() < AT_ONCE, "a read took {:?}", began.elapsed());
    }
    until_it_works(elsewhere.conn(), Duration::from_secs(1)); // another bucket has nothing to do with it
    assert_eq!(who_ask(), 1, "for all databases together");

    server.delay_ms.store(20, SeqCst);
    server.silent.store(false, SeqCst);
    // The last one to ask is the next one to be asked for. Its answer frees all that only had to wait because of the first five: they needn't wait
    // until the thread gets to them.
    until_it_works(dbs[20].conn(), Duration::from_secs(5));
    assert!(dbs[5..20].iter().all(|db| begin(db.conn()).1));
    for db in &dbs {
        until_it_works(db.conn(), Duration::from_secs(1));
    }
    if cfg!(target_os = "linux") {
        assert_eq!(who_ask(), 0, "it has its answer");
    }
}

/// With errors, the tries take less than a second. After them, nobody asks again for nothing, and once the errors are over, it goes on soon.
#[test]
fn a_bucket_with_a_fault_is_asked_by_one_thread_only() {
    let _alone = alone();
    let server = Server::start();
    let db = server.open("a/db");
    server.fails.store(503, SeqCst);
    std::thread::sleep(Duration::from_millis(3_500));
    let (took, good) = begin(db.conn());
    assert!(!good && took < Duration::from_secs(1), "the first one took {took:?}");
    let took = begin(db.conn()).0;
    assert!(took < Duration::from_millis(30), "the second one took {took:?}");
    server.fails.store(0, SeqCst);
    until_it_works(db.conn(), Duration::from_secs(2));

    // "No" is an answer. Whoever wants to write asks for themselves, as before.
    server.fails.store(403, SeqCst);
    std::thread::sleep(Duration::from_millis(3_500));
    assert!(!begin(db.conn()).1);
    std::thread::sleep(Duration::from_millis(100)); // its name would come a moment after its start
    if cfg!(target_os = "linux") {
        assert_eq!(who_ask(), 0);
    }
    server.fails.store(0, SeqCst);
    assert!(until_it_works(db.conn(), Duration::from_secs(1)) < AT_ONCE);
}

/// An app that waits 5 s for each write would only collect customers who wait. One that wants to wait for longer may. And it's over with the first
/// good answer.
#[test]
fn after_ten_seconds_nobody_waits_any_more() {
    let _alone = alone();
    let server = Server::start();
    let (db, mut patient) = (server.open("a/db"), server.open("b/db"));
    db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
    patient.conn().execute_batch("PRAGMA busy_timeout = 30000").unwrap();
    server.fails.store(503, SeqCst);
    std::thread::sleep(Duration::from_millis(3_500));
    let code = |sql| db.conn().execute_batch(sql).unwrap_err().sqlite_error_code();
    let began = Instant::now();
    assert_eq!(code("BEGIN IMMEDIATE"), Some(ErrorCode::DatabaseBusy));
    assert!(began.elapsed() > Duration::from_secs(4), "it didn't wait: {:?}", began.elapsed());
    while code("BEGIN IMMEDIATE") == Some(ErrorCode::DatabaseBusy) {}
    assert!((10..14).contains(&began.elapsed().as_secs()), "after {:?}", began.elapsed());

    let began = Instant::now();
    db.conn().execute_batch("BEGIN; SELECT count(*) FROM t").unwrap();
    assert_eq!(code("INSERT INTO t VALUES (2)"), Some(ErrorCode::DatabaseLocked));
    db.conn().execute_batch("ROLLBACK").unwrap(); // SQLite would have ended it by itself after "disk I/O error"
    assert!(began.elapsed() < AT_ONCE, "{:?}", began.elapsed());
    std::thread::scope(|threads| {
        let patient = &mut patient;
        let waits = threads.spawn(move || patient.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK"));
        std::thread::sleep(Duration::from_secs(1));
        assert!(!waits.is_finished());
        *server.only.lock().unwrap() = "a/db".into();
        waits.join().unwrap().unwrap();
    });
    // The bucket is back, so waiting makes sense again, also for the one that has no answer yet. (The other one can have renewed its lease in the
    // background, before anybody has asked for it.)
    db.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap();
    let back = Instant::now();
    while code("BEGIN IMMEDIATE") != Some(ErrorCode::DatabaseBusy) {
        assert!(back.elapsed() < Duration::from_secs(3), "others get answers, and it still fails at once");
        std::thread::sleep(Duration::from_millis(10));
    }
    server.fails.store(0, SeqCst);
    until_it_works(db.conn(), Duration::from_secs(2));
}

/// Everything but the claim itself is tried four times. So one 503 for that is no outage, and the next try gets the lease.
#[test]
fn a_single_error_is_no_outage() {
    let _alone = alone();
    let server = Server::start();
    let db = server.open("a/db");
    db.release_write_lease();
    server.delay_ms.store(100, SeqCst);
    server.refuses_a_claim.store(true, SeqCst);
    assert!(!begin(db.conn()).1);
    assert!(!server.refuses_a_claim.load(SeqCst), "nobody has claimed anything, so this tests nothing");
    assert!(begin(db.conn()).1);
}

/// S3 can refuse or slow down the requests for one database, and serve all others. Those have to wait for a moment at most, and only once. "No"
/// (403) was never an outage: whoever gets it waits for their `timeout`, as before.
#[test]
fn one_database_without_answers_holds_up_no_other() {
    let _alone = alone();
    let fails = |c: &Connection| c.execute_batch("BEGIN IMMEDIATE").unwrap_err().sqlite_error_code();
    std::thread::scope(|threads| {
        for what in ["503", "403", "silent"] {
            threads.spawn(move || {
                let server = Server::start();
                let (hot, fine) = (server.open("hot/db"), server.open("fine/db"));
                *server.only.lock().unwrap() = "hot".into(); // in a listing, it's "hot%2Fdb"
                server.fails.store(what.parse().unwrap_or(0), SeqCst);
                server.silent.store(what == "silent", SeqCst);
                std::thread::sleep(Duration::from_millis(3_500));
                let (began, mut waited) = (Instant::now(), Vec::new());
                assert!(!begin(hot.conn()).1, "{what}");
                while began.elapsed() < Duration::from_secs(14) {
                    fine.release_write_lease(); // so that it has to ask again
                    let before = Instant::now();
                    while fails_or_not(fine.conn()) {
                        assert!(before.elapsed() < Duration::from_secs(5), "{what}: it waits for another database");
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    waited.push(before.elapsed());
                    // Its ten seconds begin when another one gets an answer: until then, it could be the whole bucket. In a silence, that takes a while.
                    let at = began.elapsed().as_secs();
                    let expected = if what == "503" && at >= 13 { ErrorCode::DatabaseLocked } else { ErrorCode::DatabaseBusy };
                    let code = fails(hot.conn());
                    assert!(code == Some(expected) || what != "403" && (9..13).contains(&at) || what == "silent" && at >= 9, "{what}: {code:?} after {at} s");
                    std::thread::sleep(Duration::from_millis(50));
                }
                // In a silence, the question that is on its way takes 3 s. After that, only the look after a pause can take a second, now and then.
                let first = if what == "silent" { 4_900 } else { 2_000 };
                assert!(waited[0] < Duration::from_millis(first), "{what}: the first time it waited for {:?}", waited[0]);
                let long: Vec<_> = waited[1..].iter().filter(|w| **w >= AT_ONCE).collect();
                assert!(long.len() <= 3 && waited.len() > 100, "{what}: again and again, {} times in {}: {long:?}", long.len(), waited.len());
                *server.only.lock().unwrap() = "nobody".into();
                until_it_works(hot.conn(), Duration::from_secs(5));
            });
        }
        std::thread::sleep(Duration::from_secs(12));
        if cfg!(target_os = "linux") {
            assert_eq!(who_ask(), 2, "one for each bucket with a database that gets no answer");
        }
    });
}

/// Nobody has a database open there any more, so nobody asks on.
#[test]
#[cfg(target_os = "linux")]
fn nobody_asks_for_a_database_that_is_closed() {
    let _alone = alone();
    let server = Server::start();
    let db = server.open("a/db");
    server.fails.store(503, SeqCst);
    std::thread::sleep(Duration::from_millis(3_500));
    assert!(!begin(db.conn()).1);
    until_so_many_ask(1);
    drop(db);
    until_so_many_ask(0);
}

/// Each answer takes 0.9 s, so a claim takes longer than 3 s. That's slow, but not silent.
#[test]
fn a_slow_bucket_still_lets_us_write() {
    let _alone = alone();
    let server = Server::start();
    let db = server.open("a/db");
    server.delay_ms.store(900, SeqCst);
    std::thread::sleep(Duration::from_millis(5_000));
    db.conn().busy_timeout(Duration::from_secs(20)).unwrap();
    db.conn().execute("INSERT INTO t VALUES (2)", []).unwrap();
    server.delay_ms.store(0, SeqCst);
    db.flush().unwrap();
    assert_eq!(db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 2);
}

/// We have given up, but our claim has arrived. The lease is ours then, and we don't know it. The next try takes it, and nobody else has to
/// wait for longer than a lease lasts.
#[test]
fn a_claim_that_arrives_after_we_have_given_up_is_still_ours() {
    let _alone = alone();
    let server = Server::start();
    let db = server.open("a/db");
    let lease = || -> serde_json::Value { serde_json::from_slice(&server.objects.lock().unwrap()["a/db/write_lock.json"].0).unwrap() };
    db.release_write_lease();
    let before = lease();
    server.loses_a_claim.store(true, SeqCst);
    let now = chrono::Utc::now().timestamp_millis();
    let (took, good) = begin(db.conn());
    assert!(!good && took < Duration::from_millis(3_700), "it took {took:?}");
    let ours = lease();
    assert!(ours["epoch"].as_u64() > before["epoch"].as_u64(), "the claim hasn't arrived, so this tests nothing");
    assert!(ours["expires_at_ms"].as_i64().unwrap() <= now + TTL + 100, "others would wait for longer than for any lease");
    until_it_works(db.conn(), Duration::from_secs(1));
    assert_eq!(lease()["owner"], ours["owner"]);
}
