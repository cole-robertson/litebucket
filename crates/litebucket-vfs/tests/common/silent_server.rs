//! A small S3 server for the real client. It can be slow, fail, or fall silent.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, S3Config};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::Connection;

pub const TTL: i64 = 4_000;

/// What each key holds, and its ETag.
type Objects = BTreeMap<String, (Vec<u8>, String)>;

#[derive(Default)]
pub struct Server {
    address: String,
    pub objects: Arc<Mutex<Objects>>,
    tag: Arc<AtomicU64>,
    pub delay_ms: AtomicU64,
    /// Requests are read, and nobody ever hears of them again.
    pub silent: AtomicBool,
    /// It's silent, too, but then every answer comes after all, as if a line had been cut and mended.
    pub holds: AtomicBool,
    /// Each request gets this status. 0: it works.
    pub fails: AtomicU64,
    /// Both only for keys with this in them.
    pub only: Mutex<String>,
    /// The key may only see the folders of its own databases. Whoever stands at the door says so, also while the bucket is away.
    pub sees_only_its_own: AtomicBool,
    /// A cache in front of the bucket. It keeps every "not there", here only for files that belong to no database: the others come into being.
    pub not_there: Mutex<Option<BTreeSet<String>>>,
    /// The next claim is written down, but the answer gets lost.
    pub loses_a_claim: AtomicBool,
    /// The next claim gets a 503.
    pub refuses_a_claim: AtomicBool,
    /// How often somebody has sent a commit.
    pub uploads: AtomicU64,
    began: OnceLock<Instant>,
}

/// Each database has a commit that said OK, and its upload gets no answer. After that, nothing does. If the machine is so crowded that a `COMMIT`
/// has to upload itself, it all begins again.
pub fn uploads_in_a_silence(names: &[&str], ttl: i64) -> (Arc<Server>, Vec<(S3SqliteDb, Connection)>) {
    for _ in 0..3 {
        let server = Server::start();
        let open = |name: &&str| {
            let db = server.open_ttl(name, ttl);
            let c = db.open_pooled_conn().unwrap();
            c.execute_batch("PRAGMA busy_timeout = 0").unwrap();
            (db, c)
        };
        let dbs: Vec<_> = names.iter().map(open).collect();
        let (before, began) = (server.uploads.load(SeqCst), Instant::now());
        *server.only.lock().unwrap() = "/ltx/".into();
        server.silent.store(true, SeqCst);
        if dbs.iter().all(|(_, c)| c.execute_batch("INSERT INTO t VALUES (2)").is_ok()) {
            while server.uploads.load(SeqCst) < before + names.len() as u64 {
                assert!(began.elapsed() < Duration::from_secs(20), "nobody uploads");
                std::thread::sleep(Duration::from_millis(5));
            }
            server.only.lock().unwrap().clear();
            return (server, dbs);
        }
        server.silent.store(false, SeqCst);
    }
    panic!("each time, a COMMIT has uploaded itself");
}

impl Server {
    pub fn start() -> Arc<Self> {
        Self::with(Self::default())
    }
    /// The way of another process to the same bucket. It has faults of its own.
    pub fn beside(&self) -> Arc<Self> {
        Self::with(Server { objects: Arc::clone(&self.objects), tag: Arc::clone(&self.tag), ..Default::default() })
    }
    fn with(server: Server) -> Arc<Self> {
        // Both ends of each connection are in this process, and the usual limit is 1,024 files, or 256 on a Mac.
        #[cfg(unix)]
        unsafe {
            let mut files = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
            libc::getrlimit(libc::RLIMIT_NOFILE, &mut files);
            files.rlim_cur = files.rlim_cur.max(files.rlim_max.min(8_192));
            libc::setrlimit(libc::RLIMIT_NOFILE, &files);
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Arc::new(Server { address: format!("http://{}", listener.local_addr().unwrap()), ..server });
        let of = server.clone();
        std::thread::spawn(move || {
            for connection in listener.incoming().map_while(Result::ok) {
                let of = of.clone();
                std::thread::spawn(move || of.talk(connection));
            }
        });
        server
    }
    fn talk(&self, connection: TcpStream) -> Option<()> {
        connection.set_nodelay(true).ok()?;
        let (mut from, mut to) = (BufReader::new(&connection), &connection);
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
            self.uploads.fetch_add(u64::from(method == "PUT" && target.contains("/ltx/")), SeqCst);
            std::thread::sleep(Duration::from_millis(self.delay_ms.load(SeqCst)));
            let is_nobodys = target.contains("litebucket-asks");
            let is_known = self.not_there.lock().unwrap().as_ref().is_some_and(|cache| cache.contains(&target));
            if is_known || is_nobodys && self.sees_only_its_own.load(SeqCst) {
                let status = if is_known { 404 } else { 403 };
                to.write_all(format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n").as_bytes()).ok()?;
                continue;
            }
            // Every outage ends some time, or a red test would wait for its databases to close.
            let away = self.began.get_or_init(Instant::now).elapsed() < Duration::from_secs(60);
            let away = away && target.contains(self.only.lock().unwrap().as_str());
            while away && self.holds.load(SeqCst) && self.began.get().unwrap().elapsed() < Duration::from_secs(60) {
                std::thread::sleep(Duration::from_millis(20));
            }
            if away && self.silent.load(SeqCst) {
                let _ = from.read(&mut [0]); // until the other side gives up
                return None;
            }
            if method == "PUT" && target.contains("write_lock") && self.refuses_a_claim.swap(false, SeqCst) {
                to.write_all(b"HTTP/1.1 503 X\r\ncontent-length: 0\r\n\r\n").ok()?;
                continue;
            }
            let (status, etag, answer) = match self.fails.load(SeqCst) * u64::from(away) {
                0 => self.answer(&method, &target, &headers, body),
                status => (status as u16, None, Vec::new()),
            };
            if let Some(cache) = self.not_there.lock().unwrap().as_mut().filter(|_| status == 404 && is_nobodys) {
                cache.insert(target.clone());
            }
            if status == 200 && method == "PUT" && target.contains("write_lock") && self.loses_a_claim.swap(false, SeqCst) {
                let _ = from.read(&mut [0]);
                return None;
            }
            let etag = etag.map(|etag| format!("etag: {etag}\r\n")).unwrap_or_default();
            let head = format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\n{etag}\r\n", answer.len());
            to.write_all(&[head.as_bytes(), if method == "HEAD" { &[] } else { &answer }].concat()).ok()?;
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
    /// As the Python and Node packages open it, with or without the write lease.
    pub fn open_strict(&self, name: &str, write_lease: bool) -> S3SqliteDb {
        let mut o = S3VfsOptions::new(name);
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.auto_refresh_on_lock) = (SyncMode::Strict, write_lease, TTL, true);
        self.open_with(o)
    }
    /// It asks the bucket for nothing by itself.
    pub fn open_quiet(&self, name: &str) -> S3SqliteDb {
        self.open_quiet_ttl(name, TTL)
    }
    /// With 0, it has no write lease, so nothing in it ever looks at the bucket.
    pub fn open_quiet_ttl(&self, name: &str, ttl: i64) -> S3SqliteDb {
        let mut o = S3VfsOptions::new(name);
        (o.sync_mode, o.write_lease, o.flush_interval_ms) = (SyncMode::Batched, ttl > 0, 0);
        if ttl > 0 {
            o.write_lease_ttl_ms = ttl;
        }
        self.open_with(o)
    }
    fn open_with(&self, options: S3VfsOptions) -> S3SqliteDb {
        let mut config = S3Config::local_dev();
        config.endpoint = self.address.clone();
        let db = S3SqliteDb::open_with_store(Arc::new(BlockingS3Client::new(config).unwrap()), options).unwrap();
        db.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap(); // it's 15 s otherwise
        db
    }
    /// As the Ruby and Laravel packages open it, with one row.
    pub fn open(&self, name: &str) -> S3SqliteDb {
        self.open_ttl(name, TTL)
    }
    pub fn open_ttl(&self, name: &str, ttl: i64) -> S3SqliteDb {
        let mut o = S3VfsOptions::new(name);
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, ttl, 100);
        (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 500);
        let db = self.open_with(o);
        db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)").unwrap();
        db.flush().unwrap();
        db
    }
}
