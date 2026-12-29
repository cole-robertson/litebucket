//! A rolling deploy with real processes: the old one is told to stop (SIGTERM) and gives its write lease back, while
//! the new one takes over. The bucket lives in the test. It can hold back single requests, so that a test fixes the
//! order of events. What said OK has to be there in the end.
//!
//! More random deploys: `ROLLING_DEPLOYS=60 ROLLING_SEED=1000 cargo test --test rolling_deploy random -- --nocapture`,
//! and with `--include-ignored` those with failing requests too.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, begin_shutdown_drain, flush_all_open_dbs, try_flush_all_open_dbs};
use serde_json::{Value, json};

// ---------------------------------------------------------------- the bucket, in the test's process

#[derive(Clone, Debug)]
struct Req {
    who: String,
    thread: String,
    op: String,
    key: String,
    etag: String,
    a: u64,
    b: u64,
    body: Vec<u8>,
}

#[derive(Default)]
struct Rep {
    code: u16,
    etag: String,
    list: Vec<(String, u64, String)>,
    body: Vec<u8>,
}

/// Catches the first request that matches, before it does anything, until `open`.
struct Gate {
    who: &'static str,
    thread: &'static str,
    op: &'static str,
    key: &'static str,
    state: Mutex<(bool, bool)>,
    cv: Condvar,
}

impl Gate {
    fn arrived(&self, within: Duration) -> bool {
        let g = self.state.lock().unwrap();
        self.cv.wait_timeout_while(g, within, |s| !s.0).unwrap().0.0
    }
    fn open(&self) {
        self.state.lock().unwrap().1 = true;
        self.cv.notify_all();
    }
}

fn random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let x = (*state ^ (*state >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

type Latency = Box<dyn Fn(&Req) -> Duration + Send + Sync>;

struct World {
    addr: String,
    started: Instant,
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    n: AtomicUsize,
    gates: Mutex<Vec<Arc<Gate>>>,
    log: Mutex<Vec<String>>,
    latency: Latency,
    /// So many commits of the old process still get a 503, and are not stored.
    failing_uploads: Mutex<usize>,
    /// 503 if it is 0.
    they_fail_with: AtomicU16,
    /// The next write of the lease by this process and thread lands, and gets no answer.
    loses_answer: Mutex<Option<(&'static str, &'static str)>>,
    /// The next renewal of the lease lands, and its answer takes so long.
    late_answer: Mutex<Option<Duration>>,
    /// Somebody else who waits writes their wish into the lease before each renewal, so many times in a row.
    wishes: Mutex<(usize, usize)>,
    /// Of 1,000 requests, so many fail, and so many writes land without an answer. And the random numbers for it. If any
    /// fail, a third of the claims of the lease get no answer.
    faults: Mutex<(u64, u64, u64)>,
}

impl World {
    fn new(latency: Latency) -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let world = Arc::new(World {
            addr: listener.local_addr().unwrap().to_string(),
            started: Instant::now(),
            objects: Mutex::default(),
            n: AtomicUsize::new(1),
            gates: Mutex::default(),
            log: Mutex::default(),
            latency,
            failing_uploads: Mutex::default(),
            they_fail_with: AtomicU16::new(0),
            loses_answer: Mutex::default(),
            late_answer: Mutex::default(),
            wishes: Mutex::default(),
            faults: Mutex::default(),
        });
        let weak = Arc::downgrade(&world);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (Ok(stream), Some(world)) = (stream, weak.upgrade()) else { return };
                std::thread::spawn(move || {
                    let _ = serve(&world, stream);
                });
            }
        });
        world
    }

    fn gate(&self, who: &'static str, thread: &'static str, op: &'static str, key: &'static str) -> Arc<Gate> {
        let gate = Arc::new(Gate { who, thread, op, key, state: Mutex::default(), cv: Condvar::new() });
        self.gates.lock().unwrap().push(Arc::clone(&gate));
        gate
    }

    fn note(&self, what: &str) {
        self.log.lock().unwrap().push(format!("{:>6} ms  {what}", self.started.elapsed().as_millis()));
    }

    fn handle(&self, req: Req) -> Rep {
        let gate = {
            let gates = self.gates.lock().unwrap();
            gates.iter().find(|g| {
                let hit = req.who == g.who && req.thread.starts_with(g.thread) && req.op.starts_with(g.op) && req.key.contains(g.key);
                hit && {
                    let mut s = g.state.lock().unwrap();
                    !s.0 && !s.1 && {
                        s.0 = true;
                        true
                    }
                }
            })
            .cloned()
        };
        if let Some(g) = gate {
            self.note(&format!("{}/{} {} {} HELD BACK", req.who, req.thread, req.op, req.key));
            g.cv.notify_all();
            let s = g.state.lock().unwrap();
            let _open = g.cv.wait_timeout_while(s, LONG * 2, |s| !s.1).unwrap();
        }
        let wait = (self.latency)(&req);
        let (lost, unanswered) = {
            let mut faults = self.faults.lock().unwrap();
            let n = random(&mut faults.2) % 1_000;
            let app = req.who != "check" && faults.0 + faults.1 > 0;
            let claims = app && req.op == "put_match" && !req.thread.starts_with("litebucket-bg") && {
                let lease: Value = serde_json::from_slice(&req.body).unwrap_or_default();
                lease["yield_to"].is_null() && lease["expires_at_ms"] != 0
            };
            (app && n < faults.0, app && req.op.starts_with("put") && (n >= 1_000 - faults.1 || claims && n.is_multiple_of(3)))
        };
        let fails = req.who == "old" && req.op == "put_none" && req.key.contains("/ltx/") && {
            let mut left = self.failing_uploads.lock().unwrap();
            let fails = *left > 0;
            *left = left.saturating_sub(1);
            fails
        };
        if fails || lost {
            std::thread::sleep(wait);
            let code = if lost || self.they_fail_with.load(SeqCst) == 0 { 503 } else { self.they_fail_with.load(SeqCst) };
            self.note(&format!("{}/{} {} {} -> {code}, not stored", req.who, req.thread, req.op, req.key));
            return Rep { code, ..Rep::default() };
        }
        std::thread::sleep(wait / 2);
        let renews = req.op == "put_match" && req.key.ends_with("write_lock.json") && req.thread.starts_with("litebucket-bg") && {
            let lease: Value = serde_json::from_slice(&req.body).unwrap();
            lease["unsaved"].as_u64().is_some_and(|n| n > 0)
        };
        if renews {
            self.somebody_else_wishes(&req.key);
        }
        let rep = self.apply(&req);
        let lock = req.key.ends_with("write_lock.json").then(|| {
            let body = if req.op.starts_with("put") { &req.body } else { &rep.body };
            String::from_utf8_lossy(body).into_owned()
        });
        self.note(&format!("{}/{} {} {} -> {} {}", req.who, req.thread, req.op, req.key, rep.code, lock.unwrap_or_default()));
        std::thread::sleep(wait / 2);
        if renews && rep.code == 200 && let Some(late) = self.late_answer.lock().unwrap().take() {
            self.note(&format!("{}/{} gets the answer {} ms later", req.who, req.thread, late.as_millis()));
            std::thread::sleep(late);
        }
        let lease = req.op == "put_match" && req.key.ends_with("write_lock.json");
        let mine = |(who, thread): &mut (&str, &str)| *who == req.who && req.thread.starts_with(*thread);
        let loses_answer = lease && self.loses_answer.lock().unwrap().take_if(mine).is_some();
        if !unanswered && !loses_answer {
            return rep;
        }
        self.note(&format!("{}/{} {} {} GETS NO ANSWER", req.who, req.thread, req.op, req.key));
        Rep { code: 503, ..Rep::default() }
    }

    fn somebody_else_wishes(&self, key: &str) {
        let mut wishes = self.wishes.lock().unwrap();
        let (each, done) = *wishes;
        wishes.1 = if done < each { done + 1 } else { 0 };
        if done < each {
            let mut objects = self.objects.lock().unwrap();
            let (body, etag) = objects.get_mut(key).unwrap();
            let mut lease: Value = serde_json::from_slice(body).unwrap();
            lease["yield_to"] = json!(format!("lv-other-{done}"));
            (*body, *etag) = (serde_json::to_vec(&lease).unwrap(), format!("\"{}\"", self.n.fetch_add(1, SeqCst)));
        }
    }

    fn apply(&self, req: &Req) -> Rep {
        let mut objects = self.objects.lock().unwrap();
        let there = objects.get(&req.key);
        match req.op.as_str() {
            "get" | "get_if" => match there {
                None => Rep { code: 404, ..Rep::default() },
                Some((_, etag)) if req.op == "get_if" && *etag == req.etag => Rep { code: 304, ..Rep::default() },
                Some((body, etag)) => Rep { code: 200, etag: etag.clone(), body: body.clone(), list: vec![] },
            },
            "range" => match there {
                None => Rep { code: 404, ..Rep::default() },
                Some((body, etag)) => {
                    let end = (req.b as usize + 1).min(body.len());
                    let body = body[(req.a as usize).min(end)..end].to_vec();
                    Rep { code: 200, etag: etag.clone(), body, list: vec![] }
                }
            },
            "put" | "put_none" | "put_match" => {
                let ok = match req.op.as_str() {
                    "put" => true,
                    "put_none" => there.is_none(),
                    _ => there.is_some_and(|(_, e)| *e == req.etag),
                };
                if !ok {
                    return Rep { code: 412, ..Rep::default() };
                }
                let etag = format!("\"{}\"", self.n.fetch_add(1, SeqCst));
                objects.insert(req.key.clone(), (req.body.clone(), etag.clone()));
                Rep { code: 200, etag, ..Rep::default() }
            }
            "delete" => {
                objects.remove(&req.key);
                Rep { code: 200, ..Rep::default() }
            }
            "list" => {
                let found = objects.iter().filter(|(k, _)| k.starts_with(&req.key));
                let list = found.map(|(k, (b, e))| (k.clone(), b.len() as u64, e.clone())).collect();
                Rep { code: 200, list, ..Rep::default() }
            }
            other => panic!("{other}"),
        }
    }

    fn lock(&self, db: &str) -> String {
        let objects = self.objects.lock().unwrap();
        objects.get(&format!("{db}/write_lock.json")).map_or(String::new(), |(b, _)| String::from_utf8_lossy(b).into_owned())
    }

    fn until(&self, within: Duration, mut ok: impl FnMut() -> bool) -> bool {
        let end = Instant::now() + within;
        while !ok() {
            if Instant::now() > end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(3));
        }
        true
    }

    fn dump(&self) {
        for line in self.log.lock().unwrap().iter() {
            println!("    {line}");
        }
    }
}

fn read_frame(s: &mut TcpStream) -> std::io::Result<(Value, Vec<u8>)> {
    let mut len = [0u8; 8];
    s.read_exact(&mut len)?;
    let mut head = vec![0u8; u32::from_be_bytes(len[..4].try_into().unwrap()) as usize];
    let mut body = vec![0u8; u32::from_be_bytes(len[4..].try_into().unwrap()) as usize];
    s.read_exact(&mut head)?;
    s.read_exact(&mut body)?;
    Ok((serde_json::from_slice(&head).unwrap(), body))
}

fn write_frame(s: &mut TcpStream, head: &Value, body: &[u8]) -> std::io::Result<()> {
    let head = serde_json::to_vec(head).unwrap();
    let mut out = Vec::with_capacity(8 + head.len() + body.len());
    out.extend((head.len() as u32).to_be_bytes());
    out.extend((body.len() as u32).to_be_bytes());
    out.extend(head);
    out.extend(body);
    s.write_all(&out)
}

fn serve(world: &World, mut s: TcpStream) -> std::io::Result<()> {
    let text = |v: &Value, k: &str| v[k].as_str().unwrap_or_default().to_string();
    loop {
        let (h, body) = read_frame(&mut s)?;
        let rep = world.handle(Req {
            who: text(&h, "who"),
            thread: text(&h, "thread"),
            op: text(&h, "op"),
            key: text(&h, "key"),
            etag: text(&h, "etag"),
            a: h["a"].as_u64().unwrap_or(0),
            b: h["b"].as_u64().unwrap_or(0),
            body,
        });
        write_frame(&mut s, &json!({"code": rep.code, "etag": rep.etag, "list": rep.list}), &rep.body)?;
    }
}

// ---------------------------------------------------------------- a process's way to the bucket

struct Remote {
    addr: String,
    who: String,
    idle: Mutex<Vec<TcpStream>>,
}

impl Remote {
    fn new(addr: &str, who: &str) -> Arc<Self> {
        Arc::new(Remote { addr: addr.into(), who: who.into(), idle: Mutex::default() })
    }
    fn ask(&self, op: &str, key: &str, etag: &str, a: u64, b: u64, body: &[u8]) -> Result<Rep, S3Error> {
        let gone = |e: std::io::Error| S3Error::Status { status: 503, key: key.into(), body: e.to_string() };
        let idle = self.idle.lock().unwrap().pop();
        let mut s = match idle {
            Some(s) => s,
            None => TcpStream::connect(&self.addr).map_err(gone)?,
        };
        let _ = s.set_nodelay(true);
        let thread = std::thread::current().name().unwrap_or("unnamed").to_string();
        let head = json!({"who": self.who, "thread": thread, "op": op, "key": key, "etag": etag, "a": a, "b": b});
        write_frame(&mut s, &head, body).map_err(gone)?;
        let (h, body) = read_frame(&mut s).map_err(gone)?;
        self.idle.lock().unwrap().push(s);
        let list = serde_json::from_value(h["list"].clone()).unwrap_or_default();
        let rep = Rep { code: h["code"].as_u64().unwrap() as u16, etag: h["etag"].as_str().unwrap_or_default().into(), list, body };
        match rep.code {
            200 | 304 => Ok(rep),
            404 => Err(S3Error::NotFound(key.into())),
            412 => Err(S3Error::PreconditionFailed(key.into())),
            status => Err(S3Error::Status { status, key: key.into(), body: String::new() }),
        }
    }
}

impl BlockingObjectStore for Remote {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let r = self.ask("get", key, "", 0, 0, &[])?;
        Ok(ObjectData { body: Bytes::from(r.body), etag: r.etag })
    }
    fn get_object_if_none_match(&self, key: &str, etag: &str) -> Result<Option<ObjectData>, S3Error> {
        let r = self.ask("get_if", key, etag, 0, 0, &[])?;
        Ok((r.code != 304).then(|| ObjectData { body: Bytes::from(r.body), etag: r.etag }))
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        Ok(Bytes::from(self.ask("range", key, "", start, end_inclusive, &[])?.body))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.ask("put", key, "", 0, 0, &body)?.etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.ask("put_none", key, "", 0, 0, &body)?.etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        Ok(self.ask("put_match", key, etag, 0, 0, &body)?.etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.ask("delete", key, "", 0, 0, &[]).map(|_| ())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let r = self.ask("list", prefix, "", 0, 0, &[])?;
        Ok(r.list.into_iter().map(|(key, size, etag)| ListedObject { key, size, etag }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

/// As the Ruby and Laravel packages open it.
fn options(db: &str, flush_interval_ms: Option<u64>, chunk_pages: Option<u64>) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new(db);
    opts.flush_interval_ms = flush_interval_ms.unwrap_or(opts.flush_interval_ms);
    opts.snapshot_chunk_pages = chunk_pages.map_or(opts.snapshot_chunk_pages, |n| n as u32);
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 500;
    opts
}

// ---------------------------------------------------------------- the app, in its own process

static TERM: AtomicBool = AtomicBool::new(false);

extern "C" fn on_term(_: libc::c_int) {
    TERM.store(true, SeqCst);
}

/// One failed request is enough for the shutdown to give up. With this, the app goes on until everything is saved.
static SAVES_EVERYTHING: AtomicBool = AtomicBool::new(false);

fn saves_everything() {
    for _ in 0..100 {
        if !SAVES_EVERYTHING.load(SeqCst) || try_flush_all_open_dbs().is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "@@ {}", line.replace('\n', " "));
    let _ = out.flush();
}

enum Job {
    Run(String, String),
    /// Commits rows from this id on, in transactions of all kinds, until the process ends.
    Write(i64),
}

/// One transaction of a random kind. `false`: it was rolled back on purpose.
fn write_something(conn: &rusqlite::Connection, id: i64, rng: &mut u64) -> rusqlite::Result<bool> {
    let row = format!("INSERT INTO t VALUES({id}, NULL)");
    let pages = |n| format!("WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < {n}) INSERT INTO pages SELECT zeroblob(2000) FROM i");
    let hold = Duration::from_millis(match random(rng) % 10 {
        0 => 200 + random(rng) % 900,
        1..=4 => random(rng) % 100,
        _ => 0,
    });
    let kind = random(rng) % 15;
    if kind < 5 {
        return conn.execute_batch(&row).map(|()| true);
    }
    conn.execute_batch(if kind == 7 { "BEGIN" } else { "BEGIN IMMEDIATE" })?;
    match kind {
        5 | 6 => std::thread::sleep(hold),
        // More than a small cache, so SQLite has the exclusive lock before the COMMIT.
        9 => conn.execute_batch(&pages(20))?,
        // Uploaded in pieces.
        10..=13 => conn.execute_batch(&pages(120))?,
        _ => {}
    }
    conn.execute_batch(&row)?;
    if matches!(kind, 7..=9 | 14) {
        std::thread::sleep(hold);
    }
    conn.execute_batch(if kind == 14 { "ROLLBACK" } else { "COMMIT" }).map(|()| kind != 14)
}

#[test]
fn child() {
    let Ok(addr) = std::env::var("ROLLING_ADDR") else { return };
    let who = std::env::var("ROLLING_WHO").unwrap();
    unsafe { libc::signal(libc::SIGTERM, on_term as extern "C" fn(libc::c_int) as libc::sighandler_t) };
    std::thread::Builder::new()
        .name("sigterm".into())
        .spawn(|| {
            loop {
                if TERM.swap(false, SeqCst) {
                    let started = Instant::now();
                    begin_shutdown_drain();
                    saves_everything();
                    say(&format!("drained\tOK\t{}\t", started.elapsed().as_millis()));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        })
        .unwrap();
    let store = Remote::new(&addr, &who);
    let mut dbs: HashMap<String, S3SqliteDb> = HashMap::new();
    let mut conns: HashMap<String, Sender<Job>> = HashMap::new();
    let tell = |tag: &str, started: Instant, res: Result<String, String>| {
        let (ok, text) = match res {
            Ok(v) => ("OK", v),
            Err(e) => ("ERR", e),
        };
        say(&format!("{tag}\t{ok}\t{}\t{text}", started.elapsed().as_millis()));
    };
    for line in std::io::stdin().lines() {
        let Ok(line) = line else { break };
        let started = Instant::now();
        let mut p = line.splitn(4, '\t');
        let mut next = || p.next().unwrap_or_default().to_string();
        let (cmd, on, tag, rest) = (next(), next(), next(), next());
        match cmd.as_str() {
            "open" => {
                let mut numbers = rest.split(' ').map(|n| n.parse::<u64>().unwrap());
                let connections = numbers.next().unwrap();
                let opts = options(&on, numbers.next(), numbers.next());
                // A request may fail.
                let open = || S3SqliteDb::open_with_store(store.clone(), opts.clone());
                let db = (0..20).find_map(|_| open().ok()).unwrap_or_else(|| open().unwrap());
                for n in 0..connections {
                    let (conn, db_name) = (db.open_pooled_conn().unwrap(), on.clone());
                    let (tx, rx) = channel::<Job>();
                    conns.insert(format!("{on}{n}"), tx);
                    std::thread::Builder::new()
                        .name(format!("{on}{n}"))
                        .spawn(move || {
                            for job in rx {
                                match job {
                                    Job::Run(tag, sql) => {
                                        let started = Instant::now();
                                        let res = match sql.strip_prefix("?") {
                                            Some(q) => conn.query_row(q, [], |r| r.get::<_, rusqlite::types::Value>(0)).map(|v| format!("{v:?}")),
                                            None => conn.execute_batch(&sql).map(|()| String::new()),
                                        };
                                        let (ok, text) = match res {
                                            Ok(v) => ("OK", v),
                                            Err(e) => ("ERR", e.to_string()),
                                        };
                                        say(&format!("{tag}\t{ok}\t{}\t{text}", started.elapsed().as_millis()));
                                    }
                                    Job::Write(from) => {
                                        let mut rng = from as u64;
                                        conn.busy_timeout(Duration::from_millis([50, 2_000, 6_000][random(&mut rng) as usize % 3])).unwrap();
                                        if random(&mut rng).is_multiple_of(3) {
                                            conn.execute_batch("PRAGMA cache_size = 5; PRAGMA cache_spill = 5").unwrap();
                                        }
                                        for id in from..from + 100_000 {
                                            std::thread::sleep(Duration::from_millis(random(&mut rng) % 40));
                                            match write_something(&conn, id, &mut rng) {
                                                Ok(true) => say(&format!("+{db_name}/{id}\tOK\t0\t")),
                                                Ok(false) => {}
                                                Err(_) if conn.is_autocommit() => {}
                                                Err(_) => drop(conn.execute_batch("ROLLBACK")),
                                            }
                                        }
                                    }
                                }
                            }
                        })
                        .unwrap();
                }
                dbs.insert(on, db);
                tell(&tag, started, Ok(String::new()));
            }
            "sql" => conns[&on].send(Job::Run(tag, rest)).unwrap(),
            "write" => conns[&on].send(Job::Write(tag.parse().unwrap())).unwrap(),
            "flush_all" => drop(std::thread::spawn(move || {
                flush_all_open_dbs();
                saves_everything();
                say(&format!("drained\tOK\t{}\t", started.elapsed().as_millis()));
            })),
            "saves_everything" => SAVES_EVERYTHING.store(true, SeqCst),
            // For how long this process waits for the lease of others, and others for its.
            "waits" => {
                let stats = dbs[&on].stats();
                tell(&tag, started, Ok(format!("{} {}", stats.lease_wait_ms, stats.lease_wanted_ms)));
            }
            "release" => {
                dbs[&on].release_write_lease();
                tell(&tag, started, Ok(String::new()));
            }
            "exit" => std::process::exit(0),
            "_exit" => unsafe { libc::_exit(0) },
            _ => panic!("{line}"),
        }
    }
    std::process::exit(0);
}

// ---------------------------------------------------------------- driving a process

#[derive(Clone, Debug)]
struct Said {
    ok: bool,
    text: String,
}

type Heard = Arc<(Mutex<BTreeMap<String, Said>>, Condvar)>;

struct Proc {
    who: &'static str,
    child: Child,
    stdin: ChildStdin,
    heard: Heard,
    stderr: Arc<Mutex<String>>,
    world: Arc<World>,
    reader: Option<std::thread::JoinHandle<()>>,
}

/// Only a hang takes that long, or a machine that is very busy.
const LONG: Duration = Duration::from_secs(60);

impl Proc {
    fn start(world: &Arc<World>, who: &'static str) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child", "--nocapture", "--test-threads=1"])
            .env("ROLLING_ADDR", &world.addr)
            .env("ROLLING_WHO", who)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let heard: Heard = Arc::default();
        let (out, h, w) = (child.stdout.take().unwrap(), Arc::clone(&heard), Arc::clone(world));
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                let Some((_, line)) = line.split_once("@@ ") else { continue };
                w.note(&format!("{who} SAYS {}", line.replace('\t', " ")));
                let p: Vec<_> = line.splitn(4, '\t').collect();
                if p.len() < 4 {
                    continue; // it ended in the middle of the line
                }
                let said = Said { ok: p[1] == "OK", text: p[3].into() };
                h.0.lock().unwrap().insert(p[0].into(), said);
                h.1.notify_all();
            }
        });
        let stderr: Arc<Mutex<String>> = Arc::default();
        let (err, e) = (child.stderr.take().unwrap(), Arc::clone(&stderr));
        std::thread::spawn(move || {
            for line in BufReader::new(err).lines().map_while(Result::ok) {
                e.lock().unwrap().push_str(&format!("{line}\n"));
            }
        });
        let stdin = child.stdin.take().unwrap();
        Proc { who, child, stdin, heard, stderr, world: Arc::clone(world), reader: Some(reader) }
    }
    fn cmd(&mut self, cmd: &str, on: &str, tag: &str, rest: &str) {
        self.world.note(&format!("{} TOLD {cmd} {on} {tag} {}", self.who, rest.chars().take(90).collect::<String>()));
        let _ = writeln!(self.stdin, "{cmd}\t{on}\t{tag}\t{}", rest.replace('\n', " "));
        let _ = self.stdin.flush();
    }
    fn heard(&self, tag: &str, within: Duration) -> Option<Said> {
        let g = self.heard.0.lock().unwrap();
        self.heard.1.wait_timeout_while(g, within, |h| !h.contains_key(tag)).unwrap().0.get(tag).cloned()
    }
    /// Send it, wait for the answer.
    fn ask(&mut self, cmd: &str, on: &str, tag: &str, rest: &str) -> Said {
        self.cmd(cmd, on, tag, rest);
        self.heard(tag, LONG).unwrap_or_else(|| {
            self.world.dump();
            panic!("HANGS: {} never answered {cmd} {on} {tag} {rest}\n{}", self.who, self.stderr.lock().unwrap())
        })
    }
    fn must(&mut self, on: &str, tag: &str, sql: &str) {
        let said = self.ask("sql", on, tag, sql);
        assert!(said.ok, "{} {tag}: {}", self.who, said.text);
    }
    /// One line with both.
    fn said_on_stderr(&self, one: &str, other: &str) {
        let said = || self.stderr.lock().unwrap().lines().any(|line| line.contains(one) && line.contains(other));
        assert!(self.world.until(Duration::from_secs(5), said), "{} never said {one:?} and {other:?}:\n{}", self.who, self.stderr.lock().unwrap());
    }
    fn signal(&self, sig: libc::c_int) {
        self.world.note(&format!("{} GETS SIGNAL {sig}", self.who));
        unsafe { libc::kill(self.child.id() as libc::pid_t, sig) };
    }
    fn term(&self) -> Said {
        self.signal(libc::SIGTERM);
        self.heard("drained", LONG).expect("HANGS: the shutdown doesn't end")
    }
    /// Waits until it is gone, and returns everything it has committed: `database/row`.
    fn ends(&mut self) -> Vec<String> {
        let gone = self.world.until(LONG, || matches!(self.child.try_wait(), Ok(Some(_))));
        assert!(gone, "HANGS: {} doesn't end", self.who);
        self.reader.take().unwrap().join().unwrap();
        let heard = self.heard.0.lock().unwrap();
        heard.iter().filter(|(_, said)| said.ok).filter_map(|(tag, _)| tag.strip_prefix('+').map(String::from)).collect()
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn no_latency() -> Latency {
    Box::new(|_| Duration::from_millis(1))
}

/// The old process has the lease and three connections, the new one has just started.
fn deploy(latency: Latency) -> (Arc<World>, Proc, Proc) {
    deploy_with(latency, "3")
}

fn deploy_with(latency: Latency, connections: &str) -> (Arc<World>, Proc, Proc) {
    let world = World::new(latency);
    let mut old = Proc::start(&world, "old");
    old.ask("open", "app", "open", connections);
    old.must("app0", "make", "CREATE TABLE t(id INTEGER PRIMARY KEY, pad)");
    old.must("app0", "one", "INSERT INTO t VALUES(1, NULL)");
    old.must("app0", "flush", "PRAGMA litebucket_flush");
    let mut new = Proc::start(&world, "new");
    new.ask("open", "app", "open", "3");
    (world, old, new)
}

fn rows(world: &Arc<World>, db: &str) -> Vec<i64> {
    let db = S3SqliteDb::open_with_store(Remote::new(&world.addr, "check"), S3VfsOptions::new(db)).unwrap();
    let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let mut stmt = db.conn().prepare("SELECT id FROM t").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// Wait until everything is uploaded, then compare what said OK with what is in the bucket.
fn verdict(name: &str, world: &Arc<World>, old: Option<&mut Proc>, new: &mut Proc, acked: &[(&str, i64, bool)]) {
    let told_new = new.ask("sql", "app2", "last-flush", "PRAGMA litebucket_flush");
    let told_old = old.map(|old| old.ask("sql", "app2", "last-flush", "PRAGMA litebucket_flush"));
    let there = rows(world, "app");
    let lost: Vec<_> = acked.iter().filter(|(_, id, ok)| *ok && !there.contains(id)).collect();
    let said: Vec<_> = acked.iter().map(|(who, id, ok)| format!("{who}:{id}={}", if *ok { "OK" } else { "error" })).collect();
    let hears = |s: &Said| if s.ok { "hears nothing" } else { "is told" };
    println!(
        "RESULT {name}: {} | {} | lost: {lost:?} | at the next flush old {}, new {}",
        if lost.is_empty() { "fine" } else { "A CONFIRMED COMMIT IS LOST" },
        said.join(" "),
        told_old.as_ref().map_or("is gone", hears),
        hears(&told_new)
    );
    if !lost.is_empty() {
        world.dump();
    }
    assert!(lost.is_empty(), "{name}: lost {lost:?}");
}

const OPEN: &str = "BEGIN IMMEDIATE; INSERT INTO t VALUES(50, NULL)";
/// Larger than SQLite's own cache: it holds the exclusive lock before its COMMIT, which doesn't ask for the lease again.
const SPILLED: &str = "PRAGMA cache_size = 2; BEGIN IMMEDIATE; INSERT INTO t VALUES(50, NULL);
    WITH RECURSIVE i(n) AS (SELECT 1000 UNION ALL SELECT n + 1 FROM i WHERE n < 1100) INSERT INTO t SELECT n, randomblob(3500) FROM i";

/// The shutdown has let go of the lease and is about to fetch its record. A transaction begins in between, and claims
/// the lease again. It keeps it.
#[test]
fn a_transaction_begins_while_the_lease_is_given_back() {
    let name = "a transaction begins while the lease is given back";
    let (world, mut old, mut new) = deploy(no_latency());
    let release = world.gate("old", "sigterm", "get", "write_lock.json");
    old.signal(libc::SIGTERM);
    assert!(release.arrived(LONG));
    old.must("app0", "begin", OPEN);
    let claimed = world.lock("app");
    release.open();
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    let after = world.lock("app");
    let uploads = world.gate("new", "", "put_none", "/ltx/");
    new.cmd("sql", "app0", "b", "INSERT INTO t VALUES(100, NULL)");
    new.heard("b", Duration::from_millis(1_000));
    let a = old.ask("sql", "app0", "commit", "COMMIT");
    uploads.open();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    verdict(name, &world, Some(&mut old), &mut new, &[("old", 50, a.ok), ("new", 100, b.ok)]);
    assert!(a.ok, "the transaction has the lease, and its COMMIT failed: {a:?}");
    assert_eq!(after, claimed, "the shutdown has given away a lease that a transaction needs");
}

/// The same, but a whole transaction runs in between, and another one follows.
#[test]
fn transactions_run_while_the_lease_is_given_back() {
    let name = "transactions run while the lease is given back";
    let (world, mut old, mut new) = deploy(no_latency());
    let release = world.gate("old", "sigterm", "get", "write_lock.json");
    old.signal(libc::SIGTERM);
    assert!(release.arrived(LONG));
    let a1 = old.ask("sql", "app0", "a1", "INSERT INTO t VALUES(50, NULL)");
    let look = world.gate("old", "litebucket-bg", "get", "write_lock.json");
    release.open();
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    let uploads = world.gate("new", "", "put_none", "/ltx/");
    new.cmd("sql", "app0", "b", "INSERT INTO t VALUES(100, NULL)");
    new.heard("b", Duration::from_millis(60));
    let a2 = old.ask("sql", "app1", "a2", "INSERT INTO t VALUES(51, NULL)");
    uploads.open();
    look.open();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    verdict(name, &world, Some(&mut old), &mut new, &[("old", 50, a1.ok), ("old", 51, a2.ok), ("new", 100, b.ok)]);
    assert!(a1.ok && a2.ok, "they had the lease: {a1:?} {a2:?}");
}

/// The new process waits for the lease, and the old one's background check waits up to 800 ms for the open transaction.
/// Meanwhile the shutdown gives the lease back. Then the transaction commits.
fn the_new_process_waits_and_a_transaction_is_open(name: &str, begin: &str) {
    let (world, mut old, mut new) = deploy(no_latency());
    old.must("app0", "begin", begin);
    let uploads = world.gate("new", "", "put_none", "/ltx/");
    new.cmd("sql", "app0", "b", "INSERT INTO t VALUES(100, NULL)");
    stop_during_the_check(&world, &old);
    let next_check = world.gate("old", "litebucket-bg", "get", "write_lock.json");
    next_check.arrived(Duration::from_millis(1_200));
    new.heard("b", Duration::from_millis(300));
    let a = old.ask("sql", "app0", "commit", "PRAGMA busy_timeout = 500; COMMIT");
    uploads.open();
    next_check.open();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    if !a.ok {
        old.ask("sql", "app0", "rollback", "ROLLBACK");
    }
    verdict(name, &world, Some(&mut old), &mut new, &[("old", 50, a.ok), ("new", 100, b.ok)]);
}

/// The old process looks at the lease every 200 ms. It has seen that the new one asks for it.
fn asked_and_seen(world: &World) {
    assert!(world.until(LONG, || world.lock("app").contains("\"yield_to\":\"")), "{}", world.lock("app"));
    std::thread::sleep(Duration::from_millis(350));
}

fn stop_during_the_check(world: &World, old: &Proc) {
    asked_and_seen(world);
    old.term();
}

#[test]
fn the_new_process_waits_and_a_small_transaction_is_open() {
    the_new_process_waits_and_a_transaction_is_open("the new process waits and a small transaction is open", OPEN);
}

#[test]
fn the_new_process_waits_and_a_large_transaction_is_open() {
    the_new_process_waits_and_a_transaction_is_open("the new process waits and a large transaction is open", SPILLED);
}

/// The new process has uploaded, and says OK from memory again. The old one has loaded that upload. It must not go on
/// as if it still had the lease: its next commit would take the place of theirs.
fn writes_after_the_lease_is_gone(name: &str, world: &Arc<World>, mut old: Proc, mut new: Proc) {
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    new.must("app0", "flush", "PRAGMA litebucket_flush");
    let sees = |old: &mut Proc| old.ask("sql", "app1", "sees", "?SELECT count(*) FROM t WHERE id = 100").text.contains("(1)");
    assert!(world.until(Duration::from_secs(3), || sees(&mut old)), "the old process never sees the new one's commit");
    let uploads = world.gate("new", "", "put_none", "/ltx/");
    new.cmd("sql", "app1", "c", "INSERT INTO t VALUES(101, NULL)");
    new.heard("c", Duration::from_millis(200));
    let a = old.ask("sql", "app1", "a", "PRAGMA busy_timeout = 300; INSERT INTO t VALUES(51, NULL)");
    uploads.open();
    let c = new.heard("c", LONG).expect("HANGS: new INSERT");
    verdict(name, world, Some(&mut old), &mut new, &[("old", 51, a.ok), ("new", 100, b.ok), ("new", 101, c.ok)]);
}

#[test]
fn the_old_process_does_not_go_on_with_a_lease_it_gave_back() {
    let (world, mut old, mut new) = deploy(no_latency());
    old.must("app0", "begin", OPEN);
    new.cmd("sql", "app0", "b", "INSERT INTO t VALUES(100, NULL)");
    stop_during_the_check(&world, &old);
    // The next check would notice whose the lease is. Its answer takes a while.
    let next_check = world.gate("old", "litebucket-bg", "get", "write_lock.json");
    next_check.arrived(Duration::from_millis(1_200));
    old.must("app0", "rollback", "ROLLBACK");
    writes_after_the_lease_is_gone("the old process goes on with a lease it gave back", &world, old, new);
    next_check.open();
}

/// No shutdown: the app gives the lease back itself, during a transaction that has the exclusive lock already. Its commit
/// waits, and the check goes on to upload it. That fails, and must not bring the lease back.
#[test]
fn a_handover_that_fails_does_not_bring_back_a_lease_that_was_given_back() {
    let (world, mut old, mut new) = deploy(no_latency());
    old.must("app0", "begin", "BEGIN EXCLUSIVE; INSERT INTO t VALUES(50, NULL)");
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
    asked_and_seen(&world);
    let claims = world.gate("new", "", "put_match", "write_lock.json");
    old.ask("release", "app", "release", "");
    *world.failing_uploads.lock().unwrap() = usize::MAX;
    // The next check would notice whose the lease is. Its answer takes a while.
    let next_check = world.gate("old", "litebucket-bg", "get", "write_lock.json");
    // Without the lease, it doesn't say OK before its upload, and that fails.
    assert!(!old.ask("sql", "app0", "commit", "COMMIT").ok, "said OK without the lease");
    old.ask("sql", "app0", "rollback", "ROLLBACK"); // SQLite may have done it already
    std::thread::sleep(Duration::from_millis(100)); // the handover ends
    *world.failing_uploads.lock().unwrap() = 0;
    claims.open();
    writes_after_the_lease_is_gone("a handover fails after the lease was given back", &world, old, new);
    next_check.open();
}

/// A commit that said OK waits, and the new process has asked for the lease. The shutdown's upload fails, and a
/// handover is next in line with the same commit. The shutdown must leave the lease to it, and not to the new process.
/// `gives_up`: after this no, the shutdown doesn't try again. `handover_fails`: its uploads fail as well, for a while. `exits`: the old process
/// ends right after the shutdown.
fn the_shutdowns_upload_fails_during_a_handover(name: &str, gives_up: bool, handover_fails: bool, exits: bool) {
    let (world, mut old, mut new) = deploy_with(no_latency(), "3 0"); // it doesn't upload by itself
    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
    world.they_fail_with.store(if gives_up { 403 } else { 503 }, SeqCst);
    *world.failing_uploads.lock().unwrap() = match (handover_fails, gives_up) {
        (false, _) => 1,
        (true, true) => 3,
        (true, false) => usize::MAX,
    };
    let shutdowns = world.gate("old", "sigterm", "put_none", "/ltx/");
    old.signal(libc::SIGTERM);
    assert!(shutdowns.arrived(LONG));
    let handovers = world.gate("old", "litebucket-bg", "put_none", "/ltx/");
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
    assert!(world.until(LONG, || world.lock("app").contains("\"yield_to\":\"")), "{}", world.lock("app"));
    std::thread::sleep(Duration::from_millis(500)); // the old process looks every 200 ms
    shutdowns.open();
    if gives_up {
        old.heard("drained", LONG).expect("HANGS: the shutdown");
    }
    // Otherwise, it gets its turn between two tries of the shutdown.
    assert!(handovers.arrived(LONG), "no handover");
    if exits {
        old.cmd("exit", "", "", "");
    }
    std::thread::sleep(Duration::from_millis(400)); // it takes that long
    handovers.open();
    if handover_fails && !gives_up {
        std::thread::sleep(Duration::from_millis(100));
        *world.failing_uploads.lock().unwrap() = 0;
    }
    if !exits && !gives_up {
        old.heard("drained", LONG).expect("HANGS: the shutdown");
    }
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    if exits {
        old.ends();
    }
    verdict(name, &world, (!exits).then_some(&mut old), &mut new, &[("old", 50, true), ("new", 100, b.ok)]);
}

#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_that_uploads() {
    for gives_up in [true, false] {
        the_shutdowns_upload_fails_during_a_handover("the shutdown's upload fails during a handover", gives_up, false, false);
    }
}

#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_that_uploads_and_the_process_exits() {
    for gives_up in [true, false] {
        the_shutdowns_upload_fails_during_a_handover("the same, and the process exits", gives_up, false, true);
    }
}

/// Nobody has given the lease back then. The next check tries again.
#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_whose_uploads_fail_too() {
    for gives_up in [true, false] {
        the_shutdowns_upload_fails_during_a_handover("the handover's uploads fail too", gives_up, true, false);
    }
}

/// The handover doesn't upload yet, it waits for a transaction. The commit that waits needs the lease all the same.
#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_that_waits_for_a_transaction() {
    let (world, mut old, mut new) = deploy(no_latency());
    *world.failing_uploads.lock().unwrap() = usize::MAX;
    old.must("app1", "a", "INSERT INTO t VALUES(49, NULL)");
    old.must("app0", "begin", OPEN);
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
    asked_and_seen(&world);
    old.signal(libc::SIGTERM);
    std::thread::sleep(Duration::from_millis(1_500)); // the shutdown has tried a few times
    *world.failing_uploads.lock().unwrap() = 0;
    old.must("app0", "rollback", "ROLLBACK");
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    verdict("a handover waits for a transaction", &world, Some(&mut old), &mut new, &[("old", 49, true), ("new", 100, b.ok)]);
}

/// The new process has the lease, but an upload of the old one could still land, so it can only give the lease back as
/// unclean. That lands, and gets no answer. It must not go on as if it still had the lease.
#[test]
fn an_unclean_handover_without_an_answer() {
    let (world, mut old, mut new) = deploy(no_latency());
    old.must("app0", "begin", OPEN);
    old.term();
    old.must("app0", "rollback", "ROLLBACK");
    new.must("app0", "claim", "BEGIN IMMEDIATE; ROLLBACK");
    *world.loses_answer.lock().unwrap() = Some(("new", "litebucket-bg"));
    old.cmd("sql", "app1", "a", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(51, NULL)");
    assert!(world.until(LONG, || world.lock("app").contains("\"yield_to\":\"")), "{}", world.lock("app"));
    let claims = world.gate("old", "app1", "put_match", "write_lock.json");
    assert!(claims.arrived(LONG), "the lease was never given back");
    let next_check = world.gate("new", "litebucket-bg", "get", "write_lock.json");
    std::thread::sleep(Duration::from_millis(100));
    let b = new.ask("sql", "app0", "b", "PRAGMA busy_timeout = 300; INSERT INTO t VALUES(100, NULL)");
    let uploads = world.gate("new", "litebucket", "put_none", "/ltx/");
    claims.open();
    let a = old.heard("a", Duration::from_millis(500));
    let c = new.ask("sql", "app1", "c", "PRAGMA busy_timeout = 300; INSERT INTO t VALUES(101, NULL)");
    let a = a.unwrap_or_else(|| {
        next_check.open();
        uploads.open();
        old.heard("a", LONG).expect("HANGS: old INSERT")
    });
    uploads.open();
    next_check.open();
    verdict("an unclean handover without an answer", &world, Some(&mut old), &mut new, &[("old", 51, a.ok), ("new", 100, b.ok), ("new", 101, c.ok)]);
}

/// The old process is killed while an upload of it is on its way. The new one claims the lease, that lands, and gets no
/// answer. When it tries again, it only finds its own name, and must still know that the upload can land.
#[test]
fn a_claim_without_an_answer_after_a_crash() {
    for lands_first in [true, false] {
        let (world, mut old, mut new) = deploy(no_latency());
        let late = world.gate("old", "litebucket", "put_none", "/ltx/");
        old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
        assert!(late.arrived(LONG), "nothing was uploaded");
        old.child.kill().unwrap();
        old.child.wait().unwrap();
        std::thread::sleep(Duration::from_millis(4_300)); // its lease runs out
        *world.loses_answer.lock().unwrap() = Some(("new", "app0"));
        let uploads = world.gate("new", "", "put_none", "/ltx/");
        new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
        assert!(uploads.arrived(LONG), "the new process never uploads");
        let early = new.heard("b", Duration::from_secs(1)).is_some();
        if lands_first {
            late.open();
            std::thread::sleep(Duration::from_millis(200));
        }
        uploads.open();
        let b = new.heard("b", LONG).expect("HANGS: new INSERT");
        late.open();
        std::thread::sleep(Duration::from_millis(200));
        assert!(world.loses_answer.lock().unwrap().is_none(), "the claim got its answer, so this tests nothing");
        let name = format!("a claim without an answer, the old upload lands {}", if lands_first { "first" } else { "later" });
        verdict(&name, &world, None, &mut new, &[("new", 100, b.ok)]);
        assert!(!early, "{name}: said OK before its upload had landed");
    }
}

/// An upload of the old process takes longer than its lease, and the new process wants to write. It has to wait, can read
/// meanwhile, and both say why. The old one has said OK already. Returns the upload, and the new one's INSERT is on its way.
fn waits_for_a_slow_upload(world: &World, old: &mut Proc, new: &mut Proc) -> Arc<Gate> {
    let slow = world.gate("old", "litebucket", "put_none", "/ltx/");
    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
    assert!(slow.arrived(LONG), "nothing was uploaded");
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 60000; INSERT INTO t VALUES(100, NULL)");
    let early = new.heard("b", Duration::from_secs(10));
    assert!(early.is_none(), "the new process didn't wait for the upload: {early:?}");
    new.must("app1", "read", "SELECT count(*) FROM t"); // the health check of a platform
    let waits = |p: &mut Proc| {
        let said = p.ask("waits", "app", "waits", "").text;
        let (wait, wanted) = said.split_once(' ').unwrap();
        (wait.parse::<u64>().unwrap(), wanted.parse::<u64>().unwrap())
    };
    let ((new_waits, 0), (0, old_wanted)) = (waits(new), waits(old)) else { panic!("the numbers say something else") };
    assert!(new_waits > 8_000 && old_wanted > 8_000, "{new_waits} {old_wanted}");
    old.said_on_stderr("app: another process", "because commits that said OK here aren't uploaded yet (1)");
    new.said_on_stderr("app: writes have been waiting for 4 s for the write lease of another process", "commits that said OK there aren't uploaded yet (1)");
    slow
}

#[test]
fn an_upload_that_outlasts_the_lease() {
    let (world, mut old, mut new) = deploy(no_latency());
    let slow = waits_for_a_slow_upload(&world, &mut old, &mut new);
    slow.open();
    let opened = Instant::now();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    println!("RESULT the new process writes {} ms after the old one's upload", opened.elapsed().as_millis());
    verdict("an upload that outlasts the lease", &world, Some(&mut old), &mut new, &[("old", 50, true), ("new", 100, b.ok)]);
    assert!(b.ok, "{}", b.text);
}

/// The lease's file takes 60 ms per request, everything else is fast.
fn slow_lease() -> Latency {
    Box::new(|req| Duration::from_millis(if req.key.ends_with("write_lock.json") { 60 } else { 1 }))
}

/// The old process's upload hangs for 9 s, longer than two leases, while others wait.
fn an_upload_hangs_while(name: &str, world: &Arc<World>, mut old: Proc, mut waiting: Vec<Proc>) {
    let slow = world.gate("old", "litebucket", "put_none", "/ltx/");
    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
    assert!(slow.arrived(LONG), "nothing was uploaded");
    for (n, p) in waiting.iter_mut().enumerate() {
        for c in 0..3 {
            p.cmd("sql", &format!("app{c}"), &format!("b{c}"), &format!("PRAGMA busy_timeout = 60000; INSERT INTO t VALUES({}, NULL)", 100 + 10 * n + c));
        }
    }
    std::thread::sleep(Duration::from_secs(9));
    slow.open();
    let mut acked = vec![("old", 50, true)];
    for (n, p) in waiting.iter().enumerate() {
        for c in 0..3 {
            let b = p.heard(&format!("b{c}"), LONG).expect("HANGS: INSERT");
            assert!(b.ok, "{}", b.text);
            acked.push((p.who, (100 + 10 * n + c) as i64, true));
        }
    }
    let mut last = waiting.pop().unwrap();
    for p in &mut waiting {
        p.must("app0", "flush", "PRAGMA litebucket_flush");
    }
    verdict(name, world, Some(&mut old), &mut last, &acked);
}

/// Everybody who waits writes a wish into the lease's file. The owner still has to get its renewals in.
#[test]
fn an_upload_that_outlasts_the_lease_while_four_processes_wait() {
    let (world, old, new) = deploy(slow_lease());
    let mut waiting = vec![new];
    for who in ["new2", "new3", "new4"] {
        let mut p = Proc::start(&world, who);
        p.ask("open", "app", "open", "3");
        waiting.push(p);
    }
    an_upload_hangs_while("an upload that outlasts the lease while four processes wait", &world, old, waiting);
}

/// Up to v0.8.1, each one that waits writes over the others' wishes every time.
#[test]
fn a_wish_comes_in_between_at_every_renewal() {
    let (world, old, new) = deploy(slow_lease());
    *world.wishes.lock().unwrap() = (8, 0);
    an_upload_hangs_while("a wish comes in between at every renewal", &world, old, vec![new]);
}

/// By the time the answer is here, the time of that renewal is over. In the bucket the lease is still the old process's.
#[test]
fn the_answer_to_a_renewal_comes_late() {
    let (world, old, new) = deploy(no_latency());
    *world.late_answer.lock().unwrap() = Some(Duration::from_millis(3_300));
    an_upload_hangs_while("the answer to a renewal comes late", &world, old, vec![new]);
    assert!(world.late_answer.lock().unwrap().is_none(), "nothing was renewed");
}

/// Two healthy processes write by turns. Nobody has to wait for a lease to run out, and nobody is reported as killed.
#[test]
fn two_healthy_processes_take_turns() {
    let (world, old, new) = deploy(Box::new(|_| Duration::from_millis(30)));
    let end = Instant::now() + Duration::from_secs(15);
    let turns = [(old, 1_000, 230), (new, 2_000, 310)].map(|(mut p, from, pause)| {
        std::thread::spawn(move || {
            p.must("app0", "busy", "PRAGMA busy_timeout = 20000");
            let mut ok = vec![];
            for id in from.. {
                if Instant::now() > end {
                    break;
                }
                p.must("app0", &format!("w{id}"), &format!("INSERT INTO t VALUES({id}, NULL)"));
                ok.push((p.who, id, true, Instant::now()));
                std::thread::sleep(Duration::from_millis(pause));
            }
            (p, ok)
        })
    });
    let [(mut old, a), (mut new, b)] = turns.map(|t| t.join().unwrap());
    let longest = |ok: &[(&str, i64, bool, Instant)]| ok.windows(2).map(|w| w[1].3 - w[0].3).max().unwrap();
    println!("RESULT two healthy processes: {} and {} writes, the longest pauses {:?} and {:?}", a.len(), b.len(), longest(&a), longest(&b));
    let acked: Vec<_> = a.iter().chain(&b).map(|w| (w.0, w.1, w.2)).collect();
    verdict("two healthy processes take turns", &world, Some(&mut old), &mut new, &acked);
    for p in [&old, &new] {
        let said = p.stderr.lock().unwrap().clone();
        assert!(!said.contains("hasn't given it back"), "{} calls a healthy process killed:\n{said}", p.who);
    }
    if longest(&a).max(longest(&b)) >= Duration::from_secs(3) {
        world.dump();
        panic!("they waited for a lease to run out");
    }
}

/// The old process is stopped while the last step of its handover is on its way. It waits for that. Otherwise the new one
/// could not write until the lease runs out, and would say that commits may be lost.
#[test]
fn a_stop_waits_for_the_last_step_of_a_handover() {
    let (world, mut old, mut new) = deploy(no_latency());
    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
    let last_step = world.gate("old", "litebucket-bg-handover", "put_match", "write_lock.json");
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 60000; INSERT INTO t VALUES(100, NULL)");
    assert!(last_step.arrived(LONG), "it was never handed over: {}", world.lock("app"));
    old.signal(libc::SIGTERM);
    let early = old.heard("drained", Duration::from_millis(700));
    last_step.open();
    let opened = Instant::now();
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    old.cmd("_exit", "", "", "");
    old.ends();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    println!("RESULT the new process writes {} ms after the last step", opened.elapsed().as_millis());
    verdict("a stop in the last step of a handover", &world, None, &mut new, &[("old", 50, true), ("new", 100, b.ok)]);
    assert!(b.ok, "{}", b.text);
    assert!(early.is_none(), "the old process didn't wait");
    let said = new.stderr.lock().unwrap().clone();
    assert!(!said.contains("hasn't given it back"), "{said}");
}

/// Not a handover, but another thread of the process is giving the lease back: the uploader does it if the database is closed already.
#[test]
fn a_stop_waits_for_a_thread_that_gives_the_lease_back() {
    let (world, mut old, mut new) = deploy(no_latency());
    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
    old.must("app0", "flush", "PRAGMA litebucket_flush");
    let gives_back = world.gate("old", "", "put_match", "write_lock.json");
    old.cmd("release", "app", "release", "");
    assert!(gives_back.arrived(LONG), "it wasn't given back: {}", world.lock("app"));
    old.signal(libc::SIGTERM);
    let early = old.heard("drained", Duration::from_millis(700));
    gives_back.open();
    assert!(early.is_none(), "the old process didn't wait");
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    old.cmd("_exit", "", "", "");
    old.ends();
    let asked = Instant::now();
    let b = new.ask("sql", "app0", "b", "PRAGMA busy_timeout = 60000; INSERT INTO t VALUES(100, NULL)");
    let took = asked.elapsed();
    verdict("a stop while a thread gives the lease back", &world, None, &mut new, &[("old", 50, true), ("new", 100, b.ok)]);
    assert!(took < Duration::from_secs(2), "it waited for a lease that nobody had: {took:?}");
}

/// The last step of a handover gets no answer, in any of 20 databases. Everything is saved, so the process may end soon: all
/// databases, and all hooks that shut the process down, wait two seconds together.
#[test]
fn handovers_without_an_answer_hold_up_a_stop_only_once() {
    let world = World::new(no_latency());
    let (mut old, mut new) = (Proc::start(&world, "old"), Proc::start(&world, "new"));
    let dbs: Vec<String> = (0..20).map(|n| format!("app-{n}-")).collect();
    for (n, db) in dbs.iter().enumerate() {
        old.ask("open", db, &format!("open{n}"), "1");
        old.must(&format!("{db}0"), &format!("make{n}"), "CREATE TABLE t(id INTEGER PRIMARY KEY, pad); INSERT INTO t VALUES(50, NULL)");
        new.ask("open", db, &format!("open{n}"), "1");
    }
    let last_steps: Vec<_> = dbs
        .iter()
        .map(|db| world.gate("old", "litebucket-bg-handover", "put_match", Box::leak(format!("{db}/write_lock.json").into_boxed_str())))
        .collect();
    for (n, db) in dbs.iter().enumerate() {
        new.cmd("sql", &format!("{db}0"), &format!("b{n}"), "PRAGMA busy_timeout = 60000; INSERT INTO t VALUES(100, NULL)");
    }
    assert!(last_steps.iter().all(|step| step.arrived(LONG)), "not all were handed over");
    let stopped = Instant::now();
    old.term();
    old.cmd("exit", "", "", ""); // with the hook of its own that every process has
    old.ends();
    let took = stopped.elapsed();
    last_steps.iter().for_each(|step| step.open());
    assert!(took >= Duration::from_secs(2) && took < Duration::from_secs(4), "{took:?}");
    for (n, db) in dbs.iter().enumerate() {
        let b = new.heard(&format!("b{n}"), LONG).expect("HANGS: new INSERT");
        assert!(b.ok, "{}", b.text);
        new.must(&format!("{db}0"), &format!("flush{n}"), "PRAGMA litebucket_flush");
        assert_eq!(rows(&world, db), [50, 100], "{db}");
    }
}

/// It asked for the lease, gave up, and is given it afterwards. Nobody has written anything with it.
#[test]
fn a_lease_that_nobody_picks_up_was_not_a_crash() {
    let (world, mut old, mut new) = deploy(no_latency());
    let handover = world.gate("old", "litebucket-bg-handover", "put_match", "write_lock.json");
    let gives_up = new.ask("sql", "app0", "b", "PRAGMA busy_timeout = 1; INSERT INTO t VALUES(100, NULL)");
    assert!(!gives_up.ok, "it got the lease before it was handed over");
    assert!(handover.arrived(LONG), "it was never handed over");
    handover.open();
    assert!(world.until(LONG, || world.lock("app").contains("\"given\":true")), "it was never given: {}", world.lock("app"));
    old.must("app0", "a", "PRAGMA busy_timeout = 30000; INSERT INTO t VALUES(50, NULL)");
    verdict("a lease that nobody picks up", &world, Some(&mut old), &mut new, &[("old", 50, true)]);
    let said = old.stderr.lock().unwrap().clone();
    assert!(!said.contains("hasn't given it back"), "{said}");
}

/// A platform stops the old process once the new one is healthy. It waits for the old one's last upload until then.
#[test]
fn stopping_the_old_process_ends_the_wait() {
    let (world, mut old, mut new) = deploy(no_latency());
    let slow = waits_for_a_slow_upload(&world, &mut old, &mut new);
    old.signal(libc::SIGTERM);
    std::thread::sleep(Duration::from_millis(500));
    slow.open();
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    old.cmd("exit", "", "", "");
    old.ends();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    verdict("the old process is stopped, and its upload lands", &world, None, &mut new, &[("old", 50, true), ("new", 100, b.ok)]);
    assert!(b.ok, "{}", b.text);
}

/// The same, but its upload never gets through, so the platform kills it. What it had confirmed is lost, and the new
/// process says so.
#[test]
fn killing_an_old_process_that_cannot_upload_ends_the_wait() {
    let (world, mut old, mut new) = deploy(no_latency());
    let _never = waits_for_a_slow_upload(&world, &mut old, &mut new);
    old.child.kill().unwrap();
    old.child.wait().unwrap();
    let killed = Instant::now();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    println!("RESULT the new process writes {} ms after the old one was killed", killed.elapsed().as_millis());
    assert!(b.ok, "{}", b.text);
    assert!(killed.elapsed() < Duration::from_secs(10), "{:?}", killed.elapsed());
    new.said_on_stderr("hasn't given it back", "As far as we know: 1.");
}

/// Its uploads fail, but its requests for the lease work, and both apps go on writing. As soon as the app knows that the other one
/// waits, it hears errors. What said OK before that keeps the lease for ten seconds. A few seconds later the other one can write.
#[test]
fn uploads_fail_for_good_and_another_app_wants_to_write() {
    let (world, mut old, mut new) = deploy(no_latency());
    *world.failing_uploads.lock().unwrap() = usize::MAX;
    let started = Instant::now();
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 60000");
    let (mut said_ok, mut last_ok, mut id) = (vec![], Duration::ZERO, 50);
    while new.heard("c", Duration::ZERO).is_none() {
        if id == 51 {
            new.cmd("sql", "app0", "c", "INSERT INTO t VALUES(1000, NULL)");
        }
        assert!(started.elapsed() < LONG, "the new process never gets the lease");
        if old.ask("sql", "app0", &format!("a{id}"), &format!("INSERT INTO t VALUES({id}, NULL)")).ok {
            (last_ok, id) = (started.elapsed(), id + 1);
            said_ok.push(id - 1);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let waited = started.elapsed();
    println!("RESULT uploads fail for good: {} said OK, the last one after {last_ok:?}. Others can write after {waited:?}", said_ok.len());
    assert!(new.heard("c", LONG).unwrap().ok);
    assert!(last_ok < Duration::from_millis(2_500), "{last_ok:?}");
    assert!(waited > Duration::from_secs(9) && waited < Duration::from_secs(16), "{waited:?}");
    new.said_on_stderr("hasn't given it back", "As far as we know: ");
    // The bucket is well again: both can write, and the old one has said that its rows are gone.
    *world.failing_uploads.lock().unwrap() = 0;
    new.must("app0", "flush-c", "PRAGMA litebucket_flush");
    old.said_on_stderr("are lost", "Look for their rows");
    old.must("app0", "again", "PRAGMA busy_timeout = 30000; INSERT INTO t VALUES(2000, NULL)");
    verdict("uploads fail for good", &world, Some(&mut old), &mut new, &[("new", 1000, true), ("old", 2000, true)]);
}

/// One app alone. Nobody has to hear of a fault of five seconds. In a longer one, the app gets its first error after about ten.
/// Everything that said OK is in the bucket once uploads work again.
#[test]
fn one_app_alone_hears_of_a_long_fault() {
    let world = World::new(no_latency());
    let mut old = Proc::start(&world, "old");
    old.ask("open", "app", "open", "1");
    old.must("app0", "make", "CREATE TABLE t(id INTEGER PRIMARY KEY, pad); PRAGMA litebucket_flush");
    let (mut said_ok, mut id) = (vec![], 0);
    for (fault, first_error) in [(5, None), (20, Some(9_500..14_000))] {
        *world.failing_uploads.lock().unwrap() = usize::MAX;
        let began = Instant::now();
        let mut error = None;
        while error.is_none() && began.elapsed() < Duration::from_secs(fault) {
            id += 1;
            let said = old.ask("sql", "app0", &format!("a{id}"), &format!("INSERT INTO t VALUES({id}, NULL)"));
            if said.ok { said_ok.push(id) } else { error = Some(began.elapsed().as_millis()) }
            std::thread::sleep(Duration::from_millis(100));
        }
        println!("RESULT one app alone, a fault of {fault} s: the first error after {error:?} ms, {} said OK so far", said_ok.len());
        assert!(match &first_error { None => error.is_none(), Some(range) => error.is_some_and(|ms| range.contains(&ms)) }, "{fault} s: {error:?}");
        *world.failing_uploads.lock().unwrap() = 0;
        old.must("app0", &format!("again{fault}"), &format!("INSERT INTO t VALUES({}, NULL); PRAGMA litebucket_flush", 1000 + fault));
        said_ok.push(1000 + fault as i64);
    }
    said_ok.sort();
    assert_eq!(rows(&world, "app"), said_ok);
}

/// `BEGIN EXCLUSIVE` has every lock already, so its COMMIT doesn't ask for the lease again. It has run out meanwhile,
/// and the new process has written.
#[test]
fn the_lease_runs_out_in_an_exclusive_transaction() {
    let (world, mut old, mut new) = deploy(no_latency());
    old.must("app0", "begin", "BEGIN EXCLUSIVE; INSERT INTO t VALUES(50, NULL)");
    new.must("app0", "b", "PRAGMA busy_timeout = 30000; INSERT INTO t VALUES(100, NULL)");
    let a = old.ask("sql", "app0", "a", "COMMIT");
    verdict("the lease runs out in an exclusive transaction", &world, None, &mut new, &[("old", 50, a.ok), ("new", 100, true)]);
}

/// Nothing is held back: uploads take 250 ms, and the old process's fail for a while. How often is its commit gone, for
/// each moment of the signal?
#[test]
fn a_shutdown_during_a_short_outage() {
    let rounds = std::env::var("ROLLING_SWEEPS").map_or(1, |n| n.parse().unwrap());
    let cells: Vec<(u64, u64)> = (0..rounds).flat_map(|_| [900, 1_300].into_iter().flat_map(|outage| (0..6).map(move |n| (outage, n * 100)))).collect();
    let (next, lost) = (AtomicUsize::new(0), Mutex::new(Vec::new()));
    std::thread::scope(|s| {
        for _ in 0..12 {
            s.spawn(|| {
                while let Some(&(outage, signal)) = cells.get(next.fetch_add(1, SeqCst)) {
                    let upload = |r: &Req| r.op == "put_none" && r.key.contains("/ltx/");
                    let latency: Latency = Box::new(move |r| Duration::from_millis(if upload(r) { 250 } else { 10 }));
                    let (world, mut old, mut new) = deploy_with(latency, "3 10");
                    *world.failing_uploads.lock().unwrap() = usize::MAX;
                    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
                    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
                    std::thread::sleep(Duration::from_millis(signal));
                    old.signal(libc::SIGTERM);
                    std::thread::sleep(Duration::from_millis(outage - signal));
                    *world.failing_uploads.lock().unwrap() = 0;
                    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
                    std::thread::sleep(Duration::from_millis(600));
                    new.ask("sql", "app0", "flush", "PRAGMA litebucket_flush");
                    let there = rows(&world, "app");
                    if !there.contains(&50) || b.ok && !there.contains(&100) {
                        lost.lock().unwrap().push((outage, signal));
                    }
                }
            });
        }
    });
    let lost = lost.into_inner().unwrap();
    println!("RESULT a shutdown during a short outage: lost in {} of {}: {lost:?}", lost.len(), cells.len());
    assert!(lost.is_empty(), "(length of the outage, moment of the signal) in ms: {lost:?}");
}

/// Three processes, one after the other, so two deploys. One to three databases, up to six writers, and all kinds of
/// transactions, uploads that take up to 1.5 s, and ways to end. Returns how many commits said OK, and which are gone.
fn random_deploys(seed: u64, faults: bool) -> (usize, Vec<String>) {
    let mut rng = seed;
    let dbs = &["x", "y", "z"][..1 + random(&mut rng) as usize % 3];
    let writers = dbs.len() + random(&mut rng) as usize % 4;
    let request = [(2, 10), (10, 40), (30, 120)][random(&mut rng) as usize % 3];
    // The last one outlasts the lease.
    let upload = [(20, 100), (250, 600), (300, 1_500), (1_500, 6_000)][random(&mut rng) as usize % if faults { 4 } else { 3 }];
    let (busy, numbers) = (Arc::new(AtomicBool::new(false)), Mutex::new(random(&mut rng)));
    let latency: Latency = Box::new({
        let busy = Arc::clone(&busy);
        move |req| {
            if req.who == "check" || !busy.load(SeqCst) {
                return Duration::ZERO;
            }
            let (least, most) = if req.op == "put_none" && req.key.contains("/ltx/") { upload } else { request };
            Duration::from_millis(least + random(&mut numbers.lock().unwrap()) % (most - least + 1))
        }
    });
    let world = World::new(latency);
    let mut said_ok = Vec::new();
    let mut before: Option<Proc> = None;
    for (n, who) in ["old", "new", "newest"].into_iter().enumerate() {
        let mut next = Proc::start(&world, who);
        next.cmd("saves_everything", "", "", "");
        for db in dbs {
            next.cmd("open", db, &format!("open-{db}"), "7 10 16");
            if n == 0 {
                next.must(&format!("{db}0"), &format!("make-{db}"), "CREATE TABLE t(id INTEGER PRIMARY KEY, pad); CREATE TABLE pages(p); PRAGMA litebucket_flush");
            }
        }
        for w in 0..writers {
            let first = (n * 10 + w + 1) as i64 * 100_000;
            next.cmd("write", &format!("{}{w}", dbs[w % dbs.len()]), &first.to_string(), "");
        }
        if n == 0 {
            busy.store(true, SeqCst);
            let (fail, unanswered) = (random(&mut rng) % 30, random(&mut rng) % 30);
            *world.faults.lock().unwrap() = if faults { (fail, unanswered, seed) } else { (0, 0, 0) };
        } else if !random(&mut rng).is_multiple_of(3) {
            // Mostly the old one is told to stop once the next one is up, and sometimes before.
            for db in dbs {
                next.heard(&format!("open-{db}"), LONG).expect("HANGS: the next process doesn't start");
            }
        }
        std::thread::sleep(Duration::from_millis(100 + random(&mut rng) % 900));
        if let Some(mut old) = before.replace(next) {
            said_ok.extend(stops(&mut old, &mut rng));
            std::thread::sleep(Duration::from_millis(1_500 + random(&mut rng) % 500));
        }
    }
    *world.faults.lock().unwrap() = (0, 0, 0);
    std::thread::sleep(Duration::from_millis(2_500)); // what an old process left behind shows
    said_ok.extend(stops(&mut before.unwrap(), &mut rng));
    let there: std::collections::HashSet<String> = dbs.iter().flat_map(|db| rows(&world, db).into_iter().map(move |id| format!("{db}/{id}"))).collect();
    let lost: Vec<_> = said_ok.iter().filter(|row| !there.contains(*row)).cloned().collect();
    if !lost.is_empty() {
        println!("seed {seed}, faults: {faults}, gone: {lost:?}");
        world.dump();
    }
    (said_ok.len(), lost)
}

/// Told to stop, or just to upload, the process ends some time later. Its writers go on until then.
fn stops(old: &mut Proc, rng: &mut u64) -> Vec<String> {
    let exits = random(rng).is_multiple_of(2);
    // `exit` drains, so an app may leave it to that.
    if exits && random(rng).is_multiple_of(3) {
        old.cmd("flush_all", "", "", "");
    } else {
        old.signal(libc::SIGTERM);
    }
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    std::thread::sleep(Duration::from_millis([0, 50, 600, 2_000][random(rng) as usize % 4]));
    old.cmd(if exits { "exit" } else { "_exit" }, "", "", "");
    old.ends()
}

fn random_rolling_deploys(faults: bool) {
    let number = |name: &str, default| std::env::var(name).map_or(default, |n| n.parse::<u64>().unwrap());
    let (runs, seed) = (number("ROLLING_DEPLOYS", 12), number("ROLLING_SEED", 1));
    let (next, sums) = (AtomicUsize::new(0), Mutex::new((0, Vec::new())));
    std::thread::scope(|s| {
        for _ in 0..12 {
            s.spawn(|| {
                while let n = next.fetch_add(1, SeqCst) as u64
                    && n < runs
                {
                    let (said_ok, lost) = random_deploys(seed + n, faults);
                    let mut sums = sums.lock().unwrap();
                    sums.0 += said_ok;
                    if !lost.is_empty() {
                        sums.1.push((seed + n, lost));
                    }
                }
            });
        }
    });
    let (said_ok, lost) = sums.into_inner().unwrap();
    println!("RESULT random deploys, faults: {faults}: {said_ok} commits said OK in {runs} runs, {} of them lost some", lost.len());
    assert!(lost.is_empty(), "seed, and the commits that said OK and are gone: {lost:?}");
}

#[test]
fn random_deploys_lose_no_commit() {
    random_rolling_deploys(false);
}

/// Requests fail, a third of the claims of the lease get no answer, and uploads can outlast it.
#[test]
fn random_deploys_with_failing_requests_lose_no_commit() {
    random_rolling_deploys(true);
}

/// The old process is killed while its upload is on the way. The new one takes the lease over and writes nothing, so it
/// can't know whether that upload still lands. When it hands the lease on, the third one must learn that, and not say OK
/// before its own upload has landed.
#[test]
fn a_lease_that_is_handed_over_in_doubt_was_not_simply_given() {
    let (world, mut old, mut new) = deploy(no_latency());
    let late = world.gate("old", "litebucket", "put_none", "/ltx/");
    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
    assert!(late.arrived(LONG), "nothing was uploaded");
    old.child.kill().unwrap();
    old.child.wait().unwrap();
    std::thread::sleep(Duration::from_millis(4_300)); // its lease runs out
    new.must("app0", "claim", "PRAGMA busy_timeout = 20000; BEGIN IMMEDIATE; ROLLBACK");
    let mut third = Proc::start(&world, "third");
    third.ask("open", "app", "open", "3");
    let uploads = world.gate("third", "", "put_none", "/ltx/");
    third.cmd("sql", "app0", "c", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
    assert!(uploads.arrived(LONG), "the third process never uploads");
    let early = third.heard("c", Duration::from_millis(500)).is_some();
    late.open();
    std::thread::sleep(Duration::from_millis(200));
    uploads.open();
    let c = third.heard("c", LONG).expect("HANGS: the third INSERT");
    verdict("a lease that is handed over in doubt", &world, Some(&mut new), &mut third, &[("third", 100, c.ok)]);
    assert!(!early, "said OK before its upload had landed");
}
