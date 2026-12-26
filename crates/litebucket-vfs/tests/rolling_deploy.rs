//! A rolling deploy with real processes: the old one is told to stop (SIGTERM) and gives its write lease back, while
//! the new one takes over. The bucket lives in the test. It can hold back single requests, so that a test fixes the
//! order of events. What said OK has to be there in the end.
//!
//! More random deploys: `ROLLING_DEPLOYS=240 ROLLING_SEED=1000 cargo test --test rolling_deploy random -- --nocapture`

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, begin_shutdown_drain};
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
            let _open = g.cv.wait_timeout_while(s, Duration::from_secs(40), |s| !s.1).unwrap();
        }
        let wait = (self.latency)(&req);
        let fails = req.who == "old" && req.op == "put_none" && req.key.contains("/ltx/") && {
            let mut left = self.failing_uploads.lock().unwrap();
            let fails = *left > 0;
            *left = left.saturating_sub(1);
            fails
        };
        if fails {
            std::thread::sleep(wait);
            self.note(&format!("{}/{} {} {} -> 503", req.who, req.thread, req.op, req.key));
            return Rep { code: 503, ..Rep::default() };
        }
        std::thread::sleep(wait / 2);
        let rep = self.apply(&req);
        let lock = req.key.ends_with("write_lock.json").then(|| {
            let body = if req.op.starts_with("put") { &req.body } else { &rep.body };
            String::from_utf8_lossy(body).into_owned()
        });
        self.note(&format!("{}/{} {} {} -> {} {}", req.who, req.thread, req.op, req.key, rep.code, lock.unwrap_or_default()));
        std::thread::sleep(wait / 2);
        rep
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
fn options(db: &str, flush_interval_ms: Option<u64>) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new(db);
    opts.flush_interval_ms = flush_interval_ms.unwrap_or(opts.flush_interval_ms);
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

fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "@@ {}", line.replace('\n', " "));
    let _ = out.flush();
}

enum Job {
    Run(String, String),
    /// Insert rows from this id on, one commit each, until the process ends or `stop`. `mode` see `insert_one`.
    Loop(i64, String),
}

fn insert_one(conn: &rusqlite::Connection, id: i64, mode: &str) -> rusqlite::Result<()> {
    let sql = match mode {
        "small" | "sparse" => format!("INSERT INTO t VALUES({id}, 'x')"),
        // Holds the exclusive lock long before its COMMIT.
        "spilled" => format!(
            "BEGIN IMMEDIATE; INSERT INTO t VALUES({id}, randomblob(3000));
             WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 40)
             UPDATE t SET pad = randomblob(3000) WHERE id BETWEEN -60 AND -1; COMMIT"
        ),
        "large" => format!("BEGIN IMMEDIATE; INSERT INTO t VALUES({id}, 'x'); UPDATE big SET pad = randomblob(3500); COMMIT"),
        _ => unreachable!(),
    };
    conn.execute_batch(&sql).inspect_err(|_| {
        let _ = conn.execute_batch("ROLLBACK");
    })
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
                    say(&format!("drained\tOK\t{}\t", started.elapsed().as_millis()));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        })
        .unwrap();
    let store = Remote::new(&addr, &who);
    static STOP: AtomicBool = AtomicBool::new(false);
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
                let db = S3SqliteDb::open_with_store(store.clone(), options(&on, numbers.next())).unwrap();
                for n in 0..connections {
                    let conn = db.open_pooled_conn().unwrap();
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
                                    Job::Loop(from, mode) => {
                                        let mut id = from;
                                        while !STOP.load(SeqCst) {
                                            let started = Instant::now();
                                            match insert_one(&conn, id, &mode) {
                                                Ok(()) => say(&format!("+{id}\tOK\t{}\t", started.elapsed().as_millis())),
                                                Err(e) => say(&format!("+{id}\tERR\t{}\t{e}", started.elapsed().as_millis())),
                                            }
                                            id += 1;
                                            std::thread::sleep(Duration::from_millis(match mode.as_str() { "small" => 4, "sparse" => 60, _ => 25 }));
                                        }
                                        say(&format!("stopped{from}\tOK\t0\t"));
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
            "loop" => conns[&on].send(Job::Loop(tag.parse().unwrap(), rest)).unwrap(),
            "stop" => STOP.store(true, SeqCst),
            "exit" => std::process::exit(0),
            _ => panic!("{line}"),
        }
    }
    std::process::exit(0);
}

// ---------------------------------------------------------------- driving a process

#[derive(Clone, Debug)]
struct Said {
    ok: bool,
    ms: u64,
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
}

const LONG: Duration = Duration::from_secs(25);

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
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                let Some((_, line)) = line.split_once("@@ ") else { continue };
                w.note(&format!("{who} SAYS {}", line.replace('\t', " ")));
                let p: Vec<_> = line.splitn(4, '\t').collect();
                let said = Said { ok: p[1] == "OK", ms: p[2].parse().unwrap(), text: p[3].into() };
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
        Proc { who, child, stdin, heard, stderr, world: Arc::clone(world) }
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
    fn signal(&self, sig: libc::c_int) {
        self.world.note(&format!("{} GETS SIGNAL {sig}", self.who));
        unsafe { libc::kill(self.child.id() as libc::pid_t, sig) };
    }
    fn term(&self) -> Said {
        self.signal(libc::SIGTERM);
        self.heard("drained", LONG).expect("HANGS: the shutdown doesn't end")
    }
    fn kill(&mut self) {
        self.signal(libc::SIGKILL);
        let _ = self.child.wait();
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

/// The old process looks at the lease every 200 ms. It has seen that the new one asks for it when the signal comes.
fn stop_during_the_check(world: &World, old: &Proc) {
    assert!(world.until(LONG, || world.lock("app").contains("\"yield_to\":\"")), "{}", world.lock("app"));
    std::thread::sleep(Duration::from_millis(350));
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

/// A commit that said OK waits, and the new process has asked for the lease. The shutdown's upload fails, and a
/// handover is next in line with the same commit. The shutdown must leave the lease to it, and not to the new process.
/// `handover_fails`: how many of its uploads fail as well. `exits`: the old process ends right after the shutdown.
fn the_shutdowns_upload_fails_during_a_handover(name: &str, handover_fails: usize, exits: bool) {
    let (world, mut old, mut new) = deploy_with(no_latency(), "3 0"); // it doesn't upload by itself
    old.must("app0", "a", "INSERT INTO t VALUES(50, NULL)");
    *world.failing_uploads.lock().unwrap() = handover_fails + 1;
    let shutdowns = world.gate("old", "sigterm", "put_none", "/ltx/");
    old.signal(libc::SIGTERM);
    assert!(shutdowns.arrived(LONG));
    let handovers = world.gate("old", "litebucket-bg", "put_none", "/ltx/");
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
    assert!(world.until(LONG, || world.lock("app").contains("\"yield_to\":\"")), "{}", world.lock("app"));
    std::thread::sleep(Duration::from_millis(500)); // the old process looks every 200 ms
    shutdowns.open();
    old.heard("drained", LONG).expect("HANGS: the shutdown");
    assert!(handovers.arrived(LONG), "no handover");
    if exits {
        old.cmd("exit", "", "", "");
    }
    std::thread::sleep(Duration::from_millis(400)); // it takes that long
    handovers.open();
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    if exits {
        assert!(world.until(LONG, || matches!(old.child.try_wait(), Ok(Some(_)))), "HANGS: the old process doesn't end");
    }
    verdict(name, &world, (!exits).then_some(&mut old), &mut new, &[("old", 50, true), ("new", 100, b.ok)]);
}

#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_that_uploads() {
    the_shutdowns_upload_fails_during_a_handover("the shutdown's upload fails during a handover", 0, false);
}

#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_that_uploads_and_the_process_exits() {
    the_shutdowns_upload_fails_during_a_handover("the same, and the process exits", 0, true);
}

/// Nobody has given the lease back then. The next check tries again.
#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_whose_uploads_fail_too() {
    the_shutdowns_upload_fails_during_a_handover("the handover's uploads fail too", 2, false);
}

/// The handover doesn't upload yet, it waits for a transaction. The commit that waits needs the lease all the same.
#[test]
fn a_shutdown_leaves_the_lease_to_a_handover_that_waits_for_a_transaction() {
    let (world, mut old, mut new) = deploy(no_latency());
    *world.failing_uploads.lock().unwrap() = usize::MAX;
    old.must("app1", "a", "INSERT INTO t VALUES(49, NULL)");
    old.must("app0", "begin", OPEN);
    new.cmd("sql", "app0", "b", "PRAGMA busy_timeout = 20000; INSERT INTO t VALUES(100, NULL)");
    stop_during_the_check(&world, &old);
    std::thread::sleep(Duration::from_millis(100));
    *world.failing_uploads.lock().unwrap() = 0;
    old.must("app0", "rollback", "ROLLBACK");
    let b = new.heard("b", LONG).expect("HANGS: new INSERT");
    verdict("a handover waits for a transaction", &world, Some(&mut old), &mut new, &[("old", 49, true), ("new", 100, b.ok)]);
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

fn rolling_deploys(name: &str, modes: [&'static str; 3], rounds: usize, new_waits_for_the_end: bool) {
    let offset: usize = std::env::var("ROLLING_SEED").ok().map_or(0, |s| s.parse().unwrap());
    let next = AtomicUsize::new(0);
    let sums = Mutex::new((0usize, 0usize, 0usize, 0usize, 0usize, 0u64, 0usize));
    std::thread::scope(|s| {
        for _ in 0..10 {
            s.spawn(|| {
                while let n = next.fetch_add(1, SeqCst)
                    && n < rounds
                {
                    let seed = AtomicUsize::new((n + offset) * 7_919 + 13);
                    let latency: Latency = Box::new(move |r| {
                        let mut x = seed.fetch_add(0x9E37_79B9, SeqCst) as u64;
                        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                        x ^= x >> 31;
                        let slow = if x % 100 < 4 { 150 + (x >> 8) % 500 } else { 0 };
                        Duration::from_millis(5 + (x >> 20) % 35 + slow + r.body.len() as u64 / 40_000)
                    });
                    let (world, mut old, mut new) = deploy(latency);
                    old.must("app0", "fill", "WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 60) INSERT INTO t SELECT -n, randomblob(3000) FROM i");
                    if modes.contains(&"large") {
                        old.must("app0", "big", "CREATE TABLE big(id INTEGER PRIMARY KEY, pad); WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 4300) INSERT INTO big SELECT n, randomblob(3500) FROM i");
                    }
                    for (c, mode) in modes.iter().enumerate().filter(|(_, m)| !m.is_empty()) {
                        if modes[..c].contains(mode) {
                            old.cmd("sql", &format!("app{c}"), "spill", "PRAGMA cache_size = 2");
                        }
                        old.cmd("loop", &format!("app{c}"), &format!("{}", 100_000 * (c + 1)), mode);
                    }
                    std::thread::sleep(Duration::from_millis(300 + (n as u64 * 37) % 400));
                    let start = |new: &mut Proc| {
                        for c in 0..2 {
                            new.cmd("loop", &format!("app{c}"), &format!("{}", 1_000_000 * (c + 1)), "small");
                        }
                    };
                    if new_waits_for_the_end {
                        old.term();
                        start(&mut new);
                    } else {
                        start(&mut new);
                        std::thread::sleep(Duration::from_millis((n as u64 * 53) % 500));
                        old.signal(libc::SIGTERM);
                    }
                    std::thread::sleep(Duration::from_millis(400 + (n as u64 * 91) % 1_200));
                    old.cmd("exit", "", "", "");
                    world.until(Duration::from_secs(15), || matches!(old.child.try_wait(), Ok(Some(_))));
                    old.kill();
                    std::thread::sleep(Duration::from_millis(1_200));
                    new.cmd("stop", "", "", "");
                    for c in 0..2 {
                        new.heard(&format!("stopped{}", 1_000_000 * (c + 1)), LONG).expect("HANGS: the new process's writer");
                    }
                    let flush = new.ask("sql", "app2", "last-flush", "PRAGMA litebucket_flush");
                    let there: std::collections::HashSet<i64> = rows(&world, "app").into_iter().collect();
                    let acked = |p: &Proc| -> (Vec<i64>, usize, u64) {
                        let h = p.heard.0.lock().unwrap();
                        let mine = h.iter().filter_map(|(k, s)| Some((k.strip_prefix('+')?.parse::<i64>().ok()?, s)));
                        let (ok, err): (Vec<_>, Vec<_>) = mine.partition(|(_, s)| s.ok);
                        let slowest = ok.iter().map(|(_, s)| s.ms).max().unwrap_or(0);
                        (ok.into_iter().map(|(id, _)| id).collect(), err.len(), slowest)
                    };
                    let ((old_ok, old_err, _), (new_ok, new_err, slowest)) = (acked(&old), acked(&new));
                    let lost = |ids: &[i64]| ids.iter().filter(|id| !there.contains(id)).copied().collect::<Vec<_>>();
                    let (lost_old, lost_new) = (lost(&old_ok), lost(&new_ok));
                    if !lost_old.is_empty() || !lost_new.is_empty() {
                        println!("LOST {name} round {n}: old {lost_old:?} new {lost_new:?}; the new process's last flush: ok={} {}", flush.ok, flush.text);
                        if sums.lock().unwrap().6 == 0 {
                            world.dump();
                        }
                    }
                    let mut s = sums.lock().unwrap();
                    s.0 += old_ok.len();
                    s.1 += new_ok.len();
                    s.2 += lost_old.len();
                    s.3 += lost_new.len();
                    s.4 += old_err + new_err;
                    s.5 = s.5.max(slowest);
                    s.6 += usize::from(!lost_old.is_empty() || !lost_new.is_empty());
                }
            });
        }
    });
    let s = sums.lock().unwrap();
    println!(
        "RESULT {name}: {rounds} rolling deploys, {} commits by old and {} by new said OK, lost {} of old and {} of new, in {} deploys; {} errors; slowest OK of new {} ms",
        s.0, s.1, s.2, s.3, s.6, s.4, s.5
    );
    assert_eq!(s.2 + s.3, 0, "{name}");
}

/// Requests take 5 to 40 ms, and 4 of 100 take 150 to 650 ms longer. The old process writes until the end, and the new
/// one starts to write before the signal, or right after the shutdown.
#[test]
fn random_rolling_deploys() {
    let rounds = std::env::var("ROLLING_DEPLOYS").map_or(10, |n| n.parse().unwrap());
    let only = std::env::var("ROLLING_ONLY").unwrap_or_default();
    for (name, modes, new_waits_for_the_end) in [
        ("small", ["small", "small", "small"], false),
        ("spilled", ["spilled", "small", "spilled"], false),
        ("large", ["large", "small", "small"], false),
        ("after the shutdown", ["small", "small", "small"], true),
        ("after the shutdown, one slow writer", ["sparse", "", ""], true),
    ] {
        if only.is_empty() || only == name {
            rolling_deploys(name, modes, rounds, new_waits_for_the_end);
        }
    }
}
