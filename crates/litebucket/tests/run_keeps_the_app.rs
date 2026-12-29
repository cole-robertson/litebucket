//! `litebucket run`: its `lease.json` decides whose turn it is in a deploy, and nothing else. A bucket that doesn't answer never ends the app,
//! and never holds up SIGTERM. The app's database protects itself with its own write lease.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use litebucket_vfs::register_uri_vfs;
use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

const OPEN: u8 = 0;
/// Nobody ever gets an answer, also not afterwards.
const SILENT: u8 = 1;
const REFUSED: u8 = 2;
/// 2 s per request: one there, and one back.
const SLOW: u8 = 3;

/// The way from one server to the bucket.
struct Way {
    is: Arc<AtomicU8>,
    open: Arc<Mutex<Vec<TcpStream>>>,
    url: String,
}

impl Way {
    fn to(bucket: &str) -> Self {
        let door = TcpListener::bind("127.0.0.1:0").unwrap();
        let (bucket, url) = (bucket.trim_start_matches("http://").to_string(), format!("http://{}", door.local_addr().unwrap()));
        let way = Self { is: Arc::default(), open: Arc::default(), url };
        let (is, open) = (Arc::clone(&way.is), Arc::clone(&way.open));
        std::thread::spawn(move || {
            for here in door.incoming().flatten() {
                if is.load(Ordering::SeqCst) == REFUSED {
                    continue; // closes it
                }
                let there = TcpStream::connect(&bucket).unwrap();
                for s in [&here, &there] {
                    s.set_nodelay(true).unwrap();
                    open.lock().unwrap().push(s.try_clone().unwrap());
                }
                let back = (there.try_clone().unwrap(), here.try_clone().unwrap());
                for (mut from, mut to) in [(here, there), back] {
                    let (is, (sent, arrives)) = (Arc::clone(&is), mpsc::channel());
                    std::thread::spawn(move || {
                        let mut bytes = [0; 65536];
                        while let Ok(n @ 1..) = from.read(&mut bytes) {
                            let wait = match is.load(Ordering::SeqCst) {
                                OPEN => 0,
                                SLOW => 1,
                                _ => 600,
                            };
                            let _ = sent.send((Instant::now() + Duration::from_secs(wait), bytes[..n].to_vec()));
                        }
                    });
                    std::thread::spawn(move || {
                        for (at, bytes) in arrives {
                            std::thread::sleep(at.saturating_duration_since(Instant::now()));
                            if to.write_all(&bytes).is_err() {
                                break;
                            }
                        }
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
            }
        });
        way
    }

    fn becomes(&self, now: u8) {
        self.is.store(now, Ordering::SeqCst);
        if now == REFUSED {
            self.open.lock().unwrap().drain(..).for_each(|s| drop(s.shutdown(Shutdown::Both)));
        }
    }
}

struct Lab {
    objects: small_s3::Objects,
    bucket: Vec<(&'static str, String)>,
    dir: PathBuf,
}

/// It writes what happens to it into its file. SIGTERM ends it after a moment, as an app that finishes its requests.
const APP: &str = r#"trap 'echo "$W asked" >> "$F"; sleep 0.3; echo "$W ended" >> "$F"; exit 0' TERM; echo "$W began" >> "$F"; while :; do sleep 0.05; done"#;

impl Lab {
    fn new() -> Self {
        let (objects, bucket) = small_s3::start();
        let dir = std::env::temp_dir().join(format!("lb-run-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        Self { objects, bucket, dir }
    }

    fn way(&self) -> Way {
        Way::to(&self.bucket.iter().find(|(name, _)| *name == "AWS_ENDPOINT_URL").unwrap().1)
    }

    fn server(&self, name: &str, way: &Way, app: &str, more: &[(&str, &str)]) -> Server {
        let mut run = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        run.args(["run", "--", "sh", "-c", app]).envs(self.bucket.iter().cloned()).env("AWS_ENDPOINT_URL", &way.url);
        for name in ["DATABASE_URL", "LITEBUCKET_WRITE_LEASE", "LITEBUCKET_SHARED_POOL", "LITEBUCKET_SYNC_MODE", "LITEBUCKET_LEASE", "MIGRATE_CMD"] {
            run.env_remove(name);
        }
        let said = std::fs::File::create(self.dir.join(format!("{name}.err"))).unwrap();
        run.env("LITEBUCKET_PREFIX", "shop/main").env("NODE_ID", name).env("W", name).env("F", self.dir.join("events")).envs(more.iter().copied());
        Server { run: run.stdout(Stdio::null()).stderr(said).spawn().unwrap(), err: self.dir.join(format!("{name}.err")) }
    }

    /// How to start [`a_real_app`] from a shell.
    fn real() -> String {
        format!("REAL_APP=1 '{}' --exact a_real_app --nocapture", std::env::current_exe().unwrap().display())
    }

    /// Every row that said OK to one of these is in the bucket.
    fn nothing_is_lost(&self, names: &[&str]) {
        let copy = self.dir.join("copy.db");
        let mut pull = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        let out = pull.args(["pull", "--prefix", "shop/main", "-o"]).arg(&copy).envs(self.bucket.iter().cloned()).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let db = Connection::open(&copy).unwrap();
        let there: Vec<String> = db.prepare("SELECT name FROM rows").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        let events = self.events();
        let missing: Vec<_> = events.lines().filter_map(|l| l.strip_suffix(" OK")).filter(|row| !there.iter().any(|t| t == row)).collect();
        assert!(!missing.iter().any(|row| names.iter().any(|name| row.starts_with(name))), "missing: {missing:?} of {}", events.lines().count());
    }

    fn events(&self) -> String {
        std::fs::read_to_string(self.dir.join("events")).unwrap_or_default()
    }

    fn wait_for(&self, event: &str, most: u64) {
        let began = Instant::now();
        while !self.events().lines().any(|l| l == event) {
            assert!(began.elapsed() < Duration::from_secs(most), "no {event:?} within {most} s: {:?}", self.events());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn put(&self, key: &str, body: serde_json::Value) {
        let etag = format!("\"{}\"", uuid::Uuid::new_v4().simple());
        self.objects.lock().unwrap().insert(format!("bucket/shop/main/{key}"), (body.to_string().into_bytes(), etag));
    }

    fn lease(&self) -> serde_json::Value {
        serde_json::from_slice(&self.objects.lock().unwrap()["bucket/shop/main/lease.json"].0).unwrap()
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Server {
    run: Child,
    err: PathBuf,
}

impl Server {
    fn asked_to_end(&self) {
        unsafe { libc::kill(self.run.id() as i32, libc::SIGTERM) };
    }

    /// Its exit code.
    fn ends_within(&mut self, most: u64) -> Option<i32> {
        let began = Instant::now();
        loop {
            if let Some(status) = self.run.try_wait().unwrap() {
                return status.code();
            }
            assert!(began.elapsed() < Duration::from_secs(most), "it goes on after {most} s: {}", self.said());
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn said(&self) -> String {
        std::fs::read_to_string(&self.err).unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // The apps have process groups of their own, and end when `run` does it.
        self.asked_to_end();
        std::thread::sleep(Duration::from_millis(500));
        let _ = self.run.kill();
        let _ = self.run.wait();
    }
}

/// Waits until this app has begun: it writes `<name> <pid> pid` into the events.
fn pid(lab: &Lab, name: &str) -> i32 {
    let began = Instant::now();
    loop {
        let events = lab.events();
        if let Some(line) = events.lines().find(|l| l.starts_with(name) && l.ends_with(" pid")) {
            return line.split(' ').nth(1).unwrap().parse().unwrap();
        }
        assert!(began.elapsed() < Duration::from_secs(10), "{name}: {events}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn lives(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

/// Runs as a process of its own: saves a row every 50 ms and writes down which said OK. After SIGTERM, it uploads the rest and ends.
#[test]
fn a_real_app() {
    static ASKED: AtomicBool = AtomicBool::new(false);
    extern "C" fn asked(_: libc::c_int) {
        ASKED.store(true, Ordering::SeqCst);
    }
    if std::env::var_os("REAL_APP").is_none() {
        return;
    }
    let asked: extern "C" fn(libc::c_int) = asked;
    unsafe { libc::signal(libc::SIGTERM, asked as libc::sighandler_t) };
    let mut events = std::fs::OpenOptions::new().create(true).append(true).open(std::env::var("F").unwrap()).unwrap();
    let mut note = |what: String| events.write_all(format!("{what}\n").as_bytes()).unwrap();
    let name = std::env::var("W").unwrap();
    note(format!("{name} {} pid", std::process::id()));
    register_uri_vfs();
    let db = Connection::open("file:shop/main?vfs=litebucket&sync=batched&write_lease=1").unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute_batch("CREATE TABLE IF NOT EXISTS rows (name TEXT)").unwrap();
    for n in 1.. {
        if ASKED.load(Ordering::SeqCst) {
            break;
        }
        let row = format!("{name} {n}");
        if db.execute("INSERT INTO rows VALUES (?1)", [&row]).is_ok() {
            note(format!("{row} OK"));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    db.execute_batch("PRAGMA litebucket_flush").unwrap();
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

#[test]
fn an_outage_does_not_end_the_app() {
    for fault in [REFUSED, SILENT] {
        let lab = Lab::new();
        let way = lab.way();
        let mut server = lab.server("a", &way, APP, &[]);
        lab.wait_for("a began", 10);
        way.becomes(fault);
        std::thread::sleep(Duration::from_secs(8)); // the lease is over after 2.5 s, a request without an answer after 5
        assert_eq!(lab.events(), "a began\n", "{fault}: {}", server.said());
        way.becomes(OPEN);
        let (began, before) = (Instant::now(), lab.lease()["expires_at_ms"].as_i64());
        while lab.lease()["expires_at_ms"].as_i64() == before {
            assert!(began.elapsed() < Duration::from_secs(15), "{fault}: never renewed again: {}", server.said());
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(server.said().matches("can't renew `lease.json`").count(), 1, "once for the whole outage: {}", server.said());
        server.asked_to_end();
        assert_eq!(server.ends_within(5), Some(0));
        assert_eq!(lab.events(), "a began\na asked\na ended\n");
        assert_eq!(lab.lease()["state"], "released");
    }
}

#[test]
fn sigterm_gets_through_while_a_request_hangs() {
    let lab = Lab::new();
    let way = lab.way();
    let mut server = lab.server("a", &way, APP, &[]);
    lab.wait_for("a began", 10);
    way.becomes(SILENT);
    std::thread::sleep(Duration::from_millis(1_500));
    server.asked_to_end();
    lab.wait_for("a asked", 1);
    assert_eq!(server.ends_within(5), Some(0));
    assert_eq!(lab.events(), "a began\na asked\na ended\n");
}

#[test]
fn sigterm_gets_through_before_the_app_runs() {
    // While MIGRATE_CMD runs: that one hears of it, and the app never begins.
    let lab = Lab::new();
    let way = lab.way();
    let mut server = lab.server("a", &way, APP, &[("MIGRATE_CMD", &APP.replace("$W", "migration"))]);
    lab.wait_for("migration began", 10);
    way.becomes(SILENT);
    server.asked_to_end();
    assert_eq!(server.ends_within(5), Some(143));
    assert_eq!(lab.events(), "migration began\nmigration asked\nmigration ended\n");
    // While it asks for the bucket, and while it waits for another server.
    for fault in [SILENT, OPEN] {
        let lab = Lab::new();
        let way = lab.way();
        way.becomes(fault);
        lab.put("lease.json", serde_json::json!({"holder_id": "b", "epoch": 1, "state": "active", "yield_requested_by": null, "final_txid": null, "expires_at_ms": now_ms() + 60_000, "updated_at_ms": 0}));
        let mut server = lab.server("a", &way, APP, &[]);
        std::thread::sleep(Duration::from_millis(700));
        server.asked_to_end();
        assert_eq!(server.ends_within(1), Some(143));
        assert_eq!(lab.events(), "");
    }
}

#[test]
fn in_a_deploy_the_new_server_waits_until_the_old_app_has_ended() {
    let lab = Lab::new();
    let (one, two) = (lab.way(), lab.way());
    let mut old = lab.server("a", &one, APP, &[]);
    lab.wait_for("a began", 10);
    let mut new = lab.server("b", &two, APP, &[("MIGRATE_CMD", "echo migrated >> \"$F\"")]);
    lab.wait_for("b began", 10);
    assert_eq!(lab.events(), "a began\na asked\na ended\nmigrated\nb began\n");
    assert_eq!(old.ends_within(3), Some(0), "{}", old.said());
    new.asked_to_end();
    assert_eq!(new.ends_within(5), Some(0));
}

/// The old server is cut off. The new one can't end its app, but it can wait until that one can't write.
#[test]
fn a_new_server_begins_once_the_old_app_cannot_write() {
    let lab = Lab::new();
    let (one, two) = (lab.way(), lab.way());
    let mut old = lab.server("a", &one, APP, &[]);
    lab.wait_for("a began", 10);
    one.becomes(REFUSED);
    // The app of `a` still renews the lease of the database for 4 s, and 3 s later it's over.
    let held = |until: i64| lab.put("write_lock.json", serde_json::json!({"owner": "lv-a", "epoch": 1, "expires_at_ms": until}));
    held(now_ms() + 3_000);
    let new = lab.server("b", &two, APP, &[("MIGRATE_CMD", "echo migrated >> \"$F\"")]);
    let mut over = 0;
    for _ in 0..4 {
        std::thread::sleep(Duration::from_secs(1));
        over = now_ms() + 3_000;
        held(over);
    }
    assert_eq!(lab.events(), "a began\n", "it goes on being renewed, so the old app can write: {}", new.said());
    // With 2 s per request, a renewal comes when the lease is over already.
    std::thread::sleep(Duration::from_millis((over - now_ms()) as u64 + 1_500));
    assert_eq!(lab.events(), "a began\n", "the old app may only be slow: {}", new.said());
    over = now_ms() + 3_000;
    held(over);
    lab.wait_for("migrated", 7);
    assert!(now_ms() >= over + 2_000, "{} ms too early", over + 2_000 - now_ms());
    lab.wait_for("b began", 2);
    // The old one finds its way back, and hears that somebody else has its place. Its app is asked, not killed.
    assert_eq!(lab.events(), "a began\nmigrated\nb began\n");
    one.becomes(OPEN);
    assert_eq!(old.ends_within(12), Some(75), "{}", old.said());
    assert!(lab.events().ends_with("a asked\na ended\n"), "{}", lab.events());
    assert_eq!(lab.lease()["holder_id"], "b");
}

/// The app of the old server has ended. So whoever renews the lease of the database is somebody else, and hands it over if somebody asks.
#[test]
fn a_worker_next_door_does_not_hold_up_a_deploy() {
    let lab = Lab::new();
    let way = lab.way();
    let mut old = lab.server("a", &way, APP, &[]);
    lab.wait_for("a began", 10);
    old.asked_to_end();
    assert_eq!(old.ends_within(5), Some(0));
    let began = Instant::now();
    let held = || lab.put("write_lock.json", serde_json::json!({"owner": "lv-worker", "epoch": 1, "expires_at_ms": now_ms() + 4_000}));
    held();
    let new = lab.server("b", &way, APP, &[("MIGRATE_CMD", "echo migrated >> \"$F\"")]);
    while !lab.events().contains("b began") {
        assert!(began.elapsed() < Duration::from_secs(5), "{}", new.said());
        std::thread::sleep(Duration::from_millis(500));
        held();
    }
}

#[test]
fn the_app_gets_the_write_lease_of_its_database() {
    let show = r#"echo "$LITEBUCKET_WRITE_LEASE $LITEBUCKET_SHARED_POOL $DATABASE_URL" >> "$F""#;
    let run = |more: &[(&str, &str)]| {
        let lab = Lab::new();
        let mut server = lab.server("a", &lab.way(), show, more);
        assert_eq!(server.ends_within(10), Some(0));
        (lab.events(), server.said())
    };
    let off = "turns the database's write lease off";
    for sync in ["batched", "strict"] {
        let (got, said) = run(&[("LITEBUCKET_SYNC_MODE", sync)]);
        assert_eq!(got, format!("1 1 litebucket://shop/main?sync={sync}\n"));
        assert!(!said.contains(off), "{said}");
    }
    // What somebody has set stays, and `run` says what it costs.
    let (got, said) = run(&[("LITEBUCKET_WRITE_LEASE", "0"), ("LITEBUCKET_SHARED_POOL", "0")]);
    assert_eq!(got, "0 0 litebucket://shop/main?sync=batched\n");
    assert!(said.contains(&format!("LITEBUCKET_WRITE_LEASE {off} (`0`)")), "{said}");
    let (got, said) = run(&[("DATABASE_URL", "litebucket://shop/main?sync=batched&write_lease=0")]);
    assert_eq!(got, "1 1 litebucket://shop/main?sync=batched&write_lease=0\n");
    assert!(said.contains(&format!("DATABASE_URL {off} (`0`)")), "{said}");
    let (_, said) = run(&[("LITEBUCKET_WRITE_LEASE", "yes"), ("DATABASE_URL", "litebucket://shop/main?write_lease=1")]);
    assert!(!said.contains(off), "{said}");
    // Without a lease of its own, `run` changes nothing.
    let (got, _) = run(&[("LITEBUCKET_LEASE", "0")]);
    assert_eq!(got, "  litebucket://shop/main?sync=strict\n");
}

/// `sh -c "migrate && server"`: SIGTERM ends the shell at once, while the server behind it still uploads. In a container, nobody outlives
/// `run`. The bucket has just become slow, so commits that said OK still wait, and the last of them arrives 9 s later.
#[test]
fn behind_a_shell_the_app_has_its_time_to_upload() {
    let lab = Lab::new();
    let way = lab.way();
    let mut server = lab.server("a", &way, &format!("{}; true", Lab::real()), &[]);
    lab.wait_for("a 20 OK", 20);
    way.becomes(SLOW);
    std::thread::sleep(Duration::from_secs(1));
    let began = Instant::now();
    server.asked_to_end();
    assert_eq!(server.ends_within(10), Some(0));
    unsafe { libc::kill(pid(&lab, "a"), libc::SIGKILL) };
    assert!(began.elapsed() < Duration::from_millis(9_900), "Docker kills everything after 10 s: {:?}", began.elapsed());
    lab.nothing_is_lost(&["a"]);
}

/// SIGTERM simply ends many small programs, so nobody gives the lease of the database back. But `run` has seen the app end, so it isn't slow.
#[test]
fn after_an_ordinary_deploy_nobody_waits_longer_than_the_lease() {
    let lab = Lab::new();
    lab.put("lease.json", serde_json::json!({"holder_id": "old", "epoch": 5, "state": "released", "expires_at_ms": 0, "updated_at_ms": 0}));
    let over = now_ms() + 2_000;
    lab.put("write_lock.json", serde_json::json!({"owner": "lv-old", "epoch": 1, "expires_at_ms": over}));
    let new = lab.server("b", &lab.way(), APP, &[]);
    lab.wait_for("b began", 10);
    let late = now_ms() - over;
    assert!((0..1_500).contains(&late), "{late} ms after it: {}", new.said());
}

/// The server is killed while its app has the lease. Once that is over, a worker takes it. That isn't the old app, so nobody waits for it.
#[test]
fn after_a_crash_a_worker_can_take_the_lease_before_the_new_server() {
    let lab = Lab::new();
    let held = |owner: &str, epoch: u64, until: i64| lab.put("write_lock.json", serde_json::json!({"owner": owner, "epoch": epoch, "expires_at_ms": until}));
    lab.put("lease.json", serde_json::json!({"holder_id": "old", "epoch": 5, "state": "active", "expires_at_ms": now_ms() - 1, "updated_at_ms": 0}));
    let over = now_ms() + 1_500;
    held("lv-old", 1, over);
    let new = lab.server("b", &lab.way(), APP, &[]);
    // As long as it isn't over, somebody else can only have it from the old app itself, and that lives then.
    std::thread::sleep(Duration::from_millis(700));
    held("lv-old-too", 2, over + 1_000);
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(lab.events(), "", "{}", new.said());
    std::thread::sleep(Duration::from_millis((over + 1_500 - now_ms()) as u64));
    held("lv-worker", 3, now_ms() + 4_000);
    lab.wait_for("b began", 2);
}

/// The server is killed, and a worker next to it goes on writing. So the lease of the database is never over.
#[test]
fn after_a_crash_a_worker_next_door_does_not_hold_up_the_new_server_for_long() {
    let lab = Lab::new();
    let way = lab.way();
    let mut old = lab.server("a", &way, COUNTS, &[]); // it doesn't write, so the worker has the lease
    let app = pid(&lab, "a");
    let mut worker = Command::new("sh");
    worker.args(["-c", &format!("exec env {}", Lab::real())]).envs(lab.bucket.iter().cloned()).env("W", "w").env("F", lab.dir.join("events"));
    let mut worker = worker.stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
    lab.wait_for("w 5 OK", 20);
    old.run.kill().unwrap();
    unsafe { libc::kill(app, libc::SIGKILL) };
    let began = Instant::now();
    let mut new = lab.server("b", &way, &format!("exec env {}", Lab::real()), &[]);
    lab.wait_for("b 5 OK", 25);
    // Not at once either: it could be the old app, which its `run` is just ending.
    assert!(began.elapsed() > Duration::from_secs(15), "{:?}: {}", began.elapsed(), new.said());
    new.asked_to_end();
    unsafe { libc::kill(worker.id() as i32, libc::SIGTERM) };
    assert_eq!(new.ends_within(10), Some(0), "{}", new.said());
    assert!(worker.wait().unwrap().success());
    lab.nothing_is_lost(&["b", "w"]);
}

/// It counts how often it is asked, and ends a second after the first time.
const COUNTS: &str = r#"trap 'echo "$W asked" >> "$F"; n=1' TERM; echo "$W $$ pid" >> "$F"; while [ -z "$n" ]; do sleep 0.05; done; for i in 1 2 3 4 5 6 7 8 9 10; do sleep 0.1; done; echo "$W ended" >> "$F""#;
const NEVER_ENDS: &str = r#"trap 'echo "$W asked" >> "$F"' TERM; echo "$W $$ pid" >> "$F"; while :; do sleep 0.05; done"#;

#[test]
fn everything_that_the_app_has_started_is_asked_once_and_ends_with_it() {
    let mut cases = vec![("sh -c \"$A\"", COUNTS), ("sh -c \"$A\"; true", COUNTS), ("sh -c \"$A\"", NEVER_ENDS), ("sh -c \"$A\"; true", NEVER_ENDS)];
    if cfg!(target_os = "linux") {
        // These aren't in the group of the app: a session of its own, the same behind another shell, and a group of its own.
        cases.extend([("setsid sh -c \"$A\" & wait", COUNTS), ("setsid sh -c 'sh -c \"$A\"; true' & wait", COUNTS), ("setsid sh -c \"$A\" & wait", NEVER_ENDS)]);
        cases.push(("set -m; sh -c \"$A\" & wait", COUNTS));
    }
    std::thread::scope(|s| {
        for (how, app) in cases {
            s.spawn(move || {
                let lab = Lab::new();
                let mut server = lab.server("a", &lab.way(), how, &[("A", app)]);
                let (pid, asked) = (pid(&lab, "a"), Instant::now());
                server.asked_to_end();
                assert_eq!(server.ends_within(10), Some(0), "{how}");
                let (took, events) = (asked.elapsed(), lab.events());
                assert_eq!(events.matches("a asked").count(), 1, "{how}: {events}");
                assert_eq!(events.contains("a ended"), app == COUNTS, "{how}: {events}");
                assert_eq!(took > Duration::from_secs(9), app == NEVER_ENDS, "{how}: {took:?}");
                std::thread::sleep(Duration::from_millis(100));
                assert!(!lives(pid), "{how}: it still runs");
                assert_eq!(lab.lease()["state"], "released", "{how}");
            });
        }
    });
}

/// `run -- sh -c "worker & server"`, and the server crashes: the worker may still be uploading.
#[test]
fn if_the_app_ends_by_itself_the_rest_of_it_has_its_time_too() {
    let lab = Lab::new();
    let crashes = r#"sh -c "$A" & while ! [ -s "$F" ]; do sleep 0.05; done; exit 3"#;
    let mut server = lab.server("a", &lab.way(), crashes, &[("A", COUNTS)]);
    assert_eq!(server.ends_within(10), Some(3), "{}", server.said());
    let events = lab.events();
    assert!(events.matches("a asked").count() == 1 && events.contains("a ended"), "{events}");
    assert_eq!(lab.lease()["state"], "released");
}

/// `nginx & exec litebucket run -- server`: nginx isn't ours. It is still needed while the server finishes its requests.
#[test]
fn whoever_was_there_before_us_is_left_alone() {
    std::thread::scope(|s| {
        for app in [COUNTS, NEVER_ENDS] {
            s.spawn(move || {
                let lab = Lab::new();
                let mut run = Command::new("sh");
                let script = format!("W=other sh -c '{}' & exec \"$RUN\" run -- sh -c \"$A\"", NEVER_ENDS.replace('\'', "'\\''"));
                run.args(["-c", &script]).envs(lab.bucket.iter().cloned()).env("RUN", env!("CARGO_BIN_EXE_litebucket")).env("A", app);
                run.env("LITEBUCKET_PREFIX", "shop/main").env("W", "a").env("F", lab.dir.join("events")).env_remove("DATABASE_URL");
                let err = lab.dir.join("a.err");
                let mut server = Server { run: run.stdout(Stdio::null()).stderr(std::fs::File::create(&err).unwrap()).spawn().unwrap(), err };
                let (_, other) = (pid(&lab, "a"), pid(&lab, "other"));
                server.asked_to_end();
                assert_eq!(server.ends_within(10), Some(0), "{}", server.said());
                let (events, alive) = (lab.events(), lives(other));
                unsafe { libc::kill(other, libc::SIGKILL) };
                assert!(alive && !events.contains("other asked"), "{events}");
            });
        }
    });
}

/// Without a network, looking up the bucket's name can take longer than Docker waits.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[test]
fn a_lookup_that_hangs_does_not_hold_up_the_end() {
    let lab = Lab::new();
    let way = lab.way();
    let (source, library, gone) = (lab.dir.join("names.c"), lab.dir.join("names.so"), lab.dir.join("gone"));
    let names = r#"#define _GNU_SOURCE
#include <dlfcn.h>
#include <netdb.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
int getaddrinfo(const char *name, const char *port, const struct addrinfo *how, struct addrinfo **out) {
    int (*real)(const char *, const char *, const struct addrinfo *, struct addrinfo **) = dlsym(RTLD_NEXT, "getaddrinfo");
    if (!name || strcmp(name, "bucket.test")) return real(name, port, how, out);
    if (!access(getenv("GONE"), F_OK)) { sleep(30); return EAI_AGAIN; }
    return real("127.0.0.1", port, how, out);
}"#;
    std::fs::write(&source, names).unwrap();
    assert!(Command::new("cc").args(["-shared", "-fPIC", "-o"]).arg(&library).arg(&source).arg("-ldl").status().unwrap().success());
    let named = Way { url: way.url.replace("127.0.0.1", "bucket.test"), is: Arc::clone(&way.is), open: Arc::clone(&way.open) };
    let more = [("LD_PRELOAD", library.to_str().unwrap()), ("GONE", gone.to_str().unwrap())];
    let mut server = lab.server("a", &named, APP, &more);
    lab.wait_for("a began", 10);
    std::fs::write(&gone, "").unwrap();
    way.becomes(REFUSED);
    std::thread::sleep(Duration::from_secs(2));
    server.asked_to_end();
    assert_eq!(server.ends_within(6), Some(0), "{}", server.said());
    assert_eq!(lab.events(), "a began\na asked\na ended\n");
}

#[test]
fn a_lost_lease_file_is_made_again() {
    let lab = Lab::new();
    let _server = lab.server("a", &lab.way(), APP, &[]);
    lab.wait_for("a began", 10);
    lab.objects.lock().unwrap().remove("bucket/shop/main/lease.json").unwrap();
    let began = Instant::now();
    while !lab.objects.lock().unwrap().contains_key("bucket/shop/main/lease.json") {
        assert!(began.elapsed() < Duration::from_secs(5), "the next server wouldn't ask this one to end");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!((&lab.lease()["holder_id"], &lab.lease()["state"]), (&"a".into(), &"active".into()));
}

#[test]
fn whoever_does_not_get_as_far_as_the_app_gives_the_turn_back() {
    // The migration fails.
    let lab = Lab::new();
    let mut server = lab.server("a", &lab.way(), APP, &[("MIGRATE_CMD", "exit 3")]);
    assert_eq!(server.ends_within(10), Some(1));
    assert_eq!((lab.events().as_str(), &lab.lease()["state"]), ("", &"released".into()), "{}", server.said());
    // SIGTERM while it waits for the old app.
    lab.put("lease.json", serde_json::json!({"holder_id": "old", "epoch": 5, "state": "active", "expires_at_ms": now_ms() - 1, "updated_at_ms": 0}));
    lab.put("write_lock.json", serde_json::json!({"owner": "lv-old", "epoch": 1, "expires_at_ms": now_ms() + 60_000}));
    let mut server = lab.server("b", &lab.way(), APP, &[]);
    let began = Instant::now();
    while !server.said().contains("somebody still has the write lease") {
        assert!(began.elapsed() < Duration::from_secs(10), "{}", server.said());
        std::thread::sleep(Duration::from_millis(10));
    }
    server.asked_to_end();
    assert_eq!(server.ends_within(5), Some(143));
    assert_eq!((lab.events().as_str(), &lab.lease()["state"]), ("", &"released".into()), "{}", server.said());
}

/// The clock of the old server was an hour ahead. The new one can't write yet, but it can show pages.
#[test]
fn a_lease_that_is_never_over_does_not_hold_up_the_new_server_for_good() {
    let lab = Lab::new();
    lab.put("lease.json", serde_json::json!({"holder_id": "old", "epoch": 5, "state": "active", "expires_at_ms": now_ms() - 1, "updated_at_ms": 0}));
    lab.put("write_lock.json", serde_json::json!({"owner": "lv-old", "epoch": 1, "expires_at_ms": now_ms() + 3_600_000}));
    let began = Instant::now();
    let server = lab.server("b", &lab.way(), APP, &[]);
    lab.wait_for("b began", 40);
    assert!(began.elapsed() >= Duration::from_secs(30), "somebody may have set a longer lease: {:?}", began.elapsed());
    assert!(server.said().contains("another process still has the write lease of 'shop/main'"), "{}", server.said());
}
