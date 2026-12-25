//! Restores after an upgrade from the release before `snapshots/base-*.manifest`, and with both releases
//! working on one bucket. The old release is the real one, in a process of its own: two copies of the
//! library can't share a process, as both register the same SQLite VFS.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const CHILD: &str = "LITEBUCKET_OLD_RELEASE_BUCKET";

// ---------------------------------------------------------------- a bucket that is a folder

/// One file per object: 16 bytes of ETag, then the body. Every request holds a lock on the folder.
#[derive(Clone)]
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("lb-old-release-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn lock(&self) -> File {
        let f = File::create(self.0.join(".lock")).unwrap();
        f.lock().unwrap();
        f
    }
    fn path(&self, key: &str) -> PathBuf {
        self.0.join(key.replace('/', "%"))
    }
    fn get(&self, key: &str) -> Option<(String, Vec<u8>)> {
        let mut file = fs::read(self.path(key)).ok()?;
        let body = file.split_off(32);
        Some((String::from_utf8(file).unwrap(), body))
    }
    fn put(&self, key: &str, body: &[u8]) -> String {
        let etag = uuid::Uuid::new_v4().simple().to_string();
        let tmp = self.0.join(".tmp");
        fs::write(&tmp, [etag.as_bytes(), body].concat()).unwrap();
        fs::rename(tmp, self.path(key)).unwrap();
        etag
    }
    fn keys(&self, prefix: &str) -> Vec<(String, u64)> {
        let files = fs::read_dir(&self.0).unwrap().map(|f| f.unwrap());
        let mut keys: Vec<(String, u64)> = files
            .map(|f| (f.file_name().into_string().unwrap().replace('%', "/"), f.metadata().map_or(32, |m| m.len())))
            .filter(|(k, _)| !k.starts_with('.') && k.starts_with(prefix))
            .map(|(k, n)| (k, n - 32))
            .collect();
        keys.sort();
        keys
    }
    /// Everything in the bucket gets `ms` older. Nobody may be busy with it.
    fn age(&self, ms: i64) {
        use litebucket_vfs::ltx::{LTX_HEADER_SIZE, LtxHeader};
        let _lock = self.lock();
        for (key, _) in self.keys("") {
            if key.ends_with(".ltx") {
                let mut file = fs::read(self.path(&key)).unwrap();
                let mut hdr = LtxHeader::decode(&file[32..]).unwrap();
                hdr.timestamp_ms -= ms;
                file[32..32 + LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
                fs::write(self.path(&key), file).unwrap();
            }
        }
    }
    fn first_txid(&self) -> u64 {
        use litebucket_vfs::ltx::LtxHeader;
        let (key, _) = &self.keys("app/ltx/")[0];
        LtxHeader::decode(&self.get(key).unwrap().1).unwrap().min_txid
    }
}

struct OldStore(Dir);
struct NewStore(Dir);

macro_rules! bucket {
    ($store:ident, $cas:ident) => {
        impl $cas::BlockingObjectStore for $store {
            fn supports_parallel_io(&self) -> bool {
                false
            }
            fn ensure_bucket(&self) -> Result<(), $cas::S3Error> {
                Ok(())
            }
            fn get_object(&self, key: &str) -> Result<$cas::ObjectData, $cas::S3Error> {
                let _lock = self.0.lock();
                match self.0.get(key) {
                    Some((etag, body)) => Ok($cas::ObjectData { body: body.into(), etag }),
                    None => Err($cas::S3Error::NotFound(key.into())),
                }
            }
            fn get_range(&self, key: &str, start: u64, end: u64) -> Result<bytes::Bytes, $cas::S3Error> {
                let body = self.get_object(key)?.body;
                let end = (end as usize + 1).min(body.len());
                Ok(body.slice((start as usize).min(end)..end))
            }
            fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, $cas::S3Error> {
                let _lock = self.0.lock();
                Ok(self.0.put(key, &body))
            }
            fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, $cas::S3Error> {
                let _lock = self.0.lock();
                if self.0.path(key).exists() {
                    return Err($cas::S3Error::PreconditionFailed(key.into()));
                }
                Ok(self.0.put(key, &body))
            }
            fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, $cas::S3Error> {
                let _lock = self.0.lock();
                if self.0.get(key).is_none_or(|(e, _)| e != etag) {
                    return Err($cas::S3Error::PreconditionFailed(key.into()));
                }
                Ok(self.0.put(key, &body))
            }
            fn delete_object(&self, key: &str) -> Result<(), $cas::S3Error> {
                let _lock = self.0.lock();
                let _ = fs::remove_file(self.0.path(key));
                Ok(())
            }
            fn list_prefix(&self, prefix: &str) -> Result<Vec<$cas::ListedObject>, $cas::S3Error> {
                let _lock = self.0.lock();
                let keys = self.0.keys(prefix).into_iter();
                Ok(keys.map(|(key, size)| $cas::ListedObject { key, size, etag: String::new() }).collect())
            }
            fn metrics_snapshot(&self) -> $cas::S3MetricsSnapshot {
                $cas::S3MetricsSnapshot {
                    get_requests: 0,
                    range_requests: 0,
                    put_requests: 0,
                    delete_requests: 0,
                    bytes_downloaded: 0,
                    bytes_uploaded: 0,
                    retries: 0,
                    precondition_failures: 0,
                }
            }
            fn reset_metrics(&self) {}
        }
    };
}
bucket!(OldStore, litebucket_cas_old);
bucket!(NewStore, litebucket_cas);

// ---------------------------------------------------------------- a server of either release

#[derive(Clone, Copy)]
struct Settings {
    chunk_pages: u32,
    compact_every: u64,
    retain_secs: u64,
}

macro_rules! server {
    ($name:ident, $vfs:ident, $store:ident) => {
        mod $name {
            use super::*;

            pub fn open(dir: &Dir, set: Settings) -> Result<$vfs::S3SqliteDb, String> {
                let mut opts = $vfs::S3VfsOptions::new("app");
                opts.compact_every_txids = set.compact_every;
                opts.retain_duration_secs = set.retain_secs;
                opts.snapshot_chunk_pages = set.chunk_pages;
                opts.auto_refresh_on_lock = true;
                $vfs::S3SqliteDb::open_with_store(Arc::new($store(dir.clone())), opts).map_err(|e| e.to_string())
            }

            pub fn restore(dir: &Dir, txid: Option<u64>, out: &Path) -> Result<u64, String> {
                let store = Arc::new($store(dir.clone()));
                let rep = $vfs::pull_sqlite_file_with_store_opts(store, "app", out, txid, None)
                    .map_err(|e| e.to_string())?;
                assert_eq!(rep.integrity_check, "ok");
                Ok(rep.txid)
            }
        }
    };
}
server!(old, litebucket_vfs_old, OldStore);
server!(new, litebucket_vfs, NewStore);

/// Not a test of its own: the old server, when this file starts itself again.
#[test]
fn old_server() {
    let Some(dir) = std::env::var_os(CHILD) else { return };
    let dir = Dir(dir.into());
    let mut db = None;
    for line in std::io::stdin().lines() {
        let line = line.unwrap();
        let (cmd, arg) = line.split_once(' ').unwrap_or((&line, ""));
        let n: Vec<u64> = arg.split(' ').map_while(|a| a.parse().ok()).collect();
        let res: Result<u64, String> = match cmd {
            "open" => {
                drop(db.take());
                let set = Settings { chunk_pages: n[0] as u32, compact_every: n[1], retain_secs: n[2] };
                old::open(&dir, set).map(|d| db.insert(d).current_txid())
            }
            "sql" => {
                let db = db.as_ref().unwrap();
                db.conn().execute_batch(arg).map(|()| db.current_txid()).map_err(|e| e.to_string())
            }
            "compact" => db.as_ref().unwrap().compact_and_gc().map(|r| r.manifest.snapshot_txid).map_err(|e| e.to_string()),
            // 0: the newest state.
            "restore" => old::restore(&dir, Some(n[0]).filter(|t| *t > 0), Path::new(arg.split_once(' ').unwrap().1)),
            _ => unreachable!("{cmd}"),
        };
        match res {
            Ok(n) => println!("\n@ok {n}"),
            Err(e) => println!("\n@err {}", e.replace('\n', " ")),
        }
    }
}

struct OldServer(Child, ChildStdin, BufReader<ChildStdout>);

impl OldServer {
    fn start(dir: &Dir) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["old_server", "--exact", "--nocapture"])
            .env(CHILD, &dir.0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let (stdin, stdout) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        Self(child, stdin, BufReader::new(stdout))
    }

    fn ask(&mut self, cmd: &str) -> Result<u64, String> {
        writeln!(self.1, "{cmd}").unwrap();
        loop {
            let mut line = String::new();
            assert!(self.2.read_line(&mut line).unwrap() > 0, "the old server is gone");
            if let Some(ok) = line.strip_prefix("@ok ") {
                return Ok(ok.trim().parse().unwrap());
            }
            if let Some(e) = line.strip_prefix("@err ") {
                return Err(e.trim().into());
            }
        }
    }

    fn open(&mut self, set: Settings) {
        self.ask(&format!("open {} {} {}", set.chunk_pages, set.compact_every, set.retain_secs)).unwrap();
    }
}

impl Drop for OldServer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// ---------------------------------------------------------------- the database and its saved copies

struct App {
    dir: Dir,
    out: PathBuf,
    /// txid -> (the database file, how long ago it was committed)
    saved: BTreeMap<u64, (Vec<u8>, i64)>,
    step: u64,
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir.0);
        let _ = fs::remove_file(&self.out);
    }
}

impl App {
    fn new() -> Self {
        let out = std::env::temp_dir().join(format!("lb-old-release-{}.sqlite3", uuid::Uuid::new_v4()));
        Self { dir: Dir::new(), out, saved: BTreeMap::new(), step: 0 }
    }

    fn schema() -> String {
        "BEGIN; CREATE TABLE cold (id INTEGER PRIMARY KEY, body TEXT); \
         CREATE TABLE hot (id INTEGER PRIMARY KEY, body TEXT); \
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 240) \
         INSERT INTO cold SELECT i, printf('%0900d', i) FROM n; COMMIT;"
            .into()
    }

    /// The next small commit. Every 40th changes a row that was left alone for long.
    fn sql(&mut self) -> String {
        self.step += 1;
        let i = self.step;
        if i.is_multiple_of(40) {
            return format!("UPDATE cold SET body = 'v{i}' || body WHERE id = {}", i / 40 * 53 % 240);
        }
        format!("INSERT OR REPLACE INTO hot VALUES ({}, 'row {i} {}')", i % 40, "x".repeat(i as usize % 90))
    }

    fn save(&mut self) -> u64 {
        let txid = new::restore(&self.dir, None, &self.out).unwrap();
        self.saved.insert(txid, (fs::read(&self.out).unwrap(), 0));
        txid
    }

    fn age(&mut self, ms: i64) {
        self.dir.age(ms);
        self.saved.values_mut().for_each(|(_, age)| *age += ms);
    }

    /// Restore `txid`: `true` if it is exact, `false` if it is refused. Anything else is a failure.
    fn restores(&self, txid: u64) -> bool {
        match new::restore(&self.dir, Some(txid), &self.out) {
            Ok(t) => {
                assert_eq!(t, txid);
                assert!(fs::read(&self.out).unwrap() == self.saved[&txid].0, "txid {txid}: wrong data");
                true
            }
            Err(e) => {
                assert!(e.contains("cannot be restored"), "txid {txid}: {e}");
                println!("txid {txid}: {e}");
                false
            }
        }
    }

    fn live_snapshot(&self) -> u64 {
        let (_, manifest) = self.dir.get("app/manifest.json").unwrap();
        serde_json::from_slice::<serde_json::Value>(&manifest).unwrap()["snapshot_txid"].as_u64().unwrap()
    }
}

// ---------------------------------------------------------------- tests

/// A database that the old release has cut: past its window, and no point before the last compaction
/// restores. After the upgrade, everything from that compaction on restores, at once and for good.
fn upgrade(chunk_pages: u32, old_longer_retention_days: u64) {
    let mut app = App::new();
    let week = Settings { chunk_pages, compact_every: 32, retain_secs: 7 * 86_400 };
    let mut server = OldServer::start(&app.dir);
    server.open(week);
    server.ask(&format!("sql {}", App::schema())).unwrap();
    app.save();
    for day in 0..12 + old_longer_retention_days {
        if day == 12 {
            // Someone notices, and has it keep 30 days from now on.
            server.open(Settings { retain_secs: 30 * 86_400, ..week });
        }
        for _ in 0..24 {
            let sql = app.sql();
            server.ask(&format!("sql {sql}")).unwrap();
            app.save();
            app.age(HOUR);
        }
    }
    for _ in 0..5 {
        let sql = app.sql();
        server.ask(&format!("sql {sql}")).unwrap();
        app.save();
        app.age(HOUR);
    }
    let head = *app.saved.last_key_value().unwrap().0;
    let live = app.live_snapshot();
    assert!(live < head && app.dir.first_txid() > 1);
    let out = app.out.display().to_string();
    for t in (1..live).step_by(9) {
        assert!(server.ask(&format!("restore {t} {out}")).is_err(), "txid {t}: this is about a database that was cut");
    }
    drop(server);

    // Opened with the new release. Nothing has been compacted by it yet.
    let first = (1..=head).find(|t| app.restores(*t)).unwrap();
    assert_eq!(first, live, "the snapshot that is live at the upgrade is the first point");
    assert!((live..=head).all(|t| app.restores(t)));
    println!("chunk_pages={chunk_pages}, +{old_longer_retention_days} days: at the upgrade {first}..={head} restore");

    // The next days: nothing from that point on is lost again until it is a week old.
    let mut db = new::open(&app.dir, week).unwrap();
    for hour in 0..14 * 24 {
        let sql = app.sql();
        db.conn().execute_batch(&sql).unwrap();
        app.save();
        app.age(HOUR);
        if hour % 50 == 0 {
            db = new::open(&app.dir, week).unwrap();
            let head = *app.saved.last_key_value().unwrap().0;
            let in_window = |t: &u64| app.saved[t].1 <= 7 * DAY;
            assert!((first..=head).filter(in_window).step_by(7).all(|t| app.restores(t)));
            assert!((first..=head).filter(in_window).take(3).all(|t| app.restores(t)));
        }
    }
    drop(db);
    let start = *app.saved.iter().rev().find(|(_, (_, age))| *age > 7 * DAY).unwrap().0;
    let head = *app.saved.last_key_value().unwrap().0;
    assert!((start..=head).all(|t| app.restores(t)), "a full week");
    assert!(app.dir.first_txid() > first, "and what the old release left is gone");
}

#[test]
fn a_one_chunk_database_that_was_cut() {
    upgrade(4096, 0);
}

#[test]
fn a_multi_chunk_database_that_was_cut() {
    upgrade(16, 0);
}

#[test]
fn a_database_that_was_cut_and_then_kept_for_longer() {
    upgrade(16, 5);
}

/// During a deploy both releases commit, compact and clean up. No reader of either release ever gets wrong
/// data. The old one still deletes by its own rules, so points can be lost, but only as an error, and a
/// week after it is gone everything restores again.
#[test]
fn old_and_new_servers_side_by_side() {
    for chunk_pages in [16, 4096] {
        let mut app = App::new();
        let set = Settings { chunk_pages, compact_every: 32, retain_secs: 7 * 86_400 };
        let mut db = new::open(&app.dir, set).unwrap();
        db.conn().execute_batch(&App::schema()).unwrap();
        app.save();
        for _ in 0..10 * 24 {
            let sql = app.sql();
            db.conn().execute_batch(&sql).unwrap();
            app.save();
            app.age(HOUR);
        }
        let whole_week = |app: &App| {
            let start = *app.saved.iter().rev().find(|(_, (_, age))| *age > 7 * DAY).unwrap().0;
            let points: Vec<u64> = app.saved.range(start..).map(|(t, _)| *t).collect();
            (points.iter().filter(|t| app.restores(**t)).count(), points.len())
        };
        let (ok, all) = whole_week(&app);
        assert_eq!(ok, all);

        let mut server = OldServer::start(&app.dir);
        server.open(set);
        let out = app.out.display().to_string();
        for round in 0..20 {
            for _ in 0..7 {
                let sql = app.sql();
                let old_ones_turn = (app.step / 5).is_multiple_of(2);
                for attempt in 0.. {
                    let res = if old_ones_turn {
                        server.ask(&format!("sql {sql}")).map(drop)
                    } else {
                        db.conn().execute_batch(&sql).map_err(|e| e.to_string())
                    };
                    if res.is_ok() {
                        break;
                    }
                    // It was behind, and is told so. A server looks again.
                    assert!(attempt < 3, "{res:?}");
                    if old_ones_turn { server.open(set) } else { db = new::open(&app.dir, set).unwrap() }
                }
                let head = app.save();
                assert_eq!(server.ask(&format!("restore 0 {out}")), Ok(head));
                assert!(fs::read(&app.out).unwrap() == app.saved[&head].0, "the old release reads wrong data");
                app.age(HOUR / 12);
            }
            if round % 3 == 0 {
                let _ = server.ask("compact");
            }
            if round % 3 == 1 {
                let _ = db.compact_and_gc();
            }
            // Both releases restore the point exactly, or say that they can't.
            let head = *app.saved.last_key_value().unwrap().0;
            for t in (round % 5 + 1..=head).step_by(if round == 19 { 1 } else { 23 }) {
                app.restores(t);
                if server.ask(&format!("restore {t} {out}")) == Ok(t) {
                    assert!(fs::read(&app.out).unwrap() == app.saved[&t].0, "txid {t}: the old release restored wrong data");
                }
            }
        }
        drop(server);
        let (ok, all) = whole_week(&app);
        println!("chunk_pages={chunk_pages}: {ok} of {all} points still restore after the old release was cleaning up too");

        // A week with only the new one.
        drop(db);
        let db = new::open(&app.dir, set).unwrap();
        for _ in 0..8 * 24 {
            let sql = app.sql();
            db.conn().execute_batch(&sql).unwrap();
            app.save();
            app.age(HOUR);
        }
        let (ok, all) = whole_week(&app);
        assert_eq!(ok, all);
    }
}
