//! A part of a backup is missing in the bucket, so nobody can restore it any more. The replicator goes on as before, but it says so,
//! names a command for a safe copy and one for the repair, and has it as a number for the metrics. A backup that can be restored never gets
//! such a line.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Config, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::ltx::{LTX_FLAG_INCREMENTAL, decode_ltx_pages_with_key, encode_ltx_entries_with_key};
use litebucket_vfs::{
    EncryptionKey, ReplicateDbTarget, ReplicatePoolConfig, S3SqliteDb, S3VfsOptions, WalReplicator, WalReplicatorConfig, WalReplicatorPool,
    pull_sqlite_file_for_replication, pull_sqlite_file_with_store, shred_prefix_with_store,
};

const DB: &str = "app/db";
const MANIFEST: &str = "app/db/manifest.json";

type Objects = BTreeMap<String, (Bytes, String)>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<Objects>,
    writes: AtomicU64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    NoAnswer,
    Forbidden,
    /// "There is no such object", although there is one. Or an empty list.
    NotThere,
    /// A list without its last three.
    Lags,
}

type Act = Box<dyn FnOnce() + Send>;
type Step = (&'static str, Act);

/// One process's way to the bucket. It writes down its requests. Of those with this in them, so many get through, and then so many
/// fail.
#[derive(Default)]
struct Node {
    bucket: Arc<Bucket>,
    log: Mutex<Vec<String>>,
    fails: Mutex<Option<(&'static str, usize, usize, Fault)>>,
    /// Happens right before the next request with this in it.
    before: Mutex<Option<Step>>,
    /// Happens right before the request with this number, counted from 1.
    at: Mutex<Option<(usize, Act)>>,
    /// Reads of the manifest stand still for as long as somebody holds this. Then this is a real client: looks run in the background.
    gate: Option<Arc<Mutex<()>>>,
}

/// The real client does this, too: `app//db` becomes `app/db`.
fn clean(key: &str) -> String {
    S3Config::validate_and_normalize_prefix(key).unwrap()
}

impl Node {
    fn new(bucket: &Arc<Bucket>) -> Arc<Self> {
        Arc::new(Self { bucket: Arc::clone(bucket), ..Default::default() })
    }
    fn fail_after(&self, what: &'static str, good: usize, times: usize, how: Fault) {
        *self.fails.lock().unwrap() = Some((what, good, times, how));
    }
    fn requests(&self) -> Vec<String> {
        std::mem::take(&mut self.log.lock().unwrap())
    }
    fn ask<T>(&self, method: &str, key: &str, act: impl FnOnce(&mut Objects) -> Result<T, S3Error>) -> Result<T, S3Error> {
        let request = format!("{method} {key}");
        self.log.lock().unwrap().push(request.clone());
        let happens = self.before.lock().unwrap().take_if(|(what, _)| request.contains(*what));
        if let Some((_, happens)) = happens {
            happens();
        }
        let number = self.log.lock().unwrap().len();
        let happens = self.at.lock().unwrap().take_if(|(at, _)| *at == number);
        if let Some((_, happens)) = happens {
            happens();
        }
        if let Some(gate) = self.gate.as_ref().filter(|_| request == format!("GET {MANIFEST}")) {
            drop(gate.lock().unwrap());
        }
        let fault = match &mut *self.fails.lock().unwrap() {
            Some((what, good, times, how)) if *times > 0 && request.contains(*what) => {
                let gets_through = *good > 0;
                *(if gets_through { good } else { times }) -= 1;
                (!gets_through).then_some(*how)
            }
            _ => None,
        };
        let status = |status| S3Error::Status { status, key: key.into(), body: String::new() };
        let mut objects = self.bucket.objects.lock().unwrap();
        match fault {
            None => act(&mut objects),
            Some(Fault::NoAnswer) => Err(status(504)),
            Some(Fault::Forbidden) => Err(status(403)),
            Some(Fault::NotThere) if method == "LIST" => act(&mut BTreeMap::new()),
            Some(Fault::NotThere) => Err(S3Error::NotFound(key.into())),
            Some(Fault::Lags) => {
                let mut old = objects.clone();
                for key in old.keys().filter(|k| k.starts_with(key)).cloned().collect::<Vec<_>>().iter().rev().take(3) {
                    old.remove(key);
                }
                act(&mut old)
            }
        }
    }
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl FnOnce(Option<&str>) -> bool) -> Result<String, S3Error> {
        let key = &clean(key);
        self.ask("PUT", key, |objects| {
            if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
                return Err(S3Error::PreconditionFailed(key.into()));
            }
            let etag = format!("\"{}\"", self.bucket.writes.fetch_add(1, SeqCst));
            objects.insert(key.into(), (body.into(), etag.clone()));
            Ok(etag)
        })
    }
}

impl BlockingObjectStore for Node {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let key = &clean(key);
        self.ask("GET", key, |objects| {
            let (body, etag) = objects.get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
            Ok(ObjectData { body, etag })
        })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let key = &clean(key);
        self.ask("DELETE", key, |objects| {
            objects.remove(key);
            Ok(())
        })
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let prefix = &clean(prefix);
        self.ask("LIST", prefix, |objects| {
            let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
            Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
        })
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        self.gate.is_some()
    }
}

impl Bucket {
    fn has(&self, key: &str) -> bool {
        self.objects.lock().unwrap().contains_key(key)
    }
    fn keys(&self, prefix: &str) -> Vec<String> {
        self.objects.lock().unwrap().keys().filter(|k| k.starts_with(prefix)).cloned().collect()
    }
    fn delete(&self, key: &str) {
        assert!(self.objects.lock().unwrap().remove(key).is_some(), "{key} was not there");
    }
    /// The pieces that the manifest names.
    fn pieces(&self) -> Vec<String> {
        let manifest = self.objects.lock().unwrap()[MANIFEST].0.clone();
        let manifest: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
        manifest["chunks"].as_array().unwrap().iter().map(|c| c["key"].as_str().unwrap().to_string()).collect()
    }
    fn has_commit(&self, txid: u64) -> bool {
        !self.keys(&format!("app/db/ltx/{txid:016x}.ltx")).is_empty()
    }
}

struct App {
    path: PathBuf,
    conn: rusqlite::Connection,
}

impl App {
    fn new(rows: u32) -> Self {
        Self::called(&format!("broken-backup-{}.db", uuid::Uuid::new_v4().simple()), rows)
    }
    fn called(name: &str, rows: u32) -> Self {
        let path = std::env::temp_dir().join(name);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE t (id INTEGER PRIMARY KEY, pad)").unwrap();
        conn.execute("WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < ?1) INSERT INTO t (pad) SELECT randomblob(3000) FROM c", [rows]).unwrap();
        Self { path, conn }
    }
    fn add(&self) {
        self.conn.execute("INSERT INTO t (pad) VALUES (randomblob(300))", []).unwrap();
    }
    fn rows(&self) -> String {
        rows(&self.conn)
    }
    fn replicator(&self, node: &Arc<Node>, config: &WalReplicatorConfig) -> WalReplicator {
        WalReplicator::with_config(node.clone(), &self.path, DB, None, config.clone())
    }
}

impl Drop for App {
    fn drop(&mut self) {
        for end in ["", "-wal", "-shm", "-litebucket-pos.json"] {
            let _ = std::fs::remove_file(format!("{}{end}", self.path.display()));
        }
    }
}

fn rows(conn: &rusqlite::Connection) -> String {
    let ok: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    conn.query_row("SELECT count(*) || ' ' || group_concat(hex(substr(pad, 1, 8)), '') FROM (SELECT pad FROM t ORDER BY id)", [], |r| r.get(0)).unwrap()
}

fn restored(b: &Arc<Bucket>) -> Result<String, String> {
    let out = std::env::temp_dir().join(format!("broken-backup-{}.db", uuid::Uuid::new_v4().simple()));
    let pulled = pull_sqlite_file_with_store(Node::new(b), DB, &out, None).map_err(|e| e.to_string());
    let read = pulled.map(|_| rows(&rusqlite::Connection::open(&out).unwrap()));
    let _ = std::fs::remove_file(&out);
    read
}

/// Looks after each upload. In production, a minute has to pass.
fn eager(snapshot_chunk_pages: u32) -> WalReplicatorConfig {
    WalReplicatorConfig { look_every: Some(Duration::ZERO), snapshot_chunk_pages, ..Default::default() }
}
fn upload(app: &App, r: &mut WalReplicator) -> String {
    app.add();
    r.sync_once().unwrap().mode
}
fn compact(b: &Arc<Bucket>) {
    compact_and_keep(b, 1, 0);
}
fn compact_and_keep(b: &Arc<Bucket>, retain_txids: u64, retain_duration_secs: u64) {
    let options = S3VfsOptions { snapshot_chunk_pages: 4, retain_txids, retain_duration_secs, ..S3VfsOptions::new(DB) };
    S3SqliteDb::open_with_store(Node::new(b), options).unwrap().compact_and_gc().unwrap();
}
/// Two cleanups with commits in between: only then the oldest commits go.
fn commit_1_is_gone(b: &Arc<Bucket>, app: &App, r: &mut WalReplicator) {
    for _ in 0..3 {
        upload(app, r);
        upload(app, r);
        compact(b);
    }
    assert!(!b.has_commit(1), "{:?}", b.keys(DB));
}

const HOW: [&str; 8] =
    ["manifest", "first piece", "last piece", "all pieces", "the commit after the manifest", "a commit in the middle", "everything", "a stray commit far ahead"];

/// Returns the files that a restore needs and that are gone, by name. The line has to name the first one.
fn break_it(b: &Arc<Bucket>, app: &App, r: &mut WalReplicator, how: &str) -> Vec<String> {
    let pieces = b.pieces();
    let snapshot = r.current_txid();
    let commit = |txid: u64| format!("app/db/ltx/{txid:016x}.ltx");
    for _ in 0..3 {
        assert_eq!(upload(app, r), "incremental_wal");
    }
    // A restore needs all of these, and until now they are there.
    let needed: Vec<String> = [MANIFEST.to_string()].into_iter().chain(pieces.iter().cloned()).chain((snapshot + 1..=snapshot + 3).map(commit)).collect();
    assert!(needed.iter().all(|key| b.has(key)) && restored(b) == Ok(app.rows()), "{how}");
    let gone = match how {
        "manifest" => vec![MANIFEST.to_string()],
        "first piece" => vec![pieces[0].clone()],
        "last piece" => vec![pieces.last().unwrap().clone()],
        "all pieces" => pieces,
        "the commit after the manifest" => vec![commit(snapshot + 1)],
        "a commit in the middle" => vec![commit(snapshot + 2)],
        "everything" => {
            assert_eq!(shred_prefix_with_store(Node::new(b), DB).unwrap().remaining_objects, 0);
            assert!(!needed.iter().any(|key| b.has(key)));
            return needed;
        }
        // Somebody else has uploaded it. A restore finds a gap before it.
        "a stray commit far ahead" => {
            let node = Node::new(b);
            let last = node.get_object(&format!("app/db/ltx/{:016x}.ltx", snapshot + 3)).unwrap().body;
            let (header, pages) = decode_ltx_pages_with_key(&last, None).unwrap();
            let pages: Vec<_> = pages.into_iter().collect();
            let (txid, now) = (snapshot + 100, header.timestamp_ms);
            let stray = encode_ltx_entries_with_key(LTX_FLAG_INCREMENTAL, header.page_size, header.commit_pages, txid, txid, now, &pages, None).unwrap();
            node.put_object(&commit(txid), stray).unwrap();
            // The next uploads are the ones after `snapshot + 3`, so that is where the gap begins later on.
            return vec![commit(snapshot + 10)];
        }
        _ => unreachable!("{how}"),
    };
    gone.iter().for_each(|key| b.delete(key));
    gone
}

/// What this process has said on stderr, from a child that runs only this test with `CHILD` set.
fn said_by(test: &str, child: &str) -> Vec<String> {
    said_and_printed_by(test, child).0
}
fn said_and_printed_by(test: &str, child: &str) -> (Vec<String>, String) {
    let out = std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact", test, "--nocapture"]).env("CHILD", child).output().unwrap();
    let said = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "{child}: {said}{}", String::from_utf8_lossy(&out.stdout));
    let lines = said.lines().filter(|l| l.starts_with("[litebucket] ")).map(String::from).collect();
    (lines, String::from_utf8_lossy(&out.stdout).to_string())
}

/// In a process of its own: whatever it says on stderr can be read here, and goes on to the test.
struct Said(std::fs::File, PathBuf);

impl Said {
    fn listen() -> Self {
        use std::os::fd::{AsRawFd, FromRawFd};
        let path = std::env::temp_dir().join(format!("broken-backup-{}.log", uuid::Uuid::new_v4().simple()));
        let real = unsafe { std::fs::File::from_raw_fd(libc::dup(2)) };
        assert!(unsafe { libc::dup2(std::fs::File::create(&path).unwrap().as_raw_fd(), 2) } == 2);
        Self(real, path)
    }
    fn lines(&self) -> Vec<String> {
        std::fs::read_to_string(&self.1).unwrap().lines().filter(|l| l.starts_with("[litebucket] ")).map(String::from).collect()
    }
    /// The newest command for a repair.
    fn command(&self) -> Option<String> {
        self.lines().iter().rev().find_map(|l| Some(format!("echo {}", l.split_once(" don't run it: echo ")?.1)))
    }
}

impl Drop for Said {
    fn drop(&mut self) {
        let _ = std::io::Write::write_all(&mut self.0, &std::fs::read(&self.1).unwrap_or_default());
        let _ = std::fs::remove_file(&self.1);
    }
}

fn paste(command: &str) {
    assert!(std::process::Command::new("sh").args(["-c", command]).status().unwrap().success(), "{command}");
}

/// Somebody runs the command from the line, while the app and the replicator go on. Then the whole database goes up once more, and everybody
/// can restore it again. The same command once more does nothing.
#[test]
fn the_command_in_the_line_repairs_it() {
    if let Ok(case) = std::env::var("CHILD") {
        let (how, rows) = case.split_once('/').unwrap();
        let said = Said::listen();
        let (b, app) = (Arc::<Bucket>::default(), App::new(rows.parse().unwrap()));
        let mut r = app.replicator(&Node::new(&b), &eager(4));
        upload(&app, &mut r);
        commit_1_is_gone(&b, &app, &mut r);
        break_it(&b, &app, &mut r, how);
        (0..4).for_each(|_| drop(upload(&app, &mut r)));
        let command = said.command().unwrap_or_else(|| panic!("{:#?}", said.lines()));
        // It can take a while until somebody reads it.
        (0..3).for_each(|_| drop(upload(&app, &mut r)));
        paste(&command);
        let first = upload(&app, &mut r);
        assert_eq!((first.as_str(), r.is_broken()), ("bootstrap", false), "the metrics say so at once");
        let modes: Vec<String> = (0..3).map(|_| upload(&app, &mut r)).collect();
        assert_eq!(modes, ["incremental_wal"; 3]);
        assert_eq!((r.is_broken(), restored(&b)), (false, Ok(app.rows())));
        assert!(said.lines().last().unwrap().contains("the backup is repaired"), "{:#?}", said.lines());
        paste(&command);
        assert_eq!((upload(&app, &mut r).as_str(), restored(&b)), ("incremental_wal", Ok(app.rows())));
        assert!(said.lines().last().unwrap().contains("nothing was uploaded: "), "{:#?}", said.lines());
        assert_eq!((upload(&app, &mut r).as_str(), said.lines().len()), ("incremental_wal", 5), "the note is gone");
        return;
    }
    for how in HOW {
        for rows in ["12", "60"] {
            said_by("the_command_in_the_line_repairs_it", &format!("{how}/{rows}"));
        }
    }
}

/// Somebody has deleted the database, and there is a new one with this name, from another server. The old one still runs. It must never get
/// into the way of the new one: not by a command that was printed before, not by one that is run while that happens, and it says nothing
/// wrong about it.
#[test]
fn a_command_never_replaces_another_database() {
    if let Ok(case) = std::env::var("CHILD") {
        let [when, old_rows, new_rows, commits] = case.split('/').collect::<Vec<_>>()[..] else { unreachable!() };
        let said = Said::listen();
        let (b, old, new) = (Arc::<Bucket>::default(), App::new(old_rows.parse().unwrap()), App::new(new_rows.parse().unwrap()));
        let node = Node::new(&b);
        let mut r = old.replicator(&node, &eager(4));
        (0..6).for_each(|_| drop(upload(&old, &mut r)));
        b.delete("app/db/ltx/0000000000000004.ltx");
        (0..3).for_each(|_| drop(upload(&old, &mut r)));
        let command = said.command().unwrap();
        let path = new.path.clone();
        let commits: usize = commits.parse().unwrap();
        let bucket = Arc::clone(&b);
        let anew = move || {
            shred_prefix_with_store(Node::new(&bucket), DB).unwrap();
            let conn = rusqlite::Connection::open(&path).unwrap();
            let mut other = WalReplicator::with_config(Node::new(&bucket), &path, DB, None, eager(4));
            for _ in 0..commits {
                conn.execute("INSERT INTO t (pad) VALUES (randomblob(300))", []).unwrap();
                other.sync_once().unwrap();
            }
        };
        if when == "during the upload" {
            *node.before.lock().unwrap() = Some(("PUT app/db/snapshots/c", Box::new(anew)));
            paste(&command);
        } else {
            anew();
            paste(&command);
        }
        let before = said.lines().len();
        (0..6).for_each(|_| drop(r.sync_once()));
        assert_eq!(restored(&b), Ok(new.rows()), "{case}: {:#?}", said.lines());
        assert!(!said.lines()[before..].iter().any(|l| l.contains("nobody can restore this backup") || l.contains(" echo ")), "{:#?}", said.lines());
        return;
    }
    for when in ["before it's run", "during the upload"] {
        for (old, new) in [(12, 12), (12, 60), (60, 12), (60, 60)] {
            for commits in [1, 3, 5, 9, 14] {
                said_by("a_command_never_replaces_another_database", &format!("{when}/{old}/{new}/{commits}"));
            }
        }
    }
}

/// Until its first cleanup, a small backup has no manifest. Whoever has put the bucket back to get at an older state still finds it after the
/// repair, and all others from before the hole. Also if the replicator has started again in between.
#[test]
fn the_states_before_the_hole_stay() {
    if let Ok(case) = std::env::var("CHILD") {
        let [how, last, rows, restart] = case.split('/').collect::<Vec<_>>()[..] else { unreachable!() };
        let said = Said::listen();
        let last: usize = last.parse().unwrap();
        let (b, app) = (Arc::<Bucket>::default(), App::new(rows.parse().unwrap()));
        let mut r = app.replicator(&Node::new(&b), &eager(0));
        let (mut wrote, mut old) = (Vec::new(), Objects::new());
        for n in 1..=10 {
            upload(&app, &mut r);
            wrote.push((r.current_txid(), app.rows()));
            if n == last {
                old = b.objects.lock().unwrap().clone();
            }
        }
        assert!(!b.has(MANIFEST));
        if how == "put back" {
            *b.objects.lock().unwrap() = old;
        } else {
            b.delete(&format!("app/db/ltx/{:016x}.ltx", wrote[last - 1].0 + 1));
        }
        (0..4).for_each(|_| drop(upload(&app, &mut r)));
        if restart == "true" {
            r = app.replicator(&Node::new(&b), &eager(0));
        }
        paste(&said.command().unwrap());
        assert_eq!(upload(&app, &mut r), "bootstrap", "{:#?}", said.lines());
        assert_eq!(restored(&b), Ok(app.rows()));
        for cleaned in [false, true] {
            if cleaned {
                (0..3).for_each(|_| drop(upload(&app, &mut r)));
                compact_and_keep(&b, 1, 7 * 24 * 3_600);
            }
            for (txid, rows) in &wrote[..last] {
                let out = std::env::temp_dir().join(format!("broken-backup-{}.db", uuid::Uuid::new_v4().simple()));
                pull_sqlite_file_with_store(Node::new(&b), DB, &out, Some(*txid)).unwrap_or_else(|e| panic!("{case}, txid {txid}, cleaned up {cleaned}: {e}"));
                assert_eq!(&crate::rows(&rusqlite::Connection::open(&out).unwrap()), rows, "{case}, txid {txid}, cleaned up {cleaned}");
                std::fs::remove_file(&out).unwrap();
            }
        }
        return;
    }
    std::thread::scope(|s| {
        for how in ["put back", "one commit is gone"] {
            for last in [1, 2, 5, 9] {
                for rows in [12, 60] {
                    for restart in [false, true] {
                        s.spawn(move || said_by("the_states_before_the_hole_stay", &format!("{how}/{last}/{rows}/{restart}")));
                    }
                }
            }
        }
    });
}

/// It takes two looks. Then come three lines, and nothing else changes: each commit is uploaded as before, and nothing as a whole.
#[test]
fn it_says_so_and_goes_on() {
    if let Ok(case) = std::env::var("CHILD") {
        let (how, rows) = case.split_once('/').unwrap();
        let (b, app) = (Arc::<Bucket>::default(), App::new(rows.parse().unwrap()));
        let mut r = app.replicator(&Node::new(&b), &eager(4));
        upload(&app, &mut r);
        commit_1_is_gone(&b, &app, &mut r);
        assert_eq!(b.pieces().len() > 10, rows == "60");
        let gone = break_it(&b, &app, &mut r, how);
        let (whole, first) = (r.full_sync_count(), r.current_txid());
        for n in 1..=6 {
            assert_eq!(r.is_broken(), n > 3, "upload {n}");
            assert_eq!(upload(&app, &mut r), "incremental_wal");
        }
        assert_eq!((r.full_sync_count(), r.current_txid()), (whole, first + 6));
        assert!((first + 1..=first + 6).all(|txid| b.has_commit(txid)));
        assert!(!gone.iter().any(|key| b.has(key)), "{gone:?}");
        restored(&b).unwrap_err();
        println!("GONE {}", gone[0]);
        return;
    }
    for how in HOW {
        for rows in ["12", "60"] {
            let (lines, printed) = said_and_printed_by("it_says_so_and_goes_on", &format!("{how}/{rows}"));
            assert_eq!(lines.len(), 3, "{how}, {rows} rows: {lines:#?}");
            let gone = printed.lines().find_map(|l| l.strip_prefix("GONE ")).unwrap();
            // The gap before the stray one moves on with each upload.
            let gone = if how == "a stray commit far ahead" { "app/db/ltx/" } else { &format!("{gone}. ") };
            let start = format!("[litebucket] app/db: nobody can restore this backup any more. Missing in the bucket: {gone}");
            assert!(lines[0].starts_with(&start), "{how}: {}, expected {gone}", lines[0]);
        }
    }
}

/// Everything that a restore of the newest state needs is there. So there is no line, and no number.
#[test]
fn a_backup_that_can_be_restored_gets_no_line() {
    const CASES: [&str; 7] = [
        "nothing is missing",
        "only the manifest is gone",
        "merged commits, only the manifest is gone",
        "a piece of an old point",
        "a whole upload without its manifest, and an old piece",
        "a cleanup during each look",
        "a list that lags",
    ];
    if let Ok(case) = std::env::var("CHILD") {
        let (case, rows) = case.split_once('/').unwrap();
        let (b, app) = (Arc::<Bucket>::default(), App::new(rows.parse().unwrap()));
        let node = Node::new(&b);
        let mut r = app.replicator(&node, &eager(4));
        for _ in 0..4 {
            upload(&app, &mut r);
        }
        let mut gone = None;
        match case {
            "only the manifest is gone" => {
                gone = Some(MANIFEST.to_string());
                assert!((1..=4).all(|txid| b.has_commit(txid)));
            }
            "merged commits, only the manifest is gone" => {
                // SAFETY: only this test runs in this process, and nobody else reads the environment now.
                unsafe {
                    for (name, value) in [("LITEBUCKET_L1_MIN_AGE_SECS", "0"), ("LITEBUCKET_L1_BUCKET_SECS", "0"), ("LITEBUCKET_L1_ROLLUP_WINDOW", "2")] {
                        std::env::set_var(name, value);
                    }
                }
                for _ in 0..4 {
                    upload(&app, &mut r);
                }
                let options = S3VfsOptions { retain_txids: 1, retain_duration_secs: 3600, ..S3VfsOptions::new(DB) };
                S3SqliteDb::open_with_store(Node::new(&b), options).unwrap().compact_and_gc().unwrap();
                assert!(b.keys("app/db/ltx/").iter().any(|k| k.contains("-l1-")) && !b.has_commit(3), "{:?}", b.keys(DB));
                gone = Some(MANIFEST.to_string());
            }
            "a piece of an old point" => {
                commit_1_is_gone(&b, &app, &mut r);
                let live = b.pieces();
                gone = b.keys("app/db/snapshots/c").into_iter().find(|piece| !live.contains(piece));
                assert!(gone.is_some(), "no piece of an old point");
            }
            "a whole upload without its manifest, and an old piece" => {
                let (old, manifest) = (b.pieces(), b.objects.lock().unwrap()[MANIFEST].clone());
                // Without its place, it uploads all of it.
                std::fs::remove_file(format!("{}-litebucket-pos.json", app.path.display())).unwrap();
                r = app.replicator(&node, &eager(4));
                assert_eq!(upload(&app, &mut r), "wal_reset_sync");
                assert!(!b.pieces().contains(&old[0]));
                b.objects.lock().unwrap().insert(MANIFEST.into(), manifest);
                assert_eq!((b.pieces(), b.has(&old[0])), (old.clone(), true));
                gone = Some(old[0].clone());
            }
            _ => {}
        }
        gone.iter().for_each(|key| b.delete(key));
        for _ in 0..6 {
            let before = b.keys("app/db/snapshots/c");
            if case == "a cleanup during each look" {
                // Right after the look has read the manifest, all pieces get new names, and the manifest has those.
                let bucket = Arc::clone(&b);
                let cleanup = move || {
                    let mut objects = bucket.objects.lock().unwrap();
                    let old: Vec<String> = objects.keys().filter(|k| k.starts_with("app/db/snapshots/c")).cloned().collect();
                    let mut manifest = String::from_utf8(objects[MANIFEST].0.to_vec()).unwrap();
                    for key in old {
                        let new = key.replace(".ltx", "0.ltx");
                        manifest = manifest.replace(&key, &new);
                        let piece = objects.remove(&key).unwrap();
                        objects.insert(new, piece);
                    }
                    objects.insert(MANIFEST.into(), (manifest.into(), "\"cleaned\"".into()));
                };
                *node.before.lock().unwrap() = Some(("LIST app/db/ltx/", Box::new(cleanup)));
            }
            if case == "a list that lags" {
                node.fail_after("LIST", 0, 10, Fault::Lags);
            }
            assert_eq!(upload(&app, &mut r), "incremental_wal", "{case}");
            assert!(!r.is_broken(), "{case}, {rows} rows");
            assert!(!gone.iter().any(|key| b.has(key)), "{case}");
            if case == "a cleanup during each look" {
                assert!(!before.iter().any(|key| b.has(key)) && b.pieces().iter().all(|key| b.has(key)), "{case}");
            }
            if case == "a list that lags" {
                let left = node.fails.lock().unwrap().unwrap().2;
                assert_eq!(left, if rows == "60" { 8 } else { 9 }, "no list has lagged");
            }
        }
        assert_eq!(restored(&b), Ok(app.rows()), "{case}");
        return;
    }
    for case in CASES {
        for rows in ["12", "60"] {
            let lines = said_by("a_backup_that_can_be_restored_gets_no_line", &format!("{case}/{rows}"));
            assert_eq!(lines, [] as [String; 0], "{case}, {rows} rows");
        }
    }
}

/// Up to v0.8.1, the manifest of `app//db` calls its pieces `app//db/...`, and a list has them as `app/db/...`. That is no reason for a line.
#[test]
fn a_name_that_the_bucket_writes_otherwise() {
    let (b, app) = (Arc::<Bucket>::default(), App::new(60));
    let mut r = WalReplicator::with_config(Node::new(&b), &app.path, "app//db", None, eager(4));
    upload(&app, &mut r);
    b.objects.lock().unwrap().entry(MANIFEST.into()).and_modify(|(manifest, _)| {
        *manifest = String::from_utf8(manifest.to_vec()).unwrap().replace("app/db/", "app//db/").into();
    });
    for _ in 0..5 {
        upload(&app, &mut r);
        assert!(!r.is_broken());
    }
    let pieces = b.pieces();
    assert!(pieces.len() > 10 && pieces[0].starts_with("app//db/"));
    b.delete(&clean(&pieces[5]));
    for _ in 0..3 {
        upload(&app, &mut r);
    }
    assert!(r.is_broken());
}

/// One wrong "there is no such object" is never enough. Two in a row give one wrong warning, and nothing else: no whole upload, no
/// error. The next right answer takes it back. Whatever isn't an answer doesn't count at all.
#[test]
fn a_wrong_answer_costs_a_line_at_most() {
    if std::env::var("CHILD").is_ok() {
        let (b, app) = (Arc::<Bucket>::default(), App::new(12));
        let node = Node::new(&b);
        let mut r = app.replicator(&node, &eager(4));
        upload(&app, &mut r);
        commit_1_is_gone(&b, &app, &mut r);
        let whole = r.full_sync_count();
        for (how, good, times) in [(Fault::NotThere, 0, 1), (Fault::NotThere, 1, 1), (Fault::NotThere, 2, 1), (Fault::NoAnswer, 0, 20), (Fault::Forbidden, 0, 20)] {
            node.fail_after("app/db/snapshots/c", good, times, how);
            for _ in 0..4 {
                assert_eq!(upload(&app, &mut r), "incremental_wal", "{how:?}");
                assert!(!r.is_broken(), "{how:?} after {good}");
            }
        }
        // Each look asks twice.
        node.fail_after("app/db/snapshots/c", 0, 4, Fault::NotThere);
        let broken: Vec<bool> = (0..5).map(|_| (upload(&app, &mut r), r.is_broken()).1).collect();
        assert_eq!(broken, [false, false, true, false, false]);
        assert_eq!((r.full_sync_count(), restored(&b)), (whole, Ok(app.rows())));
        return;
    }
    assert_eq!(said_by("a_wrong_answer_costs_a_line_at_most", "1").len(), 3);
}

/// The second look doesn't need another upload, or nobody would hear of it as long as the app is idle.
#[test]
fn an_idle_app_hears_of_it_too() {
    for what in ["a piece", "the newest commit"] {
        let (b, app) = (Arc::<Bucket>::default(), App::new(12));
        let node = Node::new(&b);
        let mut r = app.replicator(&node, &eager(4));
        upload(&app, &mut r);
        let key = if what == "a piece" { b.pieces()[0].clone() } else { "app/db/ltx/0000000000000002.ltx".into() };
        let bucket = Arc::clone(&b);
        // Between the upload and the look.
        *node.before.lock().unwrap() = Some(("GET app/db/manifest.json", Box::new(move || bucket.delete(&key))));
        upload(&app, &mut r);
        for _ in 0..2 {
            assert!(!r.is_broken(), "{what}");
            assert_eq!(r.sync_once().unwrap().mode, "noop");
        }
        assert!(r.is_broken(), "{what}");
    }
}

/// Hundreds of databases don't all look at once.
#[test]
fn a_pool_looks_at_one_backup_after_the_other() {
    let (b, one, two, gate) = (Arc::<Bucket>::default(), App::new(12), App::new(12), Arc::<Mutex<()>>::default());
    let node = Arc::new(Node { bucket: Arc::clone(&b), gate: Some(Arc::clone(&gate)), ..Default::default() });
    let target = |app: &App, prefix: &str| ReplicateDbTarget { path: app.path.clone(), prefix: prefix.into(), tenant_key_id: None };
    let config = ReplicatePoolConfig { dbs: vec![target(&one, DB), target(&two, "app/two")], replicator: eager(4), ..Default::default() };
    let mut pool = WalReplicatorPool::try_new(node.clone(), None, config).unwrap();
    pool.sync_pass();
    std::thread::sleep(Duration::from_millis(200));
    let stands_still = gate.lock().unwrap();
    node.requests();
    let until = Instant::now() + Duration::from_secs(20);
    let looks = |of: &str| node.log.lock().unwrap().iter().filter(|r| **r == format!("GET {of}/manifest.json")).count();
    let mut pass = || {
        one.add();
        two.add();
        assert!(Instant::now() < until && pool.sync_pass().iter().all(Result::is_ok));
        std::thread::sleep(Duration::from_millis(5));
    };
    while looks(DB) == 0 {
        pass();
    }
    node.requests();
    for _ in 0..10 {
        pass();
    }
    assert_eq!((looks(DB), looks("app/two")), (0, 0));
    drop(stands_still);
    while looks(DB) == 0 || looks("app/two") == 0 {
        pass();
    }
}

/// The bucket never answers a look. Nobody waits for it: neither an upload nor another look. Once it does answer, that counts.
#[test]
fn nobody_waits_for_the_look() {
    let (b, app, gate) = (Arc::<Bucket>::default(), App::new(12), Arc::<Mutex<()>>::default());
    let node = Arc::new(Node { bucket: Arc::clone(&b), gate: Some(Arc::clone(&gate)), ..Default::default() });
    let mut r = app.replicator(&node, &eager(4));
    upload(&app, &mut r);
    let stands_still = gate.lock().unwrap();
    node.requests();
    for _ in 0..5 {
        let started = Instant::now();
        assert_eq!(upload(&app, &mut r), "incremental_wal");
        assert!(started.elapsed() < Duration::from_secs(5));
    }
    let until = Instant::now() + Duration::from_secs(20);
    let looks = || node.log.lock().unwrap().iter().filter(|r| r.contains("manifest.json")).count();
    while looks() == 0 {
        assert!(Instant::now() < until, "nobody looks");
        std::thread::sleep(Duration::from_millis(5));
        upload(&app, &mut r);
    }
    assert_eq!(looks(), 1, "one at a time");
    b.delete(MANIFEST);
    b.delete("app/db/ltx/0000000000000001.ltx");
    drop(stands_still);
    // Each look that misses something reads the manifest twice.
    for (reads, broken) in [(2, false), (4, true)] {
        while looks() < reads {
            assert!(Instant::now() < until, "nobody looks");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(100));
        upload(&app, &mut r);
        assert_eq!(r.is_broken(), broken, "after {reads} reads");
    }
}

/// What a look costs, and that there is none as long as nothing is uploaded.
#[test]
fn what_it_costs() {
    for rows in [12, 60] {
        let (b, app) = (Arc::<Bucket>::default(), App::new(rows));
        let node = Node::new(&b);
        let mut r = app.replicator(&node, &eager(4));
        upload(&app, &mut r);
        node.requests();
        upload(&app, &mut r);
        let asked: Vec<String> = node.requests().into_iter().filter(|r| !r.starts_with("PUT")).collect();
        let reads = asked.iter().filter(|r| r.starts_with("GET app/db/snapshots/c")).count();
        assert_eq!(asked.iter().filter(|r| *r == &format!("GET {MANIFEST}")).count(), 1, "{asked:?}");
        assert_eq!(asked.iter().filter(|r| *r == "LIST app/db/ltx/").count(), 1, "{asked:?}");
        // Each of a few pieces, or one list.
        let expected = if rows == 12 { (b.pieces().len(), false) } else { (0, true) };
        assert_eq!((reads, asked.contains(&"LIST app/db/snapshots/".into())), expected, "{asked:?}");
        for _ in 0..3 {
            r.sync_once().unwrap();
        }
        assert_eq!(node.requests(), [] as [String; 0]);
    }
    // In production, a minute has to pass.
    let (b, app) = (Arc::<Bucket>::default(), App::new(12));
    let node = Node::new(&b);
    let mut r = app.replicator(&node, &WalReplicatorConfig { look_every: None, ..eager(4) });
    upload(&app, &mut r);
    node.requests();
    for _ in 0..5 {
        upload(&app, &mut r);
    }
    assert!(node.requests().iter().all(|r| r.starts_with("PUT")));
}

/// The command in the second line, as it stands: with the name, the path, and what the key needs. And a package has none.
#[test]
fn the_second_line_names_a_command_that_is_there() {
    if let Ok(case) = std::env::var("CHILD") {
        let b = Arc::<Bucket>::default();
        let dir = std::env::temp_dir().join(format!("it's a dir {}", std::process::id()));
        std::fs::create_dir_all(dir.join("tenants")).unwrap();
        let name = |file: &str| dir.join(file).strip_prefix(std::env::temp_dir()).unwrap().display().to_string();
        let (shop, acme) = (App::called(&name("my=shop.db"), 12), App::called(&name("tenants/acme.sqlite3"), 12));
        let shop_name = if case == "a name with =" { "my=shop" } else { "my shop/it's" };
        let key = ["encrypted", "tenant keys"].contains(&case.as_str()).then(|| EncryptionKey::from_bytes([7; 32]));
        let program = (case != "package").then(|| PathBuf::from("/opt/lite bucket"));
        let config = ReplicatePoolConfig {
            dbs: vec![ReplicateDbTarget { path: shop.path.clone(), prefix: shop_name.into(), tenant_key_id: (case == "tenant keys").then(|| "shop".into()) }],
            tenants_dir: Some(dir.join("tenants")),
            prefix_root: "tenants".into(),
            per_tenant_key: case == "tenant keys",
            replicator: WalReplicatorConfig { program, ..eager(4) },
            ..Default::default()
        };
        let mut pool = WalReplicatorPool::try_new(Node::new(&b), key, config).unwrap();
        let mut pass = || {
            shop.add();
            acme.add();
            assert!(pool.sync_pass().iter().all(Result::is_ok));
        };
        pass();
        pass();
        for key in b.keys("").into_iter().filter(|k| k.contains("manifest.json") || k.ends_with("ltx/0000000000000001.ltx")) {
            b.delete(&key);
        }
        let until = Instant::now() + Duration::from_secs(20);
        let number = |db: &str| format!("litebucket_wal_prefix_broken{{prefix=\"{db}\"}} 1\n");
        let mut metrics = String::new();
        // They look one after the other.
        while ![shop_name, "tenants/acme"].iter().all(|db| metrics.contains(&number(db))) {
            assert!(Instant::now() < until, "{metrics}");
            shop.add();
            acme.add();
            assert!(pool.sync_pass().iter().all(Result::is_ok));
            metrics = pool.prometheus_metrics();
        }
        for db in [shop_name, "tenants/acme"] {
            assert!(metrics.contains(&format!("litebucket_wal_prefix_failing{{prefix=\"{db}\"}} 0\n")), "{metrics}");
        }
        drop((shop, acme));
        std::fs::remove_dir_all(&dir).unwrap();
        return;
    }
    for case in ["clear", "encrypted", "tenant keys", "package", "a name with ="] {
        let lines = said_by("the_second_line_names_a_command_that_is_there", case);
        assert_eq!(lines.len(), 6, "{lines:#?}");
        let of = |db: &str| lines.iter().filter(|l| l.starts_with(&format!("[litebucket] {db}: "))).nth(1).unwrap().clone();
        let (shop, acme) = (of(if case == "a name with =" { "my=shop" } else { "my shop/it's" }), of("tenants/acme"));
        // `safe-copy` would take the rest of such a name for all of it.
        if case == "package" || case == "a name with =" {
            assert!(shop.contains("make a safe copy of ") && shop.contains("my=shop.db now") && !shop.contains("safe-copy"), "{shop}");
            continue;
        }
        let encrypted = if case == "clear" { "" } else { " --encrypted" };
        let key_id = |id: &str| if case == "tenant keys" { format!(" --tenant-key-id '{id}'") } else { String::new() };
        let start = |db: &str, key: &str| format!("[litebucket] {db}: make a safe copy now, everything can keep running: '/opt/lite bucket' safe-copy{encrypted}{key} --db '/");
        assert!(shop.starts_with(&start("my shop/it's", &key_id("shop"))) && acme.starts_with(&start("tenants/acme", &key_id("acme"))), "{shop}\n{acme}");
        assert!(shop.contains(r"/it'\''s a dir ") && shop.contains(r"/my=shop.db=my shop/it'\''s-copy-20"), "{shop}");
    }
}

fn copy(app: &App, node: &Arc<Node>, pages: u32) -> Result<(), String> {
    let config = WalReplicatorConfig { only_a_new_name: true, persist_position: false, passive_shadow: true, ..eager(pages) };
    app.replicator(node, &config).sync_once().map(drop).map_err(|e| e.to_string())
}

/// Two people type the command for the copy in, and one copy goes live right away. Whichever says OK is there, and the other one has
/// deleted nothing. The second one comes before each request of the first.
#[test]
fn a_copy_counts_only_if_nobody_else_has_used_the_name() {
    // As one file, and in pieces.
    for pages in [0, 4] {
        for how in ["copies", "goes live", "and has cleaned up", "and has freed only number 1"] {
            let mut strays = 0;
            for at in 1.. {
                let (b, ours, theirs) = (Arc::<Bucket>::default(), App::new(20), Arc::new(Mutex::new(None)));
                let node = Node::new(&b);
                let second = {
                    let (b, theirs) = (Arc::clone(&b), Arc::clone(&theirs));
                    move || {
                        let app = App::new(30);
                        let ok = copy(&app, &Node::new(&b), pages).is_ok();
                        if ok && how != "copies" {
                            let mut live = app.replicator(&Node::new(&b), &eager(pages));
                            upload(&app, &mut live);
                            if how == "and has cleaned up" {
                                commit_1_is_gone(&b, &app, &mut live);
                            } else if how != "goes live" {
                                compact_and_keep(&b, 1000, 0);
                                b.delete("app/db/ltx/0000000000000001.ltx");
                                assert!(b.has_commit(2));
                            }
                        }
                        *theirs.lock().unwrap() = Some((app, ok, b.keys("")));
                    }
                };
                *node.at.lock().unwrap() = Some((at, Box::new(second)));
                let first = copy(&ours, &node, pages);
                let Some((app, ok, there)) = theirs.lock().unwrap().take() else {
                    assert!(first.is_ok() && at > 4, "{at} requests");
                    break;
                };
                let asked = node.requests();
                let case = format!("{pages} pages, the other one {how} before request {at}: {first:?}, {asked:?}");
                assert_ne!(first.is_ok(), ok, "{case}");
                assert_eq!(restored(&b), Ok(if ok { app.rows() } else { ours.rows() }), "{case}");
                assert!(there.iter().all(|key| b.has(key)), "{case}");
                // One that arrives late would hit the next database with this name.
                assert!(!asked.iter().any(|r| r.starts_with("DELETE")), "{case}");
                strays += usize::from(b.has_commit(1) && !there.iter().any(|key| key.ends_with("ltx/0000000000000001.ltx")));
            }
            // Only if they come between the last look and the commit itself. That file stays there.
            assert_eq!(strays, usize::from(how.starts_with("and has")), "{pages} pages, {how}");
        }
    }
}

/// Its commit is there, but the look after it gets no answer. Then nobody knows, so it doesn't say OK.
#[test]
fn a_copy_that_gets_no_answer_does_not_say_ok() {
    for pages in [0, 4] {
        for fault in [Fault::NoAnswer, Fault::Forbidden] {
            let (b, app) = (Arc::<Bucket>::default(), App::new(20));
            let alone = Node::new(&Arc::default());
            copy(&app, &alone, pages).unwrap();
            let asked = alone.requests();
            let commit = asked.iter().position(|r| r == "PUT app/db/ltx/0000000000000001.ltx").unwrap();
            let looks = asked[..commit].iter().filter(|r| **r == format!("GET {MANIFEST}")).count();
            let node = Node::new(&b);
            node.fail_after(MANIFEST, looks, 1, fault);
            assert!(copy(&app, &node, pages).is_err(), "{pages} pages, {fault:?}: {:?}", node.requests());
            assert_eq!(restored(&b), Ok(app.rows()));
        }
    }
}

/// The copy is done, and a server goes on from it and cleans up, before the copy looks whether it was the first. Then it can't tell,
/// so it doesn't say OK. But nothing may be missing from that server's backup.
#[test]
fn a_copy_that_is_already_in_use_is_left_alone() {
    for (pages, how) in [0, 4].into_iter().flat_map(|pages| ["writes nothing", "keeps all", "merges commit 2", "cleans up"].map(|how| (pages, how))) {
        let commit = "PUT app/db/ltx/0000000000000001.ltx".to_string();
        // Which request is the look?
        let node = Node::new(&Arc::default());
        copy(&App::new(20), &node, pages).unwrap();
        let look = node.requests().iter().position(|r| *r == commit).unwrap() + 2;

        let (b, ours, theirs) = (Arc::<Bucket>::default(), App::new(20), Arc::new(Mutex::new(None)));
        let node = Node::new(&b);
        let server = {
            let (b, theirs) = (Arc::clone(&b), Arc::clone(&theirs));
            move || {
                let path = std::env::temp_dir().join(format!("broken-backup-{}.db", uuid::Uuid::new_v4().simple()));
                pull_sqlite_file_for_replication(Node::new(&b), DB, &path, None).unwrap();
                let app = App { conn: rusqlite::Connection::open(&path).unwrap(), path };
                let mut live = app.replicator(&Node::new(&b), &eager(pages));
                // From 64 commits on, a cleanup merges them, but not the first one.
                let (commits, retain_txids, secs) = match how {
                    "writes nothing" => (0, 1000, 0),
                    "keeps all" => (2, 1000, 0),
                    "merges commit 2" => (70, 4, 7 * 86_400),
                    _ => (2, 1, 0),
                };
                for _ in 0..3 {
                    (0..commits).for_each(|_| drop(upload(&app, &mut live)));
                    compact_and_keep(&b, retain_txids, secs);
                }
                let (first, second) = (b.has_commit(1), b.has_commit(2));
                assert_eq!((first, second), (how != "cleans up", how == "keeps all"), "{how}: {:?}", b.keys("app/db/ltx/"));
                assert!(b.has(MANIFEST));
                *theirs.lock().unwrap() = Some((app, b.objects.lock().unwrap().clone()));
            }
        };
        *node.at.lock().unwrap() = Some((look, Box::new(server)));
        let first = copy(&ours, &node, pages);
        let (app, there) = theirs.lock().unwrap().take().unwrap();
        assert!(first.as_ref().unwrap_err().contains("it can't be told whether this copy counts"), "{how}: {first:?}");
        let asked = node.requests();
        assert_eq!(*b.objects.lock().unwrap(), there, "{asked:?}");
        assert!(!asked.iter().any(|r| r.starts_with("DELETE")), "{asked:?}");
        assert_eq!(restored(&b), Ok(app.rows()));
    }
}
