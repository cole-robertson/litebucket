//! A snapshot names its last commits, and whoever refreshes takes a file for a commit only if the snapshot says so. So everything that writes
//! a manifest has to get them right. The dangerous mistake: the names stay while the snapshot becomes another one, as in a branch or after a
//! promote. No name at all is never a mistake, it only costs a reload.
//!
//! In every case, one of them writes a manifest, and then the app goes on and compacts. After each step, every manifest in the bucket is
//! compared with the commits that were really uploaded, also the ones that are kept for restores. Whoever had the database open follows.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::ltx::LtxHeader;
use litebucket_vfs::{
    EncryptionKey, LogicalMergeOptions, OverlayOptions, OverlaySession, S3SqliteDb, S3VfsOptions, SnapshotManifest, WalReplicator,
    WalReplicatorConfig, branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store, merge_branch_with_store_opts,
    promote_branch_with_store, push_sqlite_file_with_store, rekey_envelope_with_store, rekey_prefix_with_store, repair_prefix_with_store,
    restore_in_place_with_store, set_branch_ttl_with_store, shred_prefix_with_store,
};
use rusqlite::Connection;

struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    count: AtomicUsize,
    /// The tag of every commit that was uploaded, per database.
    history: Mutex<BTreeMap<String, BTreeMap<u64, u64>>>,
    scope: String,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        if let Some((db, commit)) = key.split_once("/ltx/")
            && let Some(Ok(txid)) = commit.strip_suffix(".ltx").map(|hex| u64::from_str_radix(hex, 16))
        {
            let tag = LtxHeader::decode(&body).unwrap().tag();
            self.history.lock().unwrap().entry(db.into()).or_default().insert(txid, tag);
        }
        let etag = format!("\"{}\"", self.count.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn manifest(&self, db: &str) -> SnapshotManifest {
        serde_json::from_slice(&self.objects.lock().unwrap()[&format!("{db}/manifest.json")].0).unwrap()
    }
    /// Compares every name in every manifest with the commits of its database. Returns how many the current one of `db` has.
    fn check(&self, db: &str, step: &str) -> usize {
        let (objects, history) = (self.objects.lock().unwrap(), self.history.lock().unwrap());
        let mut names = 0;
        for (key, (body, _)) in objects.iter().filter(|(key, _)| key.ends_with("/manifest.json") || key.ends_with(".manifest")) {
            let of = key.strip_suffix("/manifest.json").or(key.split_once("/snapshots/").map(|(db, _)| db)).unwrap();
            let manifest: SnapshotManifest = serde_json::from_slice(body).unwrap();
            let last = manifest.last_ltx.map(|tag| (manifest.snapshot_txid, tag));
            let before = (0..manifest.snapshot_txid).rev().zip(manifest.ltx_before.iter().copied());
            for (txid, tag) in last.into_iter().chain(before) {
                assert_eq!(history.get(of).and_then(|commits| commits.get(&txid)), Some(&tag), "{step}: {key} is wrong about txid {txid}");
                names += usize::from(key == &format!("{db}/manifest.json"));
            }
        }
        names
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        match self.objects.lock().unwrap().get(key) {
            Some((body, etag)) => Ok(ObjectData { body: body.clone(), etag: etag.clone() }),
            None => Err(S3Error::NotFound(key.into())),
        }
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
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
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found.map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn bucket_scope(&self) -> Option<String> {
        Some(self.scope.clone())
    }
}

const MAIN: &str = "app/main";
const OTHER: &str = "app/other";

fn options(db: &str) -> S3VfsOptions {
    let mut o = S3VfsOptions::new(db);
    o.disk_cache_bytes = 0;
    o.compact_every_txids = 0;
    o.snapshot_chunk_pages = 8;
    o
}

fn key(name: &str) -> EncryptionKey {
    EncryptionKey::from_bytes([name.as_bytes()[0]; 32])
}

struct Scene {
    bucket: Arc<Bucket>,
    dir: PathBuf,
    /// What the app needs to open the database afterwards.
    key: Option<EncryptionKey>,
}

impl Scene {
    /// Twelve commits, and the snapshot has the first ten.
    fn new() -> Self {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let dir = std::env::temp_dir().join(format!("litebucket-names-{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        let bucket = Bucket { objects: Mutex::default(), count: AtomicUsize::new(1), history: Mutex::default(), scope: id };
        let scene = Scene { bucket: Arc::new(bucket), dir, key: None };
        scene.writes(MAIN, 5);
        scene.open(MAIN).compact_and_gc().unwrap();
        scene.writes(MAIN, 4);
        scene.open(MAIN).compact_and_gc().unwrap();
        scene.writes(MAIN, 2);
        scene
    }
    fn open(&self, db: &str) -> S3SqliteDb {
        let mut o = options(db);
        o.encryption_key = self.key.clone();
        S3SqliteDb::open_with_store(self.bucket.clone(), o).unwrap()
    }
    fn writes(&self, db: &str, commits: usize) {
        let db = self.open(db);
        db.conn().execute_batch("CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, v)").unwrap();
        for _ in 0..commits {
            db.conn().execute("INSERT INTO t(v) VALUES(hex(randomblob(8)))", []).unwrap();
        }
    }
    fn compacts(&self, db: &str) {
        self.open(db).compact_and_gc().unwrap();
    }
    fn branches(&self, at: Option<u64>) {
        let one = branch_sqlite_prefix_with_store_ttl(self.bucket.clone(), MAIN, OTHER, at, false, None, None, true, Some(3_600)).unwrap();
        assert_eq!(one.virtual_branch, at.is_none());
        self.copied(at.is_none());
    }
    /// The commits up to the snapshot are the same ones in both, although only their pages were copied, or not even those.
    fn copied(&self, as_it_is: bool) {
        if as_it_is {
            let snapshot = self.bucket.manifest(OTHER).snapshot_txid;
            let mut history = self.bucket.history.lock().unwrap();
            let same: Vec<_> = history[MAIN].range(..=snapshot).map(|(txid, tag)| (*txid, *tag)).collect();
            history.entry(OTHER.into()).or_default().extend(same);
        }
    }
    fn local_file(&self) -> PathBuf {
        let file = self.dir.join("local.db");
        if !file.exists() {
            Connection::open(&file).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t(id INTEGER PRIMARY KEY, v); INSERT INTO t VALUES(1, 'local')").unwrap();
        }
        file
    }
    /// So many pages that the commit goes up in pieces, and has a manifest of its own.
    fn writes_a_lot(&self, db: &str) {
        let rows = "WITH i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 60) INSERT INTO t(v) SELECT zeroblob(3500) FROM i";
        self.open(db).conn().execute(rows, []).unwrap();
        let newest = self.bucket.manifest(db).snapshot_txid;
        assert_eq!(newest, self.open(db).current_txid(), "it did not go up in pieces");
    }
    fn clones(&self, redact: Option<&str>, force: bool) {
        let as_it_is = clone_sqlite_prefix_with_store(self.bucket.clone(), MAIN, OTHER, None, redact, force, None).unwrap().zero_copy;
        assert_eq!(as_it_is, redact.is_none() && !force);
        self.copied(as_it_is);
    }
    fn replicates(&self, compact_every_txids: u64, commits: usize) {
        let app = Connection::open(self.local_file()).unwrap();
        let config = WalReplicatorConfig { compact_every_txids, snapshot_chunk_pages: 8, ..Default::default() };
        let mut replicator = WalReplicator::with_config(self.bucket.clone(), &self.local_file(), OTHER, None, config);
        replicator.sync_once().unwrap();
        for _ in 0..commits {
            app.execute("INSERT INTO t(v) VALUES('more')", []).unwrap();
            replicator.sync_once().unwrap();
        }
    }
}

fn rows(db: &S3SqliteDb) -> String {
    db.conn().query_row("SELECT group_concat(id || length(v) || substr(v, 1, 16), ' ') FROM (SELECT * FROM t ORDER BY id)", [], |r| r.get(0)).unwrap()
}

/// What it is, the database that gets the manifest, how many commits that manifest names, and how many after two more commits and a compaction.
type Case = (&'static str, &'static str, usize, usize, fn(&mut Scene));

const CASES: &[Case] = &[
    ("a compaction", MAIN, 12, 14, |s| s.compacts(MAIN)),
    ("one in the background", MAIN, 13, 15, |s| {
        let mut o = options(MAIN);
        o.compact_every_txids = 1;
        o.async_compact = true;
        let db = S3SqliteDb::open_with_store(s.bucket.clone(), o).unwrap();
        db.conn().execute("INSERT INTO t(v) VALUES('one more')", []).unwrap();
        let started = Instant::now();
        while s.bucket.manifest(MAIN).snapshot_txid < 13 {
            assert!(started.elapsed() < Duration::from_secs(30), "it never compacts");
            std::thread::sleep(Duration::from_millis(5));
        }
    }),
    ("a commit in pieces", MAIN, 12, 2, |s| s.writes_a_lot(MAIN)),
    ("branch", OTHER, 10, 14, |s| s.branches(None)),
    ("branch, once both have gone on", OTHER, 15, 17, |s| {
        s.branches(None);
        s.writes(MAIN, 4);
        s.compacts(MAIN);
        s.writes(OTHER, 3);
        s.compacts(OTHER);
    }),
    ("branch --at", OTHER, 1, 3, |s| s.branches(Some(8))),
    ("clone", OTHER, 10, 14, |s| s.clones(None, false)),
    ("clone --redact", OTHER, 0, 3, |s| s.clones(Some("UPDATE t SET v = 'x'"), false)),
    ("clone --force", OTHER, 0, 2, |s| {
        s.writes(OTHER, 7);
        s.compacts(OTHER);
        s.clones(None, true);
    }),
    ("promote", MAIN, 0, 2, |s| {
        s.branches(None);
        s.writes(OTHER, 3);
        promote_branch_with_store(s.bucket.clone(), OTHER, MAIN, None, false, None, None).unwrap();
    }),
    ("promote, although both have gone on", MAIN, 0, 2, |s| {
        s.branches(None);
        s.writes(OTHER, 3);
        s.writes(MAIN, 9);
        s.compacts(MAIN);
        promote_branch_with_store(s.bucket.clone(), OTHER, MAIN, None, true, None, None).unwrap();
    }),
    ("merge", MAIN, 10, 17, |s| {
        s.branches(None);
        s.writes(OTHER, 3);
        s.open(MAIN).conn().execute_batch("CREATE TABLE u(v); INSERT INTO u VALUES('main')").unwrap();
        merge_branch_with_store_opts(s.bucket.clone(), OTHER, MAIN, None, None, &LogicalMergeOptions::default(), None, None).unwrap();
    }),
    ("revert", MAIN, 10, 15, |s| drop(restore_in_place_with_store(s.bucket.clone(), MAIN, 11, None).unwrap())),
    ("revert, in pieces", MAIN, 0, 2, |s| {
        s.open(MAIN).conn().execute("INSERT INTO t(v) VALUES(zeroblob(17000000))", []).unwrap(); // more than 16 MB
        let large = s.open(MAIN).current_txid();
        s.writes(MAIN, 3);
        s.compacts(MAIN);
        restore_in_place_with_store(s.bucket.clone(), MAIN, large, None).unwrap();
        assert_eq!(s.bucket.manifest(MAIN).snapshot_txid, large + 4);
    }),
    ("ttl", MAIN, 10, 14, |s| drop(set_branch_ttl_with_store(s.bucket.clone(), MAIN, Some(3_600)).unwrap())),
    ("rekey", MAIN, 0, 2, |s| {
        rekey_prefix_with_store(s.bucket.clone(), MAIN, key("a"), None).unwrap();
        s.key = Some(key("a"));
    }),
    ("rekey --envelope", MAIN, 0, 2, |s| {
        rekey_prefix_with_store(s.bucket.clone(), MAIN, key("a"), None).unwrap();
        rekey_envelope_with_store(s.bucket.clone(), MAIN, key("a"), key("b"), None).unwrap();
        s.key = Some(key("b"));
    }),
    ("rekey --envelope, only the main key", MAIN, 3, 5, |s| {
        rekey_prefix_with_store(s.bucket.clone(), MAIN, key("a"), None).unwrap();
        rekey_envelope_with_store(s.bucket.clone(), MAIN, key("a"), key("b"), None).unwrap();
        s.key = Some(key("b"));
        s.writes(MAIN, 3);
        s.compacts(MAIN);
        rekey_envelope_with_store(s.bucket.clone(), MAIN, key("b"), key("c"), None).unwrap();
        s.key = Some(key("c"));
    }),
    ("push --force", MAIN, 0, 2, |s| drop(push_sqlite_file_with_store(s.bucket.clone(), MAIN, &s.local_file(), true).unwrap())),
    ("push of an overlay", OTHER, 12, 15, |s| {
        s.compacts(MAIN);
        let source = OverlayOptions { source: format!("litebucket://{MAIN}"), ..Default::default() };
        let overlay = OverlaySession::create_with_store(s.dir.join("test.lbo"), source, s.bucket.clone(), None).unwrap();
        overlay.conn().execute_batch("INSERT INTO t(v) VALUES('from the overlay')").unwrap();
        overlay.push_with_store(s.bucket.clone(), OTHER, 3_600).unwrap();
        s.copied(true);
    }),
    ("replicate, all of it", OTHER, 0, 2, |s| {
        let app = Connection::open(s.local_file()).unwrap();
        app.execute_batch("WITH i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 60) INSERT INTO t(v) SELECT zeroblob(3500) FROM i").unwrap();
        s.replicates(0, 0);
    }),
    ("replicate, a compaction", OTHER, 7, 10, |s| s.replicates(3, 7)),
    ("repair", MAIN, 10, 14, |s| drop(repair_prefix_with_store(s.bucket.clone(), MAIN).unwrap())),
    ("deleted and made again", MAIN, 4, 6, |s| {
        shred_prefix_with_store(s.bucket.clone(), MAIN).unwrap();
        s.bucket.history.lock().unwrap().remove(MAIN);
        s.writes(MAIN, 3);
        s.compacts(MAIN);
    }),
];

#[test]
fn whatever_writes_a_manifest_names_the_right_commits() {
    let mut wrong = Vec::new();
    for (name, db, right_away, later, step) in CASES {
        let mut scene = Scene::new();
        let replaced = name.contains("rekey") || name.contains("deleted");
        let follower = (*db == MAIN && !replaced).then(|| scene.open(MAIN));
        step(&mut scene);
        let first = scene.bucket.check(db, name);
        let follows = |follower: Option<S3SqliteDb>, when: &str| {
            follower.map(|mut follower| {
                follower.catch_up().unwrap();
                assert_eq!(rows(&follower), rows(&scene.open(db)), "{name}, {when}: whoever had it open sees something else");
                follower
            })
        };
        let follower = follows(follower, "right away");
        scene.writes(db, 2);
        scene.compacts(db);
        let second = scene.bucket.check(db, &format!("{name}, then two commits and a compaction"));
        follows(follower, "later");
        println!("{name}: {first} commits named, and {second} later");
        if (first, second) != (*right_away, *later) {
            wrong.push(format!("{name}: {first} commits named, and {second} later"));
        }
        let _ = std::fs::remove_dir_all(&scene.dir);
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
