//! `x//y` is `x/y` in the bucket: the client leaves out empty parts. Up to v0.8.1, LiteBucket went on with the name as it
//! was typed, also in the manifest. The cleanup then took pieces that were still needed for old ones and deleted them.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    ReplicateDbTarget, ReplicatePoolConfig, S3SqliteDb, S3VfsOptions, VfsError, WalReplicator, WalReplicatorConfig, WalReplicatorPool,
    branch_sqlite_prefix_with_store_ttl, diff_prefixes_with_store, effective_txid_for_prefix, inspect_prefix_with_store, pull_sqlite_file_with_store, shred_prefix_with_store, verify_prefix_streaming_with_store,
};
use parking_lot::Mutex;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    /// A listing that finds something answers with a file in this folder instead.
    answers_with: Mutex<Option<String>>,
}

/// What the client makes of a name.
fn real(key: &str) -> String {
    S3Config::validate_and_normalize_key(key).unwrap()
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(real(key), (body.into(), etag.clone()));
        etag
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.objects.lock().get(&real(key)).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(&real(key)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(&real(key)).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(&real(key));
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock();
        let prefix = S3Config::validate_and_normalize_prefix(prefix)?;
        let found = objects.iter().filter(|(k, _)| k.starts_with(&prefix));
        let elsewhere = self.answers_with.lock().clone();
        if let (Some(folder), true) = (elsewhere, found.clone().next().is_some()) {
            return Ok(vec![ListedObject { key: format!("{folder}0000000000000001.ltx"), size: 1, etag: String::new() }]);
        }
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        true
    }
}

/// How somebody types it, and what the bucket calls it.
const SPELLINGS: [(&str, &str); 6] =
    [("x//y", "x/y"), ("/x/y", "x/y"), ("x/y/", "x/y"), ("//x///y//", "x/y"), ("my app//a b", "my app/a b"), ("x/y", "x/y")];

fn open(b: &Arc<Bucket>, prefix: &str) -> Result<S3SqliteDb, VfsError> {
    let mut o = S3VfsOptions::new(prefix);
    o.disk_cache_bytes = 0;
    o.snapshot_chunk_pages = 8;
    o.retain_txids = 1;
    o.retain_duration_secs = 0;
    S3SqliteDb::open_with_store(b.clone(), o)
}

/// 60 rows of a page each, in eight pieces.
fn database(b: &Arc<Bucket>, prefix: &str) {
    let db = open(b, prefix).unwrap();
    let rows = "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 60) INSERT INTO t SELECT x, hex(randomblob(1500)) FROM n;";
    db.conn().execute_batch(&format!("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); {rows}")).unwrap();
}

/// Changes one row again and again, and cleans up: most pieces stay as they are and get old.
fn go_on(b: &Arc<Bucket>, prefix: &str) {
    // The first piece has the first page, the last one has row 60.
    only_what_nobody_needs_goes(b, prefix, 8, &[0, 7], || work_and_clean_up(b, prefix));
}

fn work_and_clean_up(b: &Arc<Bucket>, prefix: &str) {
    for _ in 0..4 {
        let db = open(b, prefix).unwrap();
        for _ in 0..5 {
            db.conn().execute("UPDATE t SET v = hex(randomblob(1500)) WHERE id = 60", []).unwrap();
        }
        db.compact_and_gc().unwrap();
    }
}

/// The commits of a database, and its pieces with their number.
fn files(b: &Arc<Bucket>, prefix: &str) -> (BTreeSet<String>, BTreeMap<String, u32>) {
    let folder = real(prefix).trim_end_matches('/').to_string();
    let objects = b.objects.lock();
    let below = |start: &str| objects.keys().filter(|k| k.starts_with(&format!("{folder}/{start}"))).cloned().collect::<Vec<_>>();
    let number = |k: &String| u32::from_str_radix(k.rsplit_once("/c").unwrap().1.split('-').next().unwrap(), 16).unwrap();
    (below("ltx/").into_iter().collect(), below("snapshots/c0").into_iter().map(|k| (k.clone(), number(&k))).collect())
}

/// `run` commits and cleans up, and changes only the pieces `replaced`. Of what is there before, all commits have to go, and
/// these pieces. Otherwise the cleanups say nothing about the others, which are just as old and still needed: they have to stay.
fn only_what_nobody_needs_goes(b: &Arc<Bucket>, prefix: &str, count: u32, replaced: &[u32], run: impl FnOnce()) {
    let (commits, pieces) = files(b, prefix);
    run();
    let (commits_then, pieces_then) = files(b, prefix);
    assert!(!commits.is_empty() && commits.is_disjoint(&commits_then), "of {commits:?}, some are still there: {commits_then:?}");
    assert!((0..count).all(|number| pieces.values().any(|n| *n == number)), "{pieces:?}");
    for (piece, number) in pieces {
        assert_eq!(!pieces_then.contains_key(&piece), replaced.contains(&number), "is {piece} gone? {pieces_then:?}");
    }
}

fn rows_of(conn: &rusqlite::Connection) -> Vec<String> {
    let mut rows = conn.prepare("SELECT id || v FROM t ORDER BY id").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
}

fn rows(b: &Arc<Bucket>, prefix: &str) -> Vec<String> {
    rows_of(open(b, prefix).unwrap_or_else(|e| panic!("{prefix}: {e}")).conn())
}

fn pulled(b: &Arc<Bucket>, prefix: &str) -> Vec<String> {
    let file = std::env::temp_dir().join(format!("lb-names-{}.sqlite3", uuid::Uuid::new_v4()));
    pull_sqlite_file_with_store(b.clone(), prefix, &file, None).unwrap_or_else(|e| panic!("{prefix}: {e}"));
    let rows = rows_of(&rusqlite::Connection::open(&file).unwrap());
    std::fs::remove_file(file).unwrap();
    rows
}

/// Whoever reads a manifest finds the bucket's names in it, whichever version it is.
fn only_real_names(b: &Arc<Bucket>, typed: &str, real: &str) {
    let typed = typed.trim_matches('/');
    for (key, (body, _)) in b.objects.lock().iter().filter(|_| typed != real) {
        assert!(!String::from_utf8_lossy(body).contains(&format!("{typed}/snapshots/")), "{key} has the name as it was typed");
    }
}

/// Puts the name as it was typed into every manifest and marker, as v0.8.1 did it.
fn as_v081_wrote_it(b: &Arc<Bucket>, typed: &str, real: &str) {
    let typed = typed.trim_matches('/');
    let mut objects = b.objects.lock();
    let mut changed = 0;
    for (_, (body, _)) in objects.iter_mut().filter(|(k, _)| k.ends_with(".json")) {
        let text = String::from_utf8(body.to_vec()).unwrap();
        let old = text.replace(&format!("\"{real}/snapshots/"), &format!("\"{typed}/snapshots/"));
        // A branch that compacts itself takes the names of its parents from there.
        let old = match old.split_once("\"parent_prefixes\":[").and_then(|(before, rest)| Some((before, rest.split_once(']')?))) {
            Some((before, (parents, after))) => {
                format!("{before}\"parent_prefixes\":[{}]{after}", parents.replace(&format!("\"{real}\""), &format!("\"{typed}\"")))
            }
            None => old,
        };
        changed += usize::from(old != text);
        *body = old.into();
    }
    assert!(changed > 0 || typed == real);
}

#[test]
fn every_spelling_is_the_same_database() {
    for (typed, real) in SPELLINGS {
        let b = Arc::new(Bucket::default());
        database(&b, typed);
        let first = rows(&b, real);
        assert_eq!(first.len(), 60, "{typed}");
        assert_eq!(rows(&b, typed), first, "{typed}: before the first compaction");
        assert_eq!(pulled(&b, typed), first, "{typed}");
        let app = open(&b, typed).unwrap();
        for name in [typed, real] {
            assert!(effective_txid_for_prefix(Some(name)).is_some(), "{typed} is open, and nobody finds it as {name}");
        }
        drop(app);
        go_on(&b, typed);
        let then = rows(&b, typed);
        assert_ne!(then, first);
        assert_eq!(rows(&b, real), then, "{typed}");
        go_on(&b, real);
        assert_eq!(rows(&b, typed), rows(&b, real), "{typed}");
        assert_eq!(pulled(&b, typed), pulled(&b, real), "{typed}");
        let (a, c) = (inspect_prefix_with_store(b.clone(), typed).unwrap(), inspect_prefix_with_store(b.clone(), real).unwrap());
        assert_eq!((a.head_txid, a.chunk_count), (c.head_txid, c.chunk_count), "{typed}");
        only_real_names(&b, typed, real);
        shred_prefix_with_store(b.clone(), typed).unwrap();
        assert!(b.objects.lock().is_empty(), "{typed}");
    }
}

/// Somebody types `compact --prefix x//y` once, for a database that is fine and has never been compacted. With v0.8.1, the
/// app couldn't open it any more.
#[test]
fn a_typo_harms_nothing() {
    for (typed, real) in SPELLINGS {
        let b = Arc::new(Bucket::default());
        database(&b, real);
        let app = open(&b, real).unwrap();
        let before = rows_of(app.conn());
        open(&b, typed).unwrap().compact_and_gc().unwrap();
        assert_eq!(rows(&b, real), before, "{typed}");
        app.conn().execute("UPDATE t SET v = 'mine' WHERE id = 1", []).unwrap();
        app.compact_and_gc().unwrap();
        drop(app);
        go_on(&b, real);
        assert_eq!(rows(&b, real)[0], "1mine", "{typed}");
        assert_eq!(rows(&b, real)[1..59], before[1..59], "{typed}");
    }
}

/// A piece is gone. Nobody may take what is left for the database.
#[test]
fn a_backup_that_has_lost_a_piece_is_an_error() {
    for (typed, real) in SPELLINGS {
        let b = Arc::new(Bucket::default());
        database(&b, real);
        go_on(&b, real);
        as_v081_wrote_it(&b, typed, real);
        let piece = b.objects.lock().keys().find(|k| k.contains("/snapshots/c00000002-")).unwrap().clone();
        b.objects.lock().remove(&piece);
        for name in [typed, real] {
            let file = std::env::temp_dir().join(format!("lb-names-{}.sqlite3", uuid::Uuid::new_v4()));
            let said = pull_sqlite_file_with_store(b.clone(), name, &file, None).unwrap_err().to_string();
            assert!(said.contains(&piece), "{name}: {said}");
            assert!(!file.exists(), "{name}");
            assert!(!verify_prefix_streaming_with_store(b.clone(), name, None, None).is_ok_and(|r| r.ok), "{name}");
        }
    }
}

/// What an older version left there: nothing that is still needed goes, also not what a branch needs.
#[test]
fn a_database_from_an_older_version_stays_whole() {
    for (typed, real) in SPELLINGS {
        for opened_as in [typed, real] {
            let b = Arc::new(Bucket::default());
            database(&b, real);
            go_on(&b, real);
            // Of the second one there's only a marker that names the pieces.
            for (from, to) in [(real, "pr/1"), ("pr/1", "pr/2")] {
                let branched = branch_sqlite_prefix_with_store_ttl(b.clone(), from, to, None, false, None, None, true, None).unwrap();
                assert!(branched.virtual_branch);
            }
            shred_prefix_with_store(b.clone(), "pr/1").unwrap();
            as_v081_wrote_it(&b, typed, real);
            let before = rows(&b, opened_as);
            assert_eq!(rows(&b, "pr/2"), before);
            // Without the branch, the same cleanups take pieces that it needs.
            // Of each piece the newest.
            let needed: BTreeMap<u32, String> = files(&b, real).1.into_iter().map(|(piece, number)| (number, piece)).collect();
            assert_eq!(needed.len(), 8);
            let without = Arc::new(Bucket { objects: Mutex::new(b.objects.lock().clone()), writes: AtomicU64::new(1_000_000), ..Default::default() });
            shred_prefix_with_store(without.clone(), "pr/2").unwrap();
            go_on(&without, opened_as);
            work_and_clean_up(&b, opened_as);
            assert!(needed.values().all(|piece| b.objects.lock().contains_key(piece)), "{typed} opened as {opened_as}: of {needed:?}");
            // Its manifest has the name of its first parent as somebody typed it.
            assert!(diff_prefixes_with_store(b.clone(), real, "pr/2", None, None, false).unwrap().is_virtual_descendant, "{typed}");
            let after = rows(&b, opened_as);
            assert_eq!(after[..59], before[..59], "{typed} opened as {opened_as}");
            assert_ne!(after[59], before[59]);
            assert_eq!(rows(&b, "pr/2"), before, "{typed} opened as {opened_as}: its branch");
            assert!(shred_prefix_with_store(b.clone(), opened_as).unwrap_err().to_string().contains("pr/2"));
        }
    }
}

/// Two databases with the same name would write over each other's backup, however somebody has typed it.
#[test]
fn a_replicator_finds_the_same_name_twice() {
    let pool = |names: [&str; 2]| {
        let dbs = names.map(|name| ReplicateDbTarget { path: format!("{}.sqlite3", name.replace('/', "-")).into(), prefix: name.into(), tenant_key_id: None });
        let config = ReplicatePoolConfig { dbs: dbs.into(), auto_restore: false, ..Default::default() };
        WalReplicatorPool::try_new(Arc::new(Bucket::default()), None, config).err().map(|e| e.to_string())
    };
    assert_eq!(pool(["x/y", "x/z"]), None);
    for typed in ["x/y", "x//y", "/x///y/"] {
        assert!(pool(["x/y", typed]).is_some_and(|why| why.contains("duplicate replication prefix 'x/y'")), "{typed}");
    }
}

/// A local database with `rows` rows of a page each, and a replicator that cleans up after every second commit.
fn replicated(b: &Arc<Bucket>, typed: &str, rows: u32) -> (std::path::PathBuf, rusqlite::Connection, WalReplicator) {
    let file = std::env::temp_dir().join(format!("lb-names-{}.sqlite3", uuid::Uuid::new_v4()));
    let app = rusqlite::Connection::open(&file).unwrap();
    app.execute_batch(&format!("PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB); WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < {rows}) INSERT INTO t SELECT x, randomblob(3000) FROM n;")).unwrap();
    let config = WalReplicatorConfig { compact_every_txids: 2, retain_txids: 1, retain_duration_secs: 0, persist_position: false, async_compact: false, ..Default::default() };
    let replicator = WalReplicator::with_config(b.clone(), &file, typed, None, config);
    (file, app, replicator)
}

fn all_rows(file: &std::path::Path) -> (i64, String) {
    let conn = rusqlite::Connection::open(file).unwrap();
    conn.query_row("SELECT count(*), group_concat(hex(substr(v, 1, 4)), '') FROM (SELECT v FROM t ORDER BY id)", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap()
}

/// 34 MB, so it's in three pieces: a replicator cleans up in pieces of 16 MB. Only the last one changes.
#[test]
fn the_replicator_keeps_its_backup_whole() {
    let b = Arc::new(Bucket::default());
    let (file, app, mut replicator) = replicated(&b, "x//y", 8_400);
    let mut commit = |_| {
        app.execute("UPDATE t SET v = randomblob(3000) WHERE id = 8399", []).unwrap();
        replicator.sync_once().unwrap();
    };
    (0..4).for_each(&mut commit);
    only_what_nobody_needs_goes(&b, "x//y", 3, &[2], || (4..12).for_each(&mut commit));
    for name in ["x//y", "x/y"] {
        let copy = file.with_extension("pulled");
        pull_sqlite_file_with_store(b.clone(), name, &copy, None).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert!(all_rows(&copy) == all_rows(&file), "pulled as {name}");
        std::fs::remove_file(copy).unwrap();
    }
    only_real_names(&b, "x//y", "x/y");
    drop((replicator, app));
    std::fs::remove_file(file).unwrap();
}

#[test]
fn a_replicator_uses_the_name_in_the_bucket() {
    for (typed, real) in SPELLINGS {
        let b = Arc::new(Bucket::default());
        let (file, app, mut replicator) = replicated(&b, typed, 60);
        for i in 0..5 {
            app.execute("UPDATE t SET v = randomblob(3000) WHERE id = ?1", [i]).unwrap();
            assert_eq!(replicator.sync_once().unwrap().prefix.trim_matches('/'), real, "{typed}");
            only_real_names(&b, typed, real);
        }
        let copy = file.with_extension("pulled");
        pull_sqlite_file_with_store(b.clone(), real, &copy, None).unwrap();
        assert!(all_rows(&copy) == all_rows(&file), "{typed}");
        drop((replicator, app));
        std::fs::remove_file(copy).unwrap();
        std::fs::remove_file(file).unwrap();
    }
}

/// If the names in a listing don't fit what was asked for, a full database must not look like an empty one.
#[test]
fn a_listing_that_does_not_fit_is_an_error() {
    let b = Arc::new(Bucket::default());
    database(&b, "x/y");
    *b.answers_with.lock() = Some("x//y/ltx/".into());
    assert_eq!(open(&b, "x/y").err().map(|e| e.to_string().contains("the bucket answered with")), None, "only a spelling of the same");
    *b.answers_with.lock() = Some("elsewhere/ltx/".into());
    let said = open(&b, "x/y").err().expect("it opened as an empty database").to_string();
    assert!(said.contains("the bucket answered with 'elsewhere/ltx/"), "{said}");

    // And a branch like one that nobody has.
    *b.answers_with.lock() = None;
    let app = open(&b, "x/y").unwrap();
    app.compact_and_gc().unwrap();
    branch_sqlite_prefix_with_store_ttl(b.clone(), "x/y", "pr", None, false, None, None, true, None).unwrap();
    *b.answers_with.lock() = Some("elsewhere/branches/".into());
    let said = shred_prefix_with_store(b.clone(), "x/y").unwrap_err().to_string();
    assert!(said.contains("the bucket answered with 'elsewhere/branches/"), "{said}");
    *b.answers_with.lock() = None;
    assert_eq!(rows(&b, "pr").len(), 60);

    // And nothing may go that lies somewhere else.
    database(&b, "alone");
    *b.answers_with.lock() = Some("elsewhere/".into());
    let said = shred_prefix_with_store(b.clone(), "alone").unwrap_err().to_string();
    assert!(said.contains("the bucket answered with 'elsewhere/"), "{said}");
    *b.answers_with.lock() = None;
    assert_eq!(rows(&b, "alone").len(), 60);
}
