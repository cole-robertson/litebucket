//! A database can end in the middle of its last snapshot chunk: `auto_vacuum` gives pages back, or a
//! big transaction undoes a part of itself. After the next compaction it must still be possible to
//! pull it and to restore it on a new server, and damage must still be noticed.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{
    EncryptionKey, ReplicateDbTarget, ReplicatePoolConfig, S3SqliteDb, S3VfsOptions, SnapshotManifest,
    WalReplicator, WalReplicatorConfig, WalReplicatorPool, compute_db_checksum,
    pull_sqlite_file_with_store_opts, restore_in_place_with_store, verify_prefix_streaming_with_store,
};
use parking_lot::Mutex;

const DB: &str = "app/main";
const CHUNK_PAGES: u32 = 16;

struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    seq: AtomicUsize,
    scope: String,
}

impl Bucket {
    fn new() -> Arc<Self> {
        Self::with(BTreeMap::new())
    }
    fn with(objects: BTreeMap<String, (Bytes, String)>) -> Arc<Self> {
        let scope = uuid::Uuid::new_v4().to_string();
        Arc::new(Self { objects: Mutex::new(objects), seq: AtomicUsize::new(1), scope })
    }
    fn copy(&self) -> Arc<Self> {
        let copy = Self::with(self.objects.lock().clone());
        copy.seq.store(1 << 30, SeqCst);
        copy
    }
    fn put(&self, key: &str, body: Bytes) -> String {
        let etag = format!("\"{}\"", self.seq.fetch_add(1, SeqCst));
        self.objects.lock().insert(key.into(), (body, etag.clone()));
        etag
    }
    fn manifest(&self) -> SnapshotManifest {
        serde_json::from_slice(&self.get_object(&format!("{DB}/manifest.json")).unwrap().body).unwrap()
    }
    fn put_manifest(&self, m: &SnapshotManifest) {
        self.put(&format!("{DB}/manifest.json"), serde_json::to_vec(m).unwrap().into());
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        match self.objects.lock().get(key) {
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
        Ok(self.put(key, body.into()))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body.into()))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body.into()))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.lock();
        let hits = g.range(prefix.to_string()..).take_while(|(k, _)| k.starts_with(prefix));
        Ok(hits
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn reset_metrics(&self) {}
    fn bucket_scope(&self) -> Option<String> {
        Some(self.scope.clone())
    }
}

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("lb-shortened-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type Key = Option<EncryptionKey>;
type Rows = Vec<(i64, String, Vec<u8>)>;

fn keys() -> [Key; 2] {
    [None, Some(EncryptionKey::from_bytes([7; 32]))]
}

fn open(b: &Arc<Bucket>, key: &Key) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(DB);
    o.snapshot_chunk_pages = CHUNK_PAGES;
    // Small enough that SQLite writes pages out in the middle of a big transaction.
    o.dirty_spill_pages = 32;
    o.auto_refresh_on_lock = true;
    o.encryption_key = key.clone();
    let db = S3SqliteDb::open_with_store(b.clone(), o).unwrap();
    db.conn().execute_batch("PRAGMA cache_size = 40").unwrap();
    db
}

fn rows(conn: &Connection) -> Rows {
    let check: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(check, "ok");
    let mut st = conn.prepare("SELECT id, tag, payload FROM items ORDER BY id").unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap().collect::<Result<_, _>>().unwrap()
}

fn pull(b: &Arc<Bucket>, key: &Key) -> Result<(Rows, Vec<u8>), String> {
    let dir = Dir::new();
    let file = dir.0.join("pulled.sqlite3");
    pull_sqlite_file_with_store_opts(b.clone(), DB, &file, None, key.clone()).map_err(|e| e.to_string())?;
    let bytes = std::fs::read(&file).unwrap();
    Ok((rows(&Connection::open(&file).unwrap()), bytes))
}

fn verify(b: &Arc<Bucket>, key: &Key) -> Result<Option<bool>, String> {
    verify_prefix_streaming_with_store(b.clone(), DB, None, key.clone())
        .map(|r| r.manifest_checksum_matched)
        .map_err(|e| e.to_string())
}

/// What `litebucket replicate` does when it starts and the database file is not there.
fn new_server(b: &Arc<Bucket>, key: &Key) -> Result<Rows, String> {
    let dir = Dir::new();
    let path = dir.0.join("production.sqlite3");
    let target = ReplicateDbTarget { path: path.clone(), prefix: DB.into(), tenant_key_id: None };
    let config = ReplicatePoolConfig { dbs: vec![target], ..Default::default() };
    let mut pool = WalReplicatorPool::new(b.clone(), key.clone(), config);
    let restored = pool.restore_missing_explicit_dbs().map_err(|e| e.to_string())?;
    assert_eq!(restored.len(), 1);
    Ok(rows(&Connection::open(&path).unwrap()))
}

/// Everything that reads the bucket sees `want`, and the manifest's checksum covers exactly the pages
/// of the database. `Err` says what was refused; wrong rows fail the test at once.
fn check(b: &Arc<Bucket>, key: &Key, want: &Rows) -> Result<(), String> {
    let cold = open(b, key);
    assert!(rows(cold.conn()) == *want, "cold open");

    let restored = b.copy();
    restore_in_place_with_store(restored.clone(), DB, cold.current_txid(), key.clone()).unwrap();
    assert!(rows(open(&restored, key).conn()) == *want, "restore");

    let (pulled, file) = pull(b, key).map_err(|e| format!("pull: {e}"))?;
    assert!(pulled == *want, "pull");
    assert!(new_server(b, key).map_err(|e| format!("new server: {e}"))? == *want, "new server");
    let matched = verify(b, key).map_err(|e| format!("verify: {e}"))?;
    let pages = file.chunks(4096).enumerate().map(|(i, page)| (i as u32 + 1, page));
    if matched != Some(true) || b.manifest().db_checksum != Some(compute_db_checksum(pages)) {
        return Err(format!("no usable checksum: {:?}", b.manifest().db_checksum));
    }
    Ok(())
}

struct Case {
    name: String,
    seed: String,
    shorten: String,
    free_pages: bool,
}

/// Changes one row in place, so the last chunk stays as it is.
const SMALL_COMMIT: &str = "UPDATE items SET tag = upper(tag) WHERE id = 1";

fn seed(pragma: &str, rows: u32, size: u32) -> String {
    format!(
        "{pragma} CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, payload BLOB NOT NULL);
         WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {rows})
         INSERT INTO items SELECT x, 'seed-' || x, CAST(printf('%0*d', {size}, x) AS BLOB) FROM c;"
    )
}

/// The undone part grows the database, and SQLite has written the new pages out by then.
fn rollback_to() -> Case {
    Case {
        name: "ROLLBACK TO in a big transaction".into(),
        seed: seed("", 40, 9_000),
        shorten: "BEGIN;
            INSERT INTO items SELECT id + 100, 'new-' || id, payload FROM items WHERE id <= 10;
            SAVEPOINT s;
            UPDATE items SET payload = CAST(printf('%0*d', 14000, id) AS BLOB), tag = tag || '-undone';
            ROLLBACK TO s;
            RELEASE s;
            COMMIT;"
            .into(),
        free_pages: false,
    }
}

fn cases() -> Vec<Case> {
    let mut all = vec![rollback_to()];
    for mode in ["FULL", "INCREMENTAL"] {
        for (count, size) in [(100, 3_000), (60, 9_000), (20, 40_000), (4, 300_000)] {
            for which in ["id = 2", "id > 2", "id % 2 = 0"] {
                all.push(Case {
                    name: format!("auto_vacuum={mode}, {count} rows of {size} bytes, delete {which}"),
                    seed: seed(&format!("PRAGMA auto_vacuum={mode};"), count, size),
                    shorten: format!("DELETE FROM items WHERE {which};"),
                    free_pages: mode == "INCREMENTAL",
                });
            }
        }
    }
    all
}

/// A compacted database that got shorter and was compacted again, what plain SQLite has after the
/// same statements, and the connection that wrote it.
fn shortened(case: &Case, key: &Key) -> (Arc<Bucket>, Connection, S3SqliteDb) {
    let b = Bucket::new();
    let plain = Connection::open_in_memory().unwrap();
    let db = open(&b, key);
    let mut replica = open(&b, key);
    for conn in [db.conn(), &plain] {
        conn.execute_batch(&case.seed).unwrap();
    }
    db.compact_and_gc().unwrap();
    replica.catch_up().unwrap();
    let before = db.stats().commit_pages;
    for conn in [db.conn(), &plain] {
        conn.execute_batch(&case.shorten).unwrap();
    }
    if case.free_pages {
        let mut st = db.conn().prepare("PRAGMA incremental_vacuum").unwrap();
        let mut freed = st.query([]).unwrap();
        while freed.next().unwrap().is_some() {}
    }
    if !case.seed.starts_with("PRAGMA") {
        assert!(db.stats().commit_pages > before);
    } else {
        assert!(db.stats().commit_pages < before, "{}: the database did not get shorter", case.name);
    }
    db.compact_and_gc().unwrap();
    let want = rows(&plain);
    assert!(rows(db.conn()) == want, "{}: the writer", case.name);
    replica.catch_up().unwrap();
    assert!(rows(replica.conn()) == want, "{}: a replica", case.name);
    (b, plain, db)
}

#[test]
fn a_shortened_database_can_be_pulled_and_restored() {
    let mut refused = Vec::new();
    let mut tried = 0;
    for key in keys() {
        for case in cases() {
            tried += 1;
            let (b, plain, db) = shortened(&case, &key);
            let mut result = check(&b, &key, &rows(&plain));
            // The same again after one more commit and compaction.
            if result.is_ok() {
                for conn in [db.conn(), &plain] {
                    conn.execute_batch(SMALL_COMMIT).unwrap();
                }
                db.compact_and_gc().unwrap();
                result = check(&b, &key, &rows(&plain)).map_err(|e| format!("later, {e}"));
            }
            if let Err(e) = result {
                refused.push(format!("{} (encrypted: {}): {e}", case.name, key.is_some()));
            }
        }
    }
    println!("refused: {} of {tried}", refused.len());
    assert!(refused.is_empty(), "refused {} of {tried}:\n{}", refused.len(), refused.join("\n"));
}

/// A local database that `litebucket replicate` backs up, with chunks of the default size.
#[test]
fn a_new_server_restores_a_replicated_database_that_got_shorter() {
    let (b, dir) = (Bucket::new(), Dir::new());
    let path = dir.0.join("production.sqlite3");
    let app = Connection::open(&path).unwrap();
    // 17 MB: one full chunk, and a few pages in the second one.
    app.execute_batch(&seed("PRAGMA auto_vacuum=FULL; PRAGMA journal_mode=WAL;", 4_110, 3_000)).unwrap();
    let config = WalReplicatorConfig { compact_every_txids: 1, ..Default::default() };
    let mut replicator = WalReplicator::with_config(b.clone(), &path, DB, None, config);
    replicator.sync_once().unwrap();
    let mut refused = Vec::new();
    for id in 5..10 {
        app.execute("DELETE FROM items WHERE id = ?1", [id]).unwrap();
        replicator.sync_once().unwrap();
        assert_eq!(b.manifest().snapshot_txid, replicator.current_txid(), "not compacted");
        match new_server(&b, &None) {
            Ok(restored) => assert!(restored == rows(&app), "wrong rows"),
            Err(e) => refused.push(e),
        }
    }
    assert!(refused.is_empty(), "refused after {} of 5 deletes: {refused:?}", refused.len());
}

/// What v0.4.9 to v0.8.0 leave behind if a database gets shorter: its last chunk as it was, with the pages that were cut off and
/// the checksum over all of them. Only the manifest has the new number of pages.
fn from_an_older_version(key: &Key) -> (Arc<Bucket>, Connection) {
    let b = Bucket::new();
    let plain = Connection::open_in_memory().unwrap();
    let db = open(&b, key);
    for conn in [db.conn(), &plain] {
        conn.execute_batch(&seed("", 40, 9_000)).unwrap();
    }
    db.compact_and_gc().unwrap();
    let (mut m, file) = (b.manifest(), pull(&b, key).unwrap().1);
    // The same database with more pages at its end.
    let longer = b.copy();
    let db = open(&longer, key);
    db.conn().execute_batch("CREATE TABLE more (x); INSERT INTO more VALUES (zeroblob(200000))").unwrap();
    db.compact_and_gc().unwrap();
    let (longer_m, longer_file) = (longer.manifest(), pull(&longer, key).unwrap().1);

    let last = m.chunks.last_mut().unwrap();
    let whole = longer_m.chunks.iter().find(|c| c.chunk_idx == last.chunk_idx).unwrap();
    assert!(last.chunk_idx > 0 && whole.page_count > last.page_count, "nothing was cut off");
    let start = (last.chunk_idx * CHUNK_PAGES * 4096) as usize;
    assert!(longer_file[start..file.len()] == file[start..], "the pages that stay are not the same");
    let page_count = last.page_count;
    *last = whole.clone();
    last.page_count = page_count;
    b.put(&whole.key, longer.get_object(&whole.key).unwrap().body);
    m.db_checksum = Some(m.chunks.iter().fold(0, |sum, c| sum ^ c.checksum.unwrap()));
    m.boot_pack_key = None;
    b.put_manifest(&m);
    (b, plain)
}

#[test]
fn a_bucket_from_an_older_version_can_be_read_and_is_repaired() {
    for key in keys() {
        let (b, plain) = from_an_older_version(&key);
        let want = rows(&plain);
        assert!(pull(&b, &key).unwrap().0 == want);
        assert!(new_server(&b, &key).unwrap() == want);
        assert_eq!(verify(&b, &key), Ok(Some(true)));

        let db = open(&b, &key);
        for conn in [db.conn(), &plain] {
            conn.execute_batch(SMALL_COMMIT).unwrap();
        }
        db.compact_and_gc().unwrap();
        check(&b, &key, &rows(&plain)).unwrap();
    }
}

#[test]
fn damage_in_a_shortened_database_is_still_found() {
    let auto_vacuum = Case {
        name: "auto_vacuum".into(),
        seed: seed("PRAGMA auto_vacuum=FULL;", 20, 9_000),
        shorten: "DELETE FROM items WHERE id = 2".into(),
        free_pages: false,
    };
    let mut accepted = Vec::new();
    let mut tried = 0;
    for key in keys() {
        for (name, good) in [
            ("auto_vacuum", shortened(&auto_vacuum, &key).0),
            ("ROLLBACK TO", shortened(&rollback_to(), &key).0),
            ("an older version", from_an_older_version(&key).0),
        ] {
            assert!(pull_only(&good, &key), "{name}");
            let m = good.manifest();
            let mut damage = |what: String, b: Arc<Bucket>| {
                tried += 1;
                for (reader, ok) in [("pull", pull_only(&b, &key)), ("verify", verify(&b, &key).is_ok())] {
                    if ok {
                        accepted.push(format!("{name}, encrypted: {}: {reader} accepts {what}", key.is_some()));
                    }
                }
            };
            for chunk in &m.chunks {
                let slot_bytes = 4096 + if chunk.encrypted { 28 } else { 0 };
                for slot in 0..u64::from(chunk.page_count) {
                    let b = good.copy();
                    let mut body = b.get_object(&chunk.key).unwrap().body.to_vec();
                    body[(chunk.data_offset + slot * slot_bytes + 2_000) as usize] ^= 1;
                    b.put(&chunk.key, body.into());
                    damage(format!("a changed page {}", chunk.chunk_idx * CHUNK_PAGES + slot as u32 + 1), b);
                }
                let b = good.copy();
                b.delete_object(&chunk.key).unwrap();
                damage(format!("a missing chunk {}", chunk.chunk_idx), b);
            }
            let b = good.copy();
            let mut short = m.clone();
            short.commit_pages -= 1;
            short.chunks.last_mut().unwrap().page_count -= 1;
            b.put_manifest(&short);
            damage("a manifest with too few pages".into(), b);
            let b = good.copy();
            let mut wrong = m.clone();
            wrong.db_checksum = wrong.db_checksum.map(|sum| sum ^ 1);
            b.put_manifest(&wrong);
            damage("a wrong checksum".into(), b);
            let b = good.copy();
            let mut no_offset = m.clone();
            no_offset.chunks.last_mut().unwrap().data_offset = 0;
            b.put_manifest(&no_offset);
            damage("a last chunk with data_offset 0".into(), b);
        }
    }
    println!("accepted: {} of {}", accepted.len(), 2 * tried);
    assert!(accepted.is_empty(), "accepted {} of {}:\n{}", accepted.len(), 2 * tried, accepted.join("\n"));
}

/// Only whether `pull` hands the file over, not what is in it.
fn pull_only(b: &Arc<Bucket>, key: &Key) -> bool {
    let dir = Dir::new();
    pull_sqlite_file_with_store_opts(b.clone(), DB, &dir.0.join("pulled.sqlite3"), None, key.clone())
        .is_ok_and(|r| r.integrity_check == "ok")
}
