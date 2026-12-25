//! A follower that falls behind keeps the pages in L1 that did not change, and only those.
//!
//! Two oracles back every test here:
//! - `rows`: a digest of every row, compared with what the writer had at the same txid.
//! - `check_l1`: every page in L1 equals the bytes the page index points at in the bucket.

use super::*;
use bytes::Bytes;
use litebucket_cas::{ListedObject, ObjectData};
use std::hash::Hasher;

const P: &str = "db";

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    puts: AtomicU64,
    /// Reads of keys containing this fail with a 503.
    broken: Mutex<Option<String>>,
    serial: bool,
}

impl Bucket {
    fn new(serial: bool) -> Arc<Self> {
        Arc::new(Self {
            serial,
            ..Default::default()
        })
    }
    /// Same objects, separate from here on.
    fn fork(&self) -> Arc<Self> {
        Arc::new(Self {
            objects: Mutex::new(self.objects.lock().clone()),
            puts: AtomicU64::new(1 << 32),
            ..Default::default()
        })
    }
    fn keys(&self, part: &str) -> Vec<String> {
        let g = self.objects.lock();
        g.keys().filter(|k| k.contains(part)).cloned().collect()
    }
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.puts.fetch_add(1, Ordering::Relaxed));
        self.objects
            .lock()
            .insert(key.to_string(), (body, etag.clone()));
        etag
    }
    fn read(&self, key: &str) -> Result<(Vec<u8>, String), S3Error> {
        if self.broken.lock().as_ref().is_some_and(|b| key.contains(b)) {
            return Err(S3Error::Config("injected fault".into()));
        }
        let found = self.objects.lock().get(key).cloned();
        found.ok_or_else(|| S3Error::NotFound(key.to_string()))
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (body, etag) = self.read(key)?;
        Ok(ObjectData {
            body: body.into(),
            etag,
        })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let (body, _) = self.read(key)?;
        let end = (end as usize + 1).min(body.len());
        Ok(Bytes::copy_from_slice(&body[(start as usize).min(end)..end]))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.lock();
        Ok(g.iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }
    fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        !self.serial
    }
}

fn open(bucket: &Arc<Bucket>, tweak: impl FnOnce(&mut S3VfsOptions)) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(P);
    o.cache_pages = 4_096;
    o.snapshot_chunk_pages = 32;
    o.retain_txids = 2;
    o.retain_duration_secs = 3_600;
    tweak(&mut o);
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, o).unwrap()
}

/// About 400 pages in one commit: 1,200 rows with an index, in several chunks once compacted.
fn seed(db: &S3SqliteDb, tag: &str) {
    seed_conn(db.conn(), tag);
}

fn seed_conn(conn: &Connection, tag: &str) {
    conn.execute_batch(&format!(
        "BEGIN;
         CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT, body TEXT);
         CREATE INDEX t_k ON t(k);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1200)
         INSERT INTO t SELECT i, '{tag}' || (i * 7919 % 1200), hex(zeroblob(500)) || i FROM n;
         COMMIT;"
    ))
    .unwrap();
}

/// Replace whatever is under the prefix with another database, as `push --force` does.
fn force_push_another_database(bucket: &Arc<Bucket>) {
    let path = std::env::temp_dir().join(format!("lb-push-{}.sqlite3", uuid::Uuid::new_v4()));
    seed_conn(&Connection::open(&path).unwrap(), "b");
    push_sqlite_file_with_store_chunk_pages_opts(
        Arc::clone(bucket) as Arc<dyn BlockingObjectStore>,
        P,
        &path,
        PushOptions {
            force: true,
            ..Default::default()
        },
        32,
    )
    .unwrap();
    let _ = std::fs::remove_file(&path);
}

/// The key of `db`'s last commit.
fn last_commit_key(db: &S3SqliteDb) -> String {
    let g = db.state.inner.lock();
    g.ltx_key(g.current_txid)
}

fn update(db: &S3SqliteDb, id: i64, tag: &str) {
    db.conn()
        .execute(
            "UPDATE t SET k = ?2, body = ?2 || substr(body, length(?2) + 1) WHERE id = ?1",
            rusqlite::params![id, tag],
        )
        .unwrap();
}

/// Digest of every row, read through the table and through the index.
fn rows(conn: &Connection) -> rusqlite::Result<u64> {
    // The standard hasher is optimised even in a debug build of this crate.
    let mut digest = std::hash::DefaultHasher::new();
    for sql in [
        "SELECT id, k, body FROM t NOT INDEXED ORDER BY id",
        "SELECT id, k, '' FROM t INDEXED BY t_k ORDER BY k, id",
    ] {
        let mut st = conn.prepare(sql)?;
        let mut it = st.query([])?;
        while let Some(r) = it.next()? {
            digest.write_i64(r.get(0)?);
            digest.write(r.get_ref(1)?.as_str()?.as_bytes());
            digest.write_u8(b'|');
            digest.write(r.get_ref(2)?.as_str()?.as_bytes());
            digest.write_u8(b'|');
        }
    }
    Ok(digest.finish())
}

fn integrity(conn: &Connection) -> String {
    conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap()
}

/// Every cached page must be what the bucket holds where the index points.
fn check_l1(bucket: &Bucket, db: &S3SqliteDb) {
    // Copy first, compare later: calls such as `effective_txid_for_prefix` lock every open
    // database, so holding this lock would stall unrelated tests.
    let (page_size, key, pages) = {
        let g = db.state.inner.lock();
        let copy = |pgno| {
            let have = g.cache.peek_with(pgno, |p| p.to_vec()).unwrap();
            (pgno, g.page_index.get(pgno), have)
        };
        let pages: Vec<_> = g.cache.cached_pgnos().into_iter().map(copy).collect();
        (g.page_size, g.encryption_key.clone(), pages)
    };
    for (pgno, loc, have) in pages {
        let loc = loc.unwrap_or_else(|| panic!("page {pgno} is cached but not in the database"));
        let Ok((raw, _)) = bucket.read(&loc.key) else {
            continue; // deleted by GC since
        };
        let raw = &raw[loc.start as usize..=loc.end as usize];
        let want = decode_stored_page(raw, page_size, &loc, pgno, key.as_ref(), false).unwrap();
        assert!(have == want, "stale page {pgno} in L1, index points at {}", loc.key);
    }
}

fn cached(db: &S3SqliteDb) -> HashSet<u32> {
    db.state.inner.lock().cache.cached_pgnos().into_iter().collect()
}

fn background(db: &S3SqliteDb) {
    run_background_catch_up(Arc::clone(&db.state.inner), Arc::new(AtomicBool::new(true)));
}

fn catch_up(db: &mut S3SqliteDb, in_background: bool) {
    if in_background {
        background(db);
    } else {
        db.catch_up().unwrap();
    }
}

/// `n` one-row commits, then a compaction, which rolls every full run of 64 frames into one.
fn commit_and_roll_up(bucket: &Bucket, w: &S3SqliteDb, n: i64, tag: &str) {
    for i in 0..n {
        update(w, 1 + i % 40, &format!("{tag}{i}-"));
    }
    w.compact_and_gc().unwrap();
    assert!(!bucket.keys("-l1-").is_empty(), "nothing was rolled up");
}

fn assert_follows(bucket: &Bucket, follower: &S3SqliteDb, w: &S3SqliteDb) {
    assert_eq!(follower.current_txid(), w.current_txid());
    check_l1(bucket, follower);
    assert_eq!(rows(follower.conn()).unwrap(), rows(w.conn()).unwrap());
    assert_eq!(integrity(follower.conn()), "ok");
    check_l1(bucket, follower);
}

#[test]
fn rollup_past_an_idle_follower_keeps_its_untouched_pages() {
    for in_background in [false, true] {
        for shared in [false, true] {
            for key in [None, Some(EncryptionKey::from_bytes([7; 32]))] {
                let bucket = Bucket::new(false);
                let w = open(&bucket, |o| o.encryption_key = key.clone());
                seed(&w, "a");
                w.compact_and_gc().unwrap();
                let pool = SharedRamCache::new(64 << 20);
                let mut f = open(&bucket, |o| {
                    o.encryption_key = key.clone();
                    o.shared_ram_cache = shared.then_some(pool);
                });
                rows(f.conn()).unwrap();
                let before = cached(&f);
                let next = w.current_txid() + 1;

                commit_and_roll_up(&bucket, &w, 70, "x");
                let l0 = format!("ltx/{next:016x}.ltx");
                assert!(bucket.keys(&l0).is_empty(), "the follower must see a gap");
                let gen_before = f.state.inner.lock().pager_reset_gen;
                catch_up(&mut f, in_background);

                let kept = cached(&f).intersection(&before).count();
                assert!(
                    kept * 10 > before.len() * 8,
                    "bg={in_background} shared={shared}: kept {kept} of {}",
                    before.len()
                );
                assert!(f.state.inner.lock().pager_reset_gen > gen_before);
                assert_follows(&bucket, &f, &w);
                // The commit barrier works from here: the follower takes over as writer.
                update(&f, 5, "from the follower");
                assert_eq!(f.current_txid(), w.current_txid() + 1);
            }
        }
    }
}

#[test]
fn rollup_replaces_a_late_commit_from_a_paused_writer() {
    for in_background in [false, true] {
        let bucket = Bucket::new(false);
        let w = open(&bucket, |_| {});
        seed(&w, "a");
        w.compact_and_gc().unwrap();
        let mut f = open(&bucket, |_| {});
        rows(f.conn()).unwrap();

        // The paused writer's commit touches a row nobody else does. It lands after the real frame
        // with that txid was rolled up and deleted, and the writer dies before it can clean up.
        let paused = bucket.fork();
        let z = open(&paused, |_| {});
        update(&z, 1_100, "ghost");
        let late = last_commit_key(&z);
        commit_and_roll_up(&bucket, &w, 70, "x");
        let frame = paused.read(&late).unwrap().0;
        bucket.put_if_none_match(&late, frame).unwrap();

        catch_up(&mut f, in_background);
        assert_follows(&bucket, &f, &w);
    }
}

#[test]
fn rollup_whose_header_disagrees_with_its_name_is_not_applied() {
    for in_background in [false, true] {
        let bucket = Bucket::new(false);
        let w = open(&bucket, |_| {});
        seed(&w, "a");
        w.compact_and_gc().unwrap();
        let mut f = open(&bucket, |_| {});
        rows(f.conn()).unwrap();
        commit_and_roll_up(&bucket, &w, 70, "x");
        // Claims to end one txid before its name does: that commit would go missing.
        let key = bucket.keys("-l1-").pop().unwrap();
        let mut raw = bucket.read(&key).unwrap().0;
        let mut hdr = LtxHeader::decode(&raw).unwrap();
        hdr.max_txid -= 1;
        raw[..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
        bucket.put(&key, raw);
        catch_up(&mut f, in_background);
        {
            let g = f.state.inner.lock();
            let mut pages = g.page_index.overlay_pgnos().into_iter();
            assert!(pages.all(|pg| g.page_index.get(pg).unwrap().key.as_ref() != key));
        }
        assert_follows(&bucket, &f, &w);
    }
}

#[test]
fn rollup_from_another_history_is_never_applied() {
    for in_background in [false, true] {
        // `push --force` of another database, which then passes the follower's txid.
        let bucket = Bucket::new(false);
        let w = open(&bucket, |_| {});
        seed(&w, "a");
        for i in 0..20 {
            update(&w, 1_000 + i, "old");
        }
        w.compact_and_gc().unwrap();
        let mut f = open(&bucket, |_| {});
        rows(f.conn()).unwrap();
        drop(w);
        force_push_another_database(&bucket);
        let w = open(&bucket, |_| {});
        commit_and_roll_up(&bucket, &w, 90, "new");
        catch_up(&mut f, in_background);
        assert_follows(&bucket, &f, &w);

        // `clone --force` of the same source twice: chunk names repeat, the commits on top differ.
        let bucket = Bucket::new(false);
        let source = open(&bucket, |o| o.prefix = "prod".into());
        seed(&source, "a");
        update(&source, 1, "small"); // a chunk commit at the head would force a full copy
        source.compact_and_gc().unwrap();
        let reclone = |force| {
            crate::ops::clone_sqlite_prefix_with_store_keys(
                Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>,
                "prod",
                P,
                None,
                None,
                force,
                None,
                None,
                true,
            )
            .unwrap()
        };
        assert!(reclone(false).zero_copy);
        let w = open(&bucket, |_| {});
        for i in 0..5 {
            update(&w, 1_000 + i, "first clone");
        }
        w.compact_and_gc().unwrap();
        let mut f = open(&bucket, |_| {});
        rows(f.conn()).unwrap();
        drop(w);
        assert!(reclone(true).zero_copy);
        let w = open(&bucket, |_| {});
        commit_and_roll_up(&bucket, &w, 70, "second clone");
        catch_up(&mut f, in_background);
        assert_follows(&bucket, &f, &w);
    }
}

#[test]
fn manifest_without_a_history_id_reloads_once_then_bridges() {
    let bucket = Bucket::new(false);
    let w = open(&bucket, |_| {});
    seed(&w, "a");
    w.compact_and_gc().unwrap();
    // What an older version leaves behind.
    let mkey = format!("{P}/manifest.json");
    let mut m: serde_json::Value = serde_json::from_slice(&bucket.read(&mkey).unwrap().0).unwrap();
    assert!(m.as_object_mut().unwrap().remove("history_id").is_some());
    bucket.put(&mkey, serde_json::to_vec(&m).unwrap());

    let mut f = open(&bucket, |_| {});
    rows(f.conn()).unwrap();
    commit_and_roll_up(&bucket, &w, 70, "x");
    f.catch_up().unwrap();
    assert_follows(&bucket, &f, &w);
    let id = f.state.inner.lock().history_id.clone();
    assert!(id.is_some(), "the compaction gave the prefix an id");

    let before = cached(&f);
    commit_and_roll_up(&bucket, &w, 70, "y");
    f.catch_up().unwrap();
    let kept = cached(&f).intersection(&before).count();
    assert!(kept * 10 > before.len() * 8, "kept {kept} of {}", before.len());
    assert_eq!(f.state.inner.lock().history_id, id, "compaction carries the id");
    assert_follows(&bucket, &f, &w);
}

#[test]
fn chunk_commit_keeps_pages_of_untouched_chunks() {
    for in_background in [false, true] {
        let bucket = Bucket::new(false);
        let w = open(&bucket, |_| {});
        seed(&w, "a");
        w.compact_and_gc().unwrap();
        let mut f = open(&bucket, |_| {});
        rows(f.conn()).unwrap();
        let before = cached(&f);

        // More than one chunk of dirty pages in one transaction, at one end of the table.
        w.conn()
            .execute("UPDATE t SET body = 'z' || substr(body, 2) WHERE id <= 150", [])
            .unwrap();
        catch_up(&mut f, in_background);
        let kept = cached(&f).intersection(&before).count();
        assert!(kept * 2 > before.len(), "kept {kept} of {}", before.len());
        assert_follows(&bucket, &f, &w);

        // Shrink, then grow again: pages past the cut must not come back.
        w.conn().execute("DELETE FROM t WHERE id > 200", []).unwrap();
        w.conn().execute_batch("VACUUM").unwrap();
        catch_up(&mut f, in_background);
        assert_follows(&bucket, &f, &w);
        w.compact_and_gc().unwrap();
        w.conn()
            .execute(
                "INSERT INTO t SELECT id + 5000, k, 'grown' || body FROM t",
                [],
            )
            .unwrap();
        catch_up(&mut f, in_background);
        assert_follows(&bucket, &f, &w);
    }
}

#[test]
fn reload_drops_pages_rewritten_after_the_snapshot() {
    for in_background in [false, true] {
        let bucket = Bucket::new(false);
        let w = open(&bucket, |o| {
            o.snapshot_chunk_pages = 64;
            o.retain_duration_secs = 0;
        });
        seed(&w, "a");
        w.compact_and_gc().unwrap();
        let mut f = open(&bucket, |_| {});
        rows(f.conn()).unwrap();
        let before = cached(&f);
        for i in 0..20 {
            w.conn()
                .execute("UPDATE t SET body = 'x' || body WHERE id = ?1", [1 + i])
                .unwrap();
        }
        w.compact_and_gc().unwrap(); // deletes the frames: a gap no rollup covers
        // One frame, too big to be read along with its header, in chunks the snapshot kept.
        w.conn()
            .execute("UPDATE t SET body = 'y' || substr(body, 2) WHERE id > 1050", [])
            .unwrap();
        let frame = bucket.read(&last_commit_key(&w)).unwrap().0;
        assert!(frame.len() as u64 > INLINE_LTX_MAX_BYTES);
        assert!(!LtxHeader::decode(&frame).unwrap().is_chunk_commit());

        catch_up(&mut f, in_background);
        assert!(cached(&f).intersection(&before).count() > 0, "nothing was kept");
        assert_follows(&bucket, &f, &w);
    }
}

#[test]
fn repointing_l1_at_unproven_chunks_empties_it_on_the_next_reload() {
    let bucket = Bucket::new(false);
    let w = open(&bucket, |o| o.snapshot_chunk_pages = 4_096); // plain frames, no chunks
    seed(&w, "a");
    for i in 0..10 {
        update(&w, 1 + i, "old");
    }
    let mut f = open(&bucket, |_| {});
    rows(f.conn()).unwrap();
    drop(w);

    // Another database takes the prefix. Its chunks are older than the follower's txid, so a page
    // whose frame is gone gets re-pointed at them while L1 still holds the old pages.
    force_push_another_database(&bucket);
    assert!(f.state.inner.lock().reindex_from_manifest_on_gc_404().unwrap());
    let repointed: HashSet<u32> = {
        let g = f.state.inner.lock();
        let base = |pg: &u32| g.page_index.get(*pg).is_some_and(|l| l.key.contains("/snapshots/"));
        g.cache.cached_pgnos().into_iter().filter(base).collect()
    };
    assert!(!repointed.is_empty(), "L1 must hold pages the index now reads elsewhere");
    assert!(f.state.inner.lock().l1_unproven);

    let w = open(&bucket, |_| {});
    commit_and_roll_up(&bucket, &w, 90, "new");
    f.catch_up().unwrap();
    assert!(!f.state.inner.lock().l1_unproven);
    assert_follows(&bucket, &f, &w);
}

#[test]
fn restore_promote_and_rekey_leave_no_stale_page() {
    for in_background in [false, true] {
        let (old, new) = (EncryptionKey::from_bytes([1; 32]), EncryptionKey::from_bytes([2; 32]));
        let both = new.clone().with_previous(old.clone());
        let bucket = Bucket::new(false);
        let store = || Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>;
        let w = open(&bucket, |o| o.encryption_key = Some(old.clone()));
        seed(&w, "a");
        w.compact_and_gc().unwrap();
        let then = w.current_txid();
        let mut f = open(&bucket, |o| o.encryption_key = Some(both.clone()));
        rows(f.conn()).unwrap();
        let mut follows = |key: &EncryptionKey| {
            rows(f.conn()).unwrap(); // all of it is in L1 before the next step
            catch_up(&mut f, in_background);
            let cold = open(&bucket, |o| o.encryption_key = Some(key.clone()));
            assert_follows(&bucket, &f, &cold);
        };
        for i in 0..30 {
            update(&w, 1 + i * 20, "later");
        }
        drop(w);
        follows(&old);

        let restored =
            crate::ops::restore_in_place_with_store(store(), P, then, Some(old.clone())).unwrap();
        assert_eq!(restored.source_txid, then);
        follows(&old);

        crate::ops::branch_sqlite_prefix_with_store_keys(
            store(),
            P,
            "preview",
            None,
            false,
            Some(old.clone()),
            Some(old.clone()),
            true,
        )
        .unwrap();
        let branch = open(&bucket, |o| {
            o.prefix = "preview".into();
            o.encryption_key = Some(old.clone());
        });
        update(&branch, 700, "from the branch");
        drop(branch);
        let k = || Some(old.clone());
        crate::ops::promote_branch_with_store(store(), "preview", P, None, false, k(), k()).unwrap();
        follows(&old);

        crate::ops::rekey_prefix_with_store(store(), P, new.clone(), Some(old.clone())).unwrap();
        follows(&new);
    }
}

#[test]
fn failed_reload_leaves_nothing_to_read() {
    let bucket = Bucket::new(false);
    let w = open(&bucket, |o| o.retain_duration_secs = 0);
    seed(&w, "a");
    w.compact_and_gc().unwrap();
    let mut f = open(&bucket, |_| {});
    rows(f.conn()).unwrap();
    for i in 0..20 {
        update(&w, 1 + i, "x");
    }
    w.compact_and_gc().unwrap(); // deletes the frames: a gap no rollup covers
    update(&w, 30, "tail");
    // The manifest loads, the frame after it does not.
    *bucket.broken.lock() = Some(format!("ltx/{:016x}", w.current_txid()));
    assert!(f.catch_up().is_err());
    assert!(cached(&f).is_empty());
    *bucket.broken.lock() = None;
    f.catch_up().unwrap();
    assert_follows(&bucket, &f, &w);
}

#[test]
fn failed_history_check_changes_nothing_and_the_next_try_bridges() {
    for serial in [false, true] {
        let bucket = Bucket::new(serial);
        let w = open(&bucket, |_| {});
        seed(&w, "a");
        w.compact_and_gc().unwrap();
        let mut f = open(&bucket, |_| {});
        rows(f.conn()).unwrap();
        let (txid, before) = (f.current_txid(), cached(&f));
        commit_and_roll_up(&bucket, &w, 70, "x");

        *bucket.broken.lock() = Some("manifest.json".into());
        assert!(f.catch_up().is_err());
        background(&f);
        assert_eq!((f.current_txid(), cached(&f)), (txid, before.clone()));
        *bucket.broken.lock() = None;
        f.catch_up().unwrap();
        let kept = cached(&f).intersection(&before).count();
        assert!(kept * 10 > before.len() * 8, "kept {kept} of {}", before.len());
        assert_follows(&bucket, &f, &w);
    }
}

#[test]
fn pinned_reader_ignores_rollups() {
    let bucket = Bucket::new(false);
    let w = open(&bucket, |_| {});
    seed(&w, "a");
    w.compact_and_gc().unwrap();
    let pin = w.current_txid();
    let mut f = open(&bucket, |o| o.pin_txid = Some(pin));
    let then = rows(f.conn()).unwrap();
    commit_and_roll_up(&bucket, &w, 70, "x");
    f.catch_up().unwrap();
    background(&f);
    assert_eq!(f.current_txid(), pin);
    assert_eq!(rows(f.conn()).unwrap(), then);
}

/// A writer that commits, bulk-loads, compacts, rolls up, vacuums and is copied by a paused twin;
/// followers that fall behind by random amounts, warm random parts of L1, and catch up on either
/// path, some with a transaction open. Every row must match the writer's at the same txid.
fn random_histories(cases: std::ops::Range<u64>) {
    let (mut kept_some, mut lost_all, mut isolated, mut ghosts) = (0, 0, 0, 0);
    for case in cases {
        let mut x = case.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut rnd = |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let key = (case % 3 == 1).then(|| EncryptionKey::from_bytes([case as u8; 32]));
        let bucket = Bucket::new(case % 4 == 3);
        let retain = if case % 5 == 4 { 0 } else { 3_600 };
        let w = open(&bucket, |o| {
            o.encryption_key = key.clone();
            o.retain_duration_secs = retain;
        });
        seed(&w, "a");
        w.compact_and_gc().unwrap();
        let mut at: HashMap<u64, u64> = HashMap::new();
        at.insert(w.current_txid(), rows(w.conn()).unwrap());
        let pool = SharedRamCache::new(64 << 20);
        let mut followers: Vec<S3SqliteDb> = (0..3)
            .map(|i| {
                open(&bucket, |o| {
                    o.encryption_key = key.clone();
                    o.auto_refresh_on_lock = false;
                    match i {
                        0 => o.cache_pages = 60, // smaller than the database
                        _ => o.shared_ram_cache = Some(pool.clone()),
                    }
                })
            })
            .collect();
        let mut paused: Option<(Arc<Bucket>, u64, usize)> = None;
        for step in 0..30 {
            match rnd(10) {
                0..=2 => {
                    for _ in 0..1 + rnd(4) {
                        update(&w, 1 + rnd(1_200) as i64, &format!("s{step}-"));
                    }
                }
                3..=4 => {
                    // Enough for a rollup.
                    for i in 0..66 {
                        update(&w, 1 + rnd(120) as i64, &format!("r{step}-{i}-"));
                    }
                    w.compact_and_gc().unwrap();
                }
                5 => {
                    let from = 1 + rnd(900) as i64;
                    w.conn()
                        .execute(
                            "UPDATE t SET body = ?1 || body WHERE id BETWEEN ?2 AND ?2 + 200",
                            rusqlite::params![format!("bulk{step}"), from],
                        )
                        .unwrap();
                }
                6 => {
                    let from = rnd(1_200) as i64;
                    w.conn()
                        .execute("DELETE FROM t WHERE id BETWEEN ?1 AND ?1 + 150", [from])
                        .unwrap();
                    if rnd(2) == 0 {
                        w.conn().execute_batch("VACUUM").unwrap();
                    }
                }
                7 => {
                    w.conn()
                        .execute(
                            "INSERT OR IGNORE INTO t SELECT id + 1 + ?1, 'n' || id, body FROM t LIMIT 90",
                            [rnd(1_200) as i64],
                        )
                        .unwrap();
                }
                _ => {
                    w.compact_and_gc().unwrap();
                }
            }
            at.insert(w.current_txid(), rows(w.conn()).unwrap());

            // The paused twin wakes up once its next txid has been rolled up, so the key is free.
            // One follower waits where the twin was paused, and looks right after.
            let rolled_up = |txid: u64| {
                bucket.keys("-l1-").iter().any(|k| {
                    let (h, _) = fetch_ltx_header_and_index_store(bucket.as_ref(), k).unwrap();
                    (h.min_txid..=h.max_txid).contains(&txid)
                })
            };
            // A chunk commit is never rolled up: do not wait for that key forever.
            paused.take_if(|(_, at, _)| *at + 140 < w.current_txid());
            let mut next = rnd(3) as usize;
            if paused.as_ref().is_some_and(|(_, _, waiting)| next == *waiting) {
                next = (next + 1) % 3;
            }
            if let Some((twin, at, waiting)) = paused.take_if(|(_, at, _)| rolled_up(*at + 1)) {
                let z = open(&twin, |o| o.encryption_key = key.clone());
                assert_eq!(z.current_txid(), at);
                update(&z, 1 + rnd(1_200) as i64, "ghost");
                let late = last_commit_key(&z);
                let frame = twin.read(&late).unwrap().0;
                bucket.put_if_none_match(&late, frame).unwrap();
                next = waiting;
                assert_eq!(followers[next].current_txid(), at);
                ghosts += 1;
            }

            let f = &mut followers[next];
            // Warm some of L1.
            let from = rnd(1_200) as i64;
            let warmed = f.conn().query_row(
                "SELECT sum(length(body)) FROM t WHERE id BETWEEN ?1 AND ?1 + 300",
                [from],
                |r| r.get::<_, Option<i64>>(0),
            );
            // A reader this far behind may find a page's object gone. That is an I/O error, never
            // a page from another version.
            if let Err(e) = &warmed {
                assert!(!e.to_string().contains("malformed"), "{e}");
            }
            let (txid, before) = (f.current_txid(), cached(f));
            if warmed.is_ok() && rnd(3) == 0 {
                // A reader mid-transaction sees its own version until it is done.
                f.conn().execute_batch("BEGIN").unwrap();
                let first = f
                    .conn()
                    .query_row("SELECT max(id) FROM t WHERE id < 100", [], |r| {
                        r.get::<_, Option<i64>>(0)
                    });
                background(f);
                assert_eq!(f.current_txid(), txid, "case {case} step {step}");
                match first.and_then(|_| rows(f.conn())) {
                    Ok(seen) => assert_eq!(seen, at[&txid], "torn read: case {case} step {step}"),
                    Err(e) => assert!(!e.to_string().contains("malformed"), "{e}"),
                }
                let _ = f.conn().execute_batch("COMMIT");
                isolated += 1;
            }
            catch_up(f, rnd(2) == 0);
            let head = f.current_txid();
            assert_eq!(head, w.current_txid(), "case {case} step {step}");
            check_l1(&bucket, f);
            if head > txid && !before.is_empty() {
                let kept = cached(f).intersection(&before).count();
                *(if kept > 0 { &mut kept_some } else { &mut lost_all }) += 1;
            }
            assert_eq!(
                rows(f.conn()).unwrap(),
                at[&head],
                "stale read: case {case} step {step} txid {txid} -> {head}"
            );
            if paused.is_none() && retain > 0 {
                paused = Some((bucket.fork(), head, next));
            }
        }
        for f in &mut followers {
            f.catch_up().unwrap();
            assert_follows(&bucket, f, &w);
        }
    }
    println!("kept some L1: {kept_some}, lost all: {lost_all}, mid-transaction: {isolated}, ghosts: {ghosts}");
    assert!(
        kept_some > 20 && isolated > 10 && ghosts > 0,
        "the cases no longer reach what they are here for"
    );
}

// Four tests, so they run side by side.
#[test]
fn random_histories_never_show_a_follower_a_stale_row_1() {
    random_histories(0..3);
}
#[test]
fn random_histories_never_show_a_follower_a_stale_row_2() {
    random_histories(3..6);
}
#[test]
fn random_histories_never_show_a_follower_a_stale_row_3() {
    random_histories(6..9);
}
#[test]
fn random_histories_never_show_a_follower_a_stale_row_4() {
    random_histories(9..12);
}
