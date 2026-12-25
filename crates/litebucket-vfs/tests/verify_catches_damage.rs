//! Damage every kind of thing that `litebucket verify` looks at, and check that it still notices.
//! Also: what `verify` may cost (one download, bounded memory, no lock held while downloading).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use crc::{CRC_64_XZ, Crc};
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::ltx::{
    LTX_FLAG_INCREMENTAL, LTX_HEADER_SIZE, LtxHeader, encode_ltx_with_key, verify_full_ltx,
};
use litebucket_vfs::*;
use parking_lot::Mutex;

type Hook = Arc<dyn Fn(&str) + Send + Sync>;

/// An in-memory bucket that meters downloads.
#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicU64,
    requests: AtomicUsize,
    downloaded: AtomicU64,
    largest: AtomicU64,
    in_flight: AtomicU64,
    most_in_flight: AtomicU64,
    /// Called before a download starts, with its key.
    on_get: Mutex<Option<Hook>>,
}

impl Bucket {
    fn fork(&self) -> Arc<Self> {
        Arc::new(Self { objects: Mutex::new(self.objects.lock().clone()), ..Self::default() })
    }
    fn insert(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.etags.fetch_add(1, Ordering::Relaxed));
        self.objects.lock().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
    fn keys(&self, part: &str) -> Vec<String> {
        self.objects.lock().keys().filter(|k| k.contains(part)).cloned().collect()
    }
    fn body(&self, key: &str) -> Vec<u8> {
        self.objects.lock()[key].0.to_vec()
    }
    fn edit(&self, key: &str, f: impl FnOnce(&mut Vec<u8>)) {
        let mut body = self.body(key);
        f(&mut body);
        self.insert(key, body);
    }
    fn serve(&self, key: &str, cut: impl FnOnce(&Bytes) -> Bytes) -> Result<ObjectData, S3Error> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        let hook = self.on_get.lock().clone();
        if let Some(hook) = hook {
            hook(key);
        }
        let found = self.objects.lock().get(key).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        let body = cut(&body);
        let n = body.len() as u64;
        self.downloaded.fetch_add(n, Ordering::Relaxed);
        self.largest.fetch_max(n, Ordering::Relaxed);
        let now = self.in_flight.fetch_add(n, Ordering::Relaxed) + n;
        self.most_in_flight.fetch_max(now, Ordering::Relaxed);
        if n > 1 << 20 {
            std::thread::sleep(Duration::from_millis(5)); // Let downloads overlap.
        }
        self.in_flight.fetch_sub(n, Ordering::Relaxed);
        Ok(ObjectData { body, etag })
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.serve(key, Bytes::clone)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let cut = |b: &Bytes| b.slice((start as usize).min(b.len())..(end as usize + 1).min(b.len()));
        self.serve(key, cut).map(|o| o.body)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.insert(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.insert(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.insert(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock();
        let listed = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(listed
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
}

fn dy(b: &Arc<Bucket>) -> Arc<dyn BlockingObjectStore> {
    Arc::clone(b) as _
}

fn a_key() -> EncryptionKey {
    EncryptionKey::from_bytes([7; 32])
}

const CHUNK_PAGES: u32 = 16;

fn open(b: &Arc<Bucket>, key: Option<&EncryptionKey>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("db");
    o.encryption_key = key.cloned();
    o.snapshot_chunk_pages = CHUNK_PAGES;
    o.retain_txids = 100;
    S3SqliteDb::open_with_store(dy(b), o).unwrap()
}

/// `rows` rows of 1 KB. Commits 1 to 3, compacted into chunks of 16 pages.
fn compacted(rows: u32, key: Option<&EncryptionKey>) -> Arc<Bucket> {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, key);
    let exec = |sql: &str| db.conn().execute_batch(sql).unwrap();
    exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
    exec(&format!(
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {rows})
         INSERT INTO t SELECT i, hex(randomblob(500)) FROM s"
    ));
    exec("UPDATE t SET v = 'three' WHERE id = 3");
    db.compact_and_gc().unwrap();
    bucket
}

/// [`compacted`], and commits 4 to 6 on top.
fn with_tail(key: Option<&EncryptionKey>) -> Arc<Bucket> {
    let bucket = compacted(200, key);
    let db = open(&bucket, key);
    for id in 4..=6 {
        db.conn().execute("UPDATE t SET v = 'new' WHERE id = ?1", [id * 20]).unwrap();
    }
    bucket
}

fn verify(b: &Arc<Bucket>, key: Option<&EncryptionKey>) -> Result<DeepVerifyReport, VfsError> {
    verify_prefix_streaming_with_store(dy(b), "db", None, key.cloned())
}

fn frame(txid: u64) -> String {
    format!("db/ltx/{txid:016x}.ltx")
}

/// The chunk with pages 17 to 32. The commits of [`with_tail`] replace some of these, not 17 or 18.
fn second_chunk(b: &Bucket) -> String {
    let m: serde_json::Value = serde_json::from_slice(&b.body("db/manifest.json")).unwrap();
    m["chunks"][1]["key"].as_str().unwrap().to_string()
}

/// Change an LTX file and make both of its checksums right again.
fn forge(body: &mut [u8], f: impl FnOnce(&mut LtxHeader, &mut [u8])) {
    let mut hdr = LtxHeader::decode(body).unwrap();
    f(&mut hdr, &mut body[LTX_HEADER_SIZE..]);
    hdr.payload_crc64 = Crc::<u64>::new(&CRC_64_XZ).checksum(&body[LTX_HEADER_SIZE..]);
    body[..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
    verify_full_ltx(body).unwrap();
}

fn edit_manifest(b: &Bucket, f: impl FnOnce(&mut serde_json::Value)) {
    b.edit("db/manifest.json", |body| {
        let mut m = serde_json::from_slice(body).unwrap();
        f(&mut m);
        *body = serde_json::to_vec(&m).unwrap();
    });
}

type Damage = Box<dyn FnOnce(&Bucket, &str)>;

fn flip(at: impl Fn(usize) -> usize + 'static) -> Damage {
    Box::new(move |b, key| {
        b.edit(key, |body| {
            let at = at(body.len());
            body[at] ^= 1;
        })
    })
}

#[test]
fn every_kind_of_damage_is_noticed() {
    let key = a_key();
    for key in [None, Some(&key)] {
        let head_is_snapshot = compacted(200, key);
        let tail = with_tail(key);
        for good in [&head_is_snapshot, &tail] {
            let rep = verify(&good.fork(), key).unwrap();
            assert!(rep.ok && rep.sqlite_header_ok && rep.pages_verified == rep.commit_pages);
        }
        assert_eq!(verify(&head_is_snapshot, key).unwrap().manifest_checksum_matched, Some(true));
        let second = second_chunk(&tail);

        // Which bucket, what is damaged, how.
        let cases: Vec<(&Arc<Bucket>, &str, String, Damage)> = vec![
            (&tail, "chunk: page data", second.clone(), flip(|len| len - 5000)),
            (&tail, "chunk: last byte", second.clone(), flip(|len| len - 1)),
            (&tail, "chunk: page number", second.clone(), flip(|_| LTX_HEADER_SIZE + 3)),
            (&tail, "chunk: header", second.clone(), flip(|_| 20)),
            (&tail, "chunk: cut short", second.clone(), Box::new(|b, k| b.edit(k, |v| v.truncate(v.len() / 2)))),
            (&tail, "chunk: empty", second.clone(), Box::new(|b, k| b.edit(k, Vec::clear))),
            (&tail, "chunk: missing", second.clone(), Box::new(|b, k| drop(b.objects.lock().remove(k)))),
            (&tail, "chunk: of another txid", second.clone(), Box::new(|b, k| {
                b.edit(k, |v| forge(v, |h, _| h.max_txid -= 1))
            })),
            (&tail, "commit: page data", frame(5), flip(|len| len - 100)),
            (&tail, "commit: header", frame(5), flip(|_| 30)),
            (&tail, "commit: cut short", frame(5), Box::new(|b, k| b.edit(k, |v| v.truncate(v.len() - 1)))),
            (&tail, "commit: missing, a gap", frame(5), Box::new(|b, k| drop(b.objects.lock().remove(k)))),
            (&tail, "commit: another one's contents", frame(5), Box::new(|b, k| {
                let other = b.body(&frame(6));
                b.edit(k, |v| *v = other);
            })),
            (&tail, "old commit: page data", frame(2), flip(|len| len - 100)),
            (&tail, "old commit: header", frame(1), flip(|_| 30)),
            (&tail, "snapshot's own commit missing", frame(3), Box::new(|b, k| drop(b.objects.lock().remove(k)))),
            (&tail, "manifest: not JSON", String::new(), Box::new(|b, _| b.edit("db/manifest.json", |v| v.truncate(40)))),
            (&tail, "manifest: chunk of another database", String::new(), Box::new(|b, _| {
                edit_manifest(b, |m| m["chunks"][1]["key"] = "other/snapshots/c1.ltx".into())
            })),
            (&head_is_snapshot, "manifest: wrong checksum", String::new(), Box::new(|b, _| {
                edit_manifest(b, |m| m["db_checksum"] = 12345u64.into())
            })),
            // Files whose own checksums are right, with the wrong pages in them.
            (&head_is_snapshot, "chunk: two pages swapped", second_chunk(&head_is_snapshot), Box::new(|b, k| {
                b.edit(k, |v| {
                    forge(v, |h, payload| {
                        let (at, slot) = (h.index_byte_len(), h.stored_page_size());
                        let (a, b) = payload[at..].split_at_mut(slot);
                        a.swap_with_slice(&mut b[..slot]);
                    })
                })
            })),
        ];
        for (bucket, what, object, damage) in cases {
            let bucket = bucket.fork();
            damage(&bucket, &object);
            let result = verify(&bucket, key);
            assert!(!result.as_ref().is_ok_and(|r| r.ok), "not noticed: {what} (encrypted: {})", key.is_some());
        }

        // A commit whose page 1 is no SQLite header, written correctly.
        let bucket = tail.fork();
        let commit_pages = LtxHeader::decode(&bucket.body(&frame(6))).unwrap().commit_pages;
        let page1 = BTreeMap::from([(1, vec![b'x'; 4096])]);
        let body = encode_ltx_with_key(LTX_FLAG_INCREMENTAL, 4096, commit_pages, 7, 7, 1, &page1, key).unwrap();
        bucket.insert(&frame(7), body);
        assert!(!verify(&bucket, key).is_ok_and(|r| r.ok), "not noticed: page 1");
    }
}

#[test]
fn encryption_is_checked_page_by_page() {
    let key = a_key();
    let bucket = with_tail(Some(&key));
    let second = second_chunk(&bucket);
    assert!(verify(&bucket, Some(&EncryptionKey::from_bytes([8; 32]))).is_err(), "wrong key");
    assert!(verify(&bucket, None).is_err(), "no key");

    // Valid checksums throughout, so only authenticated decryption can tell.
    let swapped = bucket.fork();
    swapped.edit(&second, |v| {
        forge(v, |h, payload| {
            let (at, slot) = (h.index_byte_len(), h.stored_page_size());
            let (a, b) = payload[at..].split_at_mut(slot);
            a.swap_with_slice(&mut b[..slot]);
        })
    });
    let e = verify(&swapped, Some(&key)).unwrap_err().to_string();
    assert!(e.contains("crypto"), "page moved to another number: {e}");

    // A commit of page 9 alone: opening the database reads page 1, and would notice by itself.
    let commit_pages = LtxHeader::decode(&bucket.body(&frame(6))).unwrap().commit_pages;
    let page9 = |txid, key| {
        let page = BTreeMap::from([(9, vec![0; 4096])]);
        encode_ltx_with_key(LTX_FLAG_INCREMENTAL, 4096, commit_pages, txid, txid, 1, &page, key).unwrap()
    };
    let replayed = bucket.fork();
    replayed.insert(&frame(7), page9(6, Some(&key)));
    replayed.edit(&frame(7), |v| forge(v, |h, _| (h.min_txid, h.max_txid) = (7, 7)));
    let e = verify(&replayed, Some(&key)).unwrap_err().to_string();
    assert!(e.contains("crypto"), "page replayed from another commit: {e}");
    replayed.insert(&frame(7), page9(7, Some(&key)));
    assert!(verify(&replayed, Some(&key)).unwrap().ok, "the same page under its own txid");

    let bit = bucket.fork();
    bit.edit(&second, |v| forge(v, |h, payload| payload[h.index_byte_len() + 100] ^= 1));
    let e = verify(&bit, Some(&key)).unwrap_err().to_string();
    assert!(e.contains("crypto"), "altered ciphertext: {e}");

    let plain = bucket.fork();
    plain.insert(&frame(7), page9(7, None));
    let e = verify(&plain, Some(&key)).unwrap_err().to_string();
    assert!(e.contains("encryption downgrade"), "plaintext page: {e}");
}

/// A small database is stored twice: as a chunk, and inside `manifest.json`, which readers use.
#[test]
fn a_copy_in_the_manifest_that_differs_from_the_chunk_is_noticed() {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD;
    let bucket = compacted(5, None);
    let chunk = bucket.body(&bucket.keys("/snapshots/c")[0]);
    let mut other = chunk.clone();
    forge(&mut other, |h, payload| payload[h.index_byte_len() + 4096 + 4000] ^= 1);
    for (inline, same) in [(chunk, true), (other, false)] {
        let bucket = bucket.fork();
        edit_manifest(&bucket, |m| m["inline_chunk_b64"] = b64.encode(&inline).into());
        assert_eq!(verify(&bucket, None).is_ok_and(|r| r.ok), same);
    }
}

/// Before there were chunks, a snapshot was one file that the manifest named in `snapshot_key`.
#[test]
fn a_snapshot_from_before_chunks_is_checked() {
    let key = a_key();
    for key in [None, Some(&key)] {
        let bucket = compacted(5, key);
        edit_manifest(&bucket, |m| {
            assert_eq!(m["chunks"].as_array().unwrap().len(), 1);
            m["snapshot_key"] = m["chunks"][0]["key"].clone();
            m["chunks"] = serde_json::json!([]);
            m["chunk_pages"] = 0.into();
            m.as_object_mut().unwrap().remove("inline_chunk_b64");
        });
        let manifest: serde_json::Value = serde_json::from_slice(&bucket.body("db/manifest.json")).unwrap();
        let snapshot = manifest["snapshot_key"].as_str().unwrap().to_string();
        let rep = verify(&bucket, key).unwrap();
        assert!(rep.ok && rep.manifest_checksum_matched == Some(true));
        let damages: [Damage; 4] = [
            flip(|len| len - 100),
            flip(|_| 20),
            Box::new(|b, k| b.edit(k, |v| v.truncate(v.len() - 1))),
            Box::new(|b, k| b.edit(k, |v| forge(v, |h, _| h.max_txid -= 1))),
        ];
        for (i, damage) in damages.into_iter().enumerate() {
            let bucket = bucket.fork();
            damage(&bucket, &snapshot);
            let noticed = !verify(&bucket, key).is_ok_and(|r| r.ok);
            assert!(noticed, "damage {i} (encrypted: {})", key.is_some());
        }
    }
}

/// New with one download per object: the pages must also be where the page index says.
#[test]
fn page_numbers_that_disagree_with_the_manifest_are_noticed() {
    let bucket = with_tail(None);
    let second = second_chunk(&bucket);
    bucket.edit(&second, |v| forge(v, |_, payload| payload[3] ^= 0x40));
    let e = verify(&bucket, None).unwrap_err().to_string();
    assert!(e.contains("not stored where the page index says"), "{e}");
}

/// A large transaction is committed as new chunks that only its own commit refers to.
#[test]
fn chunks_of_an_uncompacted_large_commit_are_checked() {
    let key = a_key();
    for key in [None, Some(&key)] {
        let bucket = compacted(200, key);
        let known = bucket.keys("/snapshots/");
        let mut o = S3VfsOptions::new("db");
        o.encryption_key = key.cloned();
        o.snapshot_chunk_pages = CHUNK_PAGES;
        o.dirty_spill_pages = 8;
        let db = S3SqliteDb::open_with_store(dy(&bucket), o).unwrap();
        db.conn().execute_batch("UPDATE t SET v = hex(randomblob(500))").unwrap();
        drop(db);
        let new: Vec<String> =
            bucket.keys("/snapshots/c").into_iter().filter(|k| !known.contains(k)).collect();
        assert!(!new.is_empty(), "the commit wrote no chunks");
        assert!(verify(&bucket, key).unwrap().ok);
        for damage in [flip(|len| len - 5000), flip(|_| 20)] {
            let bucket = bucket.fork();
            damage(&bucket, &new[0]);
            assert!(verify(&bucket, key).is_err(), "encrypted: {}", key.is_some());
        }
    }
}

#[test]
fn a_sample_checks_the_whole_chain_and_only_some_pages() {
    let bucket = with_tail(None);
    let all = verify(&bucket, None).unwrap();
    let some = verify_prefix_streaming_with_store(dy(&bucket), "db", Some(10), None).unwrap();
    assert!(some.ok && some.mode == "deep_sampled" && some.db_checksum.is_none());
    assert!((10..=12).contains(&some.pages_verified), "{}", some.pages_verified);
    assert_eq!(some.verified_ltx_max_txid, all.verified_ltx_max_txid);
    bucket.edit(&frame(2), |v| *v.last_mut().unwrap() ^= 1);
    assert!(verify_prefix_streaming_with_store(dy(&bucket), "db", Some(10), None).is_err());
}

#[test]
fn an_empty_prefix_is_not_ok() {
    let bucket = Arc::new(Bucket::default());
    let rep = verify(&bucket, None).unwrap();
    assert!(!rep.ok);
    assert_eq!((rep.txid, rep.pages_verified, rep.db_checksum), (0, 0, None));
}

/// Chunks of 16 MB, as in production.
fn large(key: Option<&EncryptionKey>) -> Arc<Bucket> {
    let bucket = Arc::new(Bucket::default());
    let path = std::env::temp_dir().join(format!("lb-verify-{}.sqlite3", uuid::Uuid::new_v4()));
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF; CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB);
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 180)
         INSERT INTO t SELECT i, randomblob(1000000) FROM s",
    )
    .unwrap();
    drop(conn);
    push_sqlite_file_with_store_opts(dy(&bucket), "db", &path, false, key.cloned()).unwrap();
    std::fs::remove_file(&path).unwrap();
    bucket
}

#[test]
fn each_byte_is_downloaded_once_and_few_are_in_memory_at_a_time() {
    let key = a_key();
    let bucket = large(Some(&key)).fork();
    let stored: u64 = bucket.objects.lock().values().map(|(b, _)| b.len() as u64).sum();
    assert!(stored > 180_000_000);
    let rep = verify(&bucket, Some(&key)).unwrap();
    assert!(rep.ok);
    let downloaded = bucket.downloaded.load(Ordering::Relaxed);
    assert!(downloaded < stored + stored / 50, "{downloaded} bytes for {stored} stored");
    let requests = bucket.requests.load(Ordering::Relaxed);
    assert!(requests <= 60, "{requests} requests for {} MB", stored >> 20);
    assert!(bucket.largest.load(Ordering::Relaxed) <= 5 << 20);
    assert!(bucket.most_in_flight.load(Ordering::Relaxed) <= 16 * (5 << 20));
}

#[test]
fn the_local_copy_is_the_database() {
    let key = a_key();
    let bucket = with_tail(Some(&key));
    let path = std::env::temp_dir().join(format!("lb-verify-{}.sqlite3", uuid::Uuid::new_v4()));
    let (rep, check) =
        verify_prefix_with_local_copy(dy(&bucket), "db", &path, Some(key.clone())).unwrap();
    assert!(rep.ok);
    assert_eq!(check, "ok");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let pulled = path.with_extension("pulled");
    pull_sqlite_file_with_store_opts(dy(&bucket), "db", &pulled, None, Some(key.clone())).unwrap();
    assert!(std::fs::read(&path).unwrap() == std::fs::read(&pulled).unwrap());
    // Never writes over a file that is already there.
    assert!(verify_prefix_with_local_copy(dy(&bucket), "db", &path, Some(key)).is_err());
    for p in [&path, &pulled] {
        std::fs::remove_file(p).unwrap();
    }
}

/// `all_open_dbs_stats` takes the lock of every open database, this one included.
#[test]
fn the_database_stays_usable_during_a_verify() {
    let bucket = with_tail(None).fork();
    let db = open(&bucket, None);
    let blocked = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&blocked);
    *bucket.on_get.lock() = Some(Arc::new(move |_| {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(all_open_dbs_stats().len()));
        if rx.recv_timeout(Duration::from_secs(5)).is_err() {
            count.fetch_add(1, Ordering::Relaxed);
        }
    }));
    assert_eq!(db.verify_ltx_chain().unwrap(), 6);
    assert_eq!(blocked.load(Ordering::Relaxed), 0, "downloads with the lock held");
}

#[test]
fn a_writer_that_compacts_meanwhile_is_no_damage() {
    for deep in [false, true] {
        let bucket = with_tail(None).fork();
        let reader = open(&bucket, None);
        // Opening the database reads the commit once. When `verify` then downloads it, a writer has
        // just replaced everything that was listed.
        let (b, reads) = (Arc::downgrade(&bucket), AtomicUsize::new(0));
        *bucket.on_get.lock() = Some(Arc::new(move |key| {
            if key == frame(5) && reads.fetch_add(1, Ordering::Relaxed) == deep as usize {
                let bucket = b.upgrade().unwrap();
                let mut o = S3VfsOptions::new("db");
                o.snapshot_chunk_pages = CHUNK_PAGES;
                o.retain_txids = 1;
                let db = S3SqliteDb::open_with_store(dy(&bucket), o).unwrap();
                for id in 1..=9 {
                    db.conn().execute("UPDATE t SET v = 'later' WHERE id = ?1", [id * 20]).unwrap();
                }
                db.compact_and_gc().unwrap();
                assert!(bucket.keys(&frame(5)).is_empty());
            }
        }));
        if deep {
            let rep = verify(&bucket, None).unwrap();
            assert!(rep.ok);
        } else {
            assert_eq!(reader.verify_ltx_chain().unwrap(), 15);
        }
    }
}
