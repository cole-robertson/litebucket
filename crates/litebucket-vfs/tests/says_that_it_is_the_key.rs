//! With a missing or a wrong key, SQLite only says `disk I/O error`, and people look for a broken disk. So stderr says once that it's the
//! key, and names the variable, and `last_vfs_error` every time. Never if a file is damaged, and never any part of a key.
//!
//! And if encryption was asked for and the key is missing, everything goes into the bucket in clear text. That works, and stderr says it once.

use std::collections::BTreeMap;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, ReplicateDbTarget, ReplicatePoolConfig, S3SqliteDb, S3VfsOptions, SyncMode, VfsError, WalReplicatorPool, last_vfs_error,
};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
    whole_files: AtomicU64,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().unwrap().insert(key.into(), (body.into(), etag.clone()));
        etag
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.whole_files.fetch_add(u64::from(key.ends_with(".ltx")), SeqCst);
        let (body, etag) = self.objects.lock().unwrap().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.objects.lock().unwrap().get(key).ok_or_else(|| S3Error::NotFound(key.into()))?.0.clone();
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().unwrap().contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().unwrap().get(key).is_none_or(|(_, there)| there != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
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
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        true
    }
}

const ONE: [u8; 32] = [0x11; 32];
const OTHER: [u8; 32] = [0x22; 32];

fn opts(key: Option<[u8; 32]>) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new("shop");
    opts.disk_cache_bytes = 0;
    opts.encryption_key = key.map(EncryptionKey::from_bytes);
    opts
}

fn made_with(change: impl Fn(&mut S3VfsOptions), key: Option<[u8; 32]>) -> Arc<Bucket> {
    let bucket = Arc::new(Bucket::default());
    let mut opts = opts(key);
    change(&mut opts);
    let db = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, hex(randomblob(9000)))").unwrap();
    bucket
}

fn read(bucket: &Arc<Bucket>, opts: S3VfsOptions) -> Result<i64, VfsError> {
    let length = S3SqliteDb::open_with_store(bucket.clone(), opts)
        .and_then(|db| Ok(db.conn().query_row("SELECT sum(length(v)) FROM t", [], |r| r.get(0))?));
    if let Err(e) = &length {
        println!("\nTOLD {e} {}", last_vfs_error().unwrap_or_default());
    }
    length
}

/// Six tables, each in a file of its own under the old key, and then a commit with the new one. Whoever has only the new key can read page 1
/// and fails on every table. With both keys, only damaged files fail. Asks for all of them again and again, and returns how many whole files
/// were read for that.
fn six_files_in_turn(damaged: bool) -> u64 {
    let both = EncryptionKey::from_bytes(OTHER).with_previous(EncryptionKey::from_bytes(ONE));
    let bucket = made_with(|_| {}, Some(ONE));
    let write = |key: EncryptionKey, sql: &str| {
        let mut opts = opts(None);
        opts.encryption_key = Some(key);
        S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap().conn().execute_batch(sql).unwrap();
    };
    for i in 0..6 {
        write(EncryptionKey::from_bytes(ONE), &format!("CREATE TABLE t{i} (v TEXT); INSERT INTO t{i} VALUES (hex(randomblob(9000)))"));
    }
    write(both.clone(), "CREATE TABLE last (v)");
    if damaged {
        let mut objects = bucket.objects.lock().unwrap();
        // Not the newest one: page 1 is in there.
        for (body, _) in objects.iter_mut().filter(|(key, _)| key.ends_with(".ltx")).rev().skip(1).map(|(_, object)| object) {
            let mut bytes = body.to_vec();
            (bytes.len() / 3..bytes.len()).step_by(500).for_each(|i| bytes[i] ^= 1);
            *body = bytes.into();
        }
    }
    let mut opts = opts(None);
    opts.encryption_key = Some(if damaged { both } else { EncryptionKey::from_bytes(OTHER) });
    let db = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
    let before = bucket.whole_files.load(SeqCst);
    for i in 0..30 {
        let table = format!("SELECT sum(length(v)) FROM t{}", i % 6);
        db.conn().query_row(&table, [], |r| r.get::<_, i64>(0)).unwrap_err();
        println!("\nTOLD {}", last_vfs_error().unwrap());
    }
    bucket.whole_files.load(SeqCst) - before
}

fn scene(name: &str) {
    let usual = made_with(|_| {}, Some(ONE));
    match name {
        "no key" => drop(read(&usual, opts(None)).unwrap_err()),
        "another key, three times" => (0..3).for_each(|_| drop(read(&usual, opts(Some(OTHER))).unwrap_err())),
        "another key, compacted" => {
            S3SqliteDb::open_with_store(usual.clone(), opts(Some(ONE))).unwrap().compact_and_gc().unwrap();
            read(&usual, opts(Some(OTHER))).unwrap_err();
        }
        "a customer's key forgotten" => {
            let customers = made_with(|o| o.tenant_key_id = Some("acme".into()), Some(ONE));
            read(&customers, opts(Some(ONE))).unwrap_err();
        }
        "envelope, no key" | "envelope, another key" => {
            let own = made_with(|o| o.envelope_encryption = true, Some(ONE));
            read(&own, opts((name == "envelope, another key").then_some(OTHER))).unwrap_err();
        }
        "a key and no encryption" => drop(read(&made_with(|_| {}, None), opts(Some(ONE))).unwrap_err()),
        "a key and no encryption, compacted" => {
            let plain = made_with(|_| {}, None);
            S3SqliteDb::open_with_store(plain.clone(), opts(None)).unwrap().compact_and_gc().unwrap();
            read(&plain, opts(Some(ONE))).unwrap_err();
        }
        "damaged" | "damaged, another key" => {
            let mut objects = usual.objects.lock().unwrap();
            for (body, _) in objects.values_mut() {
                let mut bytes = body.to_vec();
                let middle = bytes.len() / 2;
                bytes[middle] ^= 1;
                *body = bytes.into();
            }
            drop(objects);
            read(&usual, opts(Some(if name == "damaged" { ONE } else { OTHER }))).unwrap_err();
        }
        "another key, six files in turn" => assert_eq!(six_files_in_turn(false), 1),
        "six damaged files in turn" => assert_eq!(six_files_in_turn(true), 4),
        "the right key" => assert_eq!(read(&usual, opts(Some(ONE))).unwrap(), 18_000),
        "the right key as the previous one" => {
            let mut opts = opts(None);
            opts.encryption_key = Some(EncryptionKey::from_bytes(OTHER).with_previous(EncryptionKey::from_bytes(ONE)));
            assert_eq!(read(&usual, opts).unwrap(), 18_000);
        }
        "in clear text, a customer" => {
            let bucket = made_with(|o| o.tenant_key_id = Some("acme".into()), None);
            let mut again = opts(None);
            again.tenant_key_id = Some("acme".into());
            let db = S3SqliteDb::open_with_store(bucket.clone(), again).unwrap();
            for i in 10..13 {
                db.conn().execute("INSERT INTO t VALUES (?1, 'x')", [i]).unwrap();
            }
        }
        "in clear text, an envelope, batched" => {
            let mut opts = opts(None);
            (opts.envelope_encryption, opts.sync_mode) = (true, SyncMode::Batched);
            let db = S3SqliteDb::open_with_store(Arc::new(Bucket::default()), opts).unwrap();
            db.conn().execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
            db.flush().unwrap();
        }
        // This one is a scene with LITEBUCKET_ENCRYPTION_KEY="".
        "in clear text, an empty variable" | "in clear text, and nobody asked" => drop(made_with(|_| {}, None)),
        "in clear text, a replicator" => {
            let file = std::env::temp_dir().join(format!("lb-clear-{}.sqlite3", uuid::Uuid::new_v4()));
            let app = rusqlite::Connection::open(&file).unwrap();
            app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
            let target = ReplicateDbTarget { path: file.clone(), prefix: "shop".into(), tenant_key_id: Some("acme".into()) };
            let config = ReplicatePoolConfig { dbs: vec![target], ..ReplicatePoolConfig::default() };
            let mut pool = WalReplicatorPool::new(Arc::new(Bucket::default()), None, config);
            for i in 0..3 {
                app.execute("INSERT INTO t VALUES (?1)", [i]).unwrap();
                assert!(pool.sync_pass().iter().all(Result::is_ok));
            }
            drop(app);
            for end in ["", "-wal", "-shm", "-litebucket-pos.json"] {
                let _ = std::fs::remove_file(format!("{}{end}", file.display()));
            }
        }
        "a customer's key, only read" => {
            let mut opts = opts(None);
            opts.tenant_key_id = Some("acme".into());
            read(&made_with(|_| {}, None), opts).unwrap();
        }
        "a customer's key" => drop(made_with(|o| o.tenant_key_id = Some("acme".into()), Some(ONE))),
        _ => unreachable!("{name}"),
    }
}

/// In a process of its own, because each line comes only once per process.
fn play(scene: &str, key: Option<&str>) -> Output {
    let mut program = Command::new(std::env::current_exe().unwrap());
    program.args(["--exact", "stderr_says_that_it_is_the_key", "--nocapture"]).env("KEY_SCENE", scene);
    for name in ["LITEBUCKET_ENCRYPTION_KEY", "LITEBUCKET_PREVIOUS_ENCRYPTION_KEY", "LITEBUCKET_ENCRYPTION_ENVELOPE", "LITEBUCKET_TENANT_KEY_ID"] {
        program.env_remove(name);
    }
    program.envs(key.map(|key| ("LITEBUCKET_ENCRYPTION_KEY", key))).output().unwrap()
}

#[test]
fn stderr_says_that_nothing_is_encrypted() {
    let app = "run `litebucket rekey --prefix 'shop'";
    let scenes = [
        ("in clear text, a customer", None, vec!["tenant_key_id is set, but LITEBUCKET_ENCRYPTION_KEY isn't", app, " --tenant-key-id 'acme'`"]),
        ("in clear text, a customer", Some(" "), vec!["tenant_key_id is set, but LITEBUCKET_ENCRYPTION_KEY is empty", app]),
        ("in clear text, an envelope, batched", None, vec!["LITEBUCKET_ENCRYPTION_ENVELOPE is set, but LITEBUCKET_ENCRYPTION_KEY isn't", app]),
        ("in clear text, an empty variable", Some(""), vec!["LITEBUCKET_ENCRYPTION_KEY is empty", app]),
        ("in clear text, a replicator", None, vec!["tenant_key_id is set", "start the replicator under a new name"]),
        ("in clear text, and nobody asked", None, vec![]),
        ("a customer's key, only read", None, vec![]),
        ("a customer's key", None, vec![]),
        ("no key", None, vec!["it is encrypted, and no key is set here"]), // and not the other line, too
    ];
    let mut wrong = Vec::new();
    for (scene, key, want) in scenes {
        let out = play(scene, key);
        let stderr = String::from_utf8_lossy(&out.stderr);
        let lines: Vec<&str> = stderr.lines().filter_map(|l| l.strip_prefix("[litebucket] ")).collect();
        let right = lines.len() == usize::from(!want.is_empty()) && want.iter().all(|words| lines[0].contains(words));
        if !out.status.success() || !right || lines.iter().any(|l| !l.starts_with("'shop' ")) {
            wrong.push(format!("{scene}, {key:?}: {}\n{stderr}", out.status));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn stderr_says_that_it_is_the_key() {
    if let Ok(name) = std::env::var("KEY_SCENE") {
        return scene(&name);
    }
    let scenes = [
        ("no key", Some("no key is set here")),
        ("another key, three times", Some("another key than the one that is set here")),
        ("another key, compacted", Some("another key than the one that is set here")),
        ("a customer's key forgotten", Some("tenant_key_id")),
        ("envelope, no key", Some("no key is set here")),
        ("envelope, another key", Some("or its manifest.json is damaged")),
        ("a key and no encryption", Some("isn't encrypted")),
        ("a key and no encryption, compacted", Some("isn't encrypted")),
        ("another key, six files in turn", Some("another key than the one that is set here")),
        ("six damaged files in turn", None),
        ("damaged", None),
        ("damaged, another key", None),
        ("the right key", None),
        ("the right key as the previous one", None),
    ];
    let mut wrong = Vec::new();
    for (scene, want) in scenes {
        let out = play(scene, None);
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        let lines: Vec<&str> = stderr.lines().filter_map(|l| l.strip_prefix("[litebucket] ")).collect();
        let told: Vec<&str> = stdout.lines().filter(|l| l.starts_with("TOLD ")).collect();
        let right = match want {
            Some(words) => {
                let same = lines.first().and_then(|l| l.split(" SQLite only says").next()).unwrap_or("nothing");
                lines.len() == 1
                    && ["'shop'", "LITEBUCKET_ENCRYPTION_KEY", words].iter().all(|w| same.contains(w))
                    && !told.is_empty()
                    && told.iter().all(|t| t.contains(same))
            }
            None => lines.is_empty() && !told.iter().any(|t| t.contains("can't be read")),
        };
        if !out.status.success() || !right || ["1111", "2222"].iter().any(|key| stderr.contains(key) || stdout.contains(key)) {
            wrong.push(format!("{scene}: {}\n{stderr}{}", out.status, told.join("\n")));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
