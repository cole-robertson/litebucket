//! Somebody puts the bucket back to an older state while the app runs: a restore by the provider, old versions, a copy. The app's next
//! commit would leave a hole behind it: every COMMIT says OK, and after a restart nobody can open the database.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    MergeConflictPolicy, S3SqliteDb, S3VfsOptions, SyncMode, branch_sqlite_prefix_with_store_keys, merge_branch_with_store, shred_prefix_with_store,
};

type Objects = BTreeMap<String, (Bytes, u64)>;
type OnDelete = Box<dyn FnMut(&str) -> (bool, bool) + Send>;
type OnLook = Box<dyn FnMut() -> Option<S3Error> + Send>;

#[derive(Default)]
struct Bucket {
    objects: Mutex<Objects>,
    tag: AtomicU64,
    delay_ms: AtomicU64,
    requests: AtomicUsize,
    /// Runs once, right before the next part of a commit is read.
    before_a_look: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// What a look at a commit gets instead of its answer.
    on_look: Mutex<Option<OnLook>>,
    /// The next look at this commit takes 3 s.
    slow_look: Mutex<Option<String>>,
    /// The bucket says that this file isn't there. Lists say so, too, if it's `true`.
    denied: Mutex<Option<(String, bool)>>,
    /// Looks at a commit that wasn't there.
    not_there: AtomicUsize,
    /// The next upload of a commit gets no answer. Whether it arrives all the same.
    silent_upload: Mutex<Option<bool>>,
    /// What becomes of a DELETE. It gets the name, and says whether it's done, and whether an answer comes.
    on_delete: Mutex<Option<OnDelete>>,
}

impl Bucket {
    fn asked(&self) {
        self.requests.fetch_add(1, SeqCst);
        std::thread::sleep(Duration::from_millis(self.delay_ms.load(SeqCst)));
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        self.asked();
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
    fn no_answer<T>(key: &str) -> Result<T, S3Error> {
        Err(S3Error::Status { status: 503, key: key.into(), body: "test".into() })
    }
    fn get(&self, key: &str) -> Result<(Bytes, u64), S3Error> {
        self.objects.lock().unwrap().get(key).cloned().ok_or_else(|| S3Error::NotFound(key.into()))
    }
    fn now(&self) -> Objects {
        self.objects.lock().unwrap().clone()
    }
    /// Only the files that `which` takes. The others stay as they are.
    fn put_back(&self, old: &Objects, which: impl Fn(&str) -> bool) {
        let mut objects = self.objects.lock().unwrap();
        objects.retain(|key, _| !which(key));
        objects.extend(old.iter().filter(|(key, _)| which(key)).map(|(key, file)| (key.clone(), file.clone())));
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.asked();
        self.get(key).map(|(body, tag)| ObjectData { body, etag: tag.to_string() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        self.get_range_with_etag(key, start, end).map(|(body, _)| body)
    }
    fn get_range_with_etag(&self, key: &str, start: u64, end: u64) -> Result<(Bytes, Option<String>), S3Error> {
        // Not in one expression: `first` asks this bucket, too, and the lock would still be held.
        let first = if key.contains("/ltx/") { self.before_a_look.lock().unwrap().take() } else { None };
        if let Some(first) = first {
            first();
        }
        self.asked();
        if key.contains("/ltx/") {
            let slow = self.slow_look.lock().unwrap().take_if(|slow| slow == key && (start, end) == (0, 63));
            if slow.is_some() {
                std::thread::sleep(Duration::from_secs(3));
            }
            if let Some(e) = self.on_look.lock().unwrap().as_mut().and_then(|on_look| on_look()) {
                return Err(e);
            }
            if self.denied.lock().unwrap().as_ref().is_some_and(|(denied, _)| denied == key) {
                return Err(S3Error::NotFound(key.into()));
            }
        }
        let (body, tag) = self.get(key).inspect_err(|_| {
            self.not_there.fetch_add(1, SeqCst);
        })?;
        Ok((body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())), Some(tag.to_string())))
    }
    fn get_object_if_none_match(&self, key: &str, etag: &str) -> Result<Option<ObjectData>, S3Error> {
        self.get_object(key).map(|found| Some(found).filter(|found| found.etag != etag))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let silent = if key.contains("/ltx/") { self.silent_upload.lock().unwrap().take() } else { None };
        if silent != Some(false) {
            let etag = self.put(key, body, |tag| tag.is_none())?;
            if silent.is_none() {
                return Ok(etag);
            }
        }
        Self::no_answer(key)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |tag| tag.is_some_and(|tag| tag.to_string() == etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.asked();
        let mut on_delete = self.on_delete.lock().unwrap().take();
        let (done, answers) = on_delete.as_mut().map_or((true, true), |on_delete| on_delete(key));
        if on_delete.is_some() {
            *self.on_delete.lock().unwrap() = on_delete;
        }
        if done {
            self.objects.lock().unwrap().remove(key);
        }
        if answers { Ok(()) } else { Self::no_answer(key) }
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.asked();
        let objects = self.objects.lock().unwrap();
        let denied = self.denied.lock().unwrap().clone().filter(|(_, in_lists)| *in_lists).map(|(key, _)| key);
        let listed = objects.iter().filter(|(key, _)| key.starts_with(prefix) && Some(*key) != denied.as_ref());
        Ok(listed.map(|(key, (body, tag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: tag.to_string() }).collect())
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
    fn supports_parallel_io(&self) -> bool {
        true
    }
}

fn open(bucket: &Arc<Bucket>, sync_mode: SyncMode, write_lease: bool) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app/db");
    (opts.sync_mode, opts.write_lease, opts.write_lease_ttl_ms) = (sync_mode, write_lease, 1_000);
    opts.flush_interval_ms = 0; // only when it is asked to
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap()
}

/// One commit, and whether it is in the bucket. In batched mode only the flush says that.
fn write(db: &S3SqliteDb, id: i64) -> Result<(), String> {
    db.conn().execute("INSERT INTO t VALUES (?1)", [id]).map_err(|e| e.to_string())?;
    db.flush().map(drop).map_err(|e| e.to_string())
}

fn ids(db: &S3SqliteDb) -> Vec<i64> {
    let mut all = db.conn().prepare("SELECT id FROM t ORDER BY id").unwrap();
    all.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// An app with the commits 1 to 10, and with two more on top of a snapshot if `compacted`.
fn app(bucket: &Arc<Bucket>, sync_mode: SyncMode, write_lease: bool, compacted: bool) -> S3SqliteDb {
    let db = open(bucket, sync_mode, write_lease);
    db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    (1..=8).for_each(|id| write(&db, id).unwrap());
    if compacted {
        db.compact().unwrap();
    }
    (9..=10).for_each(|id| write(&db, id).unwrap());
    db
}

/// All cases at the same time, because most of the time they wait.
fn all_at_once<T: Sync>(cases: &[T], wrong: impl Fn(&T) -> Option<String> + Sync) {
    let found: Vec<String> = std::thread::scope(|s| {
        let all: Vec<_> = cases.iter().map(|case| s.spawn(|| wrong(case))).collect();
        all.into_iter().filter_map(|case| case.join().unwrap()).collect()
    });
    assert!(found.is_empty(), "{} of {}:\n{}", found.len(), cases.len(), found.join("\n"));
}

fn every_way() -> impl Iterator<Item = (SyncMode, bool, bool)> {
    [SyncMode::Strict, SyncMode::Batched].into_iter().flat_map(|m| [true, false].into_iter().flat_map(move |l| [true, false].map(|c| (m, l, c))))
}

/// The app goes on writing. Not one of its commits may count, because nobody could open the database after that. And it keeps
/// what it has: that's the newest state there is.
#[test]
fn no_commit_goes_on_top_of_a_hole() {
    let mut wrong = Vec::new();
    for (sync_mode, write_lease, compacted) in every_way() {
        for (files, last_is_compacted) in [("", false), ("", true), ("/ltx/", false)] {
            let case = format!("{sync_mode:?}, lease {write_lease}, compacted {compacted}, the last one too {last_is_compacted}, put back: '{files}'");
            let bucket = Arc::new(Bucket::default());
            let db = app(&bucket, sync_mode, write_lease, compacted);
            let old = bucket.now();
            (11..=15).for_each(|id| write(&db, id).unwrap());
            if last_is_compacted {
                db.compact().unwrap();
            }
            bucket.put_back(&old, |key| key.contains(files));

            let said_ok = (101..=103).filter(|id| write(&db, *id).is_ok()).count();
            let still_there = ids(&db);
            drop(db);
            let next = std::panic::catch_unwind(|| {
                let next = open(&bucket, sync_mode, write_lease);
                let found = ids(&next);
                let since = Instant::now();
                while write(&next, 201).is_err() {
                    assert!(since.elapsed() < Duration::from_secs(5), "it can't write");
                }
                found
            });
            if said_ok > 0 || !still_there.starts_with(&(1..=15).collect::<Vec<_>>()) || next.as_ref().ok() != Some(&(1..=10).collect()) {
                wrong.push(format!("{case}: {said_ok} of 3 said OK, the app has {still_there:?}, the next one {:?}", next.ok()));
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 24:\n{}", wrong.len(), wrong.join("\n"));
}

/// What an operator or another process does every day. The commit before is gone, or looks different, and all is well.
#[test]
fn a_commit_that_is_in_a_snapshot_or_was_only_copied_is_not_missing() {
    let mut wrong = Vec::new();
    for (sync_mode, write_lease, compacted) in every_way() {
        for what in ["cleaned up", "cleaned up right before the look", "copied by the provider", "only the manifest put back"] {
            let case = format!("{sync_mode:?}, lease {write_lease}, compacted {compacted}, {what}");
            let bucket = Arc::new(Bucket::default());
            let db = app(&bucket, sync_mode, write_lease, compacted);
            let old = bucket.now();
            (11..=15).for_each(|id| write(&db, id).unwrap());
            let clean_up = {
                let bucket = Arc::clone(&bucket);
                move || {
                    let other = open(&bucket, SyncMode::Strict, false);
                    let txid = other.compact().unwrap().snapshot_txid;
                    bucket.objects.lock().unwrap().retain(|key, _| !key.contains("/ltx/") || !key.ends_with(&format!("{txid:016x}.ltx")));
                }
            };
            match what {
                "cleaned up" => clean_up(),
                "cleaned up right before the look" => *bucket.before_a_look.lock().unwrap() = Some(Box::new(clean_up)),
                "copied by the provider" => bucket.objects.lock().unwrap().values_mut().for_each(|file| file.1 += 1_000_000),
                _ => bucket.put_back(&old, |key| key.ends_with("manifest.json")),
            }
            // It may have to look first, but then it goes on.
            let since = Instant::now();
            let mut last = write(&db, 101);
            while last.is_err() && since.elapsed() < Duration::from_secs(3) {
                std::thread::sleep(Duration::from_millis(20));
                last = write(&db, 101);
            }
            *bucket.before_a_look.lock().unwrap() = None;
            drop(db);
            let found = ids(&open(&bucket, sync_mode, false));
            if last.is_err() || found != (1..=15).chain([101]).collect::<Vec<_>>() {
                wrong.push(format!("{case}: {last:?}, in the bucket {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 32:\n{}", wrong.len(), wrong.join("\n"));
}

fn cases<T: Copy>(whats: &[T]) -> Vec<((SyncMode, bool, bool), T)> {
    every_way().flat_map(|way| whats.iter().map(move |what| (way, *what))).collect()
}

/// Writes it, or uploads it, until it's there. Its row can be there already, also after an error.
fn write_it(db: &S3SqliteDb, id: i64) -> Result<(), String> {
    let since = Instant::now();
    loop {
        let res = if ids(db).contains(&id) { db.flush().map(drop).map_err(|e| e.to_string()) } else { write(db, id) };
        if res.is_ok() || since.elapsed() > Duration::from_secs(3) {
            return res;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// An answer that isn't clear, for as long as it takes. Each commit counts, and the app goes on writing. Once the bucket answers again, the
/// looks are made up for. So if somebody has put the bucket back meanwhile, what was uploaded after the hole goes, and the rest can be
/// opened.
#[test]
fn an_unclear_look_is_made_up_for() {
    let answers = ["503", "403", "too slow", "a page of a proxy"];
    let when: Vec<_> = answers.iter().flat_map(|answer| ["never", "before the first one", "in between"].map(|when| (*answer, when))).collect();
    all_at_once(&cases(&when), |((sync_mode, write_lease, compacted), (answer, when))| {
        let bucket = Arc::new(Bucket::default());
        let db = app(&bucket, *sync_mode, *write_lease, *compacted);
        let old = bucket.now();
        (11..=13).for_each(|id| write(&db, id).unwrap());
        let answer = *answer;
        *bucket.on_look.lock().unwrap() = Some(Box::new(move || {
            Some(match answer {
                "503" => S3Error::Status { status: 503, key: "a commit".into(), body: "test".into() },
                "403" => S3Error::Status { status: 403, key: "a commit".into(), body: "test".into() },
                "too slow" => S3Error::TooSlow("test".into()),
                _ => S3Error::Config("this is no commit".into()),
            })
        }));
        let mut said = Vec::new();
        if *when == "before the first one" {
            bucket.put_back(&old, |_| true);
        }
        said.push(write(&db, 14));
        let with_14 = bucket.now();
        said.push(write(&db, 15));
        if *when == "in between" {
            bucket.put_back(&with_14, |_| true);
        }
        said.extend((16..=17).map(|id| write(&db, id)));
        *bucket.on_look.lock().unwrap() = None;
        std::thread::sleep(Duration::from_millis(5_100));
        let after: Vec<_> = (18..=19).map(|id| write(&db, id)).collect();
        let here = ids(&db);
        drop(db);
        let next = std::panic::catch_unwind(|| ids(&open(&bucket, *sync_mode, false))).ok();
        let (goes_on, there) = match *when {
            "never" => (true, 1..=19),
            "in between" => (false, 1..=14),
            _ => (false, 1..=10),
        };
        let right = said.iter().all(Result::is_ok) && after.iter().all(|res| res.is_ok() == goes_on) && here.starts_with(&(1..=17).collect::<Vec<_>>());
        (!right || next != Some(there.collect())).then(|| {
            format!("{sync_mode:?}, lease {write_lease}, compacted {compacted}, {answer}, put back {when}: {said:?}, then {after:?}, the app has {here:?}, the next one {next:?}")
        })
    });
}

/// An upload or a look without an answer, one time. No row is lost, none is there twice, and the app goes on.
#[test]
fn no_answer_is_not_a_missing_commit() {
    let whats = [(1, None), (3, None), (0, Some(true)), (1, Some(true)), (0, Some(false)), (1, Some(false))];
    all_at_once(&cases(&whats), |((sync_mode, write_lease, compacted), (looks, upload))| {
        let bucket = Arc::new(Bucket::default());
        let db = app(&bucket, *sync_mode, *write_lease, *compacted);
        let mut left = *looks;
        *bucket.on_look.lock().unwrap() = Some(Box::new(move || {
            left -= 1;
            (left >= 0).then(|| S3Error::Status { status: 503, key: "a commit".into(), body: "test".into() })
        }));
        *bucket.silent_upload.lock().unwrap() = *upload;
        let first = write(&db, 11);
        let last = write_it(&db, 12);
        *bucket.on_look.lock().unwrap() = None;
        let here = ids(&db);
        drop(db);
        let found = ids(&open(&bucket, *sync_mode, false));
        // A COMMIT that failed can be saved all the same. One that said OK has to be.
        let without_11 = || first.is_err() && *sync_mode == SyncMode::Strict && found == (1..=10).chain([12]).collect::<Vec<_>>();
        let whole = found == (1..=12).collect::<Vec<_>>() || without_11();
        // Without an answer to the upload itself, the COMMIT fails, as before. A look alone never does that.
        (last.is_err() || here != found || !whole || upload.is_none() && first.is_err()).then(|| {
            format!("{sync_mode:?}, lease {write_lease}, compacted {compacted}, {looks} looks, upload {upload:?}: {first:?}, then {last:?}, the app has {here:?}, the bucket {found:?}")
        })
    });
}

/// A cache in front of the bucket can say "not there" about a file that is. If the list says something else, the app goes on. If all answers
/// are wrong, the app stops, because it can't know that. But as soon as they are right again, it goes on by itself.
#[test]
fn a_wrong_no_does_not_stop_an_app_for_good() {
    all_at_once(&cases(&[false, true]), |((sync_mode, write_lease, compacted), in_lists)| {
        let bucket = Arc::new(Bucket::default());
        let db = app(&bucket, *sync_mode, *write_lease, *compacted);
        *bucket.denied.lock().unwrap() = Some((format!("app/db/ltx/{:016x}.ltx", db.current_txid()), *in_lists));
        let while_wrong: Vec<_> = (11..=13).map(|id| write(&db, id).is_ok()).collect();
        let kept = ids(&db);
        *bucket.denied.lock().unwrap() = None;
        let after = write_it(&db, 14);
        let here = ids(&db);
        drop(db);
        let found = ids(&open(&bucket, *sync_mode, false));
        let expected: Vec<_> = if *in_lists { (1..=10).chain([14]).collect() } else { (1..=14).collect() };
        (while_wrong != [!in_lists; 3] || !kept.starts_with(&(1..=10).collect::<Vec<_>>()) || after.is_err() || here != found || found != expected).then(|| {
            format!("{sync_mode:?}, lease {write_lease}, compacted {compacted}, lists wrong, too: {in_lists}: OK {while_wrong:?}, then {after:?}, the app has {here:?}, the bucket {found:?}")
        })
    });
}

/// The look takes so long that a whole cleanup or merge gets between it and the upload. The commit before is gone then, and in a snapshot.
/// A cleanup always keeps the newest commit. So if it's quicker than that, there is nothing to see.
#[test]
fn a_cleanup_while_we_look() {
    let missed = AtomicUsize::new(0);
    all_at_once(&cases(&["our own cleanup", "somebody else's cleanup", "a merge"]), |((sync_mode, write_lease, _), what)| {
        let bucket = Arc::new(Bucket::default());
        drop(app(&bucket, SyncMode::Strict, false, false));
        let opts = |every| {
            let mut opts = S3VfsOptions::new("app/db");
            (opts.compact_every_txids, opts.retain_txids, opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (every, 1, true, 100);
            opts
        };
        let store = || Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>;
        let mut ours = opts(if *what == "our own cleanup" { 2 } else { 0 });
        (ours.sync_mode, ours.write_lease, ours.flush_interval_ms) = (*sync_mode, *write_lease, 0);
        let db = S3SqliteDb::open_with_store(store(), ours).unwrap();
        db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
        bucket.delay_ms.store(50, SeqCst);
        let done = std::sync::atomic::AtomicBool::new(false);
        let (said_ok, errors) = std::thread::scope(|s| {
            s.spawn(|| {
                for n in 0.. {
                    if done.load(SeqCst) || *what == "our own cleanup" {
                        break;
                    }
                    if *what == "a merge" {
                        let side = format!("side{n}");
                        let _ = branch_sqlite_prefix_with_store_keys(store(), "app/db", &side, None, false, None, None, true).and_then(|_| {
                            let mut opts = S3VfsOptions::new(&side);
                            opts.sync_mode = SyncMode::Strict;
                            S3SqliteDb::open_with_store(store(), opts)?.conn().execute("INSERT INTO t VALUES (?1)", [1_000 + n]).unwrap();
                            merge_branch_with_store(store(), &side, "app/db", None, MergeConflictPolicy::Fail, false, None, None)
                        });
                    }
                    let _ = S3SqliteDb::open_with_store(store(), opts(0)).and_then(|other| other.compact_and_gc());
                }
            });
            let (mut said_ok, mut errors) = (Vec::new(), Vec::new());
            for id in 11..=16 {
                *bucket.slow_look.lock().unwrap() = Some(format!("app/db/ltx/{:016x}.ltx", db.current_txid()));
                match write(&db, id) {
                    Ok(()) => said_ok.push(id),
                    Err(e) => errors.push(e),
                }
            }
            done.store(true, SeqCst);
            (said_ok, errors)
        });
        bucket.delay_ms.store(0, SeqCst);
        *bucket.slow_look.lock().unwrap() = None;
        let last = write_it(&db, 31);
        drop(db);
        let not_there = bucket.not_there.load(SeqCst);
        println!("{sync_mode:?}, lease {write_lease}, {what}: {not_there} times it was gone");
        missed.fetch_add(not_there, SeqCst);
        let found = ids(&open(&bucket, *sync_mode, false));
        let stopped = errors.iter().any(|e| !e.contains("locked") && !e.contains("fenced"));
        let lost: Vec<_> = said_ok.iter().filter(|id| !found.contains(id)).collect();
        let alone = *what != "a merge" && !errors.is_empty();
        (last.is_err() || stopped || alone || !lost.is_empty()).then(|| {
            format!("{sync_mode:?}, lease {write_lease}, {what}: OK {said_ok:?}, errors {errors:?}, then {last:?}, lost {lost:?}, the bucket {found:?}")
        })
    });
    println!("{} looks at a commit that a cleanup had taken away", missed.load(SeqCst));
    assert!(missed.load(SeqCst) > 0, "no cleanup got in between");
}

/// The look goes out together with the one at the manifest. A COMMIT takes one upload and one look, as before.
#[test]
fn a_commit_takes_as_long_as_before() {
    let bucket = Arc::new(Bucket::default());
    let db = app(&bucket, SyncMode::Strict, false, true);
    bucket.delay_ms.store(100, SeqCst);
    let commit = |id| {
        let (before, since) = (bucket.requests.load(SeqCst), Instant::now());
        write(&db, id).unwrap();
        (bucket.requests.load(SeqCst) - before, since.elapsed().as_millis())
    };
    let commits: Vec<_> = (11..=13).map(commit).collect();
    assert!(commits.iter().all(|(requests, _)| *requests == 3), "the upload, the manifest, the commit before: {commits:?}");
    // The fastest one: a busy machine makes them slower, and never faster.
    let ms = commits.iter().map(|(_, ms)| *ms).min().unwrap();
    assert!((200..300).contains(&ms), "100 ms for each request: {commits:?}");
    // Also right after our own compaction.
    let after: Vec<_> = (14..=16)
        .map(|id| {
            bucket.delay_ms.store(0, SeqCst);
            db.compact().unwrap();
            bucket.delay_ms.store(100, SeqCst);
            commit(id)
        })
        .collect();
    let ms = after.iter().map(|(_, ms)| *ms).min().unwrap();
    assert!(after.iter().all(|(requests, _)| *requests <= 3) && (200..300).contains(&ms), "right after a compaction: {after:?}");
}

/// Somebody deletes the database of an idle app and makes a new one with this name, or puts another one there. The app's next commit must not
/// damage the new one, whether that is shorter, exactly as long, or longer.
#[test]
fn a_new_database_under_an_idle_app_stays_whole() {
    let mut whats = Vec::new();
    for how in ["shred", "branch --force"] {
        for ahead in [-9_i64, -1, 0, 1, 6] {
            whats.extend(["never", "at its last commit", "two before its last"].map(|compacts| (how, ahead, compacts)));
        }
    }
    all_at_once(&cases(&whats), |((sync_mode, write_lease, compacted), (how, ahead, compacts))| {
        let bucket = Arc::new(Bucket::default());
        let store = || Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>;
        let db = app(&bucket, *sync_mode, *write_lease, *compacted);
        let name = if *how == "shred" { "app/db" } else { "other" };
        if *how == "shred" {
            shred_prefix_with_store(store(), "app/db").unwrap();
        }
        let commits = db.current_txid() as i64 + ahead;
        {
            let new = S3SqliteDb::open_with_store(store(), S3VfsOptions::new(name)).unwrap();
            for n in 1..=commits {
                match n {
                    1 => new.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap(),
                    _ => drop(new.conn().execute("INSERT INTO t VALUES (?1)", [1_000 + n]).unwrap()),
                }
                if *compacts == "at its last commit" && n == commits || *compacts == "two before its last" && n == commits - 2 {
                    new.compact_and_gc().unwrap();
                }
            }
        }
        if *how != "shred" {
            branch_sqlite_prefix_with_store_keys(store(), "other", "app/db", None, true, None, None, true).unwrap();
        }
        let said: Vec<_> = (101..=103).map(|id| write(&db, id)).collect();
        drop(db);
        let found = std::panic::catch_unwind(|| ids(&open(&bucket, *sync_mode, false))).ok();
        // If the app goes on with the new one, its rows from then on are in there, too.
        let right = found.as_ref().is_some_and(|found| found.iter().filter(|id| !(101..=103).contains(*id)).copied().eq((2..=commits).map(|n| 1_000 + n)));
        (!right).then(|| format!("{sync_mode:?}, lease {write_lease}, compacted {compacted}, {how}, {ahead} longer, compacts {compacts}: {said:?}, the new one {found:?}"))
    });
}

/// Our upload on top of the hole has to go again. But right after that, somebody else can open the older state and get as far as our
/// number. So a DELETE is never repeated without looking whose file it is.
#[test]
fn taking_our_upload_back_never_hits_somebody_elses() {
    for (what, tries) in [("no answer, not done", 2), ("no answer, done, and theirs is there now", 1), ("never done", 2)] {
        let bucket = Arc::new(Bucket::default());
        let db = app(&bucket, SyncMode::Strict, false, false);
        let old = bucket.now();
        write(&db, 11).unwrap();
        let ours = format!("app/db/ltx/{:016x}.ltx", db.current_txid() + 1);
        bucket.put_back(&old, |_| true);

        let sent = Arc::new(AtomicUsize::new(0));
        *bucket.on_delete.lock().unwrap() = Some(Box::new({
            let (bucket, ours, sent) = (Arc::clone(&bucket), ours.clone(), Arc::clone(&sent));
            move |key| {
                assert_eq!(key, ours);
                let first = sent.fetch_add(1, SeqCst) == 0;
                if what == "no answer, done, and theirs is there now" {
                    bucket.objects.lock().unwrap().insert(key.into(), (Bytes::from_static(&[7; 200]), 7_000));
                    return (false, false);
                }
                (what == "no answer, not done" && !first, what == "no answer, not done" && !first)
            }
        }));
        write(&db, 12).unwrap_err();
        *bucket.on_delete.lock().unwrap() = None;
        assert_eq!(sent.load(SeqCst), tries, "{what}");
        let left = bucket.now().get(&ours).map(|file| file.1);
        match what {
            "no answer, not done" => assert_eq!(left, None),
            "never done" => assert!(left.is_some() && litebucket_vfs::last_vfs_error().unwrap().contains(&ours), "{:?}", litebucket_vfs::last_vfs_error()),
            _ => assert_eq!(left, Some(7_000), "theirs is gone"),
        }
    }
}

/// The app hears it as an error it knows, with the reason, and each time it tries again. A transaction that is open can be ended.
#[test]
fn the_app_hears_why_it_can_only_read() {
    for (sync_mode, write_lease, _) in every_way().filter(|way| way.2) {
        for exclusive in [false, true] {
            let case = format!("{sync_mode:?}, lease {write_lease}, exclusive {exclusive}");
            let bucket = Arc::new(Bucket::default());
            let db = app(&bucket, sync_mode, write_lease, false);
            if exclusive {
                db.conn().execute_batch("PRAGMA locking_mode = EXCLUSIVE; SELECT * FROM t").unwrap();
            }
            let old = bucket.now();
            write(&db, 11).unwrap();
            bucket.put_back(&old, |_| true);
            let said_ok = db.conn().execute_batch("BEGIN; INSERT INTO t VALUES (12); COMMIT").is_ok();
            assert_eq!((said_ok, db.flush().is_err()), (sync_mode == SyncMode::Batched, sync_mode == SyncMode::Batched), "{case}");
            // The flush has said that this one is lost. With exclusive locking, a connection never reads anew, and goes on showing it.
            let has = if exclusive && said_ok { 12 } else { 11 };
            if !db.conn().is_autocommit() {
                db.conn().execute_batch("ROLLBACK").unwrap();
            }
            for _ in 0..3 {
                let e = db.conn().execute("INSERT INTO t VALUES (13)", []).expect_err(&case).to_string();
                assert!(e.contains("readonly") || exclusive, "{case}: {e}");
                let why = litebucket_vfs::last_vfs_error().unwrap_or_default();
                assert!(why.contains("put the bucket back") && why.contains("VACUUM INTO"), "{case}: {why}");
                assert_eq!(ids(&db), (1..=has).collect::<Vec<_>>(), "{case}");
            }
            let copy = std::env::temp_dir().join(format!("put-back-{}.sqlite3", uuid::Uuid::new_v4()));
            db.conn().execute_batch(&format!("VACUUM INTO 'file:{}?vfs=unix'", copy.display())).unwrap();
            let rows: i64 = rusqlite::Connection::open(&copy).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
            std::fs::remove_file(&copy).unwrap();
            assert_eq!(rows, has, "{case}: the copy that the line asks for");
        }
    }
}

/// Somebody puts the newest state back again. Then an app that has stopped goes on, whether it writes or only reads.
#[test]
fn an_app_goes_on_once_its_commit_is_there_again() {
    let bucket = Arc::new(Bucket::default());
    let writer = app(&bucket, SyncMode::Strict, false, false);
    let old = bucket.now();
    (11..=15).for_each(|id| write(&writer, id).unwrap());
    let newest = bucket.now();
    let mut opts = S3VfsOptions::new("app/db");
    (opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (true, 1);
    let reader = S3SqliteDb::open_with_store(Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap();
    let look = || {
        std::thread::sleep(Duration::from_millis(30));
        ids(&reader).len()
    };
    assert_eq!(look(), 15);
    bucket.put_back(&old, |_| true);
    write(&writer, 16).unwrap_err();
    assert_eq!([look(), look(), look()], [15; 3]);
    reader.conn().execute("INSERT INTO t VALUES (99)", []).unwrap_err();
    bucket.put_back(&newest, |_| true);
    write(&writer, 16).unwrap();
    let since = Instant::now();
    while look() < 16 {
        assert!(since.elapsed() < Duration::from_secs(3), "it still doesn't look for news");
    }
}

/// An app that only reads notices it, too, with its regular look for news. After a cleanup, its commit is gone from the list as well: that
/// costs one more request, and then it knows.
#[test]
fn an_app_that_only_reads_notices_it_too() {
    for what in ["put back", "cleaned up", "deleted", "nothing"] {
        let bucket = Arc::new(Bucket::default());
        let writer = app(&bucket, SyncMode::Strict, false, false);
        let old = bucket.now();
        (11..=15).for_each(|id| write(&writer, id).unwrap());
        let mut opts = S3VfsOptions::new("app/db");
        (opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (true, 1);
        let reader = S3SqliteDb::open_with_store(Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap();
        assert_eq!(ids(&reader).len(), 15);
        match what {
            "put back" => bucket.put_back(&old, |_| true),
            "cleaned up" => {
                writer.compact().unwrap();
                bucket.objects.lock().unwrap().retain(|key, _| !key.contains("/ltx/"));
            }
            "deleted" => drop(shred_prefix_with_store(Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>, "app/db").unwrap()),
            _ => {}
        }
        let look = || {
            let before = bucket.requests.load(SeqCst);
            assert_eq!(ids(&reader).len(), 15, "{what}");
            // Until the look in the background is through.
            let (since, mut last) = (Instant::now(), before);
            loop {
                std::thread::sleep(Duration::from_millis(30));
                let now = std::mem::replace(&mut last, bucket.requests.load(SeqCst));
                if last == now && now > before || since.elapsed() > Duration::from_secs(2) {
                    return last - before;
                }
            }
        };
        // The first ones can still overlap with the look before. To be sure, it asks four times: a list, the commit, the manifest, a list.
        let requests: usize = (0..3).map(|_| look()).sum();
        assert!(requests >= 4 || what != "put back", "{requests}");
        // It could also be a new database that is only just arriving. So it takes 120 looks, or a second.
        let since = Instant::now();
        while what == "put back" && since.elapsed() < Duration::from_millis(1_200) {
            look();
        }
        let later = look();
        let e = reader.conn().execute("INSERT INTO t VALUES (99)", []).err().map(|e| e.to_string()).unwrap_or_default();
        match what {
            "put back" => assert!(e.contains("readonly") && litebucket_vfs::last_vfs_error().unwrap().contains("put the bucket back"), "{e}"),
            "cleaned up" => assert_eq!((requests > 3, later, e.as_str()), (true, 1, ""), "in the end one list, and nothing else"),
            // The look leaves it alone. Only a commit is refused.
            "deleted" => assert!(!e.is_empty() && !e.contains("readonly"), "{e}"),
            _ => assert_eq!((later, e.as_str()), (1, "")),
        }
    }
}
