//! `PRAGMA integrity_check` for a database in S3, run on a local copy of it.
//!
//! The check looks up every row in every index, in random order. Through the VFS, each lookup
//! becomes a request once the indexes outgrow the page cache: about 90,000 requests at 100 MB.
//! So the pages are downloaded once, in parallel, to a temp file, and SQLite checks that file.
//!
//! The temp file holds plaintext, also when the database is encrypted. On Unix it has lost its name
//! before the first page is written to it, so nobody can open it by path, and the system frees it
//! when this process ends, however it ends.

use std::fs::File;
use std::path::{Path, PathBuf};

use litebucket_cas::S3Error;
use rusqlite::Connection;
use tracing::warn;

use crate::disk_cache::{MIN_FREE_DISK_HEADROOM_BYTES, available_disk_bytes};
use crate::vfs::{DownloadError, S3SqliteDb, VfsError, download_pages, open_local_sqlite};

/// The version that was checked, and SQLite's verdict: `ok`, or the first problem it found.
///
/// A caller that publishes `db` afterwards must make sure that it publishes this `txid`.
pub(crate) struct CheckedVersion {
    pub txid: u64,
    pub verdict: String,
}

/// Run `PRAGMA integrity_check` on the version that `db` has open.
pub(crate) fn check_integrity(db: &S3SqliteDb) -> Result<CheckedVersion, VfsError> {
    let checked = check_integrity_in(db, &std::env::temp_dir());
    #[cfg(test)]
    tests::run_after_check();
    checked
}

fn check_integrity_in(db: &S3SqliteDb, temp_dir: &Path) -> Result<CheckedVersion, VfsError> {
    let (prefix, bytes, fits_in_cache) = db.size_for_check();
    if fits_in_cache {
        // Every page is requested once at most, and nothing touches the disk.
        return check_over_network(db);
    }
    let why = match ScratchFile::create(temp_dir, bytes) {
        Ok(scratch) => match check_copy(db, &scratch) {
            Ok(checked) => return Ok(checked),
            Err(DownloadError::Db(e)) => return Err(e),
            Err(DownloadError::Disk(e)) => format!("writing to {} failed ({e})", temp_dir.display()),
        },
        Err(why) => why,
    };
    warn!(
        "{why}, so the integrity check of '{prefix}' reads its {} MB page by page over the network. \
         That takes minutes at 50 MB and can take hours from 100 MB. To make it fast, set TMPDIR to \
         a directory on a disk with {} MB free",
        bytes >> 20,
        space_needed(bytes) >> 20,
    );
    check_over_network(db)
}

fn check_copy(db: &S3SqliteDb, scratch: &ScratchFile) -> Result<CheckedVersion, DownloadError> {
    let copy = match download_pages(db, &scratch.file) {
        // A writer compacted and removed objects this handle still pointed at. Start over from the
        // version it left behind.
        Err(DownloadError::Db(VfsError::S3(S3Error::NotFound(_)))) if db.reindex_after_gc()? => {
            scratch.file.set_len(0).map_err(DownloadError::Disk)?;
            download_pages(db, &scratch.file)?
        }
        result => result?,
    };
    let check = || -> Result<String, rusqlite::Error> {
        scratch.conn.execute_batch("PRAGMA temp_store = MEMORY;")?;
        integrity_check(&scratch.conn)
    };
    let verdict = check();
    if !verdict.as_ref().is_ok_and(|v| v == "ok") {
        // The disk may have accepted pages and then failed to store them, which only a sync tells.
        // That must not pass for a corrupt database.
        scratch.file.sync_data().map_err(DownloadError::Disk)?;
    }
    Ok(CheckedVersion { txid: copy.txid, verdict: verdict.map_err(VfsError::from)? })
}

/// Check through the VFS. Needs no disk, and is slow for a database that outgrows the page cache.
fn check_over_network(db: &S3SqliteDb) -> Result<CheckedVersion, VfsError> {
    let txid = db.current_txid();
    let verdict = integrity_check(db.conn())?;
    let now = db.current_txid();
    if now != txid {
        return Err(VfsError::S3(S3Error::PreconditionFailed(format!(
            "'{}' moved from txid {txid} to {now} while it was being checked; try again",
            db.size_for_check().0
        ))));
    }
    Ok(CheckedVersion { txid, verdict })
}

fn integrity_check(conn: &Connection) -> Result<String, rusqlite::Error> {
    conn.query_row("PRAGMA integrity_check;", [], |r| r.get(0))
}

fn space_needed(bytes: u64) -> u64 {
    bytes.saturating_add(MIN_FREE_DISK_HEADROOM_BYTES)
}

/// An empty file on disk, open twice: for us to fill, and for SQLite to check.
struct ScratchFile {
    // Dropped in this order: SQLite lets go first, the directory goes last.
    conn: Connection,
    file: File,
    _dir: PrivateDir,
}

impl ScratchFile {
    /// `Err` says, for the person waiting, why there can be no local copy of `bytes` bytes.
    fn create(temp_dir: &Path, bytes: u64) -> Result<Self, String> {
        let shown = temp_dir.display();
        if is_memory_backed(temp_dir) {
            return Err(format!("{shown} is kept in memory, not on a disk"));
        }
        if let Some(free) = available_disk_bytes(temp_dir)
            && free < space_needed(bytes)
        {
            return Err(format!("{shown} has only {} MB free", free >> 20));
        }
        let no = |e: &dyn std::fmt::Display| format!("no file can be created in {shown} ({e})");
        let dir = PrivateDir::create_in(temp_dir).map_err(|e| no(&e))?;
        let path = dir.0.join("copy.sqlite3");
        let mut options = File::options();
        options.create_new(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let file = options.open(&path).map_err(|e| no(&e))?;
        let conn = open_local_sqlite(&path).map_err(|e| no(&e))?;
        #[cfg(unix)]
        {
            // Both handles stay good. The directory may outlive this on NFS; dropping it retries.
            std::fs::remove_file(&path).map_err(|e| no(&e))?;
            let _ = std::fs::remove_dir(&dir.0);
        }
        Ok(Self { conn, file, _dir: dir })
    }
}

/// A new directory that only this user can enter, removed with its contents on drop.
struct PrivateDir(PathBuf);

impl PrivateDir {
    fn create_in(parent: &Path) -> std::io::Result<Self> {
        let path = parent.join(format!("litebucket-check-{}", uuid::Uuid::new_v4().simple()));
        #[allow(unused_mut)]
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for PrivateDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Whether files in `dir` live in RAM, where a copy of the database could use up all of it.
#[cfg(target_os = "linux")]
fn is_memory_backed(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    const TMPFS: u32 = 0x0102_1994;
    const RAMFS: u32 = 0x8584_58F6;
    let Ok(dir) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: all-zero bytes are a valid `statfs`.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: a NUL-terminated path and a buffer of the right type.
    let rc = unsafe { libc::statfs(dir.as_ptr(), &mut st) };
    rc == 0 && matches!(st.f_type as u32, TMPFS | RAMFS)
}

#[cfg(not(target_os = "linux"))]
fn is_memory_backed(_dir: &Path) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3MetricsSnapshot};
    use parking_lot::Mutex;

    use super::*;
    use crate::crypto::EncryptionKey;
    use crate::ops::tests::OpsMemStore;
    use crate::ops::*;
    use crate::vfs::{S3VfsOptions, catch_up_prefix, push_sqlite_file_with_store_opts};

    thread_local! {
        static AFTER_CHECK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    /// Runs what a test wants to happen between the check and the publish.
    pub(super) fn run_after_check() {
        if let Some(f) = AFTER_CHECK.take() {
            f();
        }
    }

    fn after_check(f: impl FnOnce() + 'static) {
        AFTER_CHECK.set(Some(Box::new(f)));
    }

    type OnRange = Box<dyn Fn(&str) -> Result<(), S3Error> + Send + Sync>;

    /// An in-memory bucket that counts Range GETs and can interfere with them.
    #[derive(Default)]
    struct Bucket {
        mem: OpsMemStore,
        ranges: AtomicUsize,
        on_range: Mutex<Option<Arc<OnRange>>>,
    }

    impl Bucket {
        fn on_range(&self, f: impl Fn(&str) -> Result<(), S3Error> + Send + Sync + 'static) {
            *self.on_range.lock() = Some(Arc::new(Box::new(f)));
        }
        fn keys(&self, prefix: &str) -> Vec<String> {
            self.mem.list_prefix(prefix).unwrap().into_iter().map(|o| o.key).collect()
        }
    }

    impl BlockingObjectStore for Bucket {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.mem.get_object(key)
        }
        fn get_range(&self, key: &str, start: u64, end: u64) -> Result<bytes::Bytes, S3Error> {
            self.ranges.fetch_add(1, Ordering::Relaxed);
            let hook = self.on_range.lock().clone();
            if let Some(hook) = hook {
                hook(key)?;
            }
            self.mem.get_range(key, start, end)
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.mem.put_object(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.mem.put_if_none_match(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.mem.put_if_match(key, body, etag)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.mem.delete_object(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.mem.list_prefix(prefix)
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            self.mem.metrics_snapshot()
        }
        fn reset_metrics(&self) {}
    }

    /// A directory on a real disk, which `/tmp` or the build directory may not be.
    fn disk_dir() -> PrivateDir {
        let build = std::env::current_exe().unwrap().parent().unwrap().to_path_buf();
        let on_disk = [build, std::env::temp_dir(), "/var/tmp".into()]
            .into_iter()
            .find(|dir| dir.is_dir() && !is_memory_backed(dir));
        PrivateDir::create_in(&on_disk.expect("these tests need a directory on a disk")).unwrap()
    }

    fn entries(dir: &Path) -> usize {
        std::fs::read_dir(dir).unwrap().count()
    }

    fn dy(b: &Arc<Bucket>) -> Arc<dyn BlockingObjectStore> {
        Arc::clone(b) as _
    }

    fn open(b: &Arc<Bucket>, prefix: &str, key: Option<&EncryptionKey>) -> S3SqliteDb {
        let mut o = S3VfsOptions::new(prefix);
        o.encryption_key = key.cloned();
        o.retain_txids = 1;
        S3SqliteDb::open_with_store(dy(b), o).unwrap()
    }

    const SMALL: i64 = 40;
    /// 6 MB: more than the 1,024 pages that a handle caches.
    const LARGE: i64 = 1_800;

    /// `prod` with `rows` rows and two indexes.
    fn seed(rows: i64, key: Option<&EncryptionKey>) -> Arc<Bucket> {
        let bucket = Arc::new(Bucket::default());
        let dir = disk_dir();
        let path = dir.0.join("seed.sqlite3");
        let conn = open_local_sqlite(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA page_size = 4096;
             CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, body TEXT);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {rows})
             INSERT INTO t SELECT i, i * 7919 % 10007, 'b' || i, hex(zeroblob(1500)) FROM s;
             CREATE INDEX t_a ON t(a);
             CREATE INDEX t_b ON t(b);"
        ))
        .unwrap();
        drop(conn);
        push_sqlite_file_with_store_opts(dy(&bucket), "prod", &path, false, key.cloned()).unwrap();
        bucket
    }

    fn branch(b: &Arc<Bucket>, to: &str) {
        branch_sqlite_prefix_with_store_keys(dy(b), "prod", to, None, false, None, None, true)
            .unwrap();
        exec(&open(b, to, None), "INSERT INTO t VALUES (100001, 1, 'branch', '')");
    }

    fn exec(db: &S3SqliteDb, sql: &str) {
        db.conn().execute_batch(sql).unwrap();
    }

    fn has(db: &S3SqliteDb, b: &str) -> bool {
        let n: i64 = db
            .conn()
            .query_row("SELECT count(*) FROM t NOT INDEXED WHERE b = ?1", [b], |r| r.get(0))
            .unwrap();
        n == 1
    }

    /// One commit after which both indexes are wrong: each points at the other's B-tree.
    fn corrupt(db: &S3SqliteDb) {
        let root = |name: &str| -> i64 {
            db.conn()
                .query_row("SELECT rootpage FROM sqlite_schema WHERE name = ?1", [name], |r| r.get(0))
                .unwrap()
        };
        let (a, b) = (root("t_a"), root("t_b"));
        exec(
            db,
            &format!(
                "PRAGMA writable_schema = ON;
                 BEGIN;
                 UPDATE sqlite_schema SET rootpage = {b} WHERE name = 't_a';
                 UPDATE sqlite_schema SET rootpage = {a} WHERE name = 't_b';
                 COMMIT;"
            ),
        );
    }

    #[test]
    fn a_large_database_is_downloaded_once_and_gets_the_same_verdict() {
        let dir = disk_dir();
        let key = EncryptionKey::from_bytes([7; 32]);
        for key in [None, Some(&key)] {
            let bucket = seed(LARGE, key);
            exec(&open(&bucket, "prod", key), "INSERT INTO t VALUES (100001, 1, 'x', '')");
            let db = open(&bucket, "prod", key);
            bucket.ranges.store(0, Ordering::Relaxed);
            let ok = check_integrity_in(&db, &dir.0).unwrap();
            assert_eq!((ok.txid, ok.verdict.as_str()), (2, "ok"));
            let ranges = bucket.ranges.load(Ordering::Relaxed);
            assert!(ranges <= 4, "one chunk and one commit took {ranges} Range GETs");

            corrupt(&open(&bucket, "prod", key));
            let db = open(&bucket, "prod", key);
            let bad = check_integrity_in(&db, &dir.0).unwrap();
            assert_eq!(bad.txid, 3);
            assert_ne!(bad.verdict, "ok");
            assert_eq!(bad.verdict, check_over_network(&db).unwrap().verdict);
        }
        assert_eq!(entries(&dir.0), 0);
    }

    #[cfg(unix)]
    #[test]
    fn the_copy_never_has_a_name_while_it_holds_data() {
        use std::os::unix::fs::MetadataExt;
        let dir = disk_dir();
        let scratch = ScratchFile::create(&dir.0, 1).unwrap();
        let meta = scratch.file.metadata().unwrap();
        assert_eq!((meta.mode() & 0o777, meta.nlink(), entries(&dir.0)), (0o600, 0, 0));
        drop(scratch);

        // While it downloads, and after success, failure and panic.
        let bucket = seed(LARGE, None);
        let db = open(&bucket, "prod", None);
        let seen = Arc::new(AtomicUsize::new(0));
        let (path, count) = (dir.0.clone(), Arc::clone(&seen));
        bucket.on_range(move |_| {
            assert_eq!(entries(&path), 0);
            count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        assert_eq!(check_integrity_in(&db, &dir.0).unwrap().verdict, "ok");
        assert!(seen.load(Ordering::Relaxed) > 0);
        assert_eq!(entries(&dir.0), 0);

        bucket.on_range(|key| Err(S3Error::Status { status: 503, key: key.into(), body: "".into() }));
        assert!(check_integrity_in(&db, &dir.0).is_err());
        assert_eq!(entries(&dir.0), 0);

        bucket.on_range(|_| panic!("in the middle of a download"));
        let run = std::panic::AssertUnwindSafe(|| check_integrity_in(&db, &dir.0).map(|_| ()));
        assert!(std::panic::catch_unwind(run).is_err());
        assert_eq!(entries(&dir.0), 0);
    }

    #[test]
    fn without_room_for_a_copy_it_checks_over_the_network_and_says_why() {
        let bucket = seed(LARGE, None);
        let dir = disk_dir();
        let not_a_dir = dir.0.join("file");
        std::fs::write(&not_a_dir, "").unwrap();
        let why = |dir: &Path, bytes: u64| ScratchFile::create(dir, bytes).err().unwrap();
        assert!(why(&not_a_dir, 1).contains("no file can be created"));
        #[cfg(unix)]
        assert!(why(&dir.0, u64::MAX / 2).contains("MB free"));
        let mut bad = vec![not_a_dir];
        if is_memory_backed(Path::new("/dev/shm")) {
            assert!(why(Path::new("/dev/shm"), 1).contains("kept in memory"));
            bad.push("/dev/shm".into());
        }
        for dir in bad {
            let db = open(&bucket, "prod", None);
            assert_eq!(check_integrity_in(&db, &dir).unwrap().verdict, "ok");
        }
    }

    /// Not a test by itself: the two tests below run it in a process of its own.
    #[cfg(unix)]
    #[test]
    fn child() {
        let Ok(case) = std::env::var("LB_LOCAL_CHECK_CHILD") else { return };
        let dir = PathBuf::from(std::env::var("LB_LOCAL_CHECK_DIR").unwrap());
        let bucket = seed(LARGE, None);
        let db = open(&bucket, "prod", None);
        match case.as_str() {
            "stall" => {
                exec(&open(&bucket, "prod", None), "INSERT INTO t VALUES (100001, 1, 'x', '')");
                let db = open(&bucket, "prod", None);
                // The first version is written to the copy; the second commit never arrives.
                bucket.on_range(|key| {
                    if key.ends_with("/0000000000000002.ltx") {
                        println!("STALLED");
                        std::thread::sleep(std::time::Duration::from_secs(600));
                    }
                    Ok(())
                });
                let _ = check_integrity_in(&db, &dir);
            }
            "disk_full" => {
                let limit = libc::rlimit { rlim_cur: 1 << 20, rlim_max: 1 << 20 };
                // SAFETY: plain libc calls; this process runs nothing but this test.
                unsafe {
                    libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
                    assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
                }
                let scratch = ScratchFile::create(&dir, 1).unwrap();
                assert!(matches!(check_copy(&db, &scratch), Err(DownloadError::Disk(_))));
                drop(scratch);
                assert_eq!(check_integrity_in(&db, &dir).unwrap().verdict, "ok");
                assert_eq!(entries(&dir), 0);
            }
            other => panic!("unknown case {other}"),
        }
    }

    #[cfg(unix)]
    fn spawn_child(case: &str, dir: &Path) -> std::process::Child {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "local_check::tests::child", "--nocapture"])
            .env("LB_LOCAL_CHECK_CHILD", case)
            .env("LB_LOCAL_CHECK_DIR", dir)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn sigkill_in_the_middle_of_the_download_leaves_nothing_behind() {
        use std::io::BufRead;
        let dir = disk_dir();
        let mut child = spawn_child("stall", &dir.0);
        let mut out = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(out.any(|l| l.unwrap().contains("STALLED")), "the child never stalled");
        // Linux shows what the child has open: a copy with data in it, and without a name.
        #[cfg(target_os = "linux")]
        {
            let copy_with_data = || {
                let fds = std::fs::read_dir(format!("/proc/{}/fd", child.id())).unwrap().flatten();
                fds.map(|fd| fd.path()).any(|fd| {
                    std::fs::read_link(&fd)
                        .is_ok_and(|to| to.to_string_lossy().ends_with("/copy.sqlite3 (deleted)"))
                        && std::fs::read(&fd).is_ok_and(|data| data.iter().any(|&b| b != 0))
                })
            };
            let started = std::time::Instant::now();
            while !copy_with_data() {
                assert!(started.elapsed().as_secs() < 30, "the child never wrote to its copy");
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        assert_eq!(entries(&dir.0), 0);
        child.kill().unwrap(); // SIGKILL
        child.wait().unwrap();
        assert_eq!(entries(&dir.0), 0);
    }

    #[cfg(unix)]
    #[test]
    fn a_disk_that_fills_up_halfway_falls_back_to_the_network() {
        let dir = disk_dir();
        assert!(spawn_child("disk_full", &dir.0).wait().unwrap().success());
        assert_eq!(entries(&dir.0), 0);
    }

    #[test]
    fn when_a_writer_compacts_mid_download_it_checks_the_version_left_behind() {
        let bucket = seed(LARGE, None);
        let dir = disk_dir();
        let writer = open(&bucket, "prod", None);
        exec(&writer, "INSERT INTO t VALUES (100001, 1, 'two', '')");
        exec(&writer, "UPDATE t SET a = 5 WHERE id = 3");
        let reader = open(&bucket, "prod", None);
        assert_eq!(reader.current_txid(), 3);
        for id in 100_010..100_013 {
            exec(&writer, &format!("INSERT INTO t VALUES ({id}, 1, 'later{id}', '')"));
        }
        writer.compact_and_gc().unwrap();
        assert!(!bucket.keys("prod/ltx/").iter().any(|k| k.contains("0000000000000003")));

        let checked = check_integrity_in(&reader, &dir.0).unwrap();
        assert_eq!((checked.txid, checked.verdict.as_str()), (6, "ok"));
        assert_eq!(reader.current_txid(), 6, "what a caller would publish now");
    }

    #[test]
    fn promote_publishes_the_checked_version_when_the_branch_gets_another_commit() {
        for rows in [SMALL, LARGE] {
            let bucket = seed(rows, None);
            branch(&bucket, "br");
            let b = Arc::clone(&bucket);
            after_check(move || corrupt(&open(&b, "br", None)));
            promote_branch_with_store(dy(&bucket), "br", "prod", None, false, None, None).unwrap();
            let prod = open(&bucket, "prod", None);
            assert!(has(&prod, "branch"));
            assert_eq!(check_over_network(&prod).unwrap().verdict, "ok");
        }
    }

    /// Another writer damages the branch and compacts it, keeping `retain` old commits.
    fn corrupt_and_compact_after_check(bucket: &Arc<Bucket>, retain: u64) {
        let b = dy(bucket);
        after_check(move || {
            let mut o = S3VfsOptions::new("br");
            o.retain_txids = retain;
            let db = S3SqliteDb::open_with_store(b, o).unwrap();
            corrupt(&db);
            db.compact_and_gc().unwrap();
        });
    }

    #[test]
    fn promote_and_merge_refuse_a_branch_that_was_compacted_past_the_checked_version() {
        for (rows, merge, retain) in [
            (SMALL, false, 32),
            (SMALL, true, 32),
            (LARGE, false, 32),
            (LARGE, true, 32),
            // The commits that the checked version consists of are gone as well.
            (SMALL, false, 1),
            (LARGE, false, 1),
        ] {
            let bucket = seed(rows, None);
            branch(&bucket, "br");
            let before = bucket.keys("prod/");
            corrupt_and_compact_after_check(&bucket, retain);
            let e = if merge {
                let policy = MergeConflictPolicy::Fail;
                merge_branch_with_store(dy(&bucket), "br", "prod", Some(1), policy, false, None, None)
                    .map(|_| ())
            } else {
                promote_branch_with_store(dy(&bucket), "br", "prod", None, false, None, None)
                    .map(|_| ())
            }
            .expect_err("published a version that nobody checked");
            if retain > 1 {
                assert!(matches!(e, VfsError::S3(S3Error::PreconditionFailed(_))), "{e}");
            }
            assert_eq!(bucket.keys("prod/"), before);
            let prod = open(&bucket, "prod", None);
            assert_eq!(prod.current_txid(), 1);
            assert_eq!(check_over_network(&prod).unwrap().verdict, "ok");
        }
    }

    #[test]
    fn promote_loses_to_a_commit_on_the_target_and_cleans_up() {
        let bucket = seed(LARGE, None);
        branch(&bucket, "br");
        let snapshots = bucket.keys("prod/snapshots/");
        let b = Arc::clone(&bucket);
        after_check(move || exec(&open(&b, "prod", None), "INSERT INTO t VALUES (200001, 1, 'live', '')"));
        let e = promote_branch_with_store(dy(&bucket), "br", "prod", None, false, None, None)
            .unwrap_err();
        assert!(matches!(e, VfsError::S3(S3Error::PreconditionFailed(_))), "{e}");
        assert_eq!(bucket.keys("prod/snapshots/"), snapshots);
        let prod = open(&bucket, "prod", None);
        assert!(has(&prod, "live") && !has(&prod, "branch"));
    }

    #[test]
    fn restore_publishes_the_pinned_version_on_top_of_a_commit_that_lands_meanwhile() {
        for rows in [SMALL, LARGE] {
            let bucket = seed(rows, None);
            exec(&open(&bucket, "prod", None), "INSERT INTO t VALUES (100001, 1, 'oops', '')");
            let b = Arc::clone(&bucket);
            after_check(move || corrupt(&open(&b, "prod", None)));
            let rep = restore_in_place_with_store(dy(&bucket), "prod", 1, None).unwrap();
            assert_eq!((rep.source_txid, rep.dest_txid), (1, 4));
            let prod = open(&bucket, "prod", None);
            assert!(!has(&prod, "oops"));
            assert_eq!(check_over_network(&prod).unwrap().verdict, "ok");
        }
    }

    #[test]
    fn rekey_refuses_when_a_commit_lands_after_the_check() {
        let (old, new) = (EncryptionKey::from_bytes([1; 32]), EncryptionKey::from_bytes([2; 32]));
        for rows in [SMALL, LARGE] {
            // The handle that rekeys may hear of the commit (same process), or not.
            for heard in [false, true] {
                let bucket = seed(rows, Some(&old));
                let (b, k) = (Arc::clone(&bucket), old.clone());
                after_check(move || {
                    exec(&open(&b, "prod", Some(&k)), "INSERT INTO t VALUES (100001, 1, 'live', '')");
                    if heard {
                        catch_up_prefix(Some("prod")).unwrap();
                    }
                });
                let e = rekey_prefix_with_store(dy(&bucket), "prod", new.clone(), Some(old.clone()))
                    .unwrap_err();
                assert!(matches!(e, VfsError::S3(S3Error::PreconditionFailed(_))), "{e}");
                let prod = open(&bucket, "prod", Some(&old));
                assert!(has(&prod, "live"));
                assert_eq!(check_over_network(&prod).unwrap().verdict, "ok");
            }
        }
    }

    #[test]
    fn a_corrupt_database_is_refused_at_every_size() {
        for rows in [SMALL, LARGE] {
            let bucket = seed(rows, None);
            branch(&bucket, "br");
            corrupt(&open(&bucket, "br", None));
            let before = bucket.keys("");
            let s = || dy(&bucket);
            for e in [
                promote_branch_with_store(s(), "br", "prod", None, false, None, None).err(),
                restore_in_place_with_store(s(), "br", 3, None).err(),
                rekey_prefix_with_store(s(), "br", EncryptionKey::from_bytes([1; 32]), None).err(),
            ] {
                let e = e.expect("accepted a corrupt database").to_string();
                assert!(e.contains("corrupt"), "{e}");
            }
            assert_eq!(bucket.keys(""), before);
        }
    }
}
