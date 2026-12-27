//! A full upload of a live database must be one state of that database, whatever the app does
//! meanwhile.
//!
//! Every app transaction here sets `k` to one new value on rows spread over the whole file, so a
//! consistent copy holds exactly one `k`. `integrity_check` and the page checksums cannot see a
//! mixed copy: each page is valid on its own.
//!
//! The app is a separate OS process, because POSIX locks never conflict inside one process.
#![cfg(unix)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{
    DEFAULT_SNAPSHOT_CHUNK_PAGES, VfsError, WalReplicator, WalReplicatorConfig, pull_sqlite_file_with_store,
    push_sqlite_file_with_store, wal_pos_path_for,
};
use parking_lot::Mutex;
use rusqlite::Connection;

#[path = "support/live_db.rs"]
mod live_db;
use live_db::{Scratch, WRITE, hook_store, make_db, other_process};

/// Take the database for itself, write, and checkpoint into the main file.
///
/// This is what the last connection of an app does when it closes, on SQLite before 3.51: it asks
/// for the exclusive lock, and if it gets it, it folds the WAL into the main file without looking
/// at anybody's read-marks. Newer versions also look at the `-shm` file first and refuse, which
/// hides a lost lock. Asking for the exclusive lock directly behaves the same on every version.
fn take_over(db: &Path) -> Result<(), String> {
    other_process(db, &format!("PRAGMA locking_mode = EXCLUSIVE; {WRITE}"))
}

fn assert_one_version(store: &Arc<dyn BlockingObjectStore>, prefix: &str, out: &Path) -> i64 {
    let _ = std::fs::remove_file(out);
    let rep = pull_sqlite_file_with_store(Arc::clone(store), prefix, out, None).unwrap();
    assert_eq!(rep.integrity_check, "ok");
    let conn = Connection::open(out).unwrap();
    let versions: Vec<(i64, i64)> = conn
        .prepare("SELECT k, count(*) FROM t WHERE id % 100 = 0 GROUP BY k ORDER BY k")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        versions.len(),
        1,
        "the upload mixes pages of several transactions (k, rows): {versions:?}"
    );
    versions[0].0
}

/// A replicator that does not know how far the last one got, so that it uploads everything.
fn replicator_without_bookmark(store: &Arc<dyn BlockingObjectStore>, db: &Path) -> WalReplicator {
    let _ = std::fs::remove_file(wal_pos_path_for(db));
    replicator(store, db, false)
}

fn replicator(store: &Arc<dyn BlockingObjectStore>, db: &Path, passive: bool) -> WalReplicator {
    let cfg = WalReplicatorConfig {
        checkpoint_threshold_pages: 0,
        passive_shadow: passive,
        ..Default::default()
    };
    WalReplicator::with_config(Arc::clone(store), db, "live/db", None, cfg)
}

/// `upload` runs while another process keeps trying to take the database for itself.
fn upload_while_taken_over(upload: impl FnOnce(&Arc<dyn BlockingObjectStore>, &Path)) {
    let dir = Scratch::new("takeover");
    let db = dir.file("app.sqlite3");
    make_db(&db, "WAL");
    let (hooks, store) = hook_store();
    let results = Arc::new(Mutex::new(Vec::new()));
    let (seen, path) = (Arc::clone(&results), db.clone());
    hooks.set_hook(move |_| seen.lock().push(take_over(&path)));
    upload(&store, &db);
    hooks.clear_hook();
    assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"));
    let results = results.lock();
    assert!(results.len() >= 3, "expected several chunks, got {}", results.len());
    assert!(
        results.iter().all(Result::is_err),
        "another process got the exclusive lock during the upload: {results:?}"
    );
}

#[test]
fn first_upload_keeps_its_lock() {
    upload_while_taken_over(|store, db| {
        assert_eq!(replicator(store, db, false).sync_once().unwrap().mode, "bootstrap");
    });
}

#[test]
fn passive_upload_keeps_its_lock() {
    upload_while_taken_over(|store, db| {
        assert_eq!(replicator(store, db, true).sync_once().unwrap().mode, "bootstrap");
    });
}

#[test]
fn push_keeps_its_lock() {
    upload_while_taken_over(|store, db| {
        push_sqlite_file_with_store(Arc::clone(store), "live/db", db, false).unwrap();
    });
}

#[test]
fn later_full_upload_keeps_its_lock_and_so_does_every_other_connection() {
    let dir = Scratch::new("later");
    let db = dir.file("app.sqlite3");
    make_db(&db, "WAL");
    let (hooks, store) = hook_store();
    assert_eq!(replicator(&store, &db, false).sync_once().unwrap().mode, "bootstrap");

    other_process(&db, WRITE).unwrap();
    let mut rep = replicator_without_bookmark(&store, &db);
    let results = Arc::new(Mutex::new(Vec::new()));
    let (seen, path) = (Arc::clone(&results), db.clone());
    hooks.set_hook(move |_| seen.lock().push(take_over(&path)));
    assert_eq!(rep.sync_once().unwrap().mode, "wal_reset_sync");
    hooks.clear_hook();
    assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"));
    let results = results.lock();
    assert!(results.len() >= 3 && results.iter().all(Result::is_err), "{results:?}");

    // A connection that somebody else in this process holds must still have its lock afterwards.
    let bystander = Connection::open(&db).unwrap();
    let _: i64 = bystander.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    other_process(&db, WRITE).unwrap();
    rep.sync_once().unwrap();
    drop(rep);
    assert!(
        take_over(&db).is_err(),
        "the replicator dropped the lock of another connection in its process"
    );
}

const ALL_IN_ONE: u32 = DEFAULT_SNAPSHOT_CHUNK_PAGES * 8;
const IN_CHUNKS: u32 = 1024;

fn first_replicator(store: &Arc<dyn BlockingObjectStore>, db: &Path, chunk_pages: u32) -> WalReplicator {
    let _ = std::fs::remove_file(wal_pos_path_for(db));
    let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 0, snapshot_chunk_pages: chunk_pages, ..Default::default() };
    WalReplicator::with_config(Arc::clone(store), db, "live/db", None, cfg)
}

/// A full upload has read its last page, and is still on its way. What the app does now must not cost the replicator its
/// place in the WAL, or it uploads the whole database a second time.
fn goes_on_from_its_place(app_does: fn(Connection) -> Option<Connection>, chunk_pages: u32, later: bool) {
    let what = format!("{chunk_pages} pages per chunk, later: {later}");
    let dir = Scratch::new("place");
    let db = dir.file("app.sqlite3");
    make_db(&db, "WAL");
    let (hooks, store) = hook_store();
    if later {
        first_replicator(&store, &db, chunk_pages).sync_once().unwrap();
    }
    let app = Connection::open(&db).unwrap();
    app.execute_batch(WRITE).unwrap();
    let still_open = Arc::new(Mutex::new(None));
    let app_after = Arc::clone(&still_open);
    hooks.at_the_next_commit(move || *app_after.lock() = app_does(app));
    let mut rep = first_replicator(&store, &db, chunk_pages);
    let whole = rep.sync_once().unwrap();
    assert_eq!(whole.mode, if later { "wal_reset_sync" } else { "bootstrap" }, "{what}");
    let next = rep.sync_once().unwrap();
    assert_eq!(next.mode, "incremental_wal", "{what}: {next:?} after {whole:?}");
    assert_eq!(rep.sync_once().unwrap().mode, "noop", "{what}");
    assert_eq!(assert_one_version(&store, "live/db", &dir.file("copy.sqlite3")), 2, "{what}");

    // The next app gets the database for itself again once the replicator is gone.
    drop((rep, still_open.lock().take()));
    take_over(&db).unwrap();
}

/// SQLite deletes the WAL with the last connection.
#[test]
fn an_app_that_closes_during_a_full_upload_does_not_cause_a_second_one() {
    for (chunk_pages, later) in [(ALL_IN_ONE, false), (IN_CHUNKS, false), (IN_CHUNKS, true)] {
        let close = |app: Connection| {
            app.execute_batch(WRITE).unwrap();
            app.close().unwrap();
            None
        };
        goes_on_from_its_place(close, chunk_pages, later);
    }
}

/// More than SQLite checkpoints by itself, so that the WAL would start over.
#[test]
fn an_app_that_writes_a_lot_during_a_full_upload_does_not_cause_a_second_one() {
    for chunk_pages in [ALL_IN_ONE, IN_CHUNKS] {
        let write_a_lot = |app: Connection| {
            app.execute_batch("UPDATE t SET pad = randomblob(3600) WHERE id <= 2000; UPDATE t SET pad = x'00' WHERE id = 1;").unwrap();
            app.execute_batch(WRITE).unwrap();
            Some(app)
        };
        goes_on_from_its_place(write_a_lot, chunk_pages, false);
    }
}

/// Nobody may pay for our place in the WAL while the bucket refuses all uploads: the app's WAL would fill the disk.
#[test]
fn the_wal_does_not_grow_while_full_uploads_fail() {
    for chunk_pages in [ALL_IN_ONE, IN_CHUNKS] {
        let dir = Scratch::new("refused");
        let db = dir.file("app.sqlite3");
        make_db(&db, "WAL");
        let (hooks, store) = hook_store();
        hooks.no_commits.store(true, Ordering::SeqCst);
        let app = Connection::open(&db).unwrap();
        app.execute_batch(WRITE).unwrap();
        let mut rep = first_replicator(&store, &db, chunk_pages);
        for _ in 0..12 {
            rep.sync_once().unwrap_err();
            for _ in 0..3 {
                app.execute_batch("UPDATE t SET pad = randomblob(3600) WHERE id <= 400;").unwrap();
            }
        }
        let wal = std::fs::metadata(dir.file("app.sqlite3-wal")).unwrap().len();
        assert!(wal < 4 * 1200 * 4096, "{chunk_pages} pages per chunk: {wal} bytes, of {} written", 12 * 3 * 400 * 4096);
        hooks.no_commits.store(false, Ordering::SeqCst);
        assert_eq!(rep.sync_once().unwrap().mode, "bootstrap");
        assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"));
    }
}

/// If there was no WAL to have a place in, a read-mark would only be in the way of the app's checkpoints.
#[test]
fn a_full_upload_without_a_wal_leaves_no_reader_behind() {
    for chunk_pages in [ALL_IN_ONE, IN_CHUNKS] {
        let dir = Scratch::new("no-place");
        let db = dir.file("app.sqlite3");
        make_db(&db, "WAL");
        let (_, store) = hook_store();
        first_replicator(&store, &db, chunk_pages).sync_once().unwrap();
        other_process(&db, WRITE).unwrap();
        assert!(!dir.file("app.sqlite3-wal").exists());
        let mut rep = first_replicator(&store, &db, chunk_pages);
        assert_eq!(rep.sync_once().unwrap().mode, "wal_reset_sync");
        let app = Connection::open(&db).unwrap();
        app.execute_batch(WRITE).unwrap();
        let busy: i64 = app.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0)).unwrap();
        assert_eq!(busy, 0, "{chunk_pages} pages per chunk");
    }
}

/// There, a reader blocks every commit.
#[test]
fn an_app_without_a_wal_commits_while_a_full_upload_is_on_its_way() {
    for chunk_pages in [ALL_IN_ONE, IN_CHUNKS] {
        let dir = Scratch::new("no-wal");
        let db = dir.file("app.sqlite3");
        make_db(&db, "DELETE");
        let (hooks, store) = hook_store();
        first_replicator(&store, &db, chunk_pages).sync_once().unwrap();
        other_process(&db, WRITE).unwrap();
        let (said, path) = (Arc::new(Mutex::new(None)), db.clone());
        let answer = Arc::clone(&said);
        hooks.at_the_next_commit(move || *answer.lock() = Some(other_process(&path, WRITE)));
        first_replicator(&store, &db, chunk_pages).sync_once().unwrap();
        assert_eq!(said.lock().take(), Some(Ok(())), "{chunk_pages} pages per chunk");
    }
}

#[test]
fn rollback_journal_app_is_not_blocked_and_never_mixed() {
    let dir = Scratch::new("rollback");
    let db = dir.file("app.sqlite3");
    make_db(&db, "DELETE");
    let (hooks, store) = hook_store();
    let mut rep = replicator(&store, &db, false);

    let results = Arc::new(Mutex::new(Vec::new()));
    let (seen, path) = (Arc::clone(&results), db.clone());
    hooks.set_hook(move |n| {
        if n == 1 {
            seen.lock().push(other_process(&path, WRITE));
        }
    });
    let first = rep.sync_once();
    // The app comes first: an upload can take minutes, and its write must not wait for it.
    assert_eq!(*results.lock(), vec![Ok(())], "the upload blocked the app's write");
    match first {
        // Either answer is fine, as long as it is honest.
        Ok(_) => {
            assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"));
        }
        Err(e) => {
            assert!(e.to_string().contains("changed while"), "{e}");
            assert!(e.to_string().contains("PRAGMA journal_mode = WAL"), "say how to fix it: {e}");
            assert_eq!(hooks.committed_frames(), 0, "a refused upload must not be published");
        }
    }

    // Left alone, the next pass uploads the current state, in both upload paths.
    for expected in [1, 2] {
        hooks.clear_hook();
        rep.sync_once().unwrap();
        assert_eq!(assert_one_version(&store, "live/db", &dir.file("copy.sqlite3")), expected);
        other_process(&db, WRITE).unwrap();
    }
}

#[test]
fn half_written_transaction_is_never_uploaded() {
    let dir = Scratch::new("halfway");
    let db = dir.file("app.sqlite3");
    make_db(&db, "DELETE");
    let (hooks, store) = hook_store();
    let mut rep = replicator(&store, &db, false);
    rep.sync_once().unwrap();
    let frames = hooks.committed_frames();

    // A cache this small spills changed pages into the main file before the commit.
    let writer = Connection::open(&db).unwrap();
    writer.execute_batch(&format!("PRAGMA cache_size = 5; BEGIN; {WRITE}")).unwrap();
    assert!(rep.sync_once().is_err(), "uploaded a database that is locked for writing");
    assert_eq!(hooks.committed_frames(), frames);

    writer.execute_batch("COMMIT;").unwrap();
    rep.sync_once().unwrap();
    assert_eq!(assert_one_version(&store, "live/db", &dir.file("copy.sqlite3")), 1);
}

/// The locks are fine here. `push` read the main file only, although commits it had not folded in
/// yet were waiting in the WAL, and the next checkpoint folds them in while it reads.
#[test]
fn push_is_consistent_when_the_wal_is_checkpointed_meanwhile() {
    let dir = Scratch::new("ckpt");
    let db = dir.file("app.sqlite3");
    make_db(&db, "WAL");
    let old_reader = Connection::open(&db).unwrap();
    old_reader.execute_batch("BEGIN; SELECT count(*) FROM sqlite_master;").unwrap();
    other_process(&db, &format!("PRAGMA wal_autocheckpoint = 0; {WRITE}")).unwrap();

    let (hooks, store) = hook_store();
    let old_reader = Mutex::new(old_reader);
    let path = db.clone();
    hooks.set_hook(move |n| {
        if n == 1 {
            old_reader.lock().execute_batch("COMMIT;").unwrap();
            other_process(&path, "PRAGMA wal_checkpoint(PASSIVE);").unwrap();
        }
    });
    push_sqlite_file_with_store(Arc::clone(&store), "live/db", &db, true).unwrap();
    hooks.clear_hook();
    assert_eq!(assert_one_version(&store, "live/db", &dir.file("copy.sqlite3")), 1);
}

#[test]
fn replacing_the_file_during_an_upload_never_mixes_two_files() {
    let dir = Scratch::new("replace");
    let (db, other) = (dir.file("app.sqlite3"), dir.file("other.sqlite3"));
    make_db(&db, "WAL");
    make_db(&other, "WAL");
    other_process(&other, &format!("{WRITE} PRAGMA wal_checkpoint(TRUNCATE);")).unwrap();

    let (hooks, store) = hook_store();
    let mut rep = replicator(&store, &db, true);
    let path = db.clone();
    hooks.set_hook(move |n| {
        if n == 1 {
            for suffix in ["-wal", "-shm"] {
                let mut side = path.clone().into_os_string();
                side.push(suffix);
                let _ = std::fs::remove_file(side);
            }
            std::fs::rename(&other, &path).unwrap();
        }
    });
    match rep.sync_once() {
        Ok(_) => {
            assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"));
        }
        Err(VfsError::Fenced) => panic!("a replaced file is not a competing writer"),
        Err(_) => assert_eq!(hooks.committed_frames(), 0),
    }
    hooks.clear_hook();
    rep.sync_once().unwrap();
    let k = assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"));
    assert_eq!(k, 1, "the next pass must upload the file that is there now");
}

#[test]
fn push_leaves_no_files_beside_an_idle_database() {
    for journal_mode in ["WAL", "DELETE"] {
        let dir = Scratch::new("idle");
        let db = dir.file("app.sqlite3");
        make_db(&db, journal_mode);
        let (_, store) = hook_store();
        push_sqlite_file_with_store(Arc::clone(&store), "live/db", &db, false).unwrap();
        let files: Vec<_> = std::fs::read_dir(&dir.0).unwrap().map(|e| e.unwrap().path()).collect();
        assert_eq!(files, vec![db], "{journal_mode}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn uploads_do_not_leak_descriptors() {
    let dir = Scratch::new("fds");
    let db = dir.file("app.sqlite3");
    make_db(&db, "WAL");
    let open_on_db = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .flatten()
            .filter_map(|e| std::fs::read_link(e.path()).ok())
            .filter(|p| p.starts_with(&dir.0))
            .count()
    };
    let (_, store) = hook_store();
    replicator(&store, &db, false).sync_once().unwrap();
    // Another connection in this process, which keeps SQLite from closing descriptors at once.
    let bystander = Connection::open(&db).unwrap();
    let _: i64 = bystander.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    let mut counts = Vec::new();
    for _ in 0..6 {
        other_process(&db, WRITE).unwrap();
        let mut rep = replicator_without_bookmark(&store, &db);
        assert_eq!(rep.sync_once().unwrap().mode, "wal_reset_sync");
        counts.push(open_on_db());
    }
    assert_eq!(counts[1], counts[5], "open descriptors grow with every upload: {counts:?}");
    drop(bystander);
    assert_eq!(open_on_db(), 0, "descriptors left open after the replicator is gone");
}
