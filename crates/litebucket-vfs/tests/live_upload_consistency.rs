//! A full upload of a live database must be one state of that database, whatever the app does
//! meanwhile.
//!
//! Every app transaction here sets `k` to one new value on rows spread over the whole file, so a
//! consistent copy holds exactly one `k`. `integrity_check` and the page checksums cannot see a
//! mixed copy: each page is valid on its own.
//!
//! The app is a separate OS process, because POSIX locks never conflict inside one process.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{
    VfsError, WalReplicator, WalReplicatorConfig, WalReplicatorMutantHooks, pull_sqlite_file_with_store,
    push_sqlite_file_with_store, wal_pos_path_for,
};
use parking_lot::Mutex;
use rusqlite::Connection;

#[path = "support/live_db.rs"]
mod live_db;
use live_db::{Scratch, WRITE, hook_store, make_db, make_db_with, other_process};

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

/// Without a WAL, whoever reads the database holds up every write. The bucket can take minutes to answer, so nobody asks it anything with that lock.
#[test]
fn without_a_wal_the_app_can_write_during_every_request() {
    type Upload = Box<dyn FnOnce() -> Result<(), VfsError>>;
    // What comes before it, and then the upload itself.
    type Prepare = fn(Arc<dyn BlockingObjectStore>, PathBuf) -> Upload;
    let first: Prepare = |store, db| Box::new(move || replicator(&store, &db, false).sync_once().map(drop));
    let push: Prepare = |store, db| Box::new(move || push_sqlite_file_with_store(store, "live/db", &db, false).map(drop));
    let force: Prepare = |store, db| {
        push_sqlite_file_with_store(Arc::clone(&store), "live/db", &db, false).unwrap();
        Box::new(move || push_sqlite_file_with_store(store, "live/db", &db, true).map(drop))
    };
    // It compares the pages with those of the last one.
    let later: Prepare = |store, db| {
        let mut rep = replicator(&store, &db, false);
        for _ in 0..3 {
            rep.sync_once().unwrap();
            other_process(&db, WRITE).unwrap();
        }
        Box::new(move || rep.sync_once().map(drop))
    };
    for rows in [500, 16_000] {
        for (what, prepare) in [("the first backup", first), ("push", push), ("push --force", force), ("a later upload", later)] {
            let dir = Scratch::new("asks");
            let db = dir.file("app.sqlite3");
            make_db_with(&db, "DELETE", rows);
            let (hooks, store) = hook_store();
            let upload = prepare(Arc::clone(&store), db.clone());
            let results = Arc::new(Mutex::new(Vec::new()));
            let (seen, path) = (Arc::clone(&results), db.clone());
            hooks.at_each_request(move |key| seen.lock().push((key.to_string(), other_process(&path, WRITE))));
            let done = upload();
            hooks.clear_hook();
            let results = results.lock();
            let held_up: Vec<_> = results.iter().filter(|(_, wrote)| wrote.is_err()).collect();
            assert!(!results.is_empty() && held_up.is_empty(), "{rows} rows, {what}: {held_up:?}");
            if rows > 4_000 && what == "a later upload" {
                assert!(results[0].0.contains("/snapshots/"), "it asks for {}, although it doesn't compare anything", results[0].0);
            }
            match done {
                Ok(()) => drop(assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"))),
                // A large one is read in several pieces, and there are requests between them.
                Err(e) => assert!(rows > 4_000 && e.to_string().contains("changed while"), "{rows} rows, {what}: {e}"),
            }
        }
    }
}

/// Up to 16 MB, everything is read under one lock. So an app that never stops writing gets its backup, also without a WAL.
#[test]
fn without_a_wal_a_small_database_gets_through_beside_an_app_that_never_stops() {
    const ALL: &str = "UPDATE t SET k = k + 1;";
    for (what, rows, write, mode) in [
        ("a few pages", 1_000, WRITE, "wal_reset_delta"),
        // After the comparison, all of them go up, and they have to be those that were compared.
        ("too many of them", 1_000, ALL, "wal_reset_sync"),
        ("too many, compared in one step", 200, ALL, "wal_reset_sync"),
    ] {
        for passive in [false, true] {
            let dir = Scratch::new("busy");
            let db = dir.file("app.sqlite3");
            make_db_with(&db, "DELETE", rows);
            let (hooks, store) = hook_store();
            let mut rep = replicator(&store, &db, passive);
            rep.sync_once().unwrap();
            // The third one has something to compare with.
            other_process(&db, WRITE).unwrap();
            rep.sync_once().unwrap();
            let (path, newest) = (db.clone(), || assert_one_version(&store, "live/db", &dir.file("copy.sqlite3")));
            hooks.at_each_request(move |_| other_process(&path, WRITE).unwrap());
            let during = |db: &Path| other_process(db, WRITE).unwrap();
            let mut rep = rep.with_mutants(WalReplicatorMutantHooks { while_comparing: Some(during), ..Default::default() });
            for round in 0..3 {
                other_process(&db, write).unwrap();
                let there = newest();
                let pass = rep.sync_once();
                assert!(pass.as_ref().is_ok_and(|p| p.mode == mode) && newest() > there, "{what}, passive: {passive}, round {round}: {pass:?}");
            }
        }
    }
}

/// If the WAL is gone, all pages are compared with the last upload, piece by piece. Before each one, an app writes to all parts of
/// the database and copies that into the main file. Only our read transaction keeps it from doing so, from before the first piece on.
///
/// Without a WAL, there's no such transaction. So 64 MB aren't compared at all: the app would write while we do, and never get a backup.
#[test]
fn comparing_the_pages_never_mixes_two_states() {
    for (journal_mode, passive) in [("WAL", false), ("WAL", true), ("DELETE", false), ("DELETE", true)] {
        let what = format!("{journal_mode}, passive: {passive}");
        let dir = Scratch::new("compare");
        let db = dir.file("app.sqlite3");
        make_db(&db, journal_mode);
        let (_, store) = hook_store();
        let mut rep = replicator(&store, &db, passive);
        let newest = || assert_one_version(&store, "live/db", &dir.file("copy.sqlite3"));
        // The second one has something to compare with.
        for _ in 0..2 {
            other_process(&db, WRITE).unwrap();
            rep.sync_once().unwrap();
        }
        rep.sync_once().unwrap();
        other_process(&db, WRITE).unwrap();
        let write = |db: &Path| drop(other_process(db, &format!("{WRITE} PRAGMA wal_checkpoint(PASSIVE);")));
        let mut rep = rep.with_mutants(WalReplicatorMutantHooks { while_comparing: Some(write), ..Default::default() });
        let pass = rep.sync_once();
        let k: i64 = Connection::open(&db).unwrap().query_row("SELECT max(k) FROM t", [], |r| r.get(0)).unwrap();
        if journal_mode == "WAL" {
            assert_eq!((pass.unwrap().mode.as_str(), newest()), ("wal_reset_delta", 3), "{what}");
            assert!(k > 50, "{what}: the app has only written {k} times");
        } else {
            assert_eq!((pass.unwrap().mode.as_str(), newest(), k), ("wal_reset_sync", 3, 3), "{what}");
        }
        let mut rep = rep.with_mutants(WalReplicatorMutantHooks::default());
        rep.sync_once().unwrap();
        assert_eq!(newest(), k, "{what}: the next pass");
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
