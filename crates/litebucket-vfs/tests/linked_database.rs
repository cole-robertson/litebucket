//! The path of a database is a link to it, as Capistrano's `linked_files` sets it up. SQLite keeps the `-wal` beside
//! the real file, and that is where the newest rows are. A link that moves to another file while a replicator runs is in
//! `replicator_late_put.rs`.
#![cfg(unix)]

use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{
    LocalBranchRepo, ReplicateDbTarget, ReplicatePoolConfig, VfsError, WalReplicator, WalReplicatorConfig, WalReplicatorPool,
    pull_sqlite_file_with_store, push_sqlite_file_with_store,
};
use rusqlite::Connection;

#[path = "support/live_db.rs"]
mod live_db;
use live_db::{Scratch, WRITE, hook_store, make_db, other_process};

const PREFIX: &str = "linked/db";

/// `releases/1` and `shared`, and `current` links to the release.
fn deployed() -> Scratch {
    let dir = Scratch::new("linked");
    std::fs::create_dir_all(dir.file("releases/1/storage")).unwrap();
    std::fs::create_dir_all(dir.file("shared")).unwrap();
    symlink("releases/1", dir.file("current")).unwrap();
    dir
}

/// Links to `shared/app.sqlite3`, which need not be there yet.
fn links(dir: &Scratch) -> Vec<PathBuf> {
    let link = |target: &Path, name: &str| {
        symlink(target, dir.file(name)).unwrap();
        dir.file(name)
    };
    let real = dir.file("shared/app.sqlite3");
    vec![
        link(&real, "absolute.sqlite3"),
        link(Path::new("../../../shared/app.sqlite3"), "releases/1/storage/relative.sqlite3"),
        link(Path::new("current/storage/relative.sqlite3"), "link-to-a-link.sqlite3"),
        dir.file("current/storage/relative.sqlite3"),
    ]
}

/// Nothing leaves its WAL.
fn app(db: &Path) -> Connection {
    let app = Connection::open(db).unwrap();
    app.execute_batch(
        "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;
         CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, pad BLOB NOT NULL DEFAULT (randomblob(900)))",
    )
    .unwrap();
    app
}

fn rows(db: &Path) -> i64 {
    Connection::open(db).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
}

fn pulled(store: &Arc<dyn BlockingObjectStore>, dir: &Scratch) -> PathBuf {
    let copy = dir.file("copy.sqlite3");
    let _ = std::fs::remove_file(&copy);
    assert_eq!(pull_sqlite_file_with_store(Arc::clone(store), PREFIX, &copy, None).unwrap().integrity_check, "ok");
    copy
}

fn replicator(store: &Arc<dyn BlockingObjectStore>, db: &Path, cfg: &WalReplicatorConfig) -> WalReplicator {
    WalReplicator::with_config(Arc::clone(store), db, PREFIX, None, cfg.clone())
}

#[test]
fn every_commit_arrives() {
    for passive_shadow in [false, true] {
        for n in 0..4 {
            let dir = deployed();
            let link = links(&dir).remove(n);
            let case = format!("{}, passive: {passive_shadow}", link.display());
            let (_, store) = hook_store();
            // The threshold makes the replicator checkpoint now and then.
            let cfg = WalReplicatorConfig { passive_shadow, checkpoint_threshold_pages: 8, ..Default::default() };
            let mut rep = replicator(&store, &link, &cfg);
            assert!(rep.sync_once().is_err(), "{case}: there is no file yet");
            let app = app(&link); // creates it where the link points
            for written in 1..12 {
                app.execute_batch("INSERT INTO t DEFAULT VALUES").unwrap();
                rep.sync_once().unwrap();
                assert_eq!(rows(&pulled(&store, &dir)), written, "{case}");
            }
            assert_eq!(rep.full_sync_count(), 1, "{case}: only the first upload is full");
            assert!(link.is_symlink(), "{case}");
        }
    }
}

/// `k` has one value in each version of the database.
#[test]
fn a_checkpoint_during_the_upload_does_not_damage_the_copy() {
    type Upload = fn(&Arc<dyn BlockingObjectStore>, &Path) -> Result<(), VfsError>;
    let replicate: Upload = |store, link| replicator(store, link, &WalReplicatorConfig::default()).sync_once().map(drop);
    let push: Upload = |store, link| push_sqlite_file_with_store(Arc::clone(store), PREFIX, link, true).map(drop);
    for upload in [replicate, push] {
        let dir = Scratch::new("linked-live");
        let (real, link) = (dir.file("app.sqlite3"), dir.file("link.sqlite3"));
        make_db(&real, "WAL");
        symlink(&real, &link).unwrap();
        let (hooks, store) = hook_store();
        replicate(&store, &link).unwrap();
        other_process(&real, WRITE).unwrap();
        // Somebody reads, so the next version can't be copied into the file yet.
        let app = Connection::open(&real).unwrap();
        app.execute_batch("BEGIN; SELECT * FROM t LIMIT 1").unwrap();
        other_process(&real, WRITE).unwrap();
        hooks.set_hook(move |_| {
            let _ = app.execute_batch("COMMIT");
            other_process(&real, &format!("PRAGMA wal_checkpoint(PASSIVE); {WRITE}")).unwrap();
        });
        upload(&store, &link).unwrap();
        hooks.clear_hook();
        let copy = Connection::open(pulled(&store, &dir)).unwrap();
        let versions = "SELECT group_concat(DISTINCT k) FROM t WHERE id % 100 = 0";
        assert_eq!(copy.query_row(versions, [], |r| r.get::<_, String>(0)).unwrap(), "2", "it was 2 when the upload began");
    }
}

/// Older releases missed what was in the `-wal`, and noted beside the link, or in their `position_dir`, that all was well.
#[test]
fn the_first_start_after_an_older_release_uploads_everything_once() {
    let dir = deployed();
    let (link, real) = (links(&dir).remove(0), dir.file("shared/app.sqlite3"));
    let state = dir.file("state");
    // With a `position_dir`, somebody may have moved on to the real path meanwhile.
    for (path, position_dir) in [(&link, None), (&link, Some(state.clone())), (&real, Some(state.clone()))] {
        let case = format!("{}, {position_dir:?}", path.display());
        let (_, store) = hook_store();
        let app = app(&real);
        app.execute_batch("INSERT INTO t DEFAULT VALUES").unwrap();
        let cfg = WalReplicatorConfig { position_dir: position_dir.clone(), ..Default::default() };
        assert_eq!(replicator(&store, path, &cfg).sync_once().unwrap().mode, "bootstrap", "{case}");

        let written = match &position_dir {
            None => dir.file("shared/app.sqlite3-litebucket-pos.json"),
            Some(state) => std::fs::read_dir(state).unwrap().next().unwrap().unwrap().path(),
        };
        let mut position: serde_json::Value = serde_json::from_slice(&std::fs::read(&written).unwrap()).unwrap();
        std::fs::remove_file(&written).unwrap();
        let old = position.as_object_mut().unwrap();
        old.remove("follows_links");
        old.insert("wal_header".into(), serde_json::Value::Null);
        old.insert("cleanly_truncated".into(), true.into());
        old.insert("synced_wal_frames".into(), 0.into());
        let written = if position_dir.is_none() { dir.file("absolute.sqlite3-litebucket-pos.json") } else { written };
        std::fs::write(&written, position.to_string()).unwrap();

        let mut rep = replicator(&store, path, &cfg);
        let first = rep.sync_once().unwrap();
        assert_eq!(first.mode, "wal_reset_sync", "{case}");
        assert_eq!(first.pages_shipped, first.commit_pages as usize, "{case}");
        assert_eq!(rep.sync_once().unwrap().mode, "noop", "{case}: once is enough");
        drop(rep);
        let mut rep = replicator(&store, path, &cfg);
        assert_eq!(rep.sync_once().unwrap().mode, "noop", "{case}: also for the next start");
        drop((rep, app));
        for name in ["shared/app.sqlite3", "shared/app.sqlite3-litebucket-pos.json"] {
            let _ = std::fs::remove_file(dir.file(name));
        }
        let _ = std::fs::remove_dir_all(&state);
    }
}

fn pool(store: &Arc<dyn BlockingObjectStore>, path: &Path) -> WalReplicatorPool {
    let db = ReplicateDbTarget { path: path.into(), prefix: PREFIX.into(), tenant_key_id: None };
    WalReplicatorPool::new(Arc::clone(store), None, ReplicatePoolConfig { dbs: vec![db], ..Default::default() })
}

/// Not in the place of the link: the next release would link to the shared folder again, and find nothing there.
#[test]
fn a_restored_database_lands_where_the_link_points() {
    for n in 0..4 {
        let dir = deployed();
        let (link, real) = (links(&dir).remove(n), dir.file("shared/app.sqlite3"));
        let (_, store) = hook_store();
        app(&link).execute_batch("INSERT INTO t DEFAULT VALUES").unwrap();
        pool(&store, &link).sync_pass().remove(0).unwrap();
        // A new server.
        std::fs::remove_dir_all(dir.file("shared")).unwrap();

        let mut pool = pool(&store, &link);
        assert_eq!(pool.restore_missing_explicit_dbs().unwrap().len(), 1);
        assert!(link.is_symlink() && real.is_file(), "{}", link.display());
        assert_eq!(rows(&real), 1);
        assert_eq!(pool.sync_pass().remove(0).unwrap().mode, "noop", "it knows that it has just been restored");

        app(&link).execute_batch("INSERT INTO t DEFAULT VALUES").unwrap();
        pool.sync_pass().remove(0).unwrap();
        drop(pool);
        pull_sqlite_file_with_store(Arc::clone(&store), PREFIX, &link, None).unwrap();
        assert!(link.is_symlink(), "a pull by hand goes there, too");
        assert_eq!(rows(&real), 2);
    }
}

/// `diff` compares the files themselves if there is nothing in a WAL.
#[test]
fn a_local_branch_knows_what_is_in_the_wal() {
    let dir = deployed();
    let link = links(&dir).remove(0);
    let app = app(&link);
    app.execute_batch("INSERT INTO t DEFAULT VALUES; PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let (repo, _) = LocalBranchRepo::init(&link).unwrap();
    repo.branch("main", "before", None, None, false).unwrap();
    app.execute_batch("INSERT INTO t DEFAULT VALUES").unwrap();
    assert_eq!(repo.diff("before", "main", true, false, 0).unwrap().changed_tables.len(), 1, "it has one row more");
    repo.branch("main", "after", None, None, false).unwrap();
    let after = repo.open_branch_conn("after").unwrap();
    assert_eq!(after.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 2);
}
