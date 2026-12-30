//! Commands that write into a database that an app has open.

use super::lease_tests::{Store, insert};
use super::*;
use crate::{MergeConflictPolicy, merge_branch_with_store, promote_branch_with_store, rekey_prefix_with_store, restore_in_place_with_store};

fn bucket(store: &Arc<Store>) -> Arc<dyn BlockingObjectStore> {
    Arc::clone(store) as Arc<dyn BlockingObjectStore>
}

fn open(store: &Arc<Store>, name: &str, key: Option<EncryptionKey>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(name);
    (o.sync_mode, o.write_lease, o.flush_interval_ms, o.encryption_key) = (SyncMode::Batched, true, 0, key);
    S3SqliteDb::open_with_store(bucket(store), o).unwrap()
}

/// The app has rows 1 and 2 in the bucket, and a branch with row 50 was made in between.
fn app_with_a_branch(key: Option<EncryptionKey>) -> (Arc<Store>, S3SqliteDb) {
    let store = Arc::new(Store::default());
    let app = open(&store, "app", key.clone());
    app.conn().execute_batch("CREATE TABLE t(v INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); PRAGMA litebucket_flush").unwrap();
    crate::clone_sqlite_prefix_with_store(bucket(&store), "app", "branch", None, None, false, key.clone()).unwrap();
    let branch = open(&store, "branch", key);
    assert!(insert(&branch, 50));
    drop(branch);
    assert!(insert(&app, 2));
    app.flush().unwrap();
    app.conn().busy_timeout(Duration::from_secs(8)).unwrap();
    (store, app)
}

fn merge(store: &Arc<Store>, dry_run: bool) -> Result<crate::MergeReport, VfsError> {
    merge_branch_with_store(bucket(store), "branch", "app", Some(2), MergeConflictPolicy::Fail, dry_run, None, None)
}

/// One commit has said OK and isn't uploaded yet, and the app goes on writing after the command. All of that has to stay.
#[test]
fn no_commit_is_lost_when_a_command_writes() {
    let (old, new) = (EncryptionKey::from_bytes([1; 32]), EncryptionKey::from_bytes([2; 32]));
    let both = new.clone().with_previous(old.clone());
    type Command<'a> = Box<dyn Fn(&Arc<Store>) + 'a>;
    let commands: [(&str, Vec<i64>, Command); 4] = [
        ("merge", vec![1, 2, 3, 4, 50], Box::new(|store| assert!(merge(store, false).unwrap().applied))),
        ("restore", vec![1, 4], Box::new(|store| drop(restore_in_place_with_store(bucket(store), "app", 2, None).unwrap()))),
        ("promote", vec![1, 4, 50], Box::new(|store| drop(promote_branch_with_store(bucket(store), "branch", "app", None, true, None, None).unwrap()))),
        ("rekey", vec![1, 2, 3, 4], Box::new(|store| drop(rekey_prefix_with_store(bucket(store), "app", new.clone(), Some(old.clone())).unwrap()))),
    ];
    for (name, rows, command) in commands {
        // The app knows both keys, and writes with the old one until the command is through.
        let (store, app) = app_with_a_branch((name == "rekey").then(|| old.clone().with_previous(new.clone())));
        assert!(insert(&app, 3) && app.state.inner.lock().has_staged(), "{name}: it has to wait in memory");
        command(&store);
        assert!(insert(&app, 4), "{name}: the app can't go on");
        app.flush().unwrap_or_else(|e| panic!("{name}: {e}"));
        drop(app);
        let mut o = S3VfsOptions::new("app");
        o.encryption_key = (name == "rekey").then(|| both.clone());
        let db = S3SqliteDb::open_with_store(bucket(&store), o).unwrap();
        let mut there = db.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
        assert_eq!(there.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect::<Vec<i64>>(), rows, "{name}");
        assert_eq!(store.lease().owner, "", "{name}: given back");
    }
}

/// The same for the changes of a sandbox. A conflict takes no lease.
#[test]
fn no_commit_is_lost_when_a_sandbox_is_applied() {
    let (store, app) = app_with_a_branch(None);
    let file = std::env::temp_dir().join(format!("{}.lbo", uuid::Uuid::new_v4()));
    let options = crate::OverlayOptions { source: "litebucket://app".into(), ..Default::default() };
    let sandbox = crate::OverlaySession::create_with_store(&file, options, bucket(&store), None).unwrap();
    sandbox.conn().execute_batch("INSERT INTO t VALUES(50)").unwrap();
    let changes = crate::freeze_overlay(&sandbox, &[]).unwrap();
    drop(sandbox);
    let _ = std::fs::remove_file(file);
    let apply = || crate::apply_overlay_changeset_with_store(bucket(&store), "app", None, &changes);
    assert!(insert(&app, 3) && app.state.inner.lock().has_staged());
    apply().unwrap();
    assert!(insert(&app, 4));
    app.flush().unwrap();
    let mut there = app.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
    assert_eq!(there.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect::<Vec<i64>>(), [1, 2, 3, 4, 50]);
    drop(there);
    drop(app);
    store.delete_object("app/write_lock.json").unwrap();
    apply().unwrap_err();
    assert!(matches!(store.get_object("app/write_lock.json"), Err(S3Error::NotFound(_))));
}

/// Somebody goes on renewing the lease, and never gives it back.
#[test]
fn without_the_lease_nothing_changes() {
    let (store, app) = app_with_a_branch(None);
    drop(app);
    let mut lease = store.lease();
    (lease.owner, lease.owner_addr, lease.expires_at_ms) = ("app 1".into(), Some("http://10.0.0.7:3000".into()), Utc::now().timestamp_millis() + 60_000);
    store.put_object("app/write_lock.json", serde_json::to_vec(&lease).unwrap()).unwrap();
    let files = || store.list_prefix("app/").unwrap().into_iter().filter(|o| !o.key.ends_with("write_lock.json")).map(|o| (o.key, o.etag)).collect::<Vec<_>>();
    let before = files();
    let commands: [Result<(), VfsError>; 4] = [
        merge(&store, false).map(drop),
        restore_in_place_with_store(bucket(&store), "app", 2, None).map(drop),
        promote_branch_with_store(bucket(&store), "branch", "app", None, true, None, None).map(drop),
        rekey_prefix_with_store(bucket(&store), "app", EncryptionKey::from_bytes([1; 32]), None).map(drop),
    ];
    for e in commands.map(|done| done.unwrap_err().to_string()) {
        assert!(e.contains("another process (app 1 at http://10.0.0.7:3000) has the write lease of 'app'") && e.contains("Nothing was changed"), "{e}");
    }
    assert_eq!(files(), before);
}

/// An open transaction in the app keeps others out for as long as a lease lasts, and not for good. It never said OK, and hears that it failed.
#[test]
fn an_open_transaction_does_not_keep_a_command_out() {
    let (store, app) = app_with_a_branch(None);
    app.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES(3)").unwrap();
    let done = (0..4).find_map(|_| merge(&store, false).ok());
    assert!(done.is_some_and(|report| report.applied), "it can't write");
    let committed = app.conn().execute_batch("COMMIT").is_ok() && app.flush().is_ok();
    let _ = app.conn().execute_batch("ROLLBACK");
    let mut app = app;
    app.catch_up().unwrap();
    let there: i64 = app.conn().query_row("SELECT count(*) FROM t WHERE v = 3", [], |r| r.get(0)).unwrap();
    assert_eq!(there == 1, committed, "it was told the wrong thing");
}

/// Many servers wait, and there is room for one wish. A command asks less often than they do, so it would never have its turn.
#[test]
fn a_command_gets_its_turn_among_others() {
    let store = Arc::new(Store::default());
    let mut lease = with_kept_lease(&bucket(&store), "app/", "first", |_| Ok(store.lease())).unwrap();
    (lease.owner, lease.yield_to, lease.takes_turn) = ("app 1".into(), Some("app 2".into()), true);
    store.put_object("app/write_lock.json", serde_json::to_vec(&lease).unwrap()).unwrap();
    with_kept_lease(&bucket(&store), "app/", "second", |_| Ok(())).unwrap_err();
    assert!(store.lease().yield_to.is_some_and(|who| who.starts_with("command-second-")));
}

/// What gets a new key has passed the check, also if the app has written since.
#[test]
fn rekey_checks_what_the_app_has_written_since() {
    let (old, new) = (EncryptionKey::from_bytes([1; 32]), EncryptionKey::from_bytes([2; 32]));
    let (store, app) = app_with_a_branch(Some(old.clone()));
    // Its index doesn't fit its table.
    let sql = "CREATE TABLE u(v); CREATE INDEX i ON u(v); INSERT INTO u VALUES(5); PRAGMA writable_schema = ON; UPDATE sqlite_schema SET sql = 'CREATE INDEX i ON u(v + 1)' WHERE name = 'i'";
    app.conn().execute_batch(sql).unwrap();
    assert!(app.state.inner.lock().has_staged());
    let e = rekey_prefix_with_store(bucket(&store), "app", new, Some(old)).unwrap_err().to_string();
    assert!(e.contains("refusing to rekey corrupt DB"), "{e}");
}

/// Longer than a lease lasts, and the app waits all the time.
#[test]
fn a_long_command_keeps_the_lease() {
    let (store, app) = app_with_a_branch(None);
    app.conn().busy_timeout(Duration::from_millis(100)).unwrap();
    with_kept_lease(&bucket(&store), "app/", "test", |lease| {
        let began = Instant::now();
        while began.elapsed() < Duration::from_millis(5_500) {
            assert!(!insert(&app, 3), "after {:?}", began.elapsed());
            lease.is_still_ours(&[])?;
        }
        Ok(())
    })
    .unwrap();
    app.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    let began = Instant::now();
    assert!(insert(&app, 3) && began.elapsed() < Duration::from_secs(2), "it had to wait for {:?}", began.elapsed());
}

/// Ctrl-C, an error, or a panic in the middle. The app doesn't have to wait until the lease runs out, and it isn't told that all is well.
#[test]
fn a_command_that_ends_early_gives_the_lease_back() {
    for how in ["ctrl-c", "error", "panic"] {
        let store = Arc::new(Store::default());
        let run = || {
            with_kept_lease(&bucket(&store), "app/", "test", |lease| {
                assert!(store.lease().owner.starts_with("command-test-"));
                match how {
                    "ctrl-c" => {
                        store.put_object("app/snapshots/piece", vec![1])?;
                        give_up_kept_leases();
                        let done = lease.is_still_ours(&["app/snapshots/piece".into()]);
                        assert!(store.list_prefix("app/snapshots/").unwrap().is_empty());
                        done
                    }
                    "error" => Err(VfsError::Fenced),
                    _ => panic!("on purpose"),
                }
            })
        };
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
        assert!(!matches!(done, Ok(Ok(()))), "{how}: it must not go on to write");
        let lease = store.lease();
        assert!(lease.owner.starts_with("command-test-") && lease.expires_at_ms == 0, "{how}: {lease:?}");
        let e = with_kept_lease(&bucket(&store), "app/", "next", |_| Ok(store.lease().epoch)).unwrap();
        assert_eq!(e, 3, "{how}");
    }
}

/// Whoever only looks, or finds out that it can't be done, takes no lease. Where there was none, its file doesn't appear.
#[test]
fn a_command_that_writes_nothing_takes_no_lease() {
    let (store, app) = app_with_a_branch(None);
    assert!(insert(&app, 50));
    app.flush().unwrap();
    drop(app);
    let lock = "app/write_lock.json";
    store.delete_object(lock).unwrap();
    assert!(merge(&store, true).is_ok_and(|report| !report.applied));
    assert!(merge(&store, false).is_ok_and(|report| !report.applied || report.mode == "noop"));
    restore_in_place_with_store(bucket(&store), "app", 99, None).unwrap_err();
    restore_in_place_with_store(bucket(&store), "nothing", 1, None).unwrap_err();
    promote_branch_with_store(bucket(&store), "branch", "app", Some(1), false, None, None).unwrap_err();
    promote_branch_with_store(bucket(&store), "nothing", "app", None, true, None, None).unwrap_err();
    rekey_prefix_with_store(bucket(&store), "nothing", EncryptionKey::from_bytes([1; 32]), None).unwrap_err();
    assert!(matches!(store.get_object(lock), Err(S3Error::NotFound(_))) && store.list_prefix("nothing/").unwrap().is_empty());
}
