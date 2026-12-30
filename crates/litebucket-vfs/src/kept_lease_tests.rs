//! Commands that write into a database that an app has open.

use super::kept_lease::{self, TTL_MS, WAITS};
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
    // Between two calls nobody waits, and the app may renew it. The command line waits for longer than that in one go.
    let until = Instant::now() + Duration::from_secs(40);
    let done = std::iter::from_fn(|| (Instant::now() < until).then(|| merge(&store, false))).find_map(Result::ok);
    assert!(done.is_some_and(|report| report.applied), "it can't write");
    let committed = app.conn().execute_batch("COMMIT").is_ok() && app.flush().is_ok();
    let _ = app.conn().execute_batch("ROLLBACK");
    let mut app = app;
    app.catch_up().unwrap();
    let there: i64 = app.conn().query_row("SELECT count(*) FROM t WHERE v = 3", [], |r| r.get(0)).unwrap();
    assert_eq!(there == 1, committed, "it was told the wrong thing");
}

/// A key for the bucket that may not read or write the lease's file. Waiting doesn't help, and nobody else is to blame.
#[test]
fn a_key_that_may_not_have_the_lease_hears_it_at_once() {
    for what in ["get", "put"] {
        for somebody_has_it in [false, true] {
            let (store, app) = app_with_a_branch(None);
            if !somebody_has_it {
                app.release_write_lease();
            }
            *store.refuses.lock() = (what, 403);
            let began = Instant::now();
            let e = with_kept_lease(&bucket(&store), "app/", "test", |_| Ok(())).unwrap_err().to_string();
            assert!(began.elapsed() < WAITS / 2, "{what}: {:?}", began.elapsed());
            assert!(e.contains("403") && e.contains("allowed to read and write app/write_lock.json") && !e.contains("another process"), "{what}, {somebody_has_it}: {e}");
            *store.refuses.lock() = ("", 0);
        }
    }
}

/// Each claim gets a 409. Nobody has the lease, so nobody is named.
#[test]
fn a_bucket_that_refuses_each_claim_is_no_other_process() {
    let store = Arc::new(Store::default());
    *store.refuses.lock() = ("put", 409);
    let e = with_kept_lease(&bucket(&store), "app/", "test", |_| Ok(())).unwrap_err().to_string();
    assert!(e.contains("the bucket refused each try") && e.contains("Nothing was changed") && !e.contains("another process"), "{e}");
}

/// A bucket in which "app 1" has the lease, and nobody renews it.
fn somebody_has_it() -> Arc<Store> {
    let store = Arc::new(Store::default());
    with_kept_lease(&bucket(&store), "app/", "first", |_| Ok(())).unwrap();
    store.change(|lease| (lease.owner, lease.expires_at_ms) = ("app 1".into(), Utc::now().timestamp_millis() + 60_000));
    store
}

/// Many servers wait, and there is room for one wish. A command asks less often than they do, so it would never have its turn.
#[test]
fn a_command_gets_its_turn_among_others() {
    let store = somebody_has_it();
    store.change(|lease| (lease.yield_to, lease.takes_turn) = (Some("app 2".into()), true));
    std::thread::scope(|threads| {
        threads.spawn(|| with_kept_lease(&bucket(&store), "app/", "second", |_| Ok(())).unwrap_err());
        let until = Instant::now() + WAITS;
        while !store.lease().yield_to.is_some_and(|who| who.starts_with("command-second-")) {
            assert!(Instant::now() < until, "its wish is never there");
            std::thread::sleep(Duration::from_millis(5));
        }
    });
}

/// It gives up, or is stopped while it waits. If its wish stayed, the owner would give the lease to nobody. And it can get it in that very moment.
#[test]
fn who_waits_no_more_takes_its_wish_back() {
    let store = somebody_has_it();
    let wait = || with_kept_lease(&bucket(&store), "app/", "test", |_| Ok(())).unwrap_err().to_string();
    let e = wait();
    assert!(e.contains("another process (app 1)") && e.contains("If this app has a transaction open there itself, end that first"), "{e}");
    assert_eq!((store.lease().owner.as_str(), store.lease().yield_to), ("app 1", None));

    std::thread::scope(|threads| {
        let waits = threads.spawn(wait);
        while store.lease().yield_to.is_none() {
            std::thread::sleep(Duration::from_millis(5));
        }
        // Not `give_up_kept_leases`: other tests have theirs.
        let mine = kept_lease::of(&bucket(&store));
        mine.stop();
        let e = waits.join().unwrap();
        assert!(e.contains("`test` was stopped"), "{e}");
    });
    assert_eq!((store.lease().owner.as_str(), store.lease().yield_to), ("app 1", None));

    for (next, owner) in [(None, ""), (Some("app 2"), "app 2")] {
        store.change(|lease| (lease.owner, lease.given, lease.yield_to) = ("me".into(), true, next.map(Into::into)));
        kept_lease::take_wish_back(&*store, "app/write_lock.json", "me");
        assert_eq!((store.lease().owner.as_str(), store.lease().yield_to), (owner, None));
    }
    // Somebody else's wish stays.
    store.change(|lease| (lease.owner, lease.yield_to) = ("app 1".into(), Some("app 2".into())));
    kept_lease::take_wish_back(&*store, "app/write_lock.json", "me");
    assert_eq!(store.lease().yield_to.as_deref(), Some("app 2"));
}

/// Ctrl-C comes while the request with its wish is on its way. And a request that fails doesn't make it forget the wish of an earlier one.
#[test]
fn a_wish_that_is_on_its_way_is_taken_back_too() {
    for on_its_way in [true, false] {
        let store = somebody_has_it();
        let (sent, wait) = std::sync::mpsc::channel();
        *store.hook.lock() = Some(("put app/write_lock.json", Box::new(move |_| {
            let _ = sent.send(());
            std::thread::sleep(Duration::from_millis(200));
        })));
        std::thread::scope(|threads| {
            let command = threads.spawn(|| with_kept_lease(&bucket(&store), "app/", "test", |_| Ok(())).unwrap_err());
            wait.recv().unwrap();
            let mine = kept_lease::of(&bucket(&store));
            if !on_its_way {
                while store.lease().yield_to.is_none() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                *store.refuses.lock() = ("get", 503);
                std::thread::sleep(Duration::from_millis(200));
                assert!((0..30).all(|_| {
                    std::thread::sleep(Duration::from_millis(5));
                    mine.asked.load(Ordering::SeqCst)
                }));
                *store.refuses.lock() = ("", 0);
            }
            mine.stop();
            assert_eq!(store.lease().yield_to, None, "on its way: {on_its_way}");
            command.join().unwrap();
        });
        assert_eq!((store.lease().owner.as_str(), store.lease().yield_to), ("app 1", None), "on its way: {on_its_way}");
    }
}

/// Ctrl-C comes when its claim has landed, and before it knows that. The process ends right after that, so nobody else would give the lease back.
#[test]
fn a_stop_right_after_the_claim_gives_the_lease_back() {
    let store = Arc::new(Store::default());
    std::thread::scope(|threads| {
        let (has_it, wait) = std::sync::mpsc::channel();
        let claimed = Arc::clone(&store);
        *store.hook.lock() = Some(("put app/write_lock.json", Box::new(move |_| {
            // At its claim. From here on, it can't write down what it has got.
            let (mine, has_it) = (kept_lease::of(&bucket(&claimed)), has_it.clone());
            let (locked, go_on) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _held = mine.written.lock();
                locked.send(()).unwrap();
                let (done, stopped) = std::sync::mpsc::channel::<()>();
                let _ = has_it.send(done);
                let _ = stopped.recv();
            });
            go_on.recv().unwrap();
        })));
        let command = threads.spawn(|| with_kept_lease(&bucket(&store), "app/", "test", |_| Ok(())).unwrap_err().to_string());
        let is_held = wait.recv().unwrap();
        *store.hook.lock() = Some(("nothing", Box::new(|_| ())));
        while store.get_object("app/write_lock.json").is_err() {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(200));
        kept_lease::of(&bucket(&store)).stop();
        let lease = store.lease();
        drop(is_held);
        assert!(lease.owner.starts_with("command-test-") && lease.expires_at_ms == 0, "{lease:?}");
        let e = command.join().unwrap();
        assert!(e.contains("`test` was stopped"), "{e}");
    });
}

/// By our clock, its lease has always run out: ours is ahead. As long as it goes on renewing it, nobody takes it away.
#[test]
fn a_clock_that_is_wrong_takes_no_lease_away() {
    let store = somebody_has_it();
    let ends = Arc::new(AtomicBool::new(false));
    let owner = std::thread::spawn({
        let (store, ends) = (Arc::clone(&store), Arc::clone(&ends));
        move || {
            while !ends.load(Ordering::SeqCst) {
                store.change(|lease| lease.expires_at_ms = Utc::now().timestamp_millis() - 10_000);
                std::thread::sleep(Duration::from_millis(500));
            }
        }
    });
    let began = Instant::now();
    while began.elapsed() < Duration::from_millis(TTL_MS as u64 + 500) {
        with_kept_lease(&bucket(&store), "app/", "test", |_| Ok(())).unwrap_err();
    }
    ends.store(true, Ordering::SeqCst);
    owner.join().unwrap();
    assert_eq!(store.lease().owner, "app 1");
    // Now it's gone. Each call is shorter than its time, and goes on where the last one has stopped.
    let gone = Instant::now();
    while with_kept_lease(&bucket(&store), "app/", "test", |_| Ok(())).is_err() {
        assert!(gone.elapsed() < Duration::from_millis(2 * TTL_MS as u64), "nobody gets it any more");
    }
    assert!(gone.elapsed() > Duration::from_millis(TTL_MS as u64 - 600), "too early: {:?}", gone.elapsed());
}

/// The bucket was so slow that its time is over. But nobody else has had it: only a wish is there.
#[test]
fn a_lease_that_nobody_has_taken_is_still_ours() {
    let store = Arc::new(Store::default());
    with_kept_lease(&bucket(&store), "app/", "test", |lease| {
        for wish in [None, Some("app 1")] {
            store.change(|lease| lease.yield_to = wish.map(Into::into));
            store.later.fetch_add(10_000, Ordering::SeqCst);
            lease.is_still_ours(&[])?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(store.lease().owner, "app 1");
}

/// The app has taken the lease while a command was at work: after a long silence of the bucket, for example. Its commits are in its memory, and the
/// number that the command wants is still free. So only this one look before each commit keeps them.
#[test]
fn a_command_that_has_lost_the_lease_writes_nothing() {
    let (small, large) = ("INSERT INTO t VALUES(60)", "CREATE TABLE big(v); INSERT INTO big VALUES(randomblob(17500000))");
    let file = std::env::temp_dir().join(format!("{}.lbo", uuid::Uuid::new_v4()));
    for (name, sql) in [("restore", small), ("restore", large), ("rekey", small), ("promote", small), ("merge", small), ("apply", small)] {
        let store = Arc::new(Store::default());
        let app = open(&store, "app", None);
        app.conn().execute_batch(&format!("CREATE TABLE t(v INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); {sql}; PRAGMA litebucket_flush")).unwrap();
        crate::clone_sqlite_prefix_with_store(bucket(&store), "app", "branch", None, None, false, None).unwrap();
        let branch = open(&store, "branch", None);
        assert!(insert(&branch, 50));
        drop(branch);
        let changes = (name == "apply").then(|| {
            let options = crate::OverlayOptions { source: "litebucket://app".into(), ..Default::default() };
            let sandbox = crate::OverlaySession::create_with_store(&file, options, bucket(&store), None).unwrap();
            sandbox.conn().execute_batch("INSERT INTO t VALUES(50)").unwrap();
            crate::freeze_overlay(&sandbox, &[]).unwrap()
        });
        assert!(insert(&app, 2));
        app.flush().unwrap();
        let head = app.current_txid();
        assert_eq!(app.commit_pages_count() > DEFAULT_SNAPSHOT_CHUNK_PAGES, sql == large, "restore has a path of its own for them");
        drop(app);
        let files = || store.list_prefix("app/").unwrap().into_iter().filter(|o| !o.key.ends_with("write_lock.json")).map(|o| (o.key, o.etag)).collect::<Vec<_>>();
        let (before, lost) = (files(), Arc::new(AtomicBool::new(false)));
        // At its first request with the lease.
        let is_lost = Arc::clone(&lost);
        *store.hook.lock() = Some(("app/", Box::new(move |store| {
            if store.lease().owner.starts_with("command-") && !is_lost.swap(true, Ordering::SeqCst) {
                store.later.fetch_add(10_000, Ordering::SeqCst);
                store.change(|lease| (lease.owner, lease.epoch) = ("app 1".into(), lease.epoch + 1));
            }
        })));
        let done = match name {
            "restore" => restore_in_place_with_store(bucket(&store), "app", head - 1, None).map(drop),
            "rekey" => rekey_prefix_with_store(bucket(&store), "app", EncryptionKey::from_bytes([1; 32]), None).map(drop),
            "promote" => promote_branch_with_store(bucket(&store), "branch", "app", None, true, None, None).map(drop),
            "merge" => merge_branch_with_store(bucket(&store), "branch", "app", Some(head - 1), MergeConflictPolicy::Fail, false, None, None).map(drop),
            _ => crate::apply_overlay_changeset_with_store(bucket(&store), "app", None, changes.as_ref().unwrap()).map(drop),
        };
        *store.hook.lock() = None;
        assert!(lost.load(Ordering::SeqCst), "{name}: it was never lost: {done:?}");
        let e = done.expect_err(&format!("{name}: it has written")).to_string();
        assert!(e.contains("the write lease of 'app' ran out"), "{name}: {e}");
        assert_eq!(files(), before, "{name}");
        assert_eq!(store.lease().owner, "app 1", "{name}");
        let _ = std::fs::remove_file(&file);
    }
}

/// A fast `merge` makes the target into the branch, and then raises the numbers of `AUTOINCREMENT` in a second commit. If the lease is lost in between,
/// the branch is merged, and the second one doesn't come: the app may have written.
#[test]
fn a_merge_that_loses_the_lease_halfway_raises_no_numbers() {
    for loses_it in [false, true] {
        let store = Arc::new(Store::default());
        let app = open(&store, "app", None);
        app.conn().execute_batch("CREATE TABLE t(v INTEGER PRIMARY KEY AUTOINCREMENT); INSERT INTO t VALUES(5); PRAGMA litebucket_flush").unwrap();
        let head = app.current_txid();
        drop(app);
        crate::clone_sqlite_prefix_with_store(bucket(&store), "app", "branch", None, None, false, None).unwrap();
        let branch = open(&store, "branch", None);
        branch.conn().execute_batch("BEGIN; DELETE FROM t; UPDATE sqlite_sequence SET seq = 1; INSERT INTO t VALUES(2); COMMIT; PRAGMA litebucket_flush").unwrap();
        drop(branch);
        let commits = |store: &Store| store.list_prefix("app/ltx/").unwrap().len();
        let (before, is_lost) = (commits(&store), AtomicBool::new(false));
        *store.hook.lock() = Some(("app/", Box::new(move |store| {
            if loses_it && commits(store) > before && !is_lost.swap(true, Ordering::SeqCst) {
                store.later.fetch_add(10_000, Ordering::SeqCst);
                store.change(|lease| (lease.owner, lease.epoch) = ("app 1".into(), lease.epoch + 1));
            }
        })));
        let done = merge_branch_with_store(bucket(&store), "branch", "app", Some(head), MergeConflictPolicy::Fail, false, None, None).unwrap();
        *store.hook.lock() = None;
        assert_eq!((done.mode.as_str(), done.applied), ("fast_forward", true));
        assert_eq!(store.lease().owner, if loses_it { "app 1" } else { "" });
        assert_eq!(commits(&store) - before, if loses_it { 1 } else { 2 }, "loses it: {loses_it}");
        let app = open(&store, "app", None);
        let number: i64 = app.conn().query_row("SELECT seq FROM sqlite_sequence", [], |r| r.get(0)).unwrap();
        assert_eq!(number, if loses_it { 2 } else { 5 });
    }
}

/// The database has moved while `merge` made its plan. Whoever gives the lease back has uploaded everything, so the plan is made anew. Nobody had
/// the lease: then an app writes without it, and what it has in memory would be lost.
#[test]
fn merge_only_plans_again_after_somebody_with_the_lease() {
    for with_the_lease in [true, false] {
        let (store, app) = app_with_a_branch(None);
        drop(app);
        let has_moved = AtomicBool::new(false);
        *store.hook.lock() = Some(("get app/write_lock.json", Box::new(move |store| {
            if !has_moved.swap(true, Ordering::SeqCst) {
                let mut o = S3VfsOptions::new("app");
                o.sync_mode = SyncMode::Strict;
                let shared = store.copy();
                let db = S3SqliteDb::open_with_store(bucket(&shared), o).unwrap();
                assert!(insert(&db, 7));
                drop(db);
                store.take_from(&shared);
                if with_the_lease {
                    // It was killed a while ago.
                    store.change(|lease| (lease.owner, lease.expires_at_ms) = ("app 1".into(), 0));
                }
            }
        })));
        let done = merge(&store, false);
        *store.hook.lock() = None;
        match with_the_lease {
            true => assert!(done.unwrap().applied),
            false => assert!(done.unwrap_err().to_string().contains("retry merge")),
        }
        let db = open(&store, "app", None);
        let there: i64 = db.conn().query_row("SELECT count(*) FROM t WHERE v = 7", [], |r| r.get(0)).unwrap();
        assert_eq!(there, 1);
    }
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
        // What it finds out. An `assert!` in there would only be one more panic that is caught.
        let (mut had_it, mut piece_is_gone) = (false, how != "ctrl-c");
        let run = || {
            with_kept_lease(&bucket(&store), "app/", "test", |lease| {
                had_it = store.lease().owner.starts_with("command-test-");
                match how {
                    "ctrl-c" => {
                        store.put_object("app/snapshots/piece", vec![1])?;
                        lease.stop();
                        let done = lease.is_still_ours(&["app/snapshots/piece".into()]);
                        piece_is_gone = store.list_prefix("app/snapshots/").unwrap().is_empty();
                        done
                    }
                    "error" => Err(VfsError::Fenced),
                    _ => panic!("on purpose"),
                }
            })
        };
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
        assert!(had_it && piece_is_gone, "{how}: {had_it}, {piece_is_gone}");
        match how {
            "ctrl-c" => assert!(done.unwrap().unwrap_err().to_string().contains("`test` was stopped. Nothing was changed")),
            "error" => assert!(matches!(done.unwrap(), Err(VfsError::Fenced))),
            _ => assert_eq!(*done.unwrap_err().downcast::<&str>().unwrap(), "on purpose"),
        }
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
