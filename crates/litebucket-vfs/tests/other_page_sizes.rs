//! An app can choose another page size than LiteBucket's 4096 bytes: with `PRAGMA page_size`, or by copying a file that has
//! one into the bucket. SQLite then counts in its pages, and LiteBucket goes on counting in its own.
//!
//! `OTHER_PAGE_SIZES=512,8192 cargo test --test other_page_sizes` runs every combination for these two.

mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use common::{Bucket, Op, digest, tmp, unavailable};
use litebucket_vfs::wal_replicator::{WalReplicator, wal_pos_path_for};
use litebucket_vfs::{
    EncryptionKey, LogicalMergeOptions, OverlayOptions, OverlaySession, S3SqliteDb, S3VfsOptions,
    SyncMode, apply_overlay_changeset_with_store, branch_sqlite_prefix_with_store_keys,
    diff_overlay, diff_prefixes_with_store_opts, freeze_overlay, merge_branch_with_store_opts,
    pull_sqlite_file_for_replication, pull_sqlite_file_with_store_opts,
    push_sqlite_file_with_store_opts, rekey_prefix_with_store, restore_in_place_with_store,
};
use parking_lot::Mutex;
use rusqlite::{Connection, backup::Backup};

const SIZES: [u32; 8] = [512, 1024, 2048, 4096, 8192, 16_384, 32_768, 65_536];

/// How the database gets its page size.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    BeforeTheFirstTable,
    ByVacuum,
    ByBackup,
    Replicated,
    /// As a file with this page size. If that is another one, a `VACUUM` in the bucket changes it.
    Pushed(u32),
}

#[derive(Clone, Copy, Debug)]
struct Case {
    size: u32,
    way: Way,
    sync: SyncMode,
    lease: bool,
    encrypted: bool,
}

/// An app on a database in the bucket, and what SQLite makes of the same statements without us.
struct App {
    case: Case,
    bucket: Arc<Bucket>,
    prefix: String,
    key: Option<EncryptionKey>,
    db: Option<S3SqliteDb>,
    truth: Connection,
}

/// A small table in front, and enough behind it that a change to the small one is in the first half of the file.
fn fill(c: &Connection, size: u32) {
    let rows = (80 * size).max(300_000) / 900;
    c.execute_batch(&format!(
        "BEGIN; CREATE TABLE settings (k TEXT PRIMARY KEY, v TEXT); INSERT INTO settings VALUES ('a', 'before');
         CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows})
         INSERT INTO big SELECT i, i || hex(zeroblob(440)) FROM n; COMMIT"
    ))
    .unwrap();
}

fn copy_of(c: &Connection) -> Connection {
    let mut copy = Connection::open_in_memory().unwrap();
    copy_all(c, &mut copy);
    copy
}

fn copy_all(from: &Connection, to: &mut Connection) {
    Backup::new(from, to).unwrap().run_to_completion(1000, Duration::ZERO, None).unwrap();
}

fn sound(c: &Connection) {
    let found: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(found, "ok");
}

impl App {
    fn new(case: Case) -> Self {
        let bucket = Bucket::new();
        let key = case.encrypted.then(|| EncryptionKey::from_bytes([7; 32]));
        let truth = Connection::open_in_memory().unwrap();
        truth.execute_batch(&format!("PRAGMA page_size = {}", case.size)).unwrap();
        fill(&truth, case.size);
        let mut app = Self { case, bucket, prefix: "app".into(), key, db: None, truth };
        let local = |size| {
            let path = tmp("source");
            let c = Connection::open(&path).unwrap();
            c.execute_batch(&format!("PRAGMA page_size = {size}")).unwrap();
            fill(&c, case.size);
            path
        };
        let (store, key) = (app.bucket.clone(), app.key.clone());
        match case.way {
            Way::Pushed(size) => {
                let path = local(size);
                push_sqlite_file_with_store_opts(store, "app", &path, false, key).unwrap();
            }
            Way::Replicated => WalReplicator::new(store, local(case.size), "app", key)
                .sync_once()
                .map(drop)
                .unwrap(),
            _ => {}
        }
        app.open();
        match case.way {
            Way::BeforeTheFirstTable => {
                app.conn().execute_batch(&format!("PRAGMA page_size = {}", case.size)).unwrap();
                fill(app.conn(), case.size);
            }
            Way::ByVacuum | Way::Pushed(_) => {
                if case.way == Way::ByVacuum {
                    fill(app.conn(), case.size);
                }
                app.conn()
                    .execute_batch(&format!("PRAGMA page_size = {}; VACUUM", case.size))
                    .unwrap();
            }
            Way::ByBackup => {
                let from = Connection::open(local(case.size)).unwrap();
                let mut to = app.db.as_ref().unwrap().open_pooled_conn().unwrap();
                copy_all(&from, &mut to);
            }
            Way::Replicated => {}
        }
        app.check("it is there");
        let size: u32 = app.conn().query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
        assert_eq!(size, case.size, "the case doesn't test what it says");
        app
    }

    fn options(&self) -> S3VfsOptions {
        let mut opts = S3VfsOptions::new(&self.prefix);
        opts.encryption_key = self.key.clone();
        opts
    }

    fn open(&mut self) {
        self.db = None;
        let mut opts = self.options();
        (opts.sync_mode, opts.write_lease) = (self.case.sync, self.case.lease);
        self.db = Some(S3SqliteDb::open_with_store(self.bucket.clone(), opts).unwrap());
    }

    fn conn(&self) -> &Connection {
        self.db.as_ref().unwrap().conn()
    }

    /// The app runs it, SQLite alone runs it, and both have to have the same afterwards.
    fn run(&self, what: &str, sql: &str) {
        self.conn().execute_batch(sql).unwrap_or_else(|e| panic!("{:?}, {what}: {e}", self.case));
        self.truth.execute_batch(sql).unwrap();
        self.check(what);
    }

    /// The smallest change that a database can get.
    fn small_change(&self, what: &str) {
        self.run(what, &format!("UPDATE settings SET v = '{what}'"));
    }

    /// In this process, for a new one, and for somebody who pulls the database.
    fn check(&self, what: &str) {
        let wanted = digest(&self.truth);
        if let Some(db) = &self.db {
            db.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
            assert_eq!(digest(db.conn()), wanted, "{:?}, {what}, in the app", self.case);
        }
        let new = S3SqliteDb::open_with_store(self.bucket.clone(), self.options()).unwrap();
        assert_eq!(digest(new.conn()), wanted, "{:?}, {what}, in a new process", self.case);
        sound(new.conn());
        let path = self.pull();
        let pulled = Connection::open(&path).unwrap();
        assert_eq!(digest(&pulled), wanted, "{:?}, {what}, pulled", self.case);
        let _ = std::fs::remove_file(path);
    }

    fn pull(&self) -> PathBuf {
        let path = tmp("pulled");
        let pulled = pull_sqlite_file_with_store_opts(
            self.bucket.clone(),
            &self.prefix,
            &path,
            None,
            self.key.clone(),
        )
        .unwrap();
        assert_eq!(pulled.integrity_check, "ok", "{:?}", self.case);
        path
    }

    /// The database in the bucket is exactly as large as SQLite's, but for the rest of our last page.
    fn is_as_large_as_it_should_be(&self) {
        let path = self.pull();
        let c = Connection::open(&path).unwrap();
        let number = |sql| c.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap() as u64;
        let (pages, size) = (number("PRAGMA page_count"), number("PRAGMA page_size"));
        // The first upload decides how large our pages are, for good.
        let ours = match self.case.way {
            Way::Pushed(size) => size as u64,
            Way::Replicated => size,
            _ => 4096,
        };
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            (pages * size).next_multiple_of(ours),
            "{:?}",
            self.case
        );
        let _ = std::fs::remove_file(path);
    }
}

const GROW_AND_SHRINK: &str = "BEGIN;
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) INSERT INTO big SELECT 100000 + i, hex(zeroblob(440)) FROM n;
    DELETE FROM big WHERE id > 100000; UPDATE settings SET v = 'grown and shrunk'; COMMIT";

fn a_life(case: Case) {
    let mut app = App::new(case);
    app.small_change("a small change");
    app.run("new rows", "INSERT INTO big SELECT id + 50000, body FROM big WHERE id < 20");
    app.run("it grows and shrinks at once", GROW_AND_SHRINK);
    let before = app.db.as_ref().unwrap().current_txid();
    let then = copy_of(&app.truth);
    app.run("most rows go", "DELETE FROM big WHERE id % 4 > 0");
    app.run("VACUUM makes it smaller", "VACUUM");
    app.is_as_large_as_it_should_be();
    app.small_change("after the VACUUM");

    app.db.as_ref().unwrap().compact_and_gc().unwrap();
    app.small_change("after a compaction");

    // A branch, with a change on both sides.
    branch_sqlite_prefix_with_store_keys(
        app.bucket.clone(),
        "app",
        "copy",
        None,
        false,
        app.key.clone(),
        app.key.clone(),
        true,
    )
    .unwrap();
    let (truth, key) = (copy_of(&app.truth), app.key.clone());
    let mut branch =
        App { prefix: "copy".into(), db: None, truth, bucket: app.bucket.clone(), key, case };
    branch.open();
    branch.small_change("on the branch");
    app.small_change("next to the branch");
    branch.check("still the branch");
    drop(branch);

    // Back to the state from before the rows went.
    app.db = None;
    restore_in_place_with_store(app.bucket.clone(), "app", before, app.key.clone()).unwrap();
    app.truth = then;
    app.open();
    app.check("restored");
    app.small_change("after the restore");

    if let Some(old) = app.key.clone() {
        app.db = None;
        let new = EncryptionKey::from_bytes([9; 32]);
        rekey_prefix_with_store(app.bucket.clone(), "app", new.clone(), Some(old)).unwrap();
        app.key = Some(new);
        app.open();
        app.small_change("after the rekey");
    }

    // From here on a local file, with the replicator, and then in the bucket again.
    app.db = None;
    let path = tmp("local");
    pull_sqlite_file_for_replication(app.bucket.clone(), "app", &path, app.key.clone()).unwrap();
    let local = Connection::open(&path).unwrap();
    let mut replicator = WalReplicator::new(app.bucket.clone(), &path, "app", app.key.clone());
    for step in ["the first upload", "the next one"] {
        let sql =
            format!("UPDATE settings SET v = '{step}'; INSERT INTO big (body) VALUES ('{step}')");
        local.execute_batch(&sql).unwrap();
        app.truth.execute_batch(&sql).unwrap();
        replicator.sync_once().unwrap();
        app.check(&format!("a replicator goes on, {step}"));
    }
    drop((replicator, local));
    app.open();
    app.small_change("in the bucket again");
}

fn each(cases: Vec<Case>, test: impl Fn(Case) + Sync) {
    let (next, workers) =
        (AtomicUsize::new(0), std::thread::available_parallelism().map_or(4, |n| n.get()).min(4));
    std::thread::scope(|s| {
        for _ in 0..workers {
            s.spawn(|| {
                while let Some(&case) = cases.get(next.fetch_add(1, SeqCst)) {
                    test(case);
                }
            });
        }
    });
    println!("{} cases", cases.len());
}

#[test]
fn no_page_size_loses_anything() {
    let asked = std::env::var("OTHER_PAGE_SIZES").unwrap_or_default();
    let asked: Vec<u32> = asked.split(',').filter_map(|size| size.parse().ok()).collect();
    let all = !asked.is_empty();
    let mut cases = vec![];
    for size in SIZES.into_iter().filter(|size| !all || asked.contains(size)) {
        let mut ways =
            vec![Way::BeforeTheFirstTable, Way::ByVacuum, Way::ByBackup, Way::Replicated];
        ways.extend(SIZES.map(Way::Pushed));
        for way in ways {
            for kind in 0..8 {
                let sync = if kind < 4 { SyncMode::Strict } else { SyncMode::Batched };
                let case = Case { size, way, sync, lease: kind & 1 > 0, encrypted: kind & 2 > 0 };
                // 0: strict, without anything. 5: batched, with the lease. 7: encrypted as well.
                let usual = match way {
                    Way::BeforeTheFirstTable => size <= 16_384 && (kind == 0 || kind == 5),
                    Way::ByVacuum => size <= 16_384 && kind == 5,
                    Way::ByBackup => size == 8192 && kind == 7,
                    Way::Replicated => (size == 1024 || size == 8192) && kind == 5,
                    Way::Pushed(1024) => [1024, 4096].contains(&size) && kind == 5,
                    Way::Pushed(4096) => [1024, 8192].contains(&size) && kind == 0,
                    Way::Pushed(8192) => [4096, 8192, 16_384].contains(&size) && kind == 5,
                    Way::Pushed(_) => false,
                };
                if all || usual {
                    cases.push(case);
                }
            }
        }
    }
    each(cases, a_life);
}

/// Whatever the process has uploaded when it is killed: the database is what it was before the commit, or after it.
#[test]
fn a_crash_between_two_uploads() {
    let sizes = [512, 4096, 8192, 65_536].map(|size| Case {
        size,
        way: Way::BeforeTheFirstTable,
        sync: SyncMode::Strict,
        lease: false,
        encrypted: false,
    });
    each(sizes.to_vec(), |case| {
        let app = App::new(case);
        for (what, sql) in [
            ("a small change", "UPDATE settings SET v = 'x'"),
            ("it grows and shrinks at once", GROW_AND_SHRINK),
            ("most rows go", "DELETE FROM big WHERE id % 4 > 0"),
            ("VACUUM", "VACUUM"),
            (
                "another page size",
                if case.size == 4096 {
                    "PRAGMA page_size = 16384; VACUUM"
                } else {
                    "PRAGMA page_size = 4096; VACUUM"
                },
            ),
        ] {
            let before = digest(&app.truth);
            let killed = Arc::new(Mutex::new(vec![]));
            let (states, bucket) = (Arc::clone(&killed), Arc::downgrade(&app.bucket));
            app.bucket.on_request(move |op, _| {
                if op == Op::Put {
                    states.lock().push(bucket.upgrade().unwrap().fork());
                }
                Ok(())
            });
            app.conn().execute_batch(sql).unwrap();
            app.truth.execute_batch(sql).unwrap();
            *app.bucket.hook.lock() = None;
            killed.lock().push(app.bucket.fork());
            for (n, state) in killed.lock().iter().enumerate() {
                let db = S3SqliteDb::open_with_store(state.clone(), app.options()).unwrap();
                let found = digest(db.conn());
                assert!(
                    found == before || found == digest(&app.truth),
                    "{case:?}, {what}, killed before upload {n}"
                );
                sound(db.conn());
            }
        }
    });
}

/// A commit that can't be uploaded says so. After a rollback, it works again.
#[test]
fn a_commit_that_fails() {
    let sizes = [1024, 8192, 65_536].map(|size| Case {
        size,
        way: Way::BeforeTheFirstTable,
        sync: SyncMode::Strict,
        lease: false,
        encrypted: false,
    });
    each(sizes.to_vec(), |case| {
        let app = App::new(case);
        app.bucket.on_request(|op, key| {
            if op == Op::Put && key.contains("/ltx/") { Err(unavailable(key)) } else { Ok(()) }
        });
        let failed = app.conn().execute_batch(
            "BEGIN; UPDATE settings SET v = 'refused'; DELETE FROM big WHERE id < 9; COMMIT",
        );
        assert!(failed.is_err(), "{case:?}: it said OK");
        let _ = app.conn().execute_batch("ROLLBACK");
        *app.bucket.hook.lock() = None;
        app.check("after a commit that failed");
        app.small_change("the next one");
    });
}

/// `merge`, `diff` and an overlay only look at the rows on the changed pages. Those pages are ours, not SQLite's, and nobody
/// may look for our numbers in SQLite's tables.
#[test]
fn a_comparison_sees_every_change() {
    // How large our pages are, and SQLite's.
    let sizes = [
        (4096, 512),
        (4096, 1024),
        (4096, 2048),
        (4096, 4096),
        (4096, 8192),
        (8192, 4096),
        (1024, 4096),
    ];
    std::thread::scope(|s| {
        for (ours, size) in sizes {
            s.spawn(move || [1, 8, 50].map(|row| compare(ours, size, row)));
        }
    });
}

/// Eight small tables, then a large one, in which `row` changes. That is on another of SQLite's pages than ours has the number of.
fn compare(ours: u32, size: u32, row: u32) {
    let what = format!("{size} in pages of {ours}, row {row}");
    let bucket = Bucket::new();
    *bucket.scope.lock() = Some(what.clone());
    let open = |prefix: &str| {
        S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new(prefix)).unwrap()
    };
    let value = |db: &S3SqliteDb| -> i64 {
        sound(db.conn());
        db.conn()
            .query_row(&format!("SELECT v FROM big WHERE id = {row}"), [], |r| r.get(0))
            .unwrap()
    };
    let set = |c: &Connection, v: i64| {
        assert_eq!(c.execute(&format!("UPDATE big SET v = {v} WHERE id = {row}"), []).unwrap(), 1);
    };
    let file = tmp("compared");
    let small: String = (0..8)
        .map(|i| format!("CREATE TABLE t{i} (id INTEGER PRIMARY KEY, v INTEGER); INSERT INTO t{i} VALUES (1, 0);"))
        .collect();
    Connection::open(&file).unwrap().execute_batch(&format!(
        "PRAGMA page_size = {ours}; BEGIN; {small} CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER, s TEXT);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 600)
         INSERT INTO big SELECT i, 0, printf('%.*c', {size} / 5, 'x') FROM n; COMMIT"
    )).unwrap();
    push_sqlite_file_with_store_opts(bucket.clone(), "app", &file, false, None).unwrap();
    let db = open("app");
    db.conn().execute_batch(&format!("PRAGMA page_size = {size}; VACUUM")).unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    for branch in ["alone", "changed", "conflict", "overlay"] {
        branch_sqlite_prefix_with_store_keys(
            bucket.clone(),
            "app",
            branch,
            None,
            false,
            None,
            None,
            true,
        )
        .unwrap();
        if branch != "overlay" {
            set(open(branch).conn(), 77);
        }
    }

    let diff =
        diff_prefixes_with_store_opts(bucket.clone(), "app", "alone", None, None, true, true, 9)
            .unwrap();
    let seen: Vec<_> = diff.row_diffs.iter().map(|t| (t.table.as_str(), t.modified)).collect();
    assert_eq!(seen, [("big", 1)], "{what}: diff");
    assert_eq!(diff.tables_skipped, if size == ours { 8 } else { 0 }, "{what}: diff");

    // An overlay, and what `speculate --changeset-out` takes from it. There is none for other pages of ours.
    if ours == 4096 {
        let dir = tmp("overlay").with_extension("");
        std::fs::create_dir_all(&dir).unwrap();
        let source = OverlayOptions { source: "litebucket://overlay".into(), ..Default::default() };
        let overlay =
            OverlaySession::create_with_store(dir.join("test.lbo"), source, bucket.clone(), None)
                .unwrap();
        set(overlay.conn(), 66);
        let changed = diff_overlay(&overlay).unwrap().logical.row_diffs;
        let seen: Vec<_> = changed.iter().map(|t| (t.table.as_str(), t.modified)).collect();
        assert_eq!(seen, [("big", 1)], "{what}: the overlay's diff");
        let changeset = freeze_overlay(&overlay, &[]).unwrap();
        drop(overlay);
        let _ = std::fs::remove_dir_all(dir);
        let applied =
            apply_overlay_changeset_with_store(bucket.clone(), "overlay", None, &changeset)
                .unwrap();
        assert_eq!(
            (applied.rows_updated, value(&open("overlay"))),
            (1, 66),
            "{what}: the overlay, applied"
        );
    }

    let merge = |branch| {
        let options = LogicalMergeOptions::default();
        merge_branch_with_store_opts(
            bucket.clone(),
            branch,
            "app",
            None,
            None,
            &options,
            None,
            None,
        )
        .unwrap()
    };
    let merged = merge("alone");
    assert!(merged.applied, "{what}: {merged:?}");
    assert_eq!(value(&open("app")), 77, "{what}: merged into an unchanged database");

    set(open("app").conn(), 55);
    let merged = merge("conflict");
    assert_eq!((merged.applied, merged.conflicts.len()), (false, 1), "{what}: {merged:?}");
    assert_eq!(value(&open("app")), 55, "{what}: nothing is merged with a conflict");

    set(open("app").conn(), 0);
    open("app").conn().execute_batch("UPDATE t7 SET v = 5").unwrap();
    assert!(merge("changed").applied, "{what}");
    let kept: i64 = open("app").conn().query_row("SELECT v FROM t7", [], |r| r.get(0)).unwrap();
    assert_eq!(
        (value(&open("app")), kept),
        (77, 5),
        "{what}: merged into one that has changed, too"
    );
}

/// Older releases went on with SQLite's page numbers after a restore, on top of ours, and noted that all was well. The first
/// start uploads everything once, and that repairs the backup.
#[test]
fn the_first_start_after_an_older_release_repairs_the_backup() {
    for size in [1024, 8192] {
        let case = Case {
            size,
            way: Way::BeforeTheFirstTable,
            sync: SyncMode::Strict,
            lease: false,
            encrypted: false,
        };
        let mut app = App::new(case);
        app.db = None;
        let path = tmp("restored");
        let txid =
            pull_sqlite_file_for_replication(app.bucket.clone(), "app", &path, None).unwrap().txid;
        let noted = wal_pos_path_for(&path);
        assert!(!noted.exists(), "{size}: there's no position for other pages");

        // What an older release did.
        let file = std::fs::metadata(&path).unwrap();
        let time = file.modified().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap();
        let position = serde_json::json!({
            "version": 1, "prefix": "app", "txid": txid, "commit_pages": file.len() / 4096, "main_mtime_nanos": time.as_nanos() as u64,
            "main_len": file.len(), "change_counter": null, "wal_header": null, "synced_wal_frames": 0, "running_wal_cksum": [0, 0],
            "cleanly_truncated": true, "restarted_wal": null, "stamp_is_settled": true, "counts_our_pages": true,
        });
        std::fs::write(&noted, position.to_string()).unwrap();
        let local = Connection::open(&path).unwrap();
        let start = || WalReplicator::new(app.bucket.clone(), &path, "app", None);
        let write = |v: &str| {
            for c in [&local, &app.truth] {
                c.execute_batch(&format!("UPDATE settings SET v = '{v}'")).unwrap();
            }
        };
        write("by an older release");
        start().sync_once().unwrap();
        let damaged = pull_sqlite_file_with_store_opts(
            app.bucket.clone(),
            "app",
            &tmp("damaged"),
            None,
            None,
        )
        .unwrap();
        assert_ne!(damaged.integrity_check, "ok", "{size}: without damage, this shows nothing");
        let mut position: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&noted).unwrap()).unwrap();
        position.as_object_mut().unwrap().remove("counts_our_pages").unwrap();
        std::fs::write(&noted, position.to_string()).unwrap();

        let first = start().sync_once().unwrap();
        assert_eq!(first.pages_shipped, first.commit_pages as usize, "{size}: everything");
        app.check("repaired");
        assert_eq!(start().sync_once().unwrap().mode, "noop", "{size}: once is enough");
        write("by this release");
        start().sync_once().unwrap();
        app.check("and goes on");
    }
}
