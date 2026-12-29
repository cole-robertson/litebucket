//! Local commands on a database file that other processes use at the same time.
//!
//! On Unix, closing any descriptor of a file drops every lock the process holds on it, SQLite's
//! included, and SQLite does not notice. So a command that opens and closes the live file by itself
//! goes on without its lock: other processes write to the file while it is being replaced.
//!
//! The other processes here are real ones: locks do not work between threads of one process.
#![cfg(unix)]

#[path = "support/app_writers.rs"]
mod app_writers;

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use app_writers::{AppConnection, AppDir, Writers, problem_with};
use litebucket_vfs::{
    ChangesetApplyMode, LocalBranchRepo, LogicalMergeOptions, RestoreBarrierHooks, RestoreOptions,
};
use rusqlite::Connection;

/// Only a limit for when something hangs: a busy machine may need long.
const LONGEST: Duration = Duration::from_secs(180);

const ROLE: &str = "LITEBUCKET_TEST_RESTORE_LIVE_ROLE";
const FILE: &str = "LITEBUCKET_TEST_RESTORE_LIVE_FILE";

fn other_process(role: &str, file: &Path) -> Command {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args(["--exact", "the_other_process", "--nocapture"]).env(ROLE, role).env(FILE, file);
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    cmd
}

/// Whether another process gets a commit into the database now. It does not wait for locks.
fn another_process_can_write(db: &Path) -> bool {
    other_process("write", db).status().unwrap().success()
}

/// Whether another process can have the file to itself now, so that nobody holds a lock on it.
fn nobody_has_a_lock_on(db: &Path) -> bool {
    other_process("own", db).status().unwrap().success()
}

/// Not a test: what the other processes run. Without a role it does nothing.
#[test]
fn the_other_process() {
    let Ok(role) = std::env::var(ROLE) else { return };
    let file = PathBuf::from(std::env::var(FILE).unwrap());
    let conn = Connection::open(&file).unwrap();
    conn.busy_timeout(Duration::ZERO).unwrap();
    let done = conn.execute_batch(if role == "write" {
        "INSERT INTO rows VALUES (hex(randomblob(8)), NULL);"
    } else {
        "PRAGMA locking_mode = EXCLUSIVE; BEGIN EXCLUSIVE; ROLLBACK;"
    });
    std::process::exit(if done.is_ok() { 0 } else { 3 });
}

/// Remove the files of all revisions, `snapshot` being one: `/dev/shm` may be small.
fn forget_revisions(snapshot: &str) {
    for file in std::fs::read_dir(Path::new(snapshot).parent().unwrap()).unwrap() {
        let _ = std::fs::remove_file(file.unwrap().path());
    }
}

fn ids(db: &Path) -> BTreeSet<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn.prepare("SELECT id FROM rows").unwrap();
    stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// `restore` promises that every commit of others comes either before it, and is then in its safety
/// checkpoint, or after it. That takes one lock from the checkpoint until the new content is there.
#[test]
fn restore_keeps_other_processes_out_until_it_is_done() {
    for journal_mode in ["WAL", "DELETE"] {
        let dir = AppDir::new(journal_mode, 1);
        let db = dir.db();
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let old = repo.checkpoint("main", Some("old")).unwrap();
        assert!(another_process_can_write(&db), "nothing is going on yet");

        let got_in = RefCell::new(Vec::new());
        let knock = |when: &'static str| {
            if another_process_can_write(&db) {
                got_in.borrow_mut().push(when);
            }
        };
        repo.restore_revision_with_options(
            &old.rev_id,
            "main",
            &RestoreOptions::default(),
            &RestoreBarrierHooks {
                on_after_exclusive_lock: Some(&|| knock("before the safety checkpoint")),
                on_after_pre_checkpoint: Some(&|| knock("after the safety checkpoint")),
                on_after_backup_before_release: Some(&|| knock("after the content was replaced")),
                on_before_release: Some(&|| knock("after the last checkpoint")),
            },
        )
        .unwrap();
        assert!(got_in.borrow().is_empty(), "{journal_mode}: another process wrote {:?}", got_in.borrow());
        assert!(another_process_can_write(&db), "{journal_mode}: the lock must go in the end");
    }
}

/// The app connects at the last moment of a restore, commits, goes on after it, and is killed. On its
/// way out, a restore that has lost its lock deletes the WAL that the app is writing to.
#[test]
fn a_connection_made_at_the_end_of_a_restore_loses_nothing() {
    let dir = AppDir::new("WAL", 1);
    let db = dir.db();
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let old = repo.checkpoint("main", Some("old")).unwrap();
    let app = RefCell::new(None);
    let got_in = Cell::new(false);
    repo.restore_revision_with_options(
        &old.rev_id,
        "main",
        &RestoreOptions::default(),
        &RestoreBarrierHooks {
            on_before_release: Some(&|| {
                let mut conn = AppConnection::open(&db);
                conn.insert("first");
                got_in.set(conn.is_acknowledged_within(Duration::from_secs(1)));
                *app.borrow_mut() = Some(conn);
            }),
            ..Default::default()
        },
    )
    .unwrap();
    let mut app = app.take().unwrap();
    assert!(
        got_in.get() || app.is_acknowledged_within(Duration::from_secs(20)),
        "the lock must go in the end"
    );
    app.insert("second");
    assert!(app.is_acknowledged_within(Duration::from_secs(20)));
    app.kill();
    let rows = ids(&db);
    let lost: Vec<_> = ["first", "second"].into_iter().filter(|id| !rows.contains(*id)).collect();
    assert!(lost.is_empty(), "acknowledged, but gone: {lost:?}");
    assert!(!got_in.get(), "the app got in before the restore was done");
}

/// Two processes keep writing, each with a new connection for every row, while the database is
/// restored again and again.
#[test]
fn no_acknowledged_row_is_lost_while_others_write_during_a_restore() {
    let dir = AppDir::new("WAL", 1);
    let db = dir.db();
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    // A restore needs a moment at which nobody has a connection.
    let mut writers = Writers::start(&dir, 20);

    let mut saved = BTreeSet::new();
    let (mut restored, mut refused) = (0, 0);
    let start = Instant::now();
    // On a slow machine longer, until enough has happened.
    while start.elapsed() < Duration::from_secs(6)
        || (start.elapsed() < LONGEST && (restored < 3 || writers.acknowledged().len() < 20))
    {
        let rev = repo.checkpoint("main", None).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        match repo.restore_revision_with_options(
            &rev.rev_id,
            "main",
            &RestoreOptions::default(),
            &RestoreBarrierHooks::default(),
        ) {
            Ok(rep) => {
                restored += 1;
                saved.append(&mut ids(Path::new(&rep.pre_restore_rev.snapshot_path)));
            }
            // It did not get the file to itself. That is a clear answer, and nothing has changed.
            Err(_) => refused += 1,
        }
        forget_revisions(&rev.snapshot_path);
        std::thread::sleep(Duration::from_millis(50));
    }
    writers.stop();

    let check: String = Connection::open(&db)
        .unwrap()
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok", "after {restored} restores");
    saved.append(&mut ids(&db));
    let acknowledged = writers.acknowledged();
    let lost: Vec<&String> = acknowledged.iter().filter(|id| !saved.contains(*id)).collect();
    println!("{} rows acknowledged, {restored} restores, {refused} refused", acknowledged.len());
    assert!(restored >= 3 && acknowledged.len() >= 20, "too little happened to say anything");
    assert!(lost.is_empty(), "{} of {} rows lost: {lost:?}", lost.len(), acknowledged.len());
}

/// The commands that keep a copy of the live file, while two other processes write to it.
#[test]
fn every_stored_snapshot_is_one_whole_state_of_the_database() {
    let dir = AppDir::new("WAL", 4);
    let db = dir.db();
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let mut writers = Writers::start(&dir, 2);
    let mut stored = 0;
    let mut bad = Vec::new();
    let start = Instant::now();
    for n in 1.. {
        // Each of the four commands at least twice, however slow the machine is.
        if start.elapsed() > if n > 8 { Duration::from_secs(8) } else { LONGEST } {
            break;
        }
        let before = writers.acknowledged();
        let branch = format!("b{n}");
        let (command, snapshot) = match n % 4 {
            0 => ("checkpoint", repo.checkpoint("main", None).unwrap().snapshot_path),
            1 => ("checkpoint, merkle", repo.checkpoint_with_merkle("main", None).unwrap().0.snapshot_path),
            2 => {
                let made = repo.branch("main", &branch, None, None, false).unwrap();
                ("branch", repo.get_revision(&made.fork_rev_id.unwrap()).unwrap().snapshot_path)
            }
            _ => {
                repo.branch("main", "agent", None, None, false).unwrap();
                let agent = repo.open_branch_conn("agent").unwrap();
                agent.execute_batch("UPDATE fix SET v = 'new' WHERE id = 1").unwrap();
                drop(agent);
                match repo.create_changeset("agent", "main", None) {
                    Ok(made) => {
                        assert_eq!((made.rows_inserted, made.rows_updated, made.rows_deleted), (0, 1, 0));
                        ("changeset create", repo.get_revision(&made.source_rev_id).unwrap().snapshot_path)
                    }
                    Err(e) => {
                        bad.push(format!("changeset create: {e}"));
                        repo.shred_branch("agent").unwrap();
                        continue;
                    }
                }
            }
        };
        stored += 1;
        if let Some(problem) = problem_with(Path::new(&snapshot), &before) {
            bad.push(format!("{command}: {problem}"));
        }
        if n % 4 > 1 {
            repo.shred_branch(if n % 4 == 2 { &branch } else { "agent" }).unwrap();
        }
        forget_revisions(&snapshot);
    }
    writers.stop();
    let problem = problem_with(&db, &writers.acknowledged());
    println!("{stored} snapshots of a database that two processes write to, {} bad", bad.len());
    assert!(problem.is_none(), "the live database: {problem:?}");
    assert!(bad.is_empty(), "{} of {stored} stored snapshots are bad: {bad:#?}", bad.len());
    assert!(stored >= 8, "only {stored} snapshots");
}

/// The app may use the database in the same process, through this SQLite: its connections have to
/// keep their locks whatever is called.
#[test]
fn no_command_drops_the_locks_of_its_own_process() {
    let dir = AppDir::new("WAL", 1);
    let db = dir.db();
    // A connection in WAL mode keeps a lock on the main file from its first read on.
    let connect = |file: &Path| {
        let conn = Connection::open(file).unwrap();
        conn.query_row("SELECT count(*) FROM fix", [], |_| Ok(())).unwrap();
        conn
    };
    let mut held = vec![(connect(&db), db.clone())];
    let mut dropped = Vec::new();
    let mut check = |held: &mut [(Connection, PathBuf)], after: &str| {
        for (conn, file) in held {
            if nobody_has_a_lock_on(file) {
                dropped.push(format!("{after}: {}", file.file_name().unwrap().display()));
                // SQLite thinks that it still has it. Only when no connection of this process is left
                // does the next one take it again.
                *conn = Connection::open_in_memory().unwrap();
                *conn = connect(file);
            }
            // With an empty WAL, commands read the file itself.
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())).unwrap();
            assert!(!nobody_has_a_lock_on(file), "{after}: the lock is not back");
        }
    };
    check(&mut held, "nothing at all");

    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    check(&mut held, "init");
    repo.checkpoint("main", None).unwrap();
    check(&mut held, "checkpoint");
    repo.checkpoint_with_merkle("main", None).unwrap();
    check(&mut held, "checkpoint_with_merkle");
    repo.branch("main", "agent", None, None, false).unwrap();
    check(&mut held, "branch");
    let agent = repo.open_branch_conn("agent").unwrap();
    agent.execute_batch("PRAGMA journal_mode = WAL; UPDATE fix SET v = 'new' WHERE id = 1;").unwrap();
    held.push((agent, repo.branch_path("agent").unwrap()));
    check(&mut held, "writing to the branch");
    repo.verify("main").unwrap();
    check(&mut held, "verify");
    repo.diff("main", "agent", true, true, 10).unwrap();
    check(&mut held, "diff");
    let opts = LogicalMergeOptions::default();
    repo.merge("agent", "main", None, &LogicalMergeOptions { dry_run: true, ..opts.clone() }).unwrap();
    check(&mut held, "merge, dry run");
    let changeset = repo
        .create_changeset_with_binding("agent", "main", None, ChangesetApplyMode::Exact, &opts, None)
        .unwrap();
    check(&mut held, "changeset create");
    assert!(repo.validate_changeset(&changeset.id, &opts).unwrap().valid);
    check(&mut held, "changeset validate");
    assert!(repo.apply_changeset(&changeset.id, &opts).unwrap().applied);
    check(&mut held, "changeset apply, exact");
    held[1].0.execute_batch("UPDATE fix SET v = 'newer' WHERE id = 2").unwrap();
    check(&mut held, "writing to the branch again");
    assert!(repo.merge("agent", "main", None, &opts).unwrap().applied);
    check(&mut held, "merge");
    assert!(dropped.is_empty(), "locks were dropped by {dropped:#?}");
}

/// After a restore, the database is what the revision was. So the new revision is a second name for that file, and nobody waits for one more copy.
/// It doesn't depend on the old name, and where there can't be a second one, it's a copy.
#[test]
fn a_restore_makes_no_copy_of_what_it_has_restored() {
    use std::os::unix::fs::MetadataExt;
    for can_link in [true, false] {
        let dir = AppDir::new("WAL", 1);
        let db = dir.db();
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let old = repo.checkpoint("main", Some("old")).unwrap();
        // `prune` keeps one of a kind.
        repo.checkpoint("main", Some("old")).unwrap();
        let before = ids(&db);
        Connection::open(&db).unwrap().execute_batch("INSERT INTO rows VALUES ('later', NULL)").unwrap();
        if !can_link {
            // A revision of an old version: nobody knows whether its file is still what it was.
            let catalog = repo.catalog_dir().join("catalog.sqlite3");
            Connection::open(catalog).unwrap().execute("UPDATE revisions SET sha256 = '' WHERE rev_id = ?1", [&old.rev_id]).unwrap();
        }
        let new = repo.restore_revision_with_options(&old.rev_id, "main", &RestoreOptions::default(), &RestoreBarrierHooks::default()).unwrap().restored_rev;
        assert_eq!(ids(&db), before);
        let inode = |path: &str| std::fs::metadata(path).unwrap().ino();
        assert_eq!((inode(&new.snapshot_path) == inode(&old.snapshot_path), new.strategy == "link"), (can_link, can_link), "{new:?}");

        // Two names, and the bytes of one file.
        let size = std::fs::metadata(&new.snapshot_path).unwrap().len();
        let prune = |dry_run| repo.prune_revisions("main", &["old".into()], 1, &[], dry_run).unwrap();
        assert_eq!((prune(true).reclaimed_bytes, prune(false).reclaimed_bytes), if can_link { (size / 2, 0) } else { (size, size) });
        assert!(!Path::new(&old.snapshot_path).exists());
        let there = repo.verify(&new.rev_id).unwrap();
        assert!(there.ok, "{there:?}");
        Connection::open(&db).unwrap().execute_batch("DELETE FROM rows").unwrap();
        repo.restore_revision(&new.rev_id, "main").unwrap();
        assert_eq!(ids(&db), before, "the new revision can be restored, too");
    }
}

/// The new revision says what the database is now, whatever it was before: only the counters in its header may be different.
#[test]
fn the_revision_after_a_restore_is_the_database() {
    for (made, now, link) in [("WAL", "WAL", true), ("DELETE", "DELETE", true), ("WAL", "DELETE", true), ("DELETE", "WAL", false)] {
        for applied_before in [false, true] {
            let dir = AppDir::new("WAL", 1);
            let db = dir.db();
            let exec = |path: &Path, sql: &str| Connection::open(path).unwrap().execute_batch(sql).unwrap();
            exec(&db, &format!("PRAGMA user_version = 3; PRAGMA journal_mode = {made}"));
            let (repo, _) = LocalBranchRepo::init(&db).unwrap();
            if applied_before {
                let work = repo.branch("main", "work", None, None, false).unwrap().path;
                exec(Path::new(&work), "INSERT INTO rows VALUES ('of a change', NULL)");
                let change = repo.create_changeset("work", "main", None).unwrap();
                assert!(repo.apply_changeset(&change.id, &LogicalMergeOptions::default()).unwrap().applied);
            }
            let old = repo.checkpoint("main", Some("old")).unwrap();
            exec(&db, &format!("PRAGMA journal_mode = {now}; PRAGMA user_version = 4; CREATE TABLE later (x); DELETE FROM rows"));
            let new = repo.restore_revision_with_options(&old.rev_id, "main", &RestoreOptions::default(), &RestoreBarrierHooks::default()).unwrap().restored_rev;
            let state = |path: &Path| {
                let mut bytes = std::fs::read(path).unwrap();
                [24..28, 40..44, 92..100].into_iter().for_each(|counter| bytes[counter].fill(0));
                bytes
            };
            let wal = db.with_extension("sqlite3-wal");
            assert!(!wal.exists() || std::fs::metadata(&wal).unwrap().len() == 0, "all of it is in the database");
            assert!(state(&db) == state(Path::new(&new.snapshot_path)), "made in {made}, now {now}, {applied_before}: {new:?}");
            assert_eq!(new.strategy == "link", link, "made in {made}, now {now}: {new:?}");
        }
    }
}
