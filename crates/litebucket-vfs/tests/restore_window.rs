//! Point-in-time restore keeps working after the first commits have left the retention window.
//!
//! Every restored point is compared with a digest of every row the writer had at that txid. Time
//! passes by moving the timestamps in the bucket back, so a 7-day window needs no sleeping.

mod common;

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};

use common::*;
use litebucket_cas::{BlockingObjectStore, S3Error};
use litebucket_vfs::ltx::LtxHeader;
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, WalReplicator, WalReplicatorConfig,
    branch_sqlite_prefix_with_store_keys, clone_sqlite_prefix_with_store_keys,
    MergeConflictPolicy, gc_expired_branches_with_store, list_ltx_history_with_store, merge_branch_with_store, promote_branch_with_store,
    pull_sqlite_file_for_replication, push_sqlite_file_with_store_opts, rekey_envelope_with_store, rekey_prefix_with_store,
    repair_prefix_with_store, resolve_txid_at_timestamp_with_store, restore_in_place_with_store,
    set_branch_ttl_with_store, shred_prefix_with_store, verify_prefix_streaming_with_store,
};
use rusqlite::Connection;

/// The default replicator promises 7 days. Commit about once an hour for 12 days.
#[test]
fn replicator_restores_every_point_after_the_first_commits_expired() {
    let s = Bucket::new();
    let path = tmp("app");
    let c = Connection::open(&path).unwrap();
    c.execute_batch(&format!("PRAGMA journal_mode = WAL; {SCHEMA}")).unwrap();
    let mut cfg = WalReplicatorConfig::production();
    cfg.async_compact = false;
    let mut r = WalReplicator::with_config(s.clone(), &path, "app", None, cfg);
    let mut wrote = BTreeMap::new();
    for step in 0..12 * 24 {
        write(&c, step);
        r.sync_once().unwrap();
        wrote.insert(r.current_txid(), digest(&c));
        // Two close together, so that some are merged into 1-hour restore points.
        s.age(if step % 2 == 0 { 10 * MINUTE } else { 110 * MINUTE });
    }
    let frames = s.frames("app");
    let first = *frames.first().unwrap();
    assert!(first > 1, "the first commit should have expired");
    assert!(first <= 5 * 24, "7 days must be kept, history starts at {first}");
    assert_restores(&s, "app", None, &wrote, frames);
    let _ = std::fs::remove_file(&path);
}

/// The Cloud VFS keeps 32 transactions by default and compacts every 16.
#[test]
fn cloud_vfs_restores_every_point_after_the_first_commits_expired() {
    let s = Bucket::new();
    let mut opts = S3VfsOptions::new("app");
    opts.compact_every_txids = 16;
    opts.snapshot_chunk_pages = 16;
    let db = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
    db.conn().execute_batch(SCHEMA).unwrap();
    let mut wrote = BTreeMap::new();
    for step in 0..150 {
        write(db.conn(), step);
        wrote.insert(db.current_txid(), digest(db.conn()));
    }
    let head = db.current_txid();
    let frames = s.frames("app");
    assert!(*frames.first().unwrap() > 1, "the first commit should have expired");
    assert!((head - 32..=head).all(|t| frames.contains(&t)), "32 transactions must be kept");
    assert_restores(&s, "app", None, &wrote, frames);
}

/// A start whose disk has a database, but no position. Commits about once an hour, and says what each looks like.
struct Server {
    s: Arc<Bucket>,
    key: Option<EncryptionKey>,
    path: std::path::PathBuf,
    app: Connection,
    r: WalReplicator,
    step: u64,
}

impl Server {
    fn start(s: &Arc<Bucket>, key: Option<EncryptionKey>, app: impl FnOnce(&std::path::Path) -> Connection) -> Self {
        let path = tmp("app");
        let app = app(&path);
        let mut cfg = WalReplicatorConfig::production();
        cfg.async_compact = false;
        let r = WalReplicator::with_config(s.clone(), &path, "app", key.clone(), cfg);
        Self { s: s.clone(), key, path, app, r, step: 0 }
    }
    fn hours(&mut self, hours: u64) {
        for _ in 0..hours {
            self.commit();
            self.s.age(HOUR);
        }
    }
    /// If it is the last one, whoever comes next does so in the same minute. That is what cleanup merges.
    fn commit(&mut self) {
        write(&self.app, self.step);
        self.step += 1;
        self.r.sync_once().unwrap();
    }
    fn gets_another_file(&mut self, tables: u32) {
        self.app = Connection::open_in_memory().unwrap();
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.path.display()));
        }
        self.app = new_database(&self.path, tables);
    }
    /// The next start has an empty disk, and fetches the backup.
    fn restarts(self) -> Self {
        let Self { s, key, r, app, .. } = self;
        drop((r, app));
        Self::start(&s, key.clone(), |path| {
            pull_sqlite_file_for_replication(s.clone(), "app", path, key).unwrap();
            Connection::open(path).unwrap()
        })
    }
}

/// What a new release creates if it doesn't find the old database.
fn new_database(path: &std::path::Path, tables: u32) -> Connection {
    let c = Connection::open(path).unwrap();
    c.execute_batch(&format!("PRAGMA journal_mode = WAL; {SCHEMA}")).unwrap();
    for i in 0..tables {
        c.execute_batch(&format!("CREATE TABLE t{i} (id INTEGER PRIMARY KEY)")).unwrap();
    }
    c
}

/// A server whose database has a week behind it.
fn old_server(s: &Arc<Bucket>, key: Option<EncryptionKey>) -> Server {
    let mut old = Server::start(s, key, |path| new_database(path, 30));
    old.app.execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100) INSERT INTO items SELECT 1000 + i, 0, hex(zeroblob(200)) FROM n").unwrap();
    old.hours(7 * 24);
    assert_eq!(whole_ones(s), 0, "nothing has been replaced yet");
    old
}

/// How many commits have the mark that they are a whole database. Cleanup merges nothing with those.
fn whole_ones(s: &Bucket) -> usize {
    s.objects.lock().iter().filter(|(key, (body, _))| key.starts_with("app/ltx/") && body[7] & 1 != 0).count()
}

/// Whether the last state of the old database is there: under its own name, and with every row.
fn still_there(new: &Server, txid: u64, rows: u64) -> bool {
    let named = new.s.frames("app").contains(&txid);
    match restore(&new.s, "app", txid, new.key.as_ref()) {
        Ok(got) => assert!(named && got == rows, "txid {txid}: named {named}, all rows {}", got == rows),
        Err(e) => assert!(!named, "{e}"),
    }
    named
}

/// Another database replaces a backup, and it is not small enough for a refusal. Then somebody has the whole retention period to
/// notice. A start that has fetched the backup replaces nothing, so it uploads only what is new.
#[test]
fn a_replaced_backup_can_be_fetched_for_the_whole_period() {
    for (key, tables) in [(None, 30), (Some(key(7)), 30), (None, 400)] {
        let s = Bucket::new();
        let mut old = old_server(&s, key.clone());

        old = old.restarts();
        old.hours(8);
        old.commit();
        assert_eq!(old.r.full_sync_count(), 0, "an ordinary start");

        let (last, rows, before) = (old.r.current_txid(), digest(&old.app), whole_ones(&s));
        let mut new = Server::start(&s, key, |path| new_database(path, tables));
        let pages = |app: &Connection| app.query_row("PRAGMA page_count", [], |r| r.get::<_, u32>(0)).unwrap();
        assert_eq!(pages(&new.app) < pages(&old.app), tables == 30, "with and without fewer pages");
        new.r.sync_once().unwrap();
        assert_eq!((new.r.current_txid(), whole_ones(&s)), (last + 1, before + 1), "the start that replaces it");
        for day in 1..7 {
            new.hours(24);
            assert!(still_there(&new, last, rows), "day {day}");
        }
        // As any commit, it goes with the first snapshot after that. There is one every 64 commits.
        new.hours(24 + 2 * 64);
        assert!(!still_there(&new, last, rows), "it stays for good");
        assert_eq!(restore(&s, "app", new.r.current_txid(), new.key.as_ref()), Ok(digest(&new.app)));
    }
}

/// stderr says it if a smaller or older database takes over, with a command for the old state, and until when that works. That has to be true
/// after the next two cleanups as well. There is one every 64 commits.
#[test]
fn whenever_a_takeover_is_said_the_old_state_can_be_fetched() {
    type Then = fn(Server) -> Server;
    /// The same server goes on, after something has happened to its file.
    fn starts_again(old: Server, then: impl FnOnce(&std::path::Path)) -> Server {
        let Server { s, key, path, app, r, step } = old;
        drop((app, r));
        then(&path);
        let r = WalReplicator::with_config(s.clone(), &path, "app", key.clone(), WalReplicatorConfig { async_compact: false, ..WalReplicatorConfig::production() });
        Server { app: Connection::open(&path).unwrap(), s, key, path, r, step }
    }
    const SMALLER: &str = "DELETE FROM items WHERE id > 1000; VACUUM; PRAGMA wal_checkpoint(TRUNCATE)";
    // What happens, how often it is said, and whether the old state has to stay.
    let cases: [(&str, u64, bool, Then); 7] = [
        ("a new one", 1, true, |old| Server::start(&old.s, None, |path| new_database(path, 30))),
        ("a new one that was refused first", 1, true, |old| {
            let mut new = Server::start(&old.s, None, |path| new_database(path, 1));
            assert!(new.r.sync_once().unwrap_err().to_string().contains("refusing to overwrite"));
            (100..200).for_each(|i| new.app.execute_batch(&format!("CREATE TABLE t{i} (id INTEGER PRIMARY KEY)")).unwrap());
            new
        }),
        ("the disk of yesterday", 1, true, |mut old| {
            let (pos, aside) = (litebucket_vfs::wal_pos_path_for(&old.path), old.path.with_extension("aside"));
            old = starts_again(old, |path| {
                std::fs::copy(path, &aside).unwrap();
                std::fs::copy(&pos, aside.with_extension("pos")).unwrap();
            });
            old.commit();
            old.commit();
            starts_again(old, |path| {
                std::fs::rename(&aside, path).unwrap();
                std::fs::rename(aside.with_extension("pos"), &pos).unwrap();
            })
        }),
        ("its own gets far smaller while nobody looks", 1, true, |old| starts_again(old, |path| {
            let app = Connection::open(path).unwrap();
            (0..18).for_each(|i| app.execute_batch(&format!("DROP TABLE t{i}")).unwrap());
            app.execute_batch(SMALLER).unwrap();
        })),
        // Like every VACUUM with `--once` from cron. Nobody knows that it is the same database, so the old state stays.
        ("its own gets a little smaller while nobody looks", 0, true, |old| {
            starts_again(old, |path| Connection::open(path).unwrap().execute_batch(SMALLER).unwrap())
        }),
        // The old state goes as always, and nobody says anything else.
        ("its own gets smaller", 0, false, |old| {
            old.app.execute_batch(SMALLER).unwrap();
            old
        }),
        // Nothing shows that it's another one: both are small. The old state stays all the same.
        ("a larger one", 0, true, |old| Server::start(&old.s, None, |path| new_database(path, 400))),
    ];
    for (what, said, stays, then) in cases {
        let s = Bucket::new();
        let mut old = old_server(&s, None);
        old.commit();
        let mut new = then(old);
        let last = *s.frames("app").last().unwrap();
        let rows = restore(&s, "app", last, None).unwrap();
        new.r.sync_once().unwrap();
        assert_eq!(new.r.takeovers(), said, "{what}");
        for cleanup in 1..=2 {
            new.hours(65);
            if stays {
                assert!(still_there(&new, last, rows), "{what}, after cleanup {cleanup}");
            }
        }
        assert_eq!(new.r.takeovers(), said, "{what}, later");
    }
}

/// The lines about a backup that is replaced name a moment, and until then, the old state has to be there: also with another retention, and if nobody has cleaned up for long.
#[test]
fn what_is_replaced_stays_for_as_long_as_the_retention_says() {
    for (days, retain_txids) in [(1, 1), (30, 32)] {
        let s = Bucket::new();
        let mut old = old_server(&s, None);
        old.commit();
        let (last, rows) = (old.r.current_txid(), digest(&old.app));
        drop(old);
        s.age(100 * DAY);
        let mut new = Server::start(&s, None, |path| new_database(path, 400));
        let cfg = WalReplicatorConfig { async_compact: false, retain_duration_secs: days * 24 * 3_600, retain_txids, ..WalReplicatorConfig::production() };
        new.r = WalReplicator::with_config(s.clone(), &new.path, "app", None, cfg);
        // Each time, 64 commits are enough for a cleanup.
        new.hours(days * 24 - 1);
        (0..65).for_each(|_| new.commit());
        assert!(still_there(&new, last, rows), "{days} days");
        new.hours(2 + 2 * 64);
        assert!(!still_there(&new, last, rows), "{days} days: it stays for good");
    }
}

/// Whether a file looks like another database isn't needed for its upload. So nobody waits for the answer, whether the bucket is silent or refuses.
#[test]
fn an_upload_does_not_wait_for_the_question_whether_it_is_another_database() {
    for is_silent in [true, false] {
        let s = Bucket::new();
        drop(old_server(&s, None));
        s.is_parallel.store(true, Relaxed); // or everything takes its turn, as in the simulator
        let (asked, answered) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
        let (asks, answers) = (asked.clone(), answered.clone());
        s.on_request(move |_, key| {
            if std::thread::current().name() != Some("litebucket-compares") {
                return Ok(());
            }
            asks.store(true, Relaxed);
            if is_silent {
                std::thread::sleep(std::time::Duration::from_secs(20));
            }
            answers.store(true, Relaxed);
            Err(common::unavailable(key))
        });
        let mut new = Server::start(&s, None, |path| new_database(path, 400));
        new.commit();
        new.commit();
        // The comparisons of other tests come first.
        let begin = std::time::Instant::now();
        while !asked.load(Relaxed) && begin.elapsed().as_secs() < 60 {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        new.commit();
        assert!(asked.load(Relaxed) && !(is_silent && answered.load(Relaxed)), "silent: {is_silent}");
    }
}

/// Without days of retention there is nothing to keep, so the upload is the usual one.
#[test]
fn a_replaced_backup_is_not_kept_without_retention() {
    let s = Bucket::new();
    drop(old_server(&s, None));
    for (days, more) in [(0, 0), (7, 1)] {
        let (path, before) = (tmp("app"), whole_ones(&s));
        let _app = new_database(&path, 30);
        let mut cfg = WalReplicatorConfig::production();
        (cfg.async_compact, cfg.retain_duration_secs) = (false, days * 24 * 3_600);
        WalReplicator::with_config(s.clone(), &path, "app", None, cfg).sync_once().unwrap();
        assert_eq!(whole_ones(&s), before + more, "{days} days");
    }
}

/// Somebody replaces the file while the replicator goes on. The last upload before that may still have no answer.
#[test]
fn a_backup_that_is_replaced_without_a_start_can_be_fetched_as_well() {
    for no_answer in [false, true] {
        let s = Bucket::new();
        let mut server = old_server(&s, None);
        server.commit();
        write(&server.app, 1_000_000);
        s.loses_an_answer.store(no_answer, Relaxed);
        assert_eq!(server.r.sync_once().is_err(), no_answer);
        let (last, rows) = (server.r.current_txid() + u64::from(no_answer), digest(&server.app));
        server.gets_another_file(30);
        server.hours(5 * 24);
        assert!(still_there(&server, last, rows), "no answer: {no_answer}");
    }
}

/// Many starts find no position that fits, for example `--once` from cron beside an app that closes its database each time. As long as it is
/// the same file, that costs no copy. Another database can also get into the same file.
#[test]
fn a_start_goes_on_if_it_is_the_same_file_with_the_same_last_pages() {
    type Then = fn(&std::path::Path);
    const MIGRATION: &str = "BEGIN; CREATE TABLE plans (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO plans VALUES (1, 'free'), (2, 'pro'); PRAGMA user_version = 7; COMMIT";
    const NOTHING: &[&str] = &[];
    let run = |file: &std::path::Path, sql: &str| Connection::open(file).unwrap().execute_batch(sql).unwrap();
    fn position(file: &std::path::Path, change: fn(&mut serde_json::Map<String, serde_json::Value>)) {
        let pos = litebucket_vfs::wal_pos_path_for(file);
        let mut json: serde_json::Value = serde_json::from_slice(&std::fs::read(&pos).unwrap()).unwrap();
        change(json.as_object_mut().unwrap());
        std::fs::write(pos, json.to_string()).unwrap();
    }
    fn into_the_same_file(from: &std::path::Path, file: &std::path::Path) {
        std::fs::write(file, std::fs::read(from).unwrap()).unwrap();
    }
    fn of_v0_8_1(file: &std::path::Path) {
        position(file, |json| assert!(json.remove("file").is_some()));
    }
    // Both were made from the same template, with as many rows. And the last thing was the same in both.
    fn another_customer(file: &std::path::Path, last: &str) -> std::path::PathBuf {
        let other = file.with_extension("older");
        Connection::open(&other).unwrap().execute_batch("UPDATE big SET v = hex(randomblob(700)) WHERE id % 40 < 30").unwrap();
        Connection::open(&other).unwrap().execute_batch(last).unwrap();
        other
    }
    // Most tables are empty. Without `secure_delete`, some of those pages still have old bytes.
    fn with_big() -> String {
        let empty: String = (0..400).map(|i| format!("CREATE TABLE empty{i} (id INTEGER PRIMARY KEY);")).collect();
        format!("PRAGMA secure_delete = ON; {empty} CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT)")
    }
    // Whether the copy before it is kept if each commit was one of its own, and if each upload had the whole database. Then the last uploads.
    let cases: [(&str, [bool; 2], &[&str], Then); 20] = [
        ("a few commits", [false, false], NOTHING, |file| (0..5).for_each(|step| write(&Connection::open(file).unwrap(), 5_000 + step))),
        ("nothing", [false, false], NOTHING, |_| {}),
        ("fewer pages", [false, false], NOTHING, |file| Connection::open(file).unwrap().execute_batch("DELETE FROM big WHERE id > 380; PRAGMA incremental_vacuum").unwrap()),
        ("a position of v0.8.1", [false, false], NOTHING, of_v0_8_1),
        ("an older copy in the same file", [true, true], NOTHING, |file| into_the_same_file(&file.with_extension("older"), file)),
        ("another one with the same tables in the same file", [true, true], NOTHING, |file| {
            let other = file.with_extension("other");
            Connection::open(file).unwrap().backup("main", &other, None::<fn(rusqlite::backup::Progress)>).unwrap();
            Connection::open(&other).unwrap().execute_batch("UPDATE big SET v = hex(randomblob(700)); PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            into_the_same_file(&other, file);
        }),
        ("a new one with the same tables in the same file", [true, true], NOTHING, |file| {
            let new = file.with_extension("new");
            Connection::open(&new).unwrap().execute_batch(&format!("PRAGMA auto_vacuum = INCREMENTAL; PRAGMA journal_mode = WAL; {SCHEMA}; {}", with_big())).unwrap();
            into_the_same_file(&new, file);
        }),
        ("another customer in the same file, after the same three migrations", [true, true], &[MIGRATION, "ALTER TABLE items ADD COLUMN y", "CREATE TABLE more (x)"], |file| {
            into_the_same_file(&another_customer(file, &format!("{MIGRATION}; ALTER TABLE items ADD COLUMN y; CREATE TABLE more (x)")), file);
        }),
        ("one from just before in the same file, and a flag has gone back since", [true, false], &["UPDATE flag SET x = 1", "UPDATE flag SET x = 0"], |file| {
            into_the_same_file(&file.with_extension("before"), file);
        }),
        // If every upload has everything, this looks as if the app had changed the same pages again. Then it is as before.
        ("one from just before in the same file", [true, false], NOTHING, |file| into_the_same_file(&file.with_extension("before"), file)),
        ("VACUUM", [true, true], NOTHING, |file| Connection::open(file).unwrap().execute_batch("DELETE FROM big WHERE id % 3 = 0; VACUUM").unwrap()),
        // Until v0.8.1, a position didn't say which file it was about.
        ("a position of v0.8.1, another customer", [true, true], NOTHING, |file| {
            of_v0_8_1(file);
            std::fs::rename(another_customer(file, ""), file).unwrap();
        }),
        ("the same, after the same three migrations", [true, true], &[MIGRATION, "ALTER TABLE items ADD COLUMN y", "CREATE TABLE more (x)"], |file| {
            of_v0_8_1(file);
            std::fs::rename(another_customer(file, &format!("{MIGRATION}; ALTER TABLE items ADD COLUMN y; CREATE TABLE more (x)")), file).unwrap();
        }),
        ("the same, after VACUUM in both", [true, true], &["VACUUM"], |file| {
            of_v0_8_1(file);
            std::fs::rename(another_customer(file, "VACUUM"), file).unwrap();
        }),
        ("a position of v0.8.1, one from just before, and a flag has gone back since", [true, false], &["UPDATE flag SET x = 1", "UPDATE flag SET x = 0"], |file| {
            of_v0_8_1(file);
            std::fs::rename(file.with_extension("before"), file).unwrap();
        }),
        // In another file, it can always be another one.
        ("the same in a new file", [true, true], NOTHING, |file| {
            std::fs::rename(file, file.with_extension("aside")).unwrap();
            std::fs::copy(file.with_extension("aside"), file).unwrap();
        }),
        ("another customer, after the same migration", [true, true], &[MIGRATION], |file| std::fs::rename(another_customer(file, MIGRATION), file).unwrap()),
        // Without a position, or with one of an earlier commit, too.
        ("no position", [true, true], NOTHING, |file| std::fs::remove_file(litebucket_vfs::wal_pos_path_for(file)).unwrap()),
        ("a position in another backup", [true, true], NOTHING, |file| position(file, |json| assert!(json.insert("prefix".into(), "other".into()).is_some()))),
        ("the disk of yesterday, with its position", [true, true], &["UPDATE flag SET x = 1", "UPDATE flag SET x = 0"], |file| {
            into_the_same_file(&file.with_extension("before"), file);
            std::fs::copy(file.with_extension("before-pos"), litebucket_vfs::wal_pos_path_for(file)).unwrap();
        }),
    ];
    for (what, kept, last, then) in cases {
        for (whole_uploads, is_kept) in [false, true].into_iter().zip(kept) {
            let (s, file) = (Bucket::new(), tmp("app"));
            let start = || WalReplicator::with_config(s.clone(), &file, "app", None, WalReplicatorConfig { async_compact: false, ..WalReplicatorConfig::production() });
            let app = Connection::open(&file).unwrap();
            app.execute_batch(&format!(
                "PRAGMA auto_vacuum = INCREMENTAL; PRAGMA journal_mode = WAL; {SCHEMA}; {}; CREATE TABLE flag (x); INSERT INTO flag VALUES (0);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) INSERT INTO big SELECT i, hex(randomblob(700)) FROM n;
                 PRAGMA wal_checkpoint(TRUNCATE)",
                with_big()
            ))
            .unwrap();
            std::fs::copy(&file, file.with_extension("older")).unwrap();
            let mut r = start();
            r.sync_once().unwrap();
            let rows = (0..30).map(|step| format!("UPDATE big SET v = hex(randomblob(700)) WHERE id % 40 = {step}"));
            for (step, sql) in rows.chain(last.iter().map(|sql| sql.to_string())).enumerate() {
                app.execute_batch(&sql).unwrap();
                if whole_uploads {
                    run(&file, "PRAGMA wal_checkpoint(TRUNCATE)");
                    r = start();
                }
                r.sync_once().unwrap();
                if step == 25 {
                    app.backup("main", file.with_extension("before"), None::<fn(rusqlite::backup::Progress)>).unwrap();
                    std::fs::copy(litebucket_vfs::wal_pos_path_for(&file), file.with_extension("before-pos")).unwrap();
                }
            }
            let before = whole_ones(&s);
            drop((r, app));
            then(&file);
            // So that no position fits.
            run(&file, "CREATE TABLE IF NOT EXISTS since (x); INSERT INTO since VALUES (1)");
            // Another database can be named below its commits.
            s.objects.lock().insert("app/ltx/below/ltx/0000000000000001.ltx".into(), (b"of another one".to_vec(), "\"1\"".into()));
            let mut r = start();
            r.sync_once().unwrap();
            assert_eq!((r.full_sync_count(), whole_ones(&s)), (1, before + usize::from(is_kept)), "{what}, whole uploads: {whole_uploads}");
        }
    }
}

/// A start that fetches the backup itself has the newest state in a new file. Another one may have been there before.
#[test]
fn a_fetched_database_goes_on_with_its_backup() {
    let s = Bucket::new();
    let path = old_server(&s, None).path;
    pull_sqlite_file_for_replication(s.clone(), "app", &path, None).unwrap();
    Connection::open(&path).unwrap().execute_batch("PRAGMA user_version = 9").unwrap();
    let mut r = WalReplicator::with_config(s.clone(), &path, "app", None, WalReplicatorConfig { async_compact: false, ..WalReplicatorConfig::production() });
    r.sync_once().unwrap();
    assert_eq!((r.full_sync_count(), whole_ones(&s)), (1, 0));
}

/// A database after 40 commits, then the app closes it, so that no position fits. What does the next start read of those commits, and is it still
/// the same database? `commit` is what each commit does. `fails` is asked how far one is behind the last one, and whether it is there under its
/// own name, and can say that reading it fails.
fn what_a_start_reads(retain_txids: u64, whole_uploads: bool, commit: fn(u64) -> String, fails: fn(u64, bool) -> Option<S3Error>) -> (bool, Reads) {
    let (s, file) = (Bucket::new(), tmp("app"));
    let start = || {
        let config = WalReplicatorConfig { async_compact: false, retain_txids, compact_every_txids: 4, ..WalReplicatorConfig::production() };
        WalReplicator::with_config(s.clone(), &file, "app", None, config)
    };
    let opens_and_closes = |sql: &str| Connection::open(&file).unwrap().execute_batch(sql).unwrap();
    opens_and_closes(
        "PRAGMA journal_mode = WAL; CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) INSERT INTO big SELECT i, hex(randomblob(700)) FROM n",
    );
    let (mut app, mut r) = (Connection::open(&file).unwrap(), start());
    for step in 1..=40 {
        app.execute_batch(&commit(step)).unwrap();
        if whole_uploads {
            drop((app, r));
            (app, r) = (Connection::open(&file).unwrap(), start());
        }
        r.sync_once().unwrap();
        s.age(MINUTE);
    }
    let last = r.current_txid();
    drop((app, r));
    opens_and_closes("UPDATE big SET v = '' WHERE id = 1");
    // Those of the last five minutes are never merged, so how many depends on the moment.
    let names = s.keys("app/ltx/").into_iter().filter(|key| *key > format!("app/ltx/{:016x}.ltx", last - 16)).collect::<Vec<_>>();
    assert_eq!(names.iter().any(|key| key.contains("-l1-")), retain_txids == 1, "merged: {names:?}");
    let reads = Arc::new(parking_lot::Mutex::new(Reads::default()));
    let (by, bucket) = (reads.clone(), s.clone());
    s.is_parallel.store(true, Relaxed);
    s.on_request(move |op, key| {
        // After its upload, a start looks whether the backup can be restored. Nobody waits for that, and it can begin before we stop counting.
        let is_in_the_background = std::thread::current().name() == Some("litebucket-wal-look");
        if op != common::Op::Read || !key.starts_with("app/ltx/") || is_in_the_background {
            return Ok(());
        }
        let Some(name) = key.strip_prefix("app/ltx/").filter(|name| !name.is_empty()) else {
            by.lock().listings += 1;
            return Ok(());
        };
        let behind = last - u64::from_str_radix(&name[..16], 16).unwrap();
        {
            let mut now = by.lock();
            now.under_way += 1;
            now.at_once = now.at_once.max(now.under_way);
            now.commits.push(behind);
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        by.lock().under_way -= 1;
        fails(behind, bucket.objects.lock().contains_key(key)).map_or(Ok(()), Err)
    });
    let (before, mut r) = (whole_ones(&s), start());
    r.sync_once().unwrap();
    assert_eq!(r.full_sync_count(), 1);
    *s.hook.lock() = None;
    let is_the_same = whole_ones(&s) == before;
    (is_the_same, std::mem::take(&mut *reads.lock()))
}

#[derive(Default, Debug)]
struct Reads {
    listings: usize,
    /// How far each one that was read is behind the last one. Each start reads that one once more anyway.
    commits: Vec<u64>,
    under_way: usize,
    at_once: usize,
}

fn forbidden() -> S3Error {
    S3Error::Status { status: 403, key: "one that isn't there".into(), body: "AccessDenied".into() }
}

/// With 300 databases, each round trip at the start counts. The names of the last commits follow from their numbers, unless they have been merged.
#[test]
fn a_start_reads_few_commits_side_by_side_and_lists_them_only_if_they_are_merged() {
    let one_page = |step: u64| format!("UPDATE big SET v = hex(randomblob(700)) WHERE id = {}", step * 4);
    let the_same_page = |step: u64| format!("UPDATE big SET v = '{step}' WHERE id = 9");
    // Seven small commits after large ones, of more than 256 KB each.
    let large_then_small = |step: u64| if step > 33 { format!("UPDATE big SET v = '{step}' WHERE id = 9") } else { "UPDATE big SET v = hex(randomblob(1400)) WHERE id > 9".into() };
    let none = |_: u64, _: bool| None;
    for (what, (is_the_same, mut read), listings, at_once, commits) in [
        ("16 commits with a page each", what_a_start_reads(32, false, one_page, none), 1, 4, 16..=16),
        ("each upload has everything", what_a_start_reads(32, true, one_page, none), 1, 1, 1..=1),
        ("some are merged", what_a_start_reads(1, false, one_page, none), 2, 4, 1..=16),
        ("some are merged, and the bucket says 403", what_a_start_reads(1, false, one_page, |_, is_there| (!is_there).then(forbidden)), 2, 4, 1..=16),
        ("large ones before the small ones", what_a_start_reads(32, false, large_then_small, none), 1, 4, 11..=11),
        ("all have the same page, so more would help", what_a_start_reads(32, false, the_same_page, none), 1, 4, 16..=16),
    ] {
        if what.starts_with("large") {
            let times = |behind| read.commits.iter().filter(|read| **read == behind).count();
            assert_eq!([7, 8, 9, 10].map(times), [2, 1, 1, 1], "only the beginning, except for the one that is needed: {read:?}");
        }
        read.commits.sort_unstable();
        read.commits.dedup();
        assert!(is_the_same || what.starts_with("all have"), "{what}: {read:?}");
        assert_eq!((read.listings, read.at_once), (listings, at_once), "{what}, each round trip counts: {read:?}");
        assert!(commits.contains(&read.commits.len()) && *read.commits.last().unwrap() < 16, "{what}: {read:?}");
    }
}

/// Four commits have enough pages. The start has asked for older ones at the same time, but what they answer doesn't matter then.
#[test]
fn a_commit_that_no_start_needs_does_not_decide() {
    let six_pages = |step: u64| format!("UPDATE big SET v = hex(randomblob(700)) WHERE id % 60 = {step}");
    let (is_the_same, read) = what_a_start_reads(32, false, six_pages, |behind, _| (behind == 6).then(|| common::unavailable("the seventh last")));
    assert!(read.commits.contains(&6), "it hasn't been asked for, so this shows nothing: {read:?}");
    assert!(is_the_same && read.listings == 1, "{read:?}");
    // If it is needed, nobody knows whether it is the same database.
    let (is_the_same, read) = what_a_start_reads(32, false, six_pages, |behind, _| (behind == 1).then(|| common::unavailable("the second last")));
    assert!(!is_the_same, "{read:?}");
}

/// In some databases, most of the pages change between two uploads. Beside an app that closes its database each time, every start would keep a
/// copy then.
#[test]
fn a_start_goes_on_if_that_many_changes_are_usual() {
    let everything_changes = "UPDATE big SET v = hex(randomblob(700))";
    for rows in [20, 100] {
        let (s, file) = (Bucket::new(), tmp("app"));
        // Whoever closes it copies everything into the file, so that no position fits.
        let opens_and_closes = |sql: &str| Connection::open(&file).unwrap().execute_batch(sql).unwrap();
        let start = || {
            let mut r = WalReplicator::with_config(s.clone(), &file, "app", None, WalReplicatorConfig { async_compact: false, ..WalReplicatorConfig::production() });
            r.sync_once().unwrap();
            assert_eq!(r.full_sync_count(), 1);
            (r, whole_ones(&s))
        };
        opens_and_closes(&format!(
            "PRAGMA journal_mode = WAL; CREATE TABLE big (id INTEGER PRIMARY KEY, v TEXT);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) INSERT INTO big SELECT i, '' FROM n"
        ));
        // The second upload has nothing to be compared with but the first.
        for kept in [0, 1, 1, 1, 1] {
            opens_and_closes(everything_changes);
            assert_eq!(start().1, kept, "{rows} rows");
        }

        // It is another matter if single commits have changed little, and only the upload of the last start had everything.
        opens_and_closes("UPDATE big SET v = 'y' WHERE id = 1");
        let (mut r, _) = start();
        let app = Connection::open(&file).unwrap();
        for id in 1..20 {
            app.execute("UPDATE big SET v = 'x' WHERE id = ?1", [id]).unwrap();
            r.sync_once().unwrap();
        }
        drop((r, app));
        opens_and_closes("UPDATE big SET v = 'y' WHERE id = 19");
        assert_eq!(start().1, 1, "{rows} rows");
        opens_and_closes(everything_changes);
        let (mut r, kept) = start();
        assert_eq!(kept, 2, "{rows} rows");

        // Or if the last commit was large, but hadn't everything.
        if rows == 20 {
            continue;
        }
        let app = Connection::open(&file).unwrap();
        app.execute("UPDATE big SET v = hex(randomblob(700)) WHERE id > 40", []).unwrap();
        r.sync_once().unwrap();
        drop((r, app));
        opens_and_closes(everything_changes);
        assert_eq!(start().1, 3, "{rows} rows");
    }
}

/// `--once` from cron beside an app that stays open. SQLite starts the WAL over now and then, so small uploads and whole ones take turns. After a
/// small one, the last pages are the busiest ones, and those have always changed again. It is the same database all the same.
#[test]
fn a_start_goes_on_if_the_wal_has_only_started_over() {
    let salt_in = |file: &std::path::Path| {
        let mut header = [0; 20];
        std::fs::File::open(format!("{}-wal", file.display())).unwrap().read_exact(&mut header).unwrap();
        u32::from_be_bytes(header[16..].try_into().unwrap())
    };
    for then in ["the app goes on", "yesterday's copy goes on", "another customer's goes on", "yesterday's copy in the same three files"] {
        let (s, file) = (Bucket::new(), tmp("app"));
        let open = |path: &std::path::Path| {
            let app = Connection::open(path).unwrap();
            app.execute_batch("PRAGMA wal_autocheckpoint = 100; PRAGMA synchronous = OFF").unwrap();
            app
        };
        let busy = |app: &Connection, times: usize| {
            for i in 0..times {
                app.execute("UPDATE sessions SET v = hex(randomblob(700)) WHERE id = 1 + ?1 % 40", [i as i64]).unwrap();
            }
        };
        let once = || {
            let mut r = WalReplicator::with_config(s.clone(), &file, "app", None, WalReplicatorConfig { async_compact: false, ..WalReplicatorConfig::production() });
            r.sync_once().unwrap();
            r.full_sync_count()
        };
        let mut app = open(&file);
        app.execute_batch(
            "PRAGMA journal_mode = WAL; CREATE TABLE sessions (id INTEGER PRIMARY KEY, v TEXT);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 40) INSERT INTO sessions SELECT i, hex(randomblob(700)) FROM n",
        )
        .unwrap();
        let wal_of = |path: &std::path::Path| std::path::PathBuf::from(format!("{}-wal", path.display()));
        let copy = file.with_extension("copy");
        let (mut whole, rounds) = (0, 16);
        for round in 0..rounds {
            busy(&app, 60);
            whole += once();
            if round == rounds - 4 {
                std::fs::copy(&file, &copy).unwrap();
                std::fs::copy(wal_of(&file), wal_of(&copy)).unwrap();
            }
        }
        assert!((3..rounds - 3).contains(&(whole as usize)), "both kinds: {whole} of {rounds} were whole ones");
        assert_eq!(whole_ones(&s), 0, "nothing has replaced it");
        // The last upload is a small one, with more than 16 pages. And all of them will change.
        while once() > 0 {
            busy(&app, 36);
        }

        let uploaded = salt_in(&file);
        if then != "the app goes on" {
            drop(app);
            if then.starts_with("another") {
                let other = open(&copy);
                other.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
                busy(&other, 60);
                std::fs::write(&file, std::fs::read(&copy).unwrap()).unwrap();
                std::fs::copy(wal_of(&copy), wal_of(&file)).unwrap();
            } else {
                std::fs::write(&file, std::fs::read(&copy).unwrap()).unwrap();
                std::fs::copy(wal_of(&copy), wal_of(&file)).unwrap();
            }
            app = open(&file);
        }
        #[cfg(unix)]
        if then.ends_with("the same three files") {
            // Whoever is killed leaves its WAL there. `cp` writes into that file then. A test can't be killed, so it says so in the position.
            use std::os::unix::fs::MetadataExt;
            let (pos, wal) = (litebucket_vfs::wal_pos_path_for(&file), std::fs::metadata(wal_of(&file)).unwrap());
            let created = wal.created().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64;
            let mut json: serde_json::Value = serde_json::from_slice(&std::fs::read(&pos).unwrap()).unwrap();
            json["wal_file"] = serde_json::json!([wal.ino(), created]);
            std::fs::write(pos, json.to_string()).unwrap();
            assert!((salt_in(&file).wrapping_sub(uploaded) as i32) < 0, "it hasn't caught up yet");
            assert_eq!((once(), whole_ones(&s)), (1, 1), "{then}");
            continue;
        }
        // Until SQLite counts further than what was uploaded last.
        for _ in 0..10_000 {
            busy(&app, 50);
            if salt_in(&file).wrapping_sub(uploaded) as i32 > 0 {
                break;
            }
        }
        assert!((1..1000).contains(&salt_in(&file).wrapping_sub(uploaded)), "{then}");
        assert_eq!((once(), whole_ones(&s)), (1, usize::from(then != "the app goes on")), "{then}");
    }
}

/// While it goes on, only the file counts. A database that gets shorter again and again is the same one, and a larger file isn't.
#[test]
fn another_file_counts_while_the_replicator_goes_on() {
    let (s, file) = (Bucket::new(), tmp("app"));
    let app = Connection::open(&file).unwrap();
    app.execute_batch(&format!("PRAGMA auto_vacuum = FULL; {SCHEMA}")).unwrap();
    let mut r = WalReplicator::with_config(s.clone(), &file, "app", None, WalReplicatorConfig { async_compact: false, ..WalReplicatorConfig::production() });
    for step in 0..20 {
        let sql = ["INSERT INTO items SELECT 9000 + value, 0, hex(zeroblob(900)) FROM (WITH RECURSIVE n(value) AS (SELECT 1 UNION ALL SELECT value + 1 FROM n WHERE value < 99) SELECT * FROM n)", "DELETE FROM items WHERE id > 9000"];
        app.execute_batch(sql[step % 2]).unwrap();
        r.sync_once().unwrap();
    }
    // Whole ones, or only the pages that have changed.
    let uploads = |r: &WalReplicator| r.full_sync_count() + r.delta_reset_sync_count();
    assert_eq!((uploads(&r), whole_ones(&s)), (20, 0));

    // After a start whose position doesn't fit, only the first upload is compared.
    app.execute_batch("INSERT INTO items SELECT 8000 + value, 0, hex(randomblob(900)) FROM (WITH RECURSIVE n(value) AS (SELECT 1 UNION ALL SELECT value + 1 FROM n WHERE value < 99) SELECT * FROM n)").unwrap();
    r.sync_once().unwrap();
    app.execute_batch("UPDATE items SET body = hex(randomblob(900)) WHERE id = 8050").unwrap();
    let mut r = WalReplicator::with_config(s.clone(), &file, "app", None, WalReplicatorConfig { async_compact: false, ..WalReplicatorConfig::production() });
    r.sync_once().unwrap();
    app.execute_batch("UPDATE items SET body = hex(randomblob(900))").unwrap();
    r.sync_once().unwrap();
    assert_eq!((uploads(&r), whole_ones(&s)), (2, 0));
    drop(app);
    std::fs::rename(&file, file.with_extension("aside")).unwrap();
    drop(new_database(&file, 200));
    r.sync_once().unwrap();
    assert_eq!((uploads(&r), whole_ones(&s)), (3, 1), "a larger one, and nothing has started");
}

/// The start that replaces a backup dies before one of its writes.
#[test]
fn a_replaced_backup_survives_a_killed_start() {
    let whole = Bucket::new();
    let mut old = old_server(&whole, None);
    old.commit();
    let (last, rows) = (old.r.current_txid(), digest(&old.app));
    for dies_at in 0.. {
        let s = whole.fork();
        let mut new = Server::start(&s, None, |path| new_database(path, 30));
        let writes = AtomicU64::new(0);
        s.on_request(move |op, key| {
            let dead = op != Op::Read && writes.fetch_add(1, Relaxed) >= dies_at;
            if dead { Err(unavailable(key)) } else { Ok(()) }
        });
        let died = new.r.sync_once().is_err();
        *s.hook.lock() = None;
        let mut cfg = WalReplicatorConfig::production();
        cfg.async_compact = false;
        new.r = WalReplicator::with_config(s.clone(), &new.path, "app", None, cfg);
        new.hours(5 * 24);
        assert!(still_there(&new, last, rows), "killed at write {dies_at}");
        assert_eq!(restore(&s, "app", new.r.current_txid(), None), Ok(digest(&new.app)));
        if !died {
            assert!(dies_at >= 1, "the commit itself");
            return;
        }
    }
}

/// A branch has a server of its own. If that starts without a position that fits, it uploads everything again. It is the same branch then: it
/// still ends when it should, and `merge` still knows where it comes from.
#[test]
fn a_branch_stays_a_branch_when_its_server_uploads_everything_again() {
    // In one piece, and in many, as a large database.
    for snapshot_chunk_pages in [0, 8] {
        let (s, main, copy) = (Bucket::new(), tmp("app"), tmp("copy"));
        let replicate = |file: &std::path::Path, name: &str| {
            let cfg = WalReplicatorConfig { async_compact: false, snapshot_chunk_pages, ..WalReplicatorConfig::production() };
            WalReplicator::with_config(s.clone(), file, name, None, cfg)
        };
        let _app = new_database(&main, 30);
        replicate(&main, "app").sync_once().unwrap();
        branch_sqlite_prefix_with_store_keys(s.clone(), "app", "copy", None, false, None, None, true).unwrap();
        set_branch_ttl_with_store(s.clone(), "copy", Some(24 * 3_600)).unwrap();
        let manifest = || serde_json::from_slice::<serde_json::Value>(&s.objects.lock()["copy/manifest.json"].0).unwrap();
        let of_the_branch = || ["expires_at_ms", "fork_parent_prefix", "fork_txid", "life"].map(|field| manifest()[field].clone());
        let before = of_the_branch();
        assert!(before.iter().all(|value| !value.is_null()), "{before:?}");

        pull_sqlite_file_for_replication(s.clone(), "copy", &copy, None).unwrap();
        let mut r = replicate(&copy, "copy");
        let on_branch = Connection::open(&copy).unwrap();
        write(&on_branch, 1);
        r.sync_once().unwrap();
        // The replicator stops first, then the app.
        drop(r);
        write(&on_branch, 2);
        drop(on_branch);
        let mut r = replicate(&copy, "copy");
        r.sync_once().unwrap();
        let new_manifest = manifest()["snapshot_txid"].as_u64() == Some(r.current_txid());
        assert_eq!((r.full_sync_count(), new_manifest), (1, snapshot_chunk_pages > 0));
        assert_eq!(of_the_branch(), before, "{snapshot_chunk_pages}");

        merge_branch_with_store(s.clone(), "copy", "app", None, MergeConflictPolicy::Fail, true, None, None).unwrap();
        let in_hours = |hours: i64| Some(chrono::Utc::now().timestamp_millis() + hours * HOUR);
        gc_expired_branches_with_store(s.clone(), None, in_hours(23), false).unwrap();
        assert!(!s.keys("copy/").is_empty());
        gc_expired_branches_with_store(s.clone(), None, in_hours(25), false).unwrap();
        assert_eq!(s.keys("copy/"), Vec::<String>::new());
    }
}

/// 16-page chunks, so that a small database has many and `churn` commits some chunks directly.
fn small_chunks(prefix: &str) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new(prefix);
    opts.snapshot_chunk_pages = 16;
    opts.compact_every_txids = 16;
    opts
}

/// Keep a day, and few enough transactions that only time decides.
fn one_day(prefix: &str) -> S3VfsOptions {
    let mut opts = small_chunks(prefix);
    opts.retain_txids = 4;
    opts.retain_duration_secs = (DAY / 1000) as u64;
    opts
}

fn key(byte: u8) -> EncryptionKey {
    EncryptionKey::from_bytes([byte; 32])
}

/// What `history` lists. All of it has to work.
fn points(s: &Arc<Bucket>, prefix: &str) -> Vec<u64> {
    list_ltx_history_with_store(s.clone(), prefix).unwrap().iter().map(|f| f.txid).collect()
}

/// Check while history grows, so points right after a compaction, with no later commit, count too.
fn check_as_it_grows(opts: S3VfsOptions, key: Option<EncryptionKey>) {
    let s = Bucket::new();
    let mut w = Writer::open(&s, opts);
    for round in 0..6 {
        w.commits(if round < 3 { 80 } else { 16 }, 10 * MINUTE);
        assert_restores(&s, "app", key.as_ref(), &w.wrote, points(&s, "app"));
    }
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
}

#[test]
fn window_by_count_with_huge_commits_and_vacuum() {
    check_as_it_grows(small_chunks("app"), None);
}

#[test]
fn window_by_time_with_huge_commits_and_vacuum() {
    check_as_it_grows(one_day("app"), None);
}

#[test]
fn window_of_an_encrypted_database() {
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(7));
    check_as_it_grows(opts, Some(key(7)));
}

#[test]
fn window_of_an_envelope_encrypted_database() {
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(7));
    opts.envelope_encryption = true;
    check_as_it_grows(opts, Some(key(7)));
}

/// A time inside the window can fall between two commits, the first of them long expired.
#[test]
fn a_time_before_the_first_commit_in_the_window_restores_the_commit_before_it() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(100, 0);
    let quiet = w.db.current_txid();
    s.age(30 * DAY);
    for _ in 0..6 {
        w.commits(16, 5 * MINUTE);
        let day_ago = chrono::Utc::now().timestamp_millis() - DAY + MINUTE;
        let at = resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago).unwrap().unwrap();
        assert_eq!(at.txid, quiet);
        assert_restores(&s, "app", None, &w.wrote, [quiet]);
    }
}

/// Older commits are merged into one point per hour. The one at the start of the window ends inside it.
#[test]
fn any_time_in_the_window_finds_a_point() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    for round in 0..40 {
        w.commits(16, 6 * MINUTE);
        w.db.compact_and_gc().unwrap();
        if round < 16 {
            continue; // less than a day so far
        }
        let day_ago = chrono::Utc::now().timestamp_millis() - DAY + MINUTE;
        let at = resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago).unwrap();
        let at = at.unwrap_or_else(|| panic!("round {round}: nothing from a day ago"));
        assert_restores(&s, "app", None, &w.wrote, [at.txid]);
    }
}

/// One server's clock was wrong for a moment. A restore to a time must never bring back what came after it, such as the
/// accident that it is there for.
#[test]
fn a_wrong_clock_gives_no_state_from_long_after_that_time() {
    for wrong in [-HOUR, HOUR] {
        let s = Bucket::new();
        let mut w = Writer::open(&s, small_chunks("app"));
        for _ in 0..9 {
            w.small_commits(1);
            s.age(5 * MINUTE);
        }
        let times: Vec<_> = list_ltx_history_with_store(s.clone(), "app").unwrap().iter().map(|f| (f.txid, f.timestamp_ms)).collect();
        assert!(times.len() > 8, "{times:?}");
        s.skew(&format!("app/ltx/{:016x}.ltx", times[5].0), wrong);
        for &(txid, time) in &times {
            let at = resolve_txid_at_timestamp_with_store(s.clone(), "app", time + MINUTE).unwrap().map(|f| f.txid);
            let right = times.iter().rfind(|t| t.1 <= time + MINUTE).map(|t| t.0);
            if right == Some(times[4].0) {
                continue; // nothing in between shows that the time of the next one is wrong
            }
            assert!(at <= right, "clock wrong by {wrong} ms: asked for a minute after txid {txid}, got {at:?} instead of {right:?}");
            // Before the wrong one, all is as usual.
            assert!(txid >= times[5].0 || at == right, "clock wrong by {wrong} ms: txid {txid}, got {at:?} instead of {right:?}");
        }
    }
}

/// Commits with their real times, on a clock that never jumps, and what a server's own clock says.
struct Timed {
    s: Arc<Bucket>,
    prefix: &'static str,
    w: Writer,
    /// All the time that has passed because everything in the bucket was made older.
    aged: i64,
    really: BTreeMap<u64, i64>,
}

impl Timed {
    fn new() -> Self {
        let mut opts = one_day("app");
        (opts.snapshot_chunk_pages, opts.compact_every_txids, opts.retain_txids) = (16, 0, 4);
        Self::on(Bucket::new(), opts, "app")
    }
    fn on(s: Arc<Bucket>, opts: S3VfsOptions, prefix: &'static str) -> Self {
        let w = Writer::open(&s, opts);
        let really = BTreeMap::from([(w.db.current_txid(), now())]);
        Self { s, prefix, w, aged: 0, really }
    }
    fn pass(&mut self, ms: i64) {
        self.s.age(ms);
        self.aged += ms;
    }
    /// The server that commits is `wrong` ms off.
    fn commit(&mut self, wrong: i64) -> i64 {
        self.w.small_commits(1);
        let (txid, time) = (self.w.db.current_txid(), now() + self.aged);
        self.really.insert(txid, time);
        self.s.skew(&format!("{}/ltx/{txid:016x}.ltx", self.prefix), wrong);
        time
    }
    fn compact(&mut self, wrong: i64) {
        self.w.db.compact_and_gc().unwrap();
        let key = format!("{}/manifest.json", self.prefix);
        age_object(&key, &mut self.s.objects.lock().get_mut(&key).unwrap().0, wrong);
    }
    fn at(&self, time: i64) -> Option<u64> {
        resolve_txid_at_timestamp_with_store(self.s.clone(), self.prefix, time - self.aged).unwrap().map(|f| f.txid)
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// The oldest point is a kept snapshot, and the clock of whoever compacted it, or committed next, was an hour behind. Before
/// that snapshot, there is nothing to restore any more. So the answer is that, and not a state from after that time.
#[test]
fn a_kept_snapshot_is_not_older_than_its_commit() {
    for compactor in [0, -HOUR] {
        for next in [0, -HOUR] {
            let mut x = Timed::new();
            let mut last = 0;
            for _ in 0..30 {
                last = x.commit(0);
                x.pass(5 * MINUTE);
            }
            x.compact(compactor);
            x.pass(5 * MINUTE);
            x.commit(next);
            for _ in 0..30 {
                x.pass(5 * MINUTE);
                x.commit(0);
            }
            x.compact(0);
            x.pass(DAY - 100 * MINUTE);
            for _ in 0..6 {
                x.commit(0);
            }
            x.compact(0);
            let asked = last - 20 * MINUTE;
            let got = x.at(asked);
            assert!(got.is_none_or(|got| x.really[&got] <= asked), "compactor {compactor}, next {next}: asked for 20 minutes before, got {got:?}");
        }
    }
}

/// A branch doesn't have the file of the commit that it began with, so only the manifest knows its time. Somebody gives the
/// branch a new TTL or a new key, or it compacts without a new commit and only notes which pages are read most: that is no
/// new state of the database.
#[test]
fn a_new_ttl_or_key_hides_no_time_of_a_branch() {
    let keys = [7, 9].map(|k| EncryptionKey::from_bytes([k; 32]));
    for change in ["nothing", "ttl", "key", "first envelope key", "hot pages"] {
        let has_key = change.ends_with("key");
        let set = |prefix: &str, key: &EncryptionKey| {
            let mut opts = one_day(prefix);
            opts.compact_every_txids = 0; // the test says when
            opts.hotlist = change != "hot pages" || prefix == "pr"; // so that it has something new to note
            if has_key {
                (opts.encryption_key, opts.envelope_encryption) = (Some(key.clone()), change == "key");
            }
            opts
        };
        let s = Bucket::new();
        let mut app = Writer::open(&s, set("app", &keys[0]));
        app.small_commits(20);
        app.db.compact_and_gc().unwrap();
        let key = has_key.then(|| keys[0].clone());
        let made = branch_sqlite_prefix_with_store_keys(s.clone(), "app", "pr", None, false, key.clone(), key, true).unwrap();
        assert!(made.virtual_branch);
        let mut x = Timed::on(s.clone(), set("pr", &keys[0]), "pr");
        let (fork, begun) = x.really.first_key_value().map(|(&txid, &time)| (txid, time)).unwrap();
        let manifest = || s.objects.lock()["pr/manifest.json"].0.clone();
        if change == "hot pages" {
            x.pass(2 * HOUR);
            x.w.db.conn().query_row("PRAGMA integrity_check", [], |_| Ok(())).unwrap();
            let before = manifest();
            x.w.db.compact().unwrap();
            assert_eq!(x.w.db.current_txid(), fork);
            assert!(manifest() != before, "it has noted nothing");
        }
        for _ in 0..24 {
            x.pass(5 * MINUTE);
            x.commit(0);
        }
        x.pass(5 * MINUTE);
        match change {
            "ttl" => drop(litebucket_vfs::set_branch_ttl_with_store(s.clone(), "pr", Some(7 * 86_400)).unwrap()),
            "key" => {
                rekey_envelope_with_store(s.clone(), "pr", keys[0].clone(), keys[1].clone(), None).unwrap();
                x.w.db = S3SqliteDb::open_with_store(s.clone(), set("pr", &keys[1])).unwrap();
            }
            "first envelope key" => {
                // The bucket fails once after the commit and the look that follows it, so that the key gets into the manifest
                // in a second step.
                let step = Arc::new(AtomicU64::new(0));
                let at = Arc::clone(&step);
                s.on_request(move |op, key| {
                    let next = match op {
                        Op::Put => key.starts_with("pr/ltx/") && at.load(Relaxed) == 0,
                        _ => key == "pr/manifest.json" && (1..3).contains(&at.load(Relaxed)),
                    };
                    match next && at.fetch_add(1, Relaxed) == 2 {
                        true => Err(unavailable(key)),
                        false => Ok(()),
                    }
                });
                let done = rekey_envelope_with_store(s.clone(), "pr", keys[0].clone(), keys[1].clone(), None).unwrap();
                *s.hook.lock() = None;
                assert_eq!((done.mode.as_str(), step.load(Relaxed)), ("migrated_to_envelope", 3));
                let now: serde_json::Value = serde_json::from_slice(&manifest()).unwrap();
                assert_eq!((now["snapshot_txid"].as_u64(), now["wrapped_dek"].is_null()), (Some(fork), false));
                x.w.db = S3SqliteDb::open_with_store(s.clone(), set("pr", &keys[1])).unwrap();
            }
            _ => {}
        }
        for _ in 0..6 {
            x.pass(5 * MINUTE);
            x.commit(0);
        }
        x.compact(0);
        for (&txid, &time) in x.really.iter().skip(1) {
            // Commits of the same hour can be merged. Then it is the last point before them.
            let got = x.at(time + MINUTE);
            assert!(got.is_some_and(|got| got <= txid && got + 12 >= txid), "new {change}: a minute after txid {txid}, got {got:?}");
        }
        assert_eq!(x.at(begun + MINUTE), Some(fork), "new {change}: a minute after the branch was made");
    }
}

/// All clocks are right, but the compaction ran ten hours after the last commit, from a cron job for example. For all that
/// time, the database was as that commit had left it.
#[test]
fn a_late_compaction_hides_no_time() {
    let mut x = Timed::new();
    let mut last = 0;
    for _ in 0..30 {
        last = x.commit(0);
        x.pass(MINUTE);
    }
    let state = x.w.db.current_txid();
    x.pass(10 * HOUR);
    x.compact(0);
    x.pass(2 * HOUR);
    for _ in 0..10 {
        x.commit(0);
        x.pass(MINUTE);
    }
    x.compact(0);
    x.pass(DAY - 11 * HOUR); // the last commit before the pause is just older than a day
    for _ in 0..6 {
        x.commit(0);
    }
    x.compact(0);
    let start = now() + x.aged - DAY;
    assert!(start > last && start < last + 2 * HOUR, "the window begins {} minutes after it", (start - last) / MINUTE);
    for hours in [0, 1, 5] {
        assert_eq!(x.at(start + hours * HOUR), Some(state), "{hours} hours after the start of the window");
    }
}

#[test]
fn history_works_while_a_cleanup_deletes_the_oldest_snapshot() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(400, 10 * MINUTE);
    let oldest = points(&s, "app")[0];
    let list = format!("app/snapshots/base-{oldest:016x}.manifest");
    assert!(s.objects.lock().contains_key(&list));
    s.on_request(move |_, key| if key == list { Err(litebucket_cas::S3Error::NotFound(key.into())) } else { Ok(()) });
    let listed = points(&s, "app");
    assert!(listed.len() > 10 && listed[0] > oldest, "{listed:?}");
}

/// Others can commit while a compaction uploads. Its snapshot is of a commit from before that.
#[test]
fn a_slow_compaction_hides_no_later_commit() {
    let s = Bucket::new();
    let mut opts = small_chunks("app");
    opts.compact_every_txids = 0;
    let mut w = Writer::open(&s, opts);
    w.commits(5, MINUTE);
    w.db.compact().unwrap();
    // The frame of the snapshot's own commit has the right time. Without it, only the manifest has one.
    s.delete_object(&format!("app/ltx/{:016x}.ltx", w.db.current_txid())).unwrap();
    let mut times = BTreeMap::new();
    for _ in 0..5 {
        w.small_commits(1);
        times.insert(w.db.current_txid(), 0);
        s.age(MINUTE);
    }
    for (txid, time) in &mut times {
        *time = LtxHeader::decode(&s.objects.lock()[&format!("app/ltx/{txid:016x}.ltx")].0).unwrap().timestamp_ms;
    }
    {
        let mut objects = s.objects.lock();
        let body = &mut objects.get_mut("app/manifest.json").unwrap().0;
        let mut manifest: serde_json::Value = serde_json::from_slice(body).unwrap();
        manifest["updated_at_ms"] = times.values().nth(2).copied().into();
        *body = serde_json::to_vec(&manifest).unwrap();
    }
    for (txid, time) in times {
        let at = resolve_txid_at_timestamp_with_store(s.clone(), "app", time).unwrap().map(|f| f.txid);
        assert_eq!(at, Some(txid));
    }
}

#[test]
fn points_outside_the_window_are_refused_and_not_listed() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(400, 10 * MINUTE);
    let history = points(&s, "app");
    assert!(history[0] > 100 && history.len() > 50, "{history:?}");
    assert_restores(&s, "app", None, &w.wrote, history);
    let oldest = *s.bases("app").first().unwrap();
    for t in 1..oldest {
        restore(&s, "app", t, None).expect_err("it is older than the oldest snapshot");
    }
    // By time.
    let long_ago = chrono::Utc::now().timestamp_millis() - 30 * DAY;
    assert!(resolve_txid_at_timestamp_with_store(s.clone(), "app", long_ago).unwrap().is_none());
}

/// Cross the window many times and look at what stays behind.
#[test]
fn storage_stays_bounded() {
    for opts in [small_chunks("app"), one_day("app")] {
        let s = Bucket::new();
        let mut w = Writer::open(&s, opts);
        let kinds = ["/ltx/", "/snapshots/c", "/snapshots/boot-", "/snapshots/base-", ""];
        // About 145 commits are inside the time window. 450 is one full round of `churn`.
        w.commits(450, 10 * MINUTE);
        let mut most = [[(0, 0); 5]; 2];
        for round in &mut most {
            for _ in 0..45 {
                w.commits(10, 10 * MINUTE);
                for (max, kind) in round.iter_mut().zip(kinds) {
                    let now = s.usage("app", kind);
                    *max = (now.0.max(max.0), now.1.max(max.1));
                }
            }
        }
        for (i, kind) in kinds.iter().enumerate() {
            let (early, late) = (most[0][i], most[1][i]);
            println!("{kind:>17}: {early:?}, later {late:?}");
            assert!(late.0 <= early.0 * 5 / 4 + 2 && late.1 <= early.1 * 5 / 4, "{kind} grows");
        }
        assert!(s.bases("app").len() < 40, "{:?}", s.bases("app"));
        assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
    }
}

/// Stop a compaction before each of its writes in turn. Whatever is left must restore, and the next
/// compaction must finish the job.
fn crash_between_any_two_steps(mut opts: S3VfsOptions) {
    opts.compact_every_txids = 0;
    let s = Bucket::new();
    let mut w = Writer::open(&s, opts.clone());
    for _ in 0..16 {
        w.commits(15, 10 * MINUTE);
        w.db.compact_and_gc().unwrap();
    }
    w.commits(15, 10 * MINUTE);
    // The last commits before this compaction and the ones its window must still hold after it.
    let head = w.db.current_txid();
    let needed: Vec<u64> = if opts.retain_duration_secs == 0 {
        // The start of the window one by one, then a sample.
        (head - 31..head - 26).chain((head - 26..=head).step_by(5)).collect()
    } else {
        let day_ago = chrono::Utc::now().timestamp_millis() - DAY;
        let start = resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago);
        vec![start.unwrap().unwrap().txid, head - 40, head - 15, head - 4, head - 1, head]
    };
    let mut crashes = 0;
    for survive in 0.. {
        let s = s.fork();
        let budget = AtomicI64::new(survive);
        let dead = Arc::new(AtomicBool::new(false));
        let was_dead = dead.clone();
        let db = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
        s.on_request(move |op, key| {
            if op != Op::Read && budget.fetch_sub(1, Relaxed) <= 0 {
                dead.store(true, Relaxed);
            }
            if dead.load(Relaxed) { Err(unavailable(key)) } else { Ok(()) }
        });
        let _ = db.compact_and_gc();
        drop(db);
        *s.hook.lock() = None;
        println!("stopped after {survive} writes");
        let kept: Vec<u64> = s.frames("app").into_iter().collect();
        let still = |t: &u64| kept.contains(t);
        assert!(still(&needed[0]) && still(&head), "crash {survive} deleted needed frames");
        let listed = points(&s, "app");
        assert_restores(&s, "app", None, &w.wrote, needed.iter().copied().filter(|t| listed.contains(t)));
        let db = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
        db.compact_and_gc().unwrap();
        let some = points(&s, "app").into_iter().enumerate().filter(|(i, _)| i % 14 == 0).map(|(_, t)| t);
        assert_restores(&s, "app", None, &w.wrote, some);
        if !was_dead.load(Relaxed) {
            break;
        }
        crashes += 1;
    }
    println!("stopped at {crashes} different steps");
    assert!(crashes > 15, "only {crashes} steps");
}

#[test]
fn a_crash_between_any_two_steps_loses_nothing_by_count() {
    crash_between_any_two_steps(small_chunks("app"));
}

#[test]
fn a_crash_between_any_two_steps_loses_nothing_by_time() {
    crash_between_any_two_steps(one_day("app"));
}

/// Another node compacts and cleans up right before this node's save, and right before its swap.
/// Whatever `history` lists after a cleanup was killed, at any write, can be restored exactly.
#[test]
fn every_listed_point_works_after_a_killed_cleanup() {
    let checked = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for shape in 0..3 {
            let checked = &checked;
            scope.spawn(move || {
                let mut opts = one_day("app");
                opts.compact_every_txids = 0;
                let s = Bucket::new();
                let mut w = Writer::open(&s, opts.clone());
                for _ in 0..12 {
                    w.commits(11 + shape, (7 + shape as i64) * MINUTE);
                    w.db.compact_and_gc().unwrap();
                }
                w.commits(5 + shape, 10 * MINUTE);
                for survive in 0.. {
                    let s = s.fork();
                    let (budget, dead) = (AtomicI64::new(survive), Arc::new(AtomicBool::new(false)));
                    let was_dead = dead.clone();
                    let db = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
                    s.on_request(move |op, key| {
                        if op != Op::Read && budget.fetch_sub(1, Relaxed) <= 0 {
                            dead.store(true, Relaxed);
                        }
                        if dead.load(Relaxed) { Err(unavailable(key)) } else { Ok(()) }
                    });
                    let _ = db.compact_and_gc();
                    drop(db);
                    *s.hook.lock() = None;
                    let listed = points(&s, "app");
                    checked.fetch_add(listed.len() as u64, Relaxed);
                    for t in listed {
                        match restore(&s, "app", t, None) {
                            Ok(d) => assert!(d == w.wrote[&t], "shape {shape}, killed after {survive}: txid {t} is wrong"),
                            Err(e) => panic!("shape {shape}, killed after {survive}: txid {t} is listed, but: {e}"),
                        }
                    }
                    if !was_dead.load(Relaxed) {
                        break;
                    }
                }
            });
        }
    });
    assert!(checked.load(Relaxed) > 1_500, "{checked:?}");
}

/// A table whose chunks stay as they are until [`rewrite`].
fn with_a_cold_table(s: &Arc<Bucket>) -> Writer {
    let mut opts = one_day("app");
    opts.compact_every_txids = 0;
    let mut w = Writer::open(s, opts);
    w.db.conn()
        .execute_batch(
            "BEGIN; CREATE TABLE cold (id INTEGER PRIMARY KEY, v TEXT);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 60)
             INSERT INTO cold SELECT i, hex(randomblob(1500)) FROM n; COMMIT",
        )
        .unwrap();
    w.note();
    w
}

fn rewrite(w: &mut Writer) {
    w.db.conn().execute("UPDATE cold SET v = hex(randomblob(1500))", []).unwrap();
    w.note();
}

/// v0.8.x cut the history without keeping a snapshot. The first one that is kept needs chunks that were
/// written long before the window and are replaced now.
#[test]
fn the_first_snapshot_after_an_upgrade_keeps_its_chunks() {
    let s = Bucket::new();
    let mut w = with_a_cold_table(&s);
    w.small_commits(20);
    w.db.compact().unwrap();
    s.age(2 * DAY);
    w.small_commits(1);
    w.db.compact().unwrap();
    // As the old version leaves it: no kept list, and the first commits are gone.
    let first = w.db.current_txid();
    for txid in 1..first - 4 {
        s.delete_object(&format!("app/ltx/{txid:016x}.ltx")).unwrap();
    }
    for key in s.keys("app/snapshots/base-") {
        s.delete_object(&key).unwrap();
    }
    for _ in 0..3 {
        rewrite(&mut w);
        w.small_commits(5);
        s.age(HOUR);
        w.db.compact_and_gc().unwrap();
        let listed = points(&s, "app");
        assert_eq!(listed[0], first, "{listed:?}");
        assert_restores(&s, "app", None, &w.wrote, listed);
    }
}

/// What `change` does to a database is stopped at each of its writes: from there on nothing works, or only that one fails.
/// `before` are points that have to stay, also after the next cleanup.
fn keeps_points_at_every_step(
    what: &str,
    s: &Arc<Bucket>,
    (before, wrote): (&[u64], &BTreeMap<u64, u64>),
    keys: [Option<&EncryptionKey>; 2],
    change: &dyn Fn(&Arc<Bucket>),
) {
    for only_one in [false, true] {
        for step in 1.. {
            let s = s.fork();
            let left = Arc::new(AtomicI64::new(step));
            let counter = left.clone();
            s.on_request(move |op, key| {
                let left = if op == Op::Read { counter.load(Relaxed) } else { counter.fetch_sub(1, Relaxed) - 1 };
                let fails = if only_one { left == 0 && op != Op::Read } else { left <= 0 };
                if fails { Err(unavailable(key)) } else { Ok(()) }
            });
            change(&s);
            *s.hook.lock() = None;
            for cleaned in [false, true] {
                if cleaned {
                    let open = |key: &Option<&EncryptionKey>| {
                        let mut opts = one_day("app");
                        (opts.compact_every_txids, opts.encryption_key) = (0, key.cloned());
                        S3SqliteDb::open_with_store(s.clone(), opts).ok()
                    };
                    // `rekey` may have stopped before or after its commit.
                    let _ = keys.iter().find_map(open).unwrap().compact_and_gc();
                }
                let at = format!("{what}, step {step}, only one fails: {only_one}, cleaned up: {cleaned}");
                let listed = points(&s, "app");
                assert!(before.iter().all(|t| listed.contains(t)), "{at}: {listed:?} instead of {before:?}");
                assert_restores(&s, "app", keys[0], wrote, before.iter().copied());
            }
            if left.load(Relaxed) > 0 {
                assert!(step > 2, "{what} wrote almost nothing");
                break;
            }
        }
    }
}

/// As v0.8.x leaves a database: one snapshot without a kept list, and nothing from before it. Then five more commits.
fn after_an_older_version(mut opts: S3VfsOptions, fill: &str) -> (Writer, Vec<u64>) {
    opts.compact_every_txids = 0;
    let s = Bucket::new();
    let mut w = Writer::open(&s, opts);
    w.db.conn().execute_batch(fill).unwrap();
    w.note();
    w.small_commits(12);
    w.db.compact().unwrap();
    let first = w.db.current_txid();
    for txid in 1..first {
        s.delete_object(&format!("app/ltx/{txid:016x}.ltx")).unwrap();
    }
    for key in s.keys("app/snapshots/base-") {
        s.delete_object(&key).unwrap();
    }
    for _ in 0..5 {
        s.age(3 * HOUR);
        w.small_commits(1);
    }
    let before = points(&s, "app");
    assert_eq!(before, (first..first + 6).collect::<Vec<_>>());
    (w, before)
}

/// Whoever replaces the only snapshot has to write its list first, and may not go on without it. With an older list, nobody
/// would notice.
fn writes_the_first_list_in_time(what: &str, change: &dyn Fn(&Arc<Bucket>)) {
    let (w, before) = after_an_older_version(one_day("app"), "");
    branch(&w.s, "app", "branch", None);
    let on_branch = S3SqliteDb::open_with_store(w.s.clone(), S3VfsOptions::new("branch")).unwrap();
    on_branch.conn().execute("UPDATE items SET body = 'branch'", []).unwrap();
    drop(on_branch);
    keeps_points_at_every_step(what, &w.s, (&before, &w.wrote), [None; 2], change);
}

fn on_a_new_connection(s: &Arc<Bucket>, f: impl Fn(&S3SqliteDb)) {
    let mut opts = one_day("app");
    opts.compact_every_txids = 0;
    // In a bucket that fails, there is none.
    let _ = S3SqliteDb::open_with_store(s.clone(), opts).map(|db| f(&db));
}

const LARGE: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400)
    INSERT INTO items SELECT 1000 + i, 1, hex(randomblob(400)) FROM n";

#[test]
fn compact_writes_the_first_list_in_time() {
    writes_the_first_list_in_time("compact", &|s| on_a_new_connection(s, |db| drop(db.compact())));
}

#[test]
fn a_cleanup_writes_the_first_list_in_time() {
    writes_the_first_list_in_time("compact and clean up", &|s| on_a_new_connection(s, |db| drop(db.compact_and_gc())));
}

#[test]
fn a_large_commit_writes_the_first_list_in_time() {
    writes_the_first_list_in_time("large commit", &|s| on_a_new_connection(s, |db| drop(db.conn().execute_batch(LARGE))));
}

#[test]
fn promote_writes_the_first_list_in_time() {
    writes_the_first_list_in_time("promote", &|s| {
        drop(promote_branch_with_store(s.clone(), "branch", "app", None, true, None, None));
    });
}

#[test]
fn rekey_writes_the_first_list_in_time() {
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(1));
    let (w, before) = after_an_older_version(opts, "");
    let both = key(2).with_previous(key(1));
    let keys = [Some(&both), Some(&key(1))];
    keeps_points_at_every_step("rekey", &w.s, (&before, &w.wrote), keys, &|s| {
        drop(rekey_prefix_with_store(s.clone(), "app", key(2), Some(key(1))));
    });
    keeps_points_at_every_step("first rekey --envelope", &w.s, (&before, &w.wrote), keys, &|s| {
        drop(rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None));
    });
}

/// Above 16 MB, it writes a new snapshot.
#[test]
fn a_large_restore_writes_the_first_list_in_time() {
    let fill = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 4700)
        INSERT INTO items SELECT 5000 + i, 0, hex(zeroblob(1900)) FROM n";
    let (w, before) = after_an_older_version(one_day("app"), fill);
    keeps_points_at_every_step("restore", &w.s, (&before, &w.wrote), [None; 2], &|s| {
        drop(restore_in_place_with_store(s.clone(), "app", before[1], None));
    });
}

/// It uploads a file that it doesn't know as a whole, in chunks.
#[test]
fn a_replicator_writes_the_first_list_in_time() {
    writes_the_first_list_in_time("replicate", &|s| {
        let file = tmp("replicated");
        Connection::open(&file).unwrap().execute_batch(&format!("{SCHEMA} {LARGE}")).unwrap();
        let mut cfg = WalReplicatorConfig::production();
        (cfg.async_compact, cfg.snapshot_chunk_pages) = (false, 16);
        let _ = WalReplicator::with_config(s.clone(), &file, "app", None, cfg).sync_once();
        std::fs::remove_file(&file).unwrap();
    });
}

/// Nothing was ever compacted, and most of it is older than the window. The first snapshot is new, so everything in the
/// window still builds on the very first commit.
#[test]
fn the_first_cleanup_ever_keeps_the_window() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.compact_every_txids = 0;
    let mut w = Writer::open(&s, opts);
    for _ in 0..40 {
        s.age(2 * HOUR);
        w.small_commits(1);
    }
    let day_ago = || {
        let time = chrono::Utc::now().timestamp_millis() - DAY;
        resolve_txid_at_timestamp_with_store(s.clone(), "app", time).unwrap().unwrap().txid
    };
    let (start, before) = (day_ago(), points(&s, "app"));
    assert!(start > 20 && s.bases("app").is_empty(), "{start}");
    w.db.compact_and_gc().unwrap();
    assert_eq!(day_ago(), start);
    let listed = points(&s, "app");
    let window: Vec<u64> = before.into_iter().filter(|t| *t >= start).collect();
    assert!(window.len() > 10 && window.iter().all(|t| listed.contains(t)), "{listed:?} instead of {window:?}");
    assert_restores(&s, "app", None, &w.wrote, window);
}

/// A cleanup that was stopped for a while uploads what it has merged, from before the oldest kept snapshot.
#[test]
fn a_late_merged_upload_costs_no_kept_snapshot_its_chunks() {
    let s = Bucket::new();
    let mut w = with_a_cold_table(&s);
    w.small_commits(5);
    let late: Vec<_> = s.objects.lock().iter().filter(|(k, _)| k.contains("/ltx/")).map(|(k, v)| (k.clone(), v.0.clone())).collect();
    for _ in 0..12 {
        w.small_commits(5);
        s.age(3 * HOUR);
        w.db.compact_and_gc().unwrap();
    }
    let (before, oldest) = (points(&s, "app"), *s.bases("app").first().unwrap());
    assert_eq!(before[0], oldest);
    let (key, body) = late.last().unwrap();
    assert!(!s.objects.lock().contains_key(key) && LtxHeader::decode(body).unwrap().max_txid < oldest);
    s.put_object(key, body.clone()).unwrap();
    s.skew(key, -3 * DAY);
    rewrite(&mut w);
    w.db.compact_and_gc().unwrap();
    let after = points(&s, "app");
    // Some were merged with their neighbours meanwhile, as always.
    assert!(after[0] == oldest && after.len() + 2 > before.len(), "{before:?}\n{after:?}");
    assert_restores(&s, "app", None, &w.wrote, after);
}

/// A failed commit can leave its upload at a number that cleanup has freed. A big one looks like a whole
/// version, and one at txid 1 like the start of the history.
#[test]
fn an_upload_of_a_failed_commit_is_no_point() {
    let s = Bucket::new();
    let mut opts = small_chunks("app");
    opts.compact_every_txids = 0;
    let mut w = Writer::open(&s, opts);
    let frame = |txid: u64| format!("app/ltx/{txid:016x}.ltx");
    w.commits(20, 0);
    let huge = *w.wrote.keys().nth(14).unwrap();
    let uploads: Vec<_> = [1, huge].map(|t| (frame(t), s.objects.lock()[&frame(t)].0.clone())).into();
    assert!(LtxHeader::decode(&uploads[1].1).unwrap().is_chunk_commit());
    for _ in 0..4 {
        w.db.compact_and_gc().unwrap();
        w.commits(20, 0);
    }
    let before = points(&s, "app");
    assert!(before[0] > huge + 1, "{before:?}");
    for ((key, upload), txid) in uploads.into_iter().zip([1, huge]) {
        assert!(!s.objects.lock().contains_key(&key));
        s.put_object(&key, upload).unwrap();
        assert_eq!(points(&s, "app"), before);
        let e = restore(&s, "app", txid, None).unwrap_err();
        assert!(e.contains(&format!("The oldest point that can be restored is txid {}", before[0])), "{e}");
    }
    assert_restores(&s, "app", None, &w.wrote, before);
}

#[test]
fn a_lost_race_on_the_manifest_loses_nothing() {
    for at in ["/snapshots/base-", "/manifest.json"] {
        let s = Bucket::new();
        let mut opts = small_chunks("app");
        opts.compact_every_txids = 0;
        let mut w = Writer::open(&s, opts.clone());
        let mut races = 0;
        for _ in 0..12 {
            w.commits(11, 0);
            let slow = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
            w.commits(5, 0);
            let peer = Arc::new(parking_lot::Mutex::new(Some(
                S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap(),
            )));
            let raced = peer.clone();
            s.on_request(move |op, key| {
                if op == Op::Put && key.contains(at) {
                    // Let go of the lock first: the peer's own requests come through here too.
                    let peer = raced.lock().take();
                    if let Some(peer) = peer {
                        peer.compact_and_gc().unwrap();
                    }
                }
                Ok(())
            });
            let _ = slow.compact_and_gc();
            *s.hook.lock() = None;
            races += u64::from(peer.lock().is_none());
            assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
        }
        // Sometimes a large commit already published a newer snapshot, and there is nothing to swap.
        assert!(races > 6, "only {races} races");
    }
}

#[test]
fn failing_requests_never_cost_a_point_inside_the_window() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.compact_every_txids = 0;
    let mut w = Writer::open(&s, opts);
    let n = AtomicU64::new(0);
    for round in 0..40 {
        w.commits(12, 10 * MINUTE);
        let start = n.load(Relaxed) + round;
        let count = AtomicU64::new(start);
        s.on_request(move |_, key| {
            let i = count.fetch_add(1, Relaxed).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
            if i.is_multiple_of(12) { Err(unavailable(key)) } else { Ok(()) }
        });
        let _ = w.db.compact_and_gc();
        *s.hook.lock() = None;
        n.fetch_add(1000, Relaxed);
        if round % 8 == 7 {
            let day_ago = chrono::Utc::now().timestamp_millis() - DAY;
            let start = resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago);
            // An error while history is still shorter than a day.
            let start = start.unwrap().map_or(1, |f| f.txid);
            assert_restores(&s, "app", None, &w.wrote, points(&s, "app").into_iter().filter(|t| *t >= start));
        }
    }
    w.db.compact_and_gc().unwrap();
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
    assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
}

/// A large commit has chunks of its own. If it has expired and can't be deleted, `history` still lists it.
#[test]
fn a_commit_that_cannot_be_deleted_keeps_its_chunks() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.compact_every_txids = 0;
    let mut w = Writer::open(&s, opts);
    let mut said = Vec::new();
    for _ in 0..12 {
        w.commits(30, 20 * MINUTE);
        s.on_request(|op, key| if op == Op::Delete && key.contains("/ltx/") { Err(unavailable(key)) } else { Ok(()) });
        let report = w.db.compact_and_gc().unwrap();
        *s.hook.lock() = None;
        // It says which one, once there is something to delete.
        said.push(report.cannot_delete);
        assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
    }
    let first = format!("app/ltx/{:016x}.ltx can't be deleted (", 1);
    assert!(said.last().unwrap().as_ref().is_some_and(|why| why.starts_with(&first)), "{said:?}");
    // Once they can be deleted, the chunks go too.
    let (before, _) = s.usage("app/", "snapshots/");
    for _ in 0..2 {
        w.commits(1, 0);
        w.db.compact_and_gc().unwrap();
    }
    let (after, _) = s.usage("app/", "snapshots/");
    assert!(after < before / 2, "{before} objects before, {after} after");
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
    assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
}

/// Nodes whose clocks are up to two hours apart take turns writing.
#[test]
fn clock_skew_between_nodes_never_leaves_a_hole() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    for round in 0..45_i64 {
        let before = s.keys("app/");
        w.commits(10, 10 * MINUTE);
        for k in s.keys("app/").iter().filter(|k| k.ends_with(".ltx") && !before.contains(k)) {
            s.skew(k, (round % 3 - 1) * 2 * HOUR);
        }
    }
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
    assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
}

#[test]
fn every_way_to_restore_reads_an_old_point() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(300, 10 * MINUTE);
    let old = *s.frames("app").iter().nth(5).unwrap();
    let copy = |to: &str, branch: bool| {
        if branch {
            branch_sqlite_prefix_with_store_keys(
                s.clone(), "app", to, Some(old), false, None, None, true,
            )
            .unwrap();
        } else {
            clone_sqlite_prefix_with_store_keys(
                s.clone(), "app", to, Some(old), None, false, None, None, true,
            )
            .unwrap();
        }
        let copy = S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new(to)).unwrap();
        assert_eq!(digest(copy.conn()), w.wrote[&old], "{to}");
    };
    copy("clone", false);
    copy("branch", true);
    // `sql --at`
    let mut opts = S3VfsOptions::new("app");
    opts.pin_txid = Some(old);
    let pinned = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
    assert_eq!(digest(pinned.conn()), w.wrote[&old]);
    // `restore` adds a commit, and can be undone.
    let before = w.db.current_txid();
    let rep = restore_in_place_with_store(s.clone(), "app", old, None).unwrap();
    assert_eq!(rep.dest_txid, before + 1);
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), one_day("app")).unwrap(), ..w };
    w.note();
    assert_eq!(w.wrote[&rep.dest_txid], w.wrote[&old]);
    assert_restores(&s, "app", None, &w.wrote, [before]);
    w.commits(60, 10 * MINUTE);
    assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
}

/// Above 16 MB, `restore` writes snapshot chunks. It must not reuse old ones that are about to go.
#[test]
fn restoring_a_large_database_stands_on_its_own() {
    let s = Bucket::new();
    let mut opts = S3VfsOptions::new("app");
    opts.retain_txids = 2;
    let mut w = Writer::open(&s, opts.clone());
    let fill = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 4700)
        INSERT INTO items SELECT 5000 + i, 0, hex(zeroblob(1900)) FROM n";
    w.db.conn().execute_batch(fill).unwrap();
    w.note();
    for _ in 0..3 {
        w.commits(3, 0);
        w.db.compact_and_gc().unwrap();
    }
    let old = *s.frames("app").first().unwrap();
    let live = w.db.current_txid();
    assert!(old < live && old > 1);
    let seen = s.keys("app/snapshots/c");
    let rep = restore_in_place_with_store(s.clone(), "app", old, None).unwrap();
    let frame = s.objects.lock()[&format!("app/ltx/{:016x}.ltx", rep.dest_txid)].0.clone();
    let frame = String::from_utf8_lossy(&frame).into_owned();
    assert!(seen.iter().all(|k| !frame.contains(k)), "reuses an old chunk");
    let db = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
    let mut w = Writer { db, ..w };
    w.note();
    assert_eq!(w.wrote[&rep.dest_txid], w.wrote[&old]);
    for _ in 0..3 {
        w.commits(3, 0);
        w.db.compact_and_gc().unwrap();
        assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
    }
}

#[test]
fn points_from_before_a_rekey_still_restore_with_the_old_key_attached() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(1));
    let mut w = Writer::open(&s, opts.clone());
    w.commits(200, 10 * MINUTE);
    rekey_prefix_with_store(s.clone(), "app", key(2), Some(key(1))).unwrap();
    let both = key(2).with_previous(key(1));
    opts.encryption_key = Some(both.clone());
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), opts).unwrap(), ..w };
    w.note();
    for _ in 0..3 {
        w.commits(16, 10 * MINUTE);
        assert_restores(&s, "app", Some(&both), &w.wrote, points(&s, "app"));
    }
}

/// The first `rekey --envelope` of a database with a plain key rewrites it under a new inner key.
#[test]
fn points_from_before_the_move_to_an_envelope_key_still_restore() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(1));
    let mut w = Writer::open(&s, opts.clone());
    w.commits(200, 10 * MINUTE);
    rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).unwrap();
    let both = key(2).with_previous(key(1));
    opts.encryption_key = Some(both.clone());
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), opts).unwrap(), ..w };
    w.note();
    w.commits(20, 10 * MINUTE);
    assert_restores(&s, "app", Some(&both), &w.wrote, points(&s, "app"));
}

/// Without `--envelope`, `rekey` can't take the own key away safely. So it changes nothing, and names the way that works.
#[test]
fn a_plain_rekey_leaves_an_own_key_alone() {
    let refused = |s: &Arc<Bucket>, old: Option<EncryptionKey>, what: &str| {
        let before = s.objects.lock().clone();
        let e = rekey_prefix_with_store(s.clone(), "app", key(3), old).unwrap_err().to_string();
        assert!(e.contains("has a key of its own") && e.contains("rekey --envelope") && e.contains("replicate"), "{what}: {e}");
        assert!(*s.objects.lock() == before, "{what}: it changed something");
    };
    // From an app, with commits after the snapshot and without any snapshot.
    for compacted in [true, false] {
        let mut opts = one_day("app");
        (opts.compact_every_txids, opts.encryption_key, opts.envelope_encryption) = (0, Some(key(1)), true);
        let s = Bucket::new();
        let mut w = Writer::open(&s, opts);
        w.small_commits(3);
        if compacted {
            w.db.compact().unwrap();
            w.small_commits(3);
        }
        refused(&s, Some(key(1)), "own key from an app");
        refused(&s, None, "own key from an app, no old key");
        // The way that it names.
        rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).unwrap();
        let last = w.db.current_txid();
        assert_restores(&s, "app", Some(&key(2)), &w.wrote, [last]);
    }
    // From `rekey --envelope`, killed after each of its writes: there is an own key as soon as its commit is there.
    let (mut opts, s) = (one_day("app"), Bucket::new());
    (opts.compact_every_txids, opts.encryption_key) = (0, Some(key(1)));
    let mut w = Writer::open(&s, opts);
    w.small_commits(3);
    w.db.compact().unwrap();
    w.small_commits(3);
    let head = w.db.current_txid();
    let mut own = 0;
    for survive in 0..6 {
        let s = s.fork();
        let left = AtomicI64::new(survive);
        s.on_request(move |op, key| {
            let left = if op == Op::Read { left.load(Relaxed) } else { left.fetch_sub(1, Relaxed) - 1 };
            if left < 0 { Err(unavailable(key)) } else { Ok(()) }
        });
        let _ = rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None);
        *s.hook.lock() = None;
        if s.frames("app").contains(&(head + 1)) {
            own += 1;
            refused(&s, Some(key(2).with_previous(key(1))), "a killed rekey --envelope");
        }
    }
    assert!(own > 1, "{own}");
}

/// A plain `rekey` by an older version that was interrupted right after its commit: the newest state is under the new main
/// key, and the manifest still has the own one.
#[test]
fn rekey_envelope_locks_nobody_out_after_an_interrupted_rekey() {
    let mut opts = one_day("app");
    (opts.compact_every_txids, opts.encryption_key, opts.envelope_encryption) = (0, Some(key(1)), true);
    let s = Bucket::new();
    let mut w = Writer::open(&s, opts);
    w.small_commits(3);
    w.db.compact().unwrap();
    w.small_commits(3);
    let last = w.db.current_txid();
    // Its commit, made on a copy that has no own key.
    let copy = Bucket::new();
    let mut plain = one_day("app");
    (plain.compact_every_txids, plain.encryption_key) = (0, Some(key(1)));
    let mut c = Writer::open(&copy, plain);
    while c.db.current_txid() < last {
        c.small_commits(1);
    }
    rekey_prefix_with_store(copy.clone(), "app", key(2), Some(key(1))).unwrap();
    for (key, (body, _)) in copy.objects.lock().iter() {
        if key.contains(&format!("{:016x}", last + 1)) && !key.contains("base-") {
            s.put_object(key, body.clone()).unwrap();
        }
    }
    let before = s.objects.lock().clone();
    let e = rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).unwrap_err().to_string();
    assert!(*s.objects.lock() == before);
    assert_eq!(what_it_says_gives(&s, &e), w.wrote[&last]);
}

/// Follow the message of a refused `rekey --envelope`, with the old and the new key.
fn what_it_says_gives(s: &Arc<Bucket>, message: &str) -> u64 {
    assert!(message.contains("can't be read with its own key") && message.contains("nothing was changed"), "{message}");
    let (_, command) = message.split_once("litebucket pull --prefix app --txid ").expect(message);
    let txid = command.split(' ').next().unwrap().parse().expect(message);
    let (file, both) = (tmp("rescued"), key(2).with_previous(key(1)));
    litebucket_vfs::pull_sqlite_file_with_store_opts(s.clone(), "app", &file, Some(txid), Some(both)).unwrap();
    push_sqlite_file_with_store_opts(s.clone(), "app-new", &file, false, Some(key(2))).unwrap();
    std::fs::remove_file(&file).unwrap();
    let mut new = S3VfsOptions::new("app-new");
    new.encryption_key = Some(key(2));
    digest(S3SqliteDb::open_with_store(s.clone(), new).unwrap().conn())
}

/// A wrong name, or none at all. It said OK, and nobody could restore the backup that began there later.
#[test]
fn rekey_refuses_a_name_without_a_database() {
    let s = Bucket::new();
    let refused = |done: Result<(), litebucket_vfs::VfsError>| {
        let e = done.unwrap_err().to_string();
        assert!(e.contains("there is no database at 'app'. Nothing was changed"), "{e}");
        assert!(s.objects.lock().is_empty());
    };
    refused(rekey_prefix_with_store(s.clone(), "app", key(2), None).map(drop));
    refused(rekey_prefix_with_store(s.clone(), "app", key(2), Some(key(1))).map(drop));
    refused(rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).map(drop));
    // Two databases next to it are none.
    for name in ["app/customer", "app2"] {
        S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new(name)).unwrap().conn().execute_batch("CREATE TABLE t(v)").unwrap();
    }
    let before = s.objects.lock().clone();
    assert!(rekey_prefix_with_store(s.clone(), "app", key(2), None).is_err());
    assert!(*s.objects.lock() == before);
}

/// After `rekey --envelope`, a replicator up to v0.8.1 went on with the main key: it didn't know the database's own key.
/// Now it refuses, so its commits come from a copy of the bucket without that own key.
#[test]
fn rekey_envelope_says_how_to_read_what_a_replicator_has_mixed() {
    let (s, file) = (Bucket::new(), tmp("replicated"));
    let c = Connection::open(&file).unwrap();
    c.execute_batch(&format!("PRAGMA journal_mode = WAL; {SCHEMA}")).unwrap();
    let replicate = |to: &Arc<Bucket>, steps: std::ops::Range<u64>| {
        let mut cfg = WalReplicatorConfig::production();
        cfg.async_compact = false;
        let mut r = WalReplicator::with_config(to.clone(), &file, "app", Some(key(1)), cfg);
        for step in steps {
            write(&c, step);
            r.sync_once().unwrap();
        }
    };
    replicate(&s, 0..5);
    let other = s.fork();
    rekey_envelope_with_store(s.clone(), "app", key(1), key(1), None).unwrap();
    // Both have used up one number, so the next commits get the same ones.
    rekey_prefix_with_store(other.clone(), "app", key(1), Some(key(1))).unwrap();
    assert_eq!(s.frames("app").last(), other.frames("app").last());
    replicate(&other, 5..8);
    let added: Vec<_> = other.objects.lock().iter().filter(|(k, _)| !s.objects.lock().contains_key(*k)).map(|(k, v)| (k.clone(), v.clone())).collect();
    s.objects.lock().extend(added);
    // `app/ltx/b` is another database, and has come further.
    let newest = *s.frames("app").last().unwrap();
    s.put_object("app/ltx/b/ltx/00000000000000ff.ltx", b"not of app".to_vec()).unwrap();
    let before = s.objects.lock().clone();
    let e = rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).unwrap_err().to_string();
    assert!(*s.objects.lock() == before);
    assert!(e.contains(&format!("--txid {newest} ")), "{e}");
    assert_eq!(what_it_says_gives(&s, &e), digest(&c));
    std::fs::remove_file(&file).unwrap();
}

/// It refuses only what can't be read. Each of these is healthy, and gets a new main key twice.
#[test]
fn rekey_envelope_refuses_no_healthy_database() {
    let own = || {
        let mut opts = one_day("app");
        (opts.compact_every_txids, opts.encryption_key, opts.envelope_encryption) = (0, Some(key(1)), true);
        opts
    };
    let plain = || S3VfsOptions { envelope_encryption: false, ..own() };
    type Make = fn(&mut Writer) -> &'static str;
    let cases: [(&str, S3VfsOptions, Make); 8] = [
        ("one commit", own(), |_| "app"),
        ("commits after the snapshot", own(), |w| {
            w.db.compact().unwrap();
            w.small_commits(3);
            "app"
        }),
        ("cleaned up", own(), |w| {
            for _ in 0..3 {
                w.commits(20, HOUR);
                w.db.compact_and_gc().unwrap();
            }
            assert!(!w.s.frames("app").contains(&1));
            "app"
        }),
        ("a branch", own(), |w| {
            w.db.compact().unwrap();
            let k = Some(key(1));
            branch_sqlite_prefix_with_store_keys(w.s.clone(), "app", "copy", None, false, k.clone(), k, true).unwrap();
            "copy"
        }),
        ("a clone", own(), |w| {
            let k = Some(key(1));
            clone_sqlite_prefix_with_store_keys(w.s.clone(), "app", "copy", None, None, false, k.clone(), k, true).unwrap();
            "copy"
        }),
        ("an own key from rekey --envelope", plain(), |w| {
            rekey_envelope_with_store(w.s.clone(), "app", key(1), key(1), None).unwrap();
            "app"
        }),
        ("a restore", own(), |w| {
            w.small_commits(3);
            restore_in_place_with_store(w.s.clone(), "app", 2, Some(key(1))).unwrap();
            "app"
        }),
        ("a plain key", plain(), |_| "app"),
    ];
    for (what, opts, make) in cases {
        let s = Bucket::new();
        let mut w = Writer::open(&s, opts);
        w.small_commits(3);
        let prefix = make(&mut w);
        let read = |k: u8| {
            let mut opts = S3VfsOptions::new(prefix);
            opts.encryption_key = Some(key(k));
            digest(S3SqliteDb::open_with_store(s.clone(), opts).unwrap_or_else(|e| panic!("{what}, key {k}: {e}")).conn())
        };
        let before = read(1);
        for (old, new) in [(1, 2), (2, 3)] {
            rekey_envelope_with_store(s.clone(), prefix, key(old), key(new), None).unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(read(new), before, "{what}");
            let mut opts = S3VfsOptions::new(prefix);
            opts.encryption_key = Some(key(old));
            assert!(S3SqliteDb::open_with_store(s.clone(), opts).is_err(), "{what}: the old main key still opens it");
        }
    }
}

/// `rekey --envelope` swaps the outer key with one write. Saved snapshots must not keep a copy that the
/// retired key still opens.
#[test]
fn rotating_an_envelope_key_covers_old_points() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(1));
    opts.envelope_encryption = true;
    let mut w = Writer::open(&s, opts.clone());
    w.commits(200, 10 * MINUTE);
    rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).unwrap();
    opts.encryption_key = Some(key(2));
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), opts).unwrap(), ..w };
    w.commits(40, 10 * MINUTE);
    assert_restores(&s, "app", Some(&key(2)), &w.wrote, points(&s, "app"));
    let old = *s.frames("app").first().unwrap();
    assert!(restore(&s, "app", old, Some(&key(1))).is_err(), "the retired key still works");
    for k in s.keys("app/snapshots/base-") {
        let body = String::from_utf8(s.objects.lock()[&k].0.clone()).unwrap();
        assert!(!body.contains("wrapped_dek"), "{k} holds a wrapped key");
    }
}

#[test]
fn shred_and_forced_overwrites_leave_no_old_snapshot() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(200, 10 * MINUTE);
    assert!(verify_prefix_streaming_with_store(s.clone(), "app", None, None).unwrap().ok);
    assert!(repair_prefix_with_store(s.clone(), "app").unwrap().ok);
    let history = s.fork();
    // Nothing of the old database may stay.
    let path = tmp("other");
    let other = Connection::open(&path).unwrap();
    other.execute_batch("CREATE TABLE other (a); INSERT INTO other VALUES (1)").unwrap();
    push_sqlite_file_with_store_opts(s.clone(), "app", &path, true, None).unwrap();
    let head = w.db.current_txid() + 1;
    let left = s.keys("app/");
    assert!(left.iter().all(|k| k.ends_with("manifest.json") || k.contains("lock") || k.contains(&format!("{head:016x}"))), "{left:#?}");
    restore(&s, "app", head - 1, None).unwrap_err();
    let _ = std::fs::remove_file(&path);

    let rep = shred_prefix_with_store(history.clone(), "app").unwrap();
    assert_eq!((rep.remaining_objects, history.keys("app").len()), (0, 0));
}

/// A branch shares its parent's chunks. Both keep their own windows, and the branch doesn't keep the
/// parent's old snapshots alive.
#[test]
fn branches_and_their_parent_both_keep_their_windows() {
    let s = Bucket::new();
    let mut parent = Writer::open(&s, small_chunks("app"));
    parent.small_commits(130);
    let branch = |from: &str, to: &str| {
        branch_sqlite_prefix_with_store_keys(s.clone(), from, to, None, false, None, None, true)
            .unwrap()
    };
    let rep = branch("app", "pr");
    assert!(rep.virtual_branch);
    let mut child = Writer::open(&s, small_chunks("pr"));
    child.wrote.extend(parent.wrote.clone());
    let mut sizes = Vec::new();
    for _ in 0..12 {
        // One row at a time: chunks of large commits stay as long as their frames, and those stay as
        // long as the branch.
        parent.small_commits(23);
        child.commits(23, 0);
        assert_restores(&s, "pr", None, &child.wrote, points(&s, "pr"));
        let head = parent.db.current_txid();
        let kept = points(&s, "app").into_iter().filter(|t| *t + 32 > head);
        assert_restores(&s, "app", None, &parent.wrote, kept);
        sizes.push((s.usage("app/", "/snapshots/c").1, s.bases("app").len()));
    }
    let (early, late) = (sizes[..6].iter().max().unwrap(), sizes[6..].iter().max().unwrap());
    assert!(late.0 <= early.0 * 5 / 4 && late.1 <= early.1 + 1, "the branch pins history: {sizes:?}");

    // Back to the parent as one commit, on top of its history.
    promote_branch_with_store(s.clone(), "pr", "app", None, true, None, None).unwrap();
    let db = S3SqliteDb::open_with_store(s.clone(), small_chunks("app")).unwrap();
    let mut parent = Writer { db, ..parent };
    parent.note();
    assert_eq!(digest(parent.db.conn()), digest(child.db.conn()));
    for _ in 0..5 {
        parent.commits(11, 0);
        let head = parent.db.current_txid();
        let kept = points(&s, "app").into_iter().filter(|t| *t + 32 > head);
        assert_restores(&s, "app", None, &parent.wrote, kept);
    }
}

/// The first snapshots of a branch of a branch use chunks of its grandparent. Those go once the branch
/// in between is gone and no live snapshot needs them. Then a point is refused, never half restored.
#[test]
fn a_branch_of_a_branch_restores_whatever_it_lists() {
    let s = Bucket::new();
    let mut top = Writer::open(&s, small_chunks("app"));
    top.commits(130, 0);
    for (from, to) in [("app", "pr"), ("pr", "pr2")] {
        branch_sqlite_prefix_with_store_keys(s.clone(), from, to, None, false, None, None, true)
            .unwrap();
    }
    let mut branch = Writer::open(&s, small_chunks("pr2"));
    branch.wrote.extend(top.wrote.clone());
    let mut ok = 0;
    for round in 0..12 {
        top.commits(48, 0);
        branch.commits(16, 0);
        if round == 0 {
            // The branch has compacted once, so its live snapshot has chunks of its own.
            shred_prefix_with_store(s.clone(), "pr").unwrap();
        }
        let listed = points(&s, "pr2");
        ok += listed.len();
        assert_restores(&s, "pr2", None, &branch.wrote, listed);
    }
    assert!(ok > 300, "{ok}");
    // By now its window only holds snapshots of its own.
    assert_restores(&s, "pr2", None, &branch.wrote, points(&s, "pr2"));
}

/// Old snapshots of a branch can need chunks of any database before it, long after its newest one doesn't.
#[test]
fn a_branch_of_a_branch_keeps_its_window_while_the_first_parent_cleans_up() {
    let s = Bucket::new();
    let mut first = with_a_cold_table(&s);
    first.small_commits(5);
    first.db.compact().unwrap();
    branch(&s, "app", "one", None);
    let mut opts = one_day("one");
    opts.compact_every_txids = 0;
    let one = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
    one.conn().execute("DELETE FROM items WHERE id < 100", []).unwrap();
    one.compact().unwrap();
    branch(&s, "one", "two", None);
    opts.prefix = "two".into();
    let mut two = Writer::open(&s, opts);
    two.small_commits(3);
    two.db.compact_and_gc().unwrap();
    let old = two.db.current_txid();
    rewrite(&mut two);
    two.db.conn().execute("UPDATE items SET body = body || 'y'", []).unwrap();
    two.note();
    two.db.compact_and_gc().unwrap();
    // The first one replaces everything, and only its own objects get older.
    for _ in 0..4 {
        rewrite(&mut first);
        first.small_commits(3);
        first.db.compact_and_gc().unwrap();
        for (key, (body, _)) in s.objects.lock().iter_mut().filter(|(k, _)| k.starts_with("app/")) {
            age_object(key, body, -DAY);
        }
    }
    let listed = points(&s, "two");
    assert!(listed.contains(&old), "{listed:?}");
    assert_restores(&s, "two", None, &two.wrote, listed);
}

/// Deleting the parent is allowed once the newest version of the branch doesn't need it. What does is no point
/// any more.
#[test]
fn a_branch_lists_only_what_works_after_its_parent_is_shredded() {
    let s = Bucket::new();
    let mut first = with_a_cold_table(&s);
    first.small_commits(5);
    first.db.compact().unwrap();
    branch(&s, "app", "one", None);
    let mut opts = one_day("one");
    opts.compact_every_txids = 0;
    let mut one = Writer::open(&s, opts);
    one.small_commits(3);
    one.db.compact_and_gc().unwrap();
    rewrite(&mut one);
    one.db.conn().execute("UPDATE items SET body = body || 'y'", []).unwrap();
    one.note();
    one.db.compact_and_gc().unwrap();
    one.small_commits(3);
    drop(first);
    shred_prefix_with_store(s.clone(), "app").unwrap();
    let listed = points(&s, "one");
    assert!(listed.len() >= 4, "{listed:?}");
    assert_restores(&s, "one", None, &one.wrote, listed);
}

fn branch(s: &Arc<Bucket>, from: &str, to: &str, txid: Option<u64>) {
    let made = branch_sqlite_prefix_with_store_keys(s.clone(), from, to, txid, false, None, None, true).unwrap();
    assert!(made.virtual_branch, "{to} is a full copy");
}
