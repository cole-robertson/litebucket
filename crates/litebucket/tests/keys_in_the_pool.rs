//! In one process, a database that connections share has exactly one writer. Batched connections share, and strict ones with
//! `shared=1`. Somebody new joins if their key, or their previous one, opens the key that this writer writes with. Otherwise they are
//! refused.

use std::process::Command;
use std::time::{Duration, Instant};

use litebucket_vfs::register_uri_vfs;
use litebucket_vfs::rusqlite::{Connection, Result};

#[path = "support/small_s3.rs"]
mod small_s3;

const R: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
const R_IN_CAPITALS: &str = "5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A";
const R_AS_HEX: &str = "hex:5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
const R_AS_BASE64: &str = "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=";
/// What `tenant_key_id=acme` makes of R.
const ACMES: &str = "a4a227d53fc6bc688664c32b2fa8553988383d918f10e3dde5920328063288b0";
const W: &str = "a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5";
const WORDS: &str = "pass:the words";

/// The key, the previous one, and what the address says besides.
type With = (&'static str, &'static str, &'static str);
/// Who has made the database, if it's there already. If not, the row counts twice: with nothing at all, and with a first commit. Then the first connection, and the second one. It is refused if `Some`: that
/// is how the first one has the database open.
type Row = (Option<With>, With, With, Option<&'static str>);

const ANOTHER: Option<&str> = Some("with another encryption key");
const TABLE: [Row; 27] = [
    // The same key, also written in another way.
    (Some((R, "", "")), (R, "", ""), (R, "", ""), None),
    (Some((R, "", "")), (R, "", ""), (R_IN_CAPITALS, "", ""), None),
    (Some((R, "", "")), (R, "", ""), (R_AS_HEX, "", ""), None),
    (None, (R, "", ""), (R_AS_BASE64, "", ""), None),
    (None, (WORDS, "", ""), ("pass:the words ", "", ""), None),
    // As the previous one. It goes on being written with R.
    (Some((R, "", "")), (R, "", ""), (W, R, ""), None),
    (None, (R, "", ""), (W, R, ""), None),
    (Some((R, "", "")), (R, W, ""), (W, R, ""), None),
    // It couldn't read what W writes.
    (Some((R, "", "")), (W, R, ""), (R, "", ""), ANOTHER),
    (Some((R, "", "")), (W, R, ""), (W, "", ""), None),
    // Nothing in the bucket can say who is right yet, so the first one stays.
    (None, (R, "", ""), (W, "", ""), ANOTHER),
    (None, (R, "", ""), ("", "", ""), ANOTHER),
    (None, ("", "", ""), (R, "", ""), Some("without an encryption key")),
    // A wrong key, or none.
    (Some((R, "", "")), (R, "", ""), (W, "", ""), ANOTHER),
    (Some((R, "", "")), (R, "", ""), ("", "", ""), ANOTHER),
    (Some((R, "", "")), (R, "", ""), ("", R, ""), ANOTHER),
    (Some(("", "", "")), ("", "", ""), ("", "", ""), None),
    (Some(("", "", "")), ("", "", ""), ("", R, ""), None),
    (Some(("", "", "")), ("", "", ""), (R, "", ""), Some("without an encryption key")),
    // The database's own key, which the main key wraps. It doesn't matter whether the second one asks for it.
    (Some((R, "", "&envelope=1")), (R, "", "&envelope=1"), (R, "", ""), None),
    (Some((R, "", "")), (R, "", ""), (R, "", "&envelope=1"), None),
    (None, (R, "", "&envelope=1"), (R_IN_CAPITALS, "", ""), None),
    (Some((R, "", "&envelope=1")), (R, "", ""), (W, "", ""), ANOTHER),
    // A customer's key, and the same one without the customer's id.
    (Some((R, "", "&tenant_key_id=acme")), (R, "", "&tenant_key_id=acme"), (ACMES, "", ""), None),
    (Some((R, "", "&tenant_key_id=acme")), (ACMES, "", ""), (R, "", "&tenant_key_id=acme"), None),
    (Some((R, "", "&tenant_key_id=acme")), (R, "", "&tenant_key_id=acme"), (R, "", "&tenant_key_id=globex"), ANOTHER),
    (Some((R, "", "&tenant_key_id=acme")), (R, "", "&tenant_key_id=acme"), (R, "", ""), ANOTHER),
];

/// Each connection reads the variables when it is opened, and no other thread does.
fn open_with((key, previous, more): With, address: &str) -> Result<Connection> {
    for (name, value) in [("LITEBUCKET_ENCRYPTION_KEY", key), ("LITEBUCKET_PREVIOUS_ENCRYPTION_KEY", previous)] {
        match value {
            "" => unsafe { std::env::remove_var(name) },
            value => unsafe { std::env::set_var(name, value) },
        }
    }
    Connection::open(format!("{address}{more}"))
}

fn rows(db: &Connection) -> Result<Vec<String>> {
    db.prepare("SELECT name FROM t ORDER BY rowid")?.query_map([], |row| row.get(0))?.collect()
}

fn write(db: &Connection, name: &str) {
    db.execute("INSERT INTO t VALUES (?1)", [name]).unwrap_or_else(|e| panic!("{name}: {e}"));
}

/// Whether this process has the database open once, however many connections there are. A connection that was closed before can
/// still be there for a moment, because of work in the background.
fn one_writer(prefix: &str) -> bool {
    let open = || litebucket_vfs::all_open_dbs_stats().iter().filter(|db| db.prefix.trim_matches('/') == prefix).count();
    (0..500).any(|_| open() == 1 || { std::thread::sleep(Duration::from_millis(10)); false })
}

/// As before the second one came: with rows that aren't in the bucket yet, if it's batched.
fn first_one(n: &str, before: Option<With>, first: With, mode: &str) -> Connection {
    if let Some(maker) = before {
        let db = open_with(maker, &format!("file:shop/{n}?vfs=litebucket&sync=strict&isolated=1")).unwrap();
        db.execute_batch("CREATE TABLE t (name); INSERT INTO t VALUES ('before')").unwrap();
    }
    open_with(first, &format!("file:shop/{n}?vfs=litebucket&{mode}")).unwrap()
}

/// Both write, and both see everything at once. In the end, all of it is in the bucket.
fn both_go_on(a: &Connection, b: &Connection, case: &str) {
    for (db, name) in [(b, "b"), (a, "a"), (b, "b again"), (a, "a again")] {
        write(db, name);
        let seen = [rows(a).unwrap(), rows(b).unwrap()];
        assert!(seen[0] == seen[1] && seen[0].last().is_some_and(|last| last == name), "{case}: {seen:?}");
    }
}

/// Nobody hears a key, or anything that belongs to it.
fn why_refused(case: &str) -> String {
    let why = litebucket_vfs::last_vfs_error().unwrap_or_default();
    for key in [R, R_IN_CAPITALS, W, ACMES, "the words", "acme", "globex"] {
        assert!(!why.contains(key), "{case}: {why}");
    }
    why
}

fn the_table(mode: &str) {
    let rows_twice = TABLE.into_iter().enumerate().flat_map(|(n, row)| [(n, row, false), (n, row, true)]);
    for (n, (before, first, second, refused), begun) in rows_twice.filter(|(_, row, begun)| *begun || row.0.is_none()) {
        let name = format!("{n}{}", if begun { "" } else { "-new" });
        let (prefix, case) = (format!("shop/{name}"), format!("{mode}, row {name}: {first:?}, then {second:?}"));
        let a = first_one(&name, before, first, mode);
        if begun {
            a.execute_batch("CREATE TABLE IF NOT EXISTS t (name)").unwrap();
            write(&a, "waits");
        }
        let b = open_with(second, &format!("file:{prefix}?vfs=litebucket&{mode}"));
        if let Some(how) = refused {
            assert!(b.is_err(), "{case}");
            let why = why_refused(&case);
            assert!(why.contains(&format!("{prefix}: this process has the database open {how}")), "{case}: {why}");
        }
        assert!(one_writer(&prefix), "{case}");
        a.execute_batch("CREATE TABLE IF NOT EXISTS t (name)").unwrap();
        match b {
            Ok(b) => both_go_on(&a, &b, &case),
            Err(_) => write(&a, "goes on"),
        }
        let all = rows(&a).unwrap();
        let earlier = usize::from(before.is_some()) + usize::from(begun);
        assert!(all.len() == earlier + if refused.is_some() { 1 } else { 4 }, "{case}: {all:?}");
        a.execute_batch("PRAGMA litebucket_flush").unwrap();
        drop(a);
        let fresh = open_with(first, &format!("file:{prefix}?vfs=litebucket&sync=strict&isolated=1")).unwrap();
        assert_eq!(rows(&fresh).unwrap(), all, "{case}, in the bucket");
        // Now that nobody has it open, the rule refuses nobody. Whoever has a wrong key fails by themselves.
        if refused.is_some() && open_with(second, &format!("file:{prefix}?vfs=litebucket&{mode}")).and_then(|db| rows(&db)).is_err() {
            assert!(!why_refused(&case).contains("this process has"), "{case}");
        }
    }
}

/// In another process, as somebody would do it.
fn rekey(prefix: &str, more: &[&str]) {
    let mut rekey = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    rekey.args(["rekey", "--prefix", prefix]).args(more).env("LITEBUCKET_ENCRYPTION_KEY", W).env("LITEBUCKET_PREVIOUS_ENCRYPTION_KEY", R);
    let out = rekey.output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

fn the_key_changes_while_it_is_open(mode: &str) {
    // The main key only wraps the database's own one, and that stays. Whoever has it open doesn't know the new main key.
    let a = first_one("wrapped", Some((R, "", "&envelope=1")), (R, "", ""), mode);
    rekey("shop/wrapped", &["--envelope"]);
    let b = open_with((W, "", ""), &format!("file:shop/wrapped?vfs=litebucket&{mode}")).unwrap();
    assert!(one_writer("shop/wrapped"), "{mode}");
    both_go_on(&a, &b, mode);
    a.execute_batch("PRAGMA litebucket_flush").unwrap();
    let fresh = open_with((W, "", ""), "file:shop/wrapped?vfs=litebucket&sync=strict&isolated=1").unwrap();
    assert_eq!((rows(&fresh).unwrap(), rows(&fresh).unwrap().len()), (rows(&a).unwrap(), 5), "{mode}");

    // All pages have a new key, and what is open here doesn't have it.
    let a = first_one("anew", Some((R, "", "")), (R, "", ""), mode);
    rekey("shop/anew", &[]);
    let address = format!("file:shop/anew?vfs=litebucket&{mode}");
    assert!(open_with((W, "", ""), &address).is_err(), "{mode}");
    assert!(why_refused(mode).contains("shop/anew: this process has the database open with another encryption key"), "{mode}");
    drop(a);
    let b = open_with((W, "", ""), &address).unwrap();
    assert_eq!(rows(&b).unwrap(), ["before"], "{mode}");
}

/// They are no second writer, so the rule refuses none of them.
fn whoever_only_reads(mode: &str) {
    let address = |more: &str| format!("file:shop/read?vfs=litebucket&{mode}{more}");
    let a = first_one("read", Some((R, "", "")), (W, R, ""), mode);
    write(&a, "waits");
    let reader = open_with((W, "", "&mode=ro"), &address("")).unwrap();
    assert_eq!(rows(&reader).unwrap(), rows(&a).unwrap(), "{mode}: it sees what waits");
    assert!(one_writer("shop/read"), "{mode}: it shares");
    for (key, reads) in [(R, true), ("", false)] {
        for older in ["&mode=ro", "&pin_txid=2"] {
            // R opens what is in the bucket so far. In strict mode, that has a page of W's already.
            let got = open_with((key, "", older), &address("")).and_then(|db| rows(&db));
            let can = reads && (mode.contains("batched") || older.contains("pin"));
            let expected = can.then(|| vec!["before".to_string()]);
            assert_eq!(got.as_ref().ok(), expected.as_ref(), "{mode}, {older}, {key:?}: {got:?}");
            assert!(!why_refused(mode).contains("this process has"), "{mode}, {older}, {key:?}");
        }
    }
    // Each on its own, side by side.
    let old = [(R, ""), (W, R), (R, "")].map(|(key, previous)| open_with((key, previous, "&pin_txid=2"), &address("")).unwrap());
    assert!(old.iter().all(|db| rows(db).unwrap() == ["before"]), "{mode}");
    write(&a, "goes on");
    assert_eq!(rows(&reader).unwrap(), ["before", "waits", "goes on"], "{mode}");

    // Whoever comes after a reader on its own still finds the writer, while the reader is there and afterwards.
    let address = format!("file:shop/apart?vfs=litebucket&{mode}");
    let a = first_one("apart", Some((R, "", "")), (W, R, ""), mode);
    let apart = open_with((R, "", "&mode=ro"), &address).unwrap();
    assert_eq!(rows(&apart).unwrap(), ["before"], "{mode}");
    let next = open_with((W, R, ""), &address).unwrap();
    both_go_on(&a, &next, mode);
    drop((apart, next));
    both_go_on(&a, &open_with((W, R, ""), &address).unwrap(), mode);
}

/// A page is still being loaded when the wrong key's connection is closed. Nobody has the database open any more then.
fn a_wrong_key_comes_first(mode: &str) {
    let maker = open_with((R, "", ""), "file:shop/large?vfs=litebucket&sync=strict&isolated=1").unwrap();
    let all = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30000) SELECT i, hex(randomblob(40)) AS name FROM n";
    maker.execute_batch(&format!("CREATE TABLE t AS {all}")).unwrap();
    drop(maker);
    let address = format!("file:shop/large?vfs=litebucket&{mode}");
    for round in 0..5 {
        assert!(open_with((W, "", ""), &address).and_then(|db| rows(&db)).is_err(), "{mode}, {round}");
        let right = open_with((R, "", ""), &address).unwrap_or_else(|e| panic!("{mode}, {round}: {e}, {:?}", litebucket_vfs::last_vfs_error()));
        assert_eq!(rows(&right).unwrap().len(), 30_000, "{mode}, {round}");
    }
}

/// Working out a passphrase takes 700,000 rounds. Whoever has the same words as the one before doesn't wait for it.
fn the_same_words(mode: &str) {
    let address = format!("file:shop/words?vfs=litebucket&{mode}");
    let before = Instant::now();
    let _a = open_with((WORDS, "", ""), &address).unwrap();
    let once = before.elapsed();
    let _more: Vec<_> = (0..5).map(|_| open_with((WORDS, "", ""), &address).unwrap()).collect();
    assert!(before.elapsed() < once * 3, "{mode}: {once:?} for the first one, {:?} for all six", before.elapsed());
}

/// Runs as a process of its own, because it changes the variables.
#[test]
fn app() {
    let Ok(case) = std::env::var("KEYS_IN_THE_POOL_APP") else { return };
    register_uri_vfs();
    let (what, mode) = case.split_once(": ").unwrap();
    match what {
        "table" => the_table(mode),
        "rekey" => the_key_changes_while_it_is_open(mode),
        "read" => whoever_only_reads(mode),
        "wrong first" => a_wrong_key_comes_first(mode),
        "words" => the_same_words(mode),
        _ => panic!("{case}"),
    }
}

/// With `flush_ms=0`, nothing is uploaded by itself. So whoever sees the other one's rows shares its state.
fn in_every_mode(what: &str) {
    std::thread::scope(|s| {
        for mode in ["sync=batched&flush_ms=0&write_lease=0", "sync=batched&flush_ms=0&write_lease=1", "sync=strict&shared=1", "sync=strict&shared=1&write_lease=1"] {
            s.spawn(move || {
                let (_, bucket) = small_s3::start();
                let mut app = Command::new(std::env::current_exe().unwrap());
                let case = format!("{what}: {mode}");
                let out = app.args(["--exact", "app", "--nocapture"]).env("KEYS_IN_THE_POOL_APP", &case).envs(bucket).output().unwrap();
                assert!(out.status.success(), "{case}, {}: {}", out.status, String::from_utf8_lossy(&out.stderr));
            });
        }
    });
}

#[test]
fn whoever_can_open_the_writers_key_joins_and_everybody_else_is_refused() {
    in_every_mode("table");
}

#[test]
fn after_a_rekey_the_database_key_decides() {
    in_every_mode("rekey");
}

#[test]
fn nobody_who_only_reads_is_refused() {
    in_every_mode("read");
}

#[test]
fn a_wrong_key_that_came_first_does_not_block_the_right_one() {
    in_every_mode("wrong first");
}

#[test]
fn the_same_words_are_worked_out_once() {
    in_every_mode("words");
}
