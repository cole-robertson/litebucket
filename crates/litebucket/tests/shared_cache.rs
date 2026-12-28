//! With `cache=shared` in the address, SQLite asks only for the full name of a database, and takes two with the same name for one.
//! So only connections to the same database may get the same one from us.
#![cfg(unix)]

use std::ffi::{CStr, c_char, c_int};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Barrier, Mutex};

use litebucket_vfs::register_uri_vfs;
use litebucket_vfs::rusqlite::{Connection, OpenFlags, ffi};

#[path = "support/small_s3.rs"]
mod small_s3;

fn open(address: &str) -> Connection {
    Connection::open(address).unwrap()
}

/// SQLite doesn't tell us about this way to turn the shared cache on.
fn open_with_the_flag(address: &str) -> Connection {
    Connection::open_with_flags(address, OpenFlags::default() | OpenFlags::SQLITE_OPEN_SHARED_CACHE).unwrap()
}

fn rows(db: &Connection, table: &str) -> Vec<String> {
    let mut rows = db.prepare(&format!("SELECT name FROM {table} ORDER BY 1")).unwrap();
    rows.query_map([], |row| row.get(0)).unwrap().map(Result::unwrap).collect()
}

fn full_name(db: &Connection) -> String {
    db.query_row("PRAGMA database_list", [], |row| row.get(2)).unwrap()
}

/// Only then they see what isn't committed yet.
fn assert_all_share_one_cache(all: &[Connection]) {
    let before = rows(&all[0], "t").len();
    all[0].execute_batch("BEGIN; INSERT INTO t VALUES ('not committed')").unwrap();
    for (n, other) in all.iter().enumerate().skip(1) {
        other.execute_batch("PRAGMA read_uncommitted = 1").unwrap();
        assert_eq!(rows(other, "t").len(), before + 1, "{n}");
    }
    all[0].execute_batch("ROLLBACK").unwrap();
}

/// Two customers under one name.
fn two_customers() {
    let address = |customer: &str| format!("file:main?vfs=litebucket&cache=shared&sync=strict&prefix=shop/{customer}");
    let (a, b) = (open(&address("a")), open(&address("b")));
    for (db, name) in [(&a, "a"), (&b, "b")] {
        db.execute_batch(&format!("CREATE TABLE t (name); INSERT INTO t VALUES ('{name}')")).unwrap();
    }
    assert_eq!((rows(&a, "t"), rows(&b, "t")), (vec!["a".into()], vec!["b".into()]));
    a.execute_batch(&format!("ATTACH '{}' AS other", address("b"))).unwrap();
    assert_eq!(rows(&a, "other.t"), ["b"]);
    // Next to the first database under this name, and next to the second one, which has a mark itself.
    for (live, customer) in [(&a, "a"), (&b, "b")] {
        let old = open(&(address(customer) + "&pin_txid=1"));
        assert!(old.execute_batch("INSERT INTO t VALUES ('into an old state')").is_err(), "{customer}");
        assert_eq!((rows(&old, "t"), rows(live, "t")), (vec![], vec![customer.to_string()]));
    }

    // `xOpen` refuses these. SQLite has to ask it, although the name before the parameters is open.
    let bare = "file:shop/a?vfs=litebucket&cache=shared";
    let keep = open(bare);
    for wrong in ["&prefix=shop/b&prefix=shop/b", "&prefix=../b", "&at=-1h", "&pin_txid=x", "&bucket=other"] {
        assert!(Connection::open(format!("{bare}{wrong}")).is_err(), "{wrong}");
        assert!(litebucket_vfs::last_vfs_error().is_some(), "{wrong}");
    }
    // Whoever means the same database shares it, as with any other file of SQLite's, also by the longer name.
    let longer = format!("file:{}?vfs=litebucket&cache=shared", full_name(&keep));
    assert_all_share_one_cache(&[keep, open(&format!("{bare}&ram_cache_mb=8&refresh_ms=5&x=1&shared=1")), open(&longer)]);
    let with_its_mark = address("b").replace("file:main?", &format!("file:{}?", full_name(&b)));
    assert!(with_its_mark.contains("main;open="), "{with_its_mark}");
    // The name of one database, with the address of another one: the address counts.
    let of_another = address("a").replace("file:main?", &format!("file:{}?", full_name(&b)));
    assert_eq!(rows(&open(&of_another), "t"), ["a"], "{of_another}");
    assert_all_share_one_cache(&[b, open(&address("b")), open(&with_its_mark)]);

    // One connection makes an overlay, and others open it, whatever else they say about it.
    let dir = tempfile::tempdir().unwrap();
    let (file, folder) = (dir.path().join("x.db"), dir.path().display());
    open(file.to_str().unwrap()).execute_batch("CREATE TABLE t (name); INSERT INTO t VALUES ('x')").unwrap();
    let overlay = |more: &str| format!("file:local?vfs=litebucket&cache=shared&overlay={folder}/{more}");
    let maker = open(&overlay(&format!("x.lbo&overlay_create=1&base={}", file.display())));
    maker.execute_batch("INSERT INTO t VALUES ('y')").unwrap();
    let another = open(&overlay(&format!("y.lbo&overlay_create=1&base={}", file.display())));
    let another_way = format!("../{}/x.lbo", dir.path().file_name().unwrap().display());
    for same in ["x.lbo", "x.lbo&overlay_create=1", "x.lbo&refresh_ms=5", &another_way] {
        assert_eq!(rows(&open(&overlay(same)), "t"), ["x", "y"], "{same}");
    }
    assert_eq!(rows(&another, "t"), ["x"]);
    assert!(Connection::open(overlay("x.lbo&prefix=shop/a")).is_err(), "this overlay isn't on top of that database");
    assert_eq!(rows(&open_with_the_flag(&overlay("x.lbo").replace("cache=shared&", "")), "t"), ["x", "y"]);
}

/// The first database under a name keeps the name as it is, so also connections with the flag share it. With the flag alone, or with
/// two databases, that is not repaired.
fn without_it_in_the_address() {
    let address = "file:main?vfs=litebucket&prefix=shop/a&sync=strict";
    let shared = open(&format!("{address}&cache=shared"));
    shared.execute_batch("CREATE TABLE t (name); INSERT INTO t VALUES ('a')").unwrap();
    let all = [shared, open_with_the_flag(address), open(&format!("{address}&cache=shared"))];
    assert_all_share_one_cache(&all);
    for more in ["", "&cache=private", "&cache=shared"] {
        let db = open(&format!("{address}{more}"));
        assert_eq!((full_name(&db), rows(&db, "t")), ("main".into(), vec!["a".into()]), "{more}");
    }
    let another = open("file:main?vfs=litebucket&prefix=shop/b&sync=strict&cache=shared");
    let name = full_name(&another);
    assert!(name.starts_with("main;open=") && name.len() == "main;open=".len() + 16, "{name}");
    // The customer's key belongs to the address, unlike the key itself.
    assert!(full_name(&open(&format!("{address}&cache=shared&tenant_key_id=c"))).starts_with("main;open="));
    assert_eq!(full_name(&open("file:main?vfs=litebucket&prefix=shop/b&sync=strict&cache=private")), "main");
    // NOT repaired, as it always was: this is the database of `shop/a`.
    assert_eq!(rows(&open_with_the_flag("file:main?vfs=litebucket&prefix=shop/b&sync=strict"), "t"), ["a"]);

    // An old state never keeps the name, also if it comes first: the live database comes later.
    let live = "file:shop/d?vfs=litebucket&sync=strict";
    open(live).execute_batch("CREATE TABLE t (name)").unwrap();
    let old_state = open(&format!("{live}&cache=shared&pin_txid=1"));
    let live = open_with_the_flag(live);
    live.execute_batch("INSERT INTO t VALUES ('new')").unwrap();
    assert_eq!((rows(&old_state, "t").len(), rows(&live, "t").len()), (0, 1));

    let too_long = format!("file:{}?vfs=litebucket&cache=shared&prefix=shop/", "x".repeat(1010));
    assert!(Connection::open(format!("{too_long}a")).is_ok());
    assert!(Connection::open(format!("{too_long}b")).is_err(), "no room for the mark");
}

/// Two databases take turns under one name, and each time all connections are closed in between, or only one with the flag stays.
fn one_after_the_other() {
    for (n, order) in [["a", "b"], ["b", "a"]].iter().enumerate() {
        for a_flag_stays in [false, true] {
            let name = format!("turn{n}{a_flag_stays}");
            let address = |customer: &str| format!("file:{name}?vfs=litebucket&sync=strict&prefix={name}/{customer}");
            let shared = |customer: &str| open(&(address(customer) + "&cache=shared"));
            shared(order[0]).execute_batch(&format!("CREATE TABLE t (name); INSERT INTO t VALUES ('{}')", order[0])).unwrap();
            let stays = a_flag_stays.then(|| open_with_the_flag(&address(order[0])));
            shared(order[1]).execute_batch(&format!("CREATE TABLE t (name); INSERT INTO t VALUES ('{}')", order[1])).unwrap();
            for _ in 0..3 {
                for (customer, keeps_the_name) in [(order[1], false), (order[0], true)] {
                    let db = shared(customer);
                    assert_eq!((rows(&db, "t"), full_name(&db) == name), (vec![customer.to_string()], keeps_the_name), "{name}");
                }
            }
            if let Some(stays) = stays {
                assert_all_share_one_cache(&[stays, shared(order[0])]);
            }
        }
    }
}

/// The first shared caches of a process, all in the same moment. Then four customers, two of them batched.
fn all_at_once() {
    let go = Barrier::new(8);
    let all: Vec<_> = std::thread::scope(|s| {
        let one = || {
            go.wait();
            open("file:shop/0?vfs=litebucket&cache=shared&sync=strict")
        };
        let threads: Vec<_> = (0..8).map(|_| s.spawn(one)).collect();
        threads.into_iter().map(|thread| thread.join().unwrap()).collect()
    });
    assert_all_share_one_cache(&all);
    // Two databases under one new name: exactly one of them is the first.
    for n in 0..40 {
        let (go, done) = (Barrier::new(2), Barrier::new(2));
        let one = |customer: &str| {
            go.wait();
            let db = open(&format!("file:new{n}?vfs=litebucket&cache=shared&prefix=shop/{customer}"));
            done.wait();
            assert_eq!(rows(&db, "t"), [format!("shop/{customer}")]);
            full_name(&db) == format!("new{n}")
        };
        let first = std::thread::scope(|s| [s.spawn(|| one("0")), s.spawn(|| one("1"))].map(|thread| thread.join().unwrap()));
        assert!(first[0] != first[1], "new{n}: {first:?}");
    }
    let both = [1, 2].map(|_| Barrier::new(8));
    std::thread::scope(|s| {
        for n in 0..8 {
            let both = &both;
            s.spawn(move || {
                let (customer, mode) = (n / 2, if n < 4 { "strict" } else { "batched" });
                both[0].wait();
                let db = open(&format!("file:main?vfs=litebucket&cache=shared&prefix=shop/{customer}&sync={mode}"));
                both[1].wait();
                assert_eq!(rows(&db, "t"), [format!("shop/{customer}")]);
            });
        }
    });
}

/// The same address, but the variables say something else now.
fn variables_that_change() {
    let set = |name: &str, value: &str| unsafe { std::env::set_var(name, value) }; // there is no other thread
    let same = "file:app.db?vfs=litebucket&cache=shared&sync=strict";
    let disk = |bucket: &str| {
        let var = |name: &str| std::env::var(name).unwrap();
        let (endpoint, id, secret) = (var("AWS_ENDPOINT_URL"), var("AWS_ACCESS_KEY_ID"), var("AWS_SECRET_ACCESS_KEY"));
        let keys = format!(r#""access_key_id": "{id}", "access_key_secret": "{secret}""#);
        format!(r#"[{{"disk": "s3", "is_default": true, "bucket": "{bucket}", "endpoint": "{endpoint}", {keys}}}]"#)
    };
    let (_, elsewhere) = small_s3::start();
    let changes = [
        ("LITEBUCKET_PREFIX", "shop/a".into()),
        ("LITEBUCKET_PREFIX", "shop/b".into()),
        elsewhere[0].clone(),
        ("LITEBUCKET_BUCKET", "another".into()),
        ("LITEBUCKET_ENCRYPTION_KEY", "5a".repeat(32)),
        ("LITEBUCKET_BUCKET", "with-a-key".into()),
        ("LARAVEL_CLOUD_DISK_CONFIG", disk("cloud-one")),
        ("LARAVEL_CLOUD_DISK_CONFIG", disk("cloud-two")),
    ];
    let _customers = changes.map(|(name, value)| {
        if name == "LARAVEL_CLOUD_DISK_CONFIG" {
            // Laravel Cloud sets only this one.
            let others = std::env::vars().filter(|(name, _)| ["LITEBUCKET_", "AWS_"].iter().any(|start| name.starts_with(start)));
            others.collect::<Vec<_>>().iter().for_each(|(name, _)| unsafe { std::env::remove_var(name) });
        }
        set(name, &value);
        if name == "LITEBUCKET_ENCRYPTION_KEY" {
            // NOT repaired, as it always was: the database of the step before is still open, and nobody asks for its key.
            assert_eq!(rows(&open(same), "t"), ["another"]);
            return None;
        }
        let db = open(same);
        db.execute_batch(&format!("CREATE TABLE t (name); INSERT INTO t VALUES ('{value}')")).unwrap();
        assert_eq!((rows(&db, "t"), full_name(&db)), (vec![value.clone()], full_name(&open(same))));
        Some(db)
    });
    // A forked child has a list of its own. If the parent has the first file under a name open, SQLite gives the child that one, and
    // we refuse it, as we always did. What gets a mark, the child opens itself.
    let address = |name: &str, customer: &str| format!("file:{name}?vfs=litebucket&cache=shared&sync=strict&prefix=shop/{customer}");
    let write = |db: &Connection, customer: &str| db.execute_batch(&format!("CREATE TABLE t (name); INSERT INTO t VALUES ('{customer}')")).unwrap();
    let _open = ["x", "y"].map(|customer| {
        let db = open(&address("held", customer));
        write(&db, customer);
        db
    });
    let _open_too = ["x", "y"].map(|customer| open(&address("held-too", customer)));
    let closed = open(&address("closed", "x"));
    assert_eq!((rows(&closed, "t"), full_name(&closed)), (vec!["x".into()], "closed".into()));
    drop(closed);
    let child = unsafe { libc::fork() };
    if child == 0 {
        let right = std::panic::catch_unwind(|| {
            let read = |name: &str, customer: &str| {
                let db = open(&address(name, customer));
                let row = db.query_row("SELECT name FROM t", [], |row| row.get::<_, String>(0));
                row.ok().map(|row| (row, full_name(&db) == name))
            };
            assert_eq!(read("closed", "y"), Some(("y".into(), true)), "the first one in this process");
            assert_eq!(read("closed", "x"), Some(("x".into(), false)));
            assert_eq!(read("held", "y"), None, "the parent's file, with the rows of x");
            assert_eq!(read("held", "x"), Some(("x".into(), false)));
            assert_eq!(read("held-too", "x"), None, "the parent's file");
            assert_eq!(read("held-too", "y"), Some(("y".into(), false)), "the parent has a file with a mark for this one, too");
        });
        unsafe { libc::_exit(if right.is_ok() { 0 } else { 1 }) };
    }
    let mut status = 0;
    assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
    assert_eq!(status, 0, "the forked child");
}

/// A thread of the parent has the database's lock while it forks. In the child, nobody will ever give it back.
fn forked_while_the_lock_is_held() {
    let address = |mode: &str| format!("file:shop/a?vfs=litebucket&cache=shared&sync={mode}");
    let parent = open(&address("batched"));
    parent.execute_batch("CREATE TABLE t (x)").unwrap();
    let stop = AtomicBool::new(false);
    let ends: Vec<c_int> = std::thread::scope(|s| {
        // Whoever asks for the numbers takes the lock for a moment. With two of them, that's nearly always.
        (0..2).for_each(|_| _ = s.spawn(|| while !stop.load(Ordering::Relaxed) { litebucket_vfs::all_open_dbs_stats(); }));
        let ends = (0..40).map(|_| {
            let child = unsafe { libc::fork() };
            if child == 0 {
                unsafe { libc::alarm(10) };
                let read = Connection::open(address("strict")).and_then(|db| db.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0)));
                unsafe { libc::_exit(read.is_ok().into()) };
            }
            let mut end = 0;
            assert_eq!(unsafe { libc::waitpid(child, &mut end, 0) }, child);
            end
        });
        let ends = ends.take_while(|end| *end == 0).collect();
        stop.store(true, Ordering::Relaxed);
        ends
    });
    // It gets its parent's file, so it has to be refused, but at once.
    assert_eq!(ends.len(), 40, "a child that reads, or waits until the alarm ends it");
}

/// The first connection isn't strict, and the process dies right after the second one has said OK. Neither is refused.
fn killed_after_a_strict_commit(says_strict: &str) {
    if !says_strict.contains("strict") {
        unsafe { std::env::set_var("LITEBUCKET_SYNC_MODE", "strict") }; // there is no other thread
    }
    let open = |more: &str| open(&format!("file:shop/main?vfs=litebucket&cache=shared&flush_ms=600000{more}"));
    let batched = open("&sync=batched");
    batched.execute_batch("CREATE TABLE t (name); INSERT INTO t VALUES ('batched before')").unwrap();
    let strict = open(&format!("{says_strict}&write_lease=1"));
    batched.execute_batch("INSERT INTO t VALUES ('batched after')").unwrap();
    strict.execute_batch("INSERT INTO t VALUES ('strict')").unwrap();
    unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
}

/// What lies behind the copy of a name. It ends with the page, and the next page can't be read.
static BEHIND: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// A VFS on top of ours may hand us a copy of the name, without the parameters.
unsafe extern "C" fn hands_us_a_copy(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, room: c_int, out: *mut c_char) -> c_int {
    unsafe {
        let copy = [CStr::from_ptr(name).to_bytes_with_nul(), &BEHIND.lock().unwrap()].concat();
        let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
        let end = copy.len().next_multiple_of(page);
        let (all, private) = (libc::PROT_READ | libc::PROT_WRITE, libc::MAP_PRIVATE | libc::MAP_ANON);
        let pages = libc::mmap(std::ptr::null_mut(), end + page, all, private, -1, 0).cast::<u8>();
        assert_eq!(libc::mprotect(pages.add(end).cast(), page, libc::PROT_NONE), 0);
        let at = pages.add(end - copy.len());
        at.copy_from_nonoverlapping(copy.as_ptr(), copy.len());
        let ours = ffi::sqlite3_vfs_find(c"litebucket".as_ptr());
        (*ours).xFullPathname.unwrap()(vfs, at.cast(), room, out)
    }
}

/// `cache=shared` isn't found then, as it always was, but we never read on through memory that isn't ours.
fn a_copy_of_the_name() {
    unsafe {
        let mut vfs = *ffi::sqlite3_vfs_find(c"litebucket".as_ptr());
        vfs.zName = c"on-top".as_ptr();
        vfs.pNext = std::ptr::null_mut();
        vfs.xFullPathname = Some(hands_us_a_copy);
        assert_eq!(ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 0), ffi::SQLITE_OK);
    }
    // Another database is the first one, so whatever is found behind the name gets a mark.
    open("file:main?vfs=litebucket&cache=shared&prefix=shop/first");
    let address = "file:main?vfs=on-top&cache=shared&sync=strict&prefix=shop/a";
    open(address).execute_batch("CREATE TABLE t (name); INSERT INTO t VALUES ('a')").unwrap();
    let name_with = |behind: &[u8]| {
        *BEHIND.lock().unwrap() = behind.to_vec();
        let db = open(address);
        assert_eq!(rows(&db, "t"), ["a"]);
        full_name(&db)
    };
    let nothing: [&[u8]; 3] = [b"", b"\0", b"prefix\0a\0\0"];
    let not_text: [&[u8]; 5] = [b"\x01", b"\xff", b"5\0y\0prefix\0a\0cache\0shared\0\0", b"x\0\x07\0prefix\0a\0cache\0shared\0\0", b"prefix\0a\0cache\0shared\0\x7f"];
    let breaks_off: [&[u8]; 4] = [b"prefix\0a\0cache", b"prefix\0a\0cache\0", b"prefix\0a\0cache\0shared", b"prefix\0a\0cache\0shared\0"];
    let too_long = [b"prefix\0a\0cache\0shared\0x\0", &[b'x'; 4096][..], b"\0\0"].concat();
    for behind in nothing.iter().chain(&not_text).chain(&breaks_off).chain(&[&too_long[..]]) {
        assert_eq!(name_with(behind), "main", "{:?}", behind.escape_ascii().to_string());
    }
    // Nobody can tell these from what SQLite puts there. The second one goes on in the next page.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    for more in [0, page - 16] {
        let name = name_with(&[b"prefix\0a\0cache\0shared\0\0", &vec![0; more][..]].concat());
        assert!(name.starts_with("main;open="), "{more}: {name}");
    }
}

/// Two databases under one name, one of them with a mark in its name. SQLite calls their journals after it, and the file that ties their
/// commit together. Another process is faster than the commit, in one of them.
fn a_commit_over_two_of_them() {
    let address = |db: &str| format!("file:{}?vfs=litebucket&cache=shared&sync=strict&write_lease=0&prefix=shop/{db}", &db[..1]);
    let sum = |db: &Connection, schema: &str| {
        let check: String = db.query_row(&format!("PRAGMA {schema}.integrity_check"), [], |row| row.get(0)).unwrap();
        let sum = format!("SELECT count(*), total(length(name)) FROM {schema}.t WHERE name <> 'faster'");
        (check, db.query_row(&sum, [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?))).unwrap())
    };
    for (n, (turned, refused, locking)) in [false, true].into_iter().flat_map(|t| [0, 1].map(|r| (t, r))).flat_map(|(t, r)| ["NORMAL", "EXCLUSIVE"].map(|l| (t, r, l))).enumerate() {
        let what = format!("turned {turned}, {refused} refused, {locking}");
        let mut names = [format!("{n}a"), format!("{n}b")];
        let mut both = names.clone().map(|name| open(&address(&name)));
        for db in &both {
            let many = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 200) INSERT INTO t SELECT printf('%0500d', x) FROM c";
            db.execute_batch(&format!("CREATE TABLE t (name); {many}")).unwrap();
        }
        if turned {
            names.reverse();
            both.reverse();
        }
        let db = &both[0];
        db.execute_batch(&format!("ATTACH '{}' AS o; PRAGMA locking_mode = {locking}; PRAGMA main.cache_size = 8; PRAGMA o.cache_size = 8", address(&names[1]))).unwrap();
        let marked = |schema: i64| db.query_row("SELECT file LIKE '%;open=%' FROM pragma_database_list WHERE seq = ?1", [schema], |row| row.get::<_, bool>(0)).unwrap();
        assert_eq!((marked(0), marked(2)), (turned, !turned), "{what}");
        let before = sum(db, "main");
        let grows = "SET name = name || printf('%0300d', rowid)";
        db.execute_batch(&format!("BEGIN IMMEDIATE; UPDATE main.t {grows}; UPDATE o.t {grows}")).unwrap();
        let mut faster = Command::new(std::env::current_exe().unwrap());
        faster.args(["--exact", "app"]).env("SHARED_CACHE_APP", format!("faster {}", names[refused]));
        assert!(faster.output().unwrap().status.success(), "{what}");
        assert!(db.execute_batch("COMMIT").is_err(), "{what}");
        assert_eq!(db.is_autocommit(), refused == 1, "{what}: only if a part is saved, the transaction is over");
        if refused == 0 {
            db.execute_batch("ROLLBACK").unwrap();
        }
        let saved = ("ok".to_string(), (200, 200.0 * 800.0));
        let want = [if refused == 1 { saved } else { before.clone() }, before];
        assert_eq!([sum(db, "main"), sum(db, "o")], want, "{what}: what the connection sees");
        // The database that wasn't refused goes on.
        let other = ["o", "main"][refused];
        db.execute_batch(&format!("INSERT INTO {other}.t VALUES ('later')")).unwrap_or_else(|e| panic!("{what}: {e}"));
        db.execute_batch(&format!("DELETE FROM {other}.t WHERE name = 'later'")).unwrap();
        drop(both);
        let there = names.map(|name| sum(&open(&address(&name).replace("cache=shared", "cache=private")), "main"));
        assert_eq!(there, want, "{what}: what is in the bucket");
    }
}

/// Each case is a process of its own.
#[test]
fn app() {
    let Ok(case) = std::env::var("SHARED_CACHE_APP") else { return };
    register_uri_vfs();
    match case.as_str() {
        "two customers" => two_customers(),
        "not in the address" => without_it_in_the_address(),
        "all at once" => all_at_once(),
        "one after the other" => one_after_the_other(),
        "variables" => variables_that_change(),
        "forked" => forked_while_the_lock_is_held(),
        killed if killed.starts_with("killed") => killed_after_a_strict_commit(&killed["killed".len()..]),
        "a copy" => a_copy_of_the_name(),
        "a commit over two" => a_commit_over_two_of_them(),
        faster if faster.starts_with("faster ") => {
            let db = &faster["faster ".len()..];
            open(&format!("file:x?vfs=litebucket&sync=strict&write_lease=0&prefix=shop/{db}")).execute_batch("INSERT INTO t VALUES ('faster')").unwrap();
        }
        "make four" => (0..4).for_each(|n| {
            let db = open(&format!("file:shop/{n}?vfs=litebucket&sync=strict"));
            db.execute_batch(&format!("CREATE TABLE t (name); INSERT INTO t VALUES ('shop/{n}')")).unwrap();
        }),
        "read" => assert_eq!(rows(&open("file:shop/main?vfs=litebucket"), "t"), ["batched after", "batched before", "strict"]),
        _ => panic!("{case}"),
    }
}

/// Runs the cases one after the other, with one bucket.
fn run(cases: &[&str]) -> Vec<Output> {
    let (_, bucket) = small_s3::start();
    let run = |case: &&str| {
        let mut app = Command::new(std::env::current_exe().unwrap());
        app.args(["--exact", "app", "--nocapture"]).env("SHARED_CACHE_APP", case).envs(bucket.iter().cloned());
        app.output().unwrap()
    };
    cases.iter().map(run).collect()
}

fn succeeds(cases: &[&str]) {
    for (case, out) in cases.iter().zip(run(cases)) {
        let said = [&out.stdout[..], &out.stderr].concat();
        assert!(out.status.success(), "{case}, {}: {}", out.status, String::from_utf8_lossy(&said));
    }
}

#[test]
fn two_customers_never_share_a_cache() {
    succeeds(&["two customers"]);
}

#[test]
fn the_first_database_under_a_name_keeps_it_and_shares_it_with_the_flag() {
    succeeds(&["not in the address"]);
}

#[test]
fn a_name_stays_with_the_first_database_after_it_is_closed() {
    succeeds(&["one after the other"]);
}

#[test]
fn a_vfs_on_top_of_ours_can_hand_us_a_copy_of_the_name() {
    succeeds(&["a copy"]);
}

#[test]
fn a_commit_over_two_databases_under_one_name_that_fails_halfway() {
    succeeds(&["a commit over two"]);
}

#[test]
fn the_same_address_can_mean_another_database_after_a_variable_changes() {
    succeeds(&["variables"]);
}

#[test]
fn the_first_shared_caches_can_come_all_at_once() {
    std::thread::scope(|s| (0..5).for_each(|_| _ = s.spawn(|| succeeds(&["make four", "all at once"]))));
}

#[test]
fn a_strict_commit_is_in_the_bucket_although_the_cache_is_a_batched_one() {
    use std::os::unix::process::ExitStatusExt;
    // The last two take it from LITEBUCKET_SYNC_MODE.
    for killed in ["killed&sync=strict", "killed&sync_mode=strict", "killed&sync=", "killed"] {
        let out = run(&[killed, "read"]);
        assert_eq!(out[0].status.signal(), Some(libc::SIGKILL), "{killed}: {}", String::from_utf8_lossy(&out[0].stderr));
        assert!(out[1].status.success(), "{killed}: {}", String::from_utf8_lossy(&out[1].stdout));
    }
}

#[test]
fn a_forked_child_never_waits_for_a_lock_of_its_parent() {
    succeeds(&["forked"]);
}
