//! `ATTACH '/data/import.sqlite3'` and `VACUUM INTO` on a connection to the bucket: the file is on this machine, and the
//! command must not go to the bucket instead, least of all to the database in `LITEBUCKET_PREFIX`. An app's own database
//! still opens by any name.

use std::ffi::{c_char, c_int, c_void, CStr};
use std::path::Path;
use std::process::Command;

use litebucket_cas::S3Config;
use litebucket_vfs::rusqlite::backup::Backup;
use litebucket_vfs::rusqlite::{ffi, Connection, OpenFlags};
use litebucket_vfs::{register_default_vfs, register_uri_vfs, OverlayOptions, OverlaySession, S3SqliteDb, S3VfsOptions};

#[path = "support/small_s3.rs"]
mod small_s3;

/// Runs `app` below as a process of its own, and gives what it said on stderr and the databases that are in the bucket.
fn run(how: &str, command: impl FnOnce(&Path) -> Command) -> (String, Vec<String>, tempfile::TempDir) {
    let (objects, bucket) = small_s3::start();
    let dir = tempfile::tempdir().unwrap();
    let mut command = command(&std::env::current_exe().unwrap());
    if !how.contains("S3_PREFIX") {
        command.env_remove("S3_PREFIX");
    }
    let out = command
        .args(["--exact", "app", "--nocapture"])
        .env_remove("LITEBUCKET_ENCRYPTION_KEY")
        .envs(bucket)
        .env("LOCAL_NAMES_APP", how)
        .current_dir(&dir)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{how}: {said}\n{}", String::from_utf8_lossy(&out.stdout));
    let mut databases: Vec<_> =
        objects.lock().unwrap().keys().filter_map(|key| Some(key.strip_prefix("bucket/")?.split_once("/ltx/")?.0.to_string())).collect();
    databases.dedup();
    (said, databases, dir)
}

fn count(db: &Connection, table: &str) -> i64 {
    db.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row.get(0)).unwrap()
}

/// Nothing is attached, the connection and the open transaction go on, and production keeps its rows.
fn refuses(db: &Connection, sql: &str) {
    let (rows, in_transaction) = (count(db, "main.orders"), !db.is_autocommit());
    let why = db.execute_batch(sql).expect_err(sql).to_string();
    assert!(why.contains("unable to open"), "{sql}: {why}");
    assert_eq!((count(db, "main.orders"), !db.is_autocommit()), (rows, in_transaction), "{sql}");
    assert!(db.execute_batch("DELETE FROM x.orders").is_err(), "{sql} has attached something");
}

#[test]
fn app() {
    let Ok(how) = std::env::var("LOCAL_NAMES_APP") else { return };
    if how == "without addresses" {
        // Our own SQLite reads `file:` even without SQLITE_OPEN_URI. The ones of other hosts don't.
        assert_eq!(unsafe { ffi::sqlite3_config(ffi::SQLITE_CONFIG_URI, 0) }, ffi::SQLITE_OK);
    }
    let dir = std::env::current_dir().unwrap();
    let at = |name: &str| dir.join(name).display().to_string();
    let unix = |path: &str| Connection::open_with_flags_and_vfs(path, OpenFlags::default(), "unix").unwrap();
    let local = |path: &str| {
        let three = "CREATE TABLE orders (id); INSERT INTO orders VALUES (901), (902), (903)";
        unix(path).execute_batch(&format!("PRAGMA journal_mode = WAL; {three}")).unwrap();
    };
    local(&at("import.sqlite3"));
    let attach = format!("ATTACH '{}' AS x", at("import.sqlite3"));
    let vacuum = format!("VACUUM INTO '{}'", at("copy.sqlite3"));
    let five = "CREATE TABLE orders (id); INSERT INTO orders VALUES (1), (2), (3), (4), (5)";
    let open = |path: &str| Connection::open(path).unwrap();
    let as_argument = |path: &str| Connection::open_with_flags_and_vfs(path, OpenFlags::default(), "litebucket").unwrap();
    if how.starts_with("default") {
        register_default_vfs();
    } else {
        register_uri_vfs();
    }
    match how.as_str() {
        "address" => {
            let db = open("file:shop/main?vfs=litebucket");
            db.execute_batch(five).unwrap();
            db.execute_batch("BEGIN; INSERT INTO orders VALUES (6)").unwrap();
            let (file, no_ending) = (at("import.sqlite3"), at("import"));
            for name in [file.as_str(), "./import.sqlite3", "import.sqlite3", "IMPORT.SQLITE3", &no_ending, "../import"] {
                refuses(&db, &format!("ATTACH '{name}' AS x"));
                refuses(&db, &format!("ATTACH 'file:{name}' AS x"));
            }
            refuses(&db, &format!("ATTACH 'file://{file}?mode=rw' AS x"));
            refuses(&db, &format!("ATTACH 'file:{file}?mode=ro' AS x"));
            db.execute_batch("COMMIT").unwrap();
            db.execute_batch(&format!("ATTACH '{}&mode=ro' AS x", documented(&file))).unwrap();
            assert_eq!(count(&db, "x.orders"), 3);
            let why = db.execute_batch("DELETE FROM x.orders").unwrap_err().to_string();
            assert!(why.contains("readonly"), "it was written read-only: {why}");
            db.execute_batch("DETACH x; BEGIN; INSERT INTO orders VALUES (7)").unwrap();
            refuses(&db, &attach);
            db.execute_batch("ROLLBACK; BEGIN").unwrap();
            db.execute_batch("COMMIT").unwrap();
            refuses(&db, &vacuum);

            // With `vfs=unix`, everything of the local file is on this machine, also in one transaction with production.
            db.execute_batch(&format!("ATTACH 'file:{file}?vfs=unix' AS x")).unwrap();
            db.execute_batch("BEGIN; INSERT INTO main.orders SELECT id FROM x.orders; DELETE FROM x.orders; COMMIT").unwrap();
            assert_eq!((count(&db, "main.orders"), count(&db, "x.orders")), (9, 0));
            assert!(dir.join("import.sqlite3-wal").exists());
            db.execute_batch(&format!("DETACH x; VACUUM INTO 'file:{}?vfs=unix'", at("copy.sqlite3"))).unwrap();
            assert_eq!((count(&unix(&at("copy.sqlite3")), "orders"), count(&unix(&file), "orders")), (9, 0));
            for nowhere in [":memory:", ""] {
                db.execute_batch(&format!("ATTACH '{nowhere}' AS x; CREATE TABLE x.t (id); INSERT INTO x.t VALUES (1)")).unwrap();
                assert_eq!(count(&db, "x.t"), 1);
                db.execute_batch("DETACH x").unwrap();
            }
            db.execute_batch("CREATE TEMP TABLE sorted AS SELECT id FROM orders ORDER BY id DESC").unwrap();
            let mut backup = unix(&at("backup.db"));
            Backup::new(&db, &mut backup).unwrap().run_to_completion(100, std::time::Duration::ZERO, None).unwrap();
            assert_eq!(count(&backup, "orders"), 9);

            open(&at("own.db")).execute_batch("CREATE TABLE t (id)").unwrap();
            assert!(dir.join("own.db").exists(), "a connection of its own never was a problem");

            // Another database in the bucket, unless there is a file of that name.
            db.execute_batch("ATTACH 'shop/other' AS x; CREATE TABLE x.t (id); DETACH x; ATTACH 'shop/other' AS x; DETACH x").unwrap();
            open("file:shop/older?vfs=litebucket").execute_batch("CREATE TABLE t (id)").unwrap();
            db.execute_batch("ATTACH 'shop/older' AS x; DETACH x").unwrap();
            std::fs::create_dir("shop").unwrap();
            std::fs::copy("import.sqlite3", "shop/other").unwrap();
            refuses(&db, "ATTACH 'shop/other' AS x");
            db.execute_batch("ATTACH 'file:shop/other?vfs=litebucket' AS x; INSERT INTO x.t VALUES (1); DETACH x").unwrap();
        }
        "what the documents say" => {
            let db = open("file:shop/main?vfs=litebucket");
            db.execute_batch(five).unwrap();
            for name in ["it's 50% #4?.sqlite3", "import", "plain.db", " space.db", "a;b.db"] {
                local(&at(name));
                for path in [at(name), name.to_string(), format!("./{name}")] {
                    let address = documented(&path);
                    db.execute_batch(&format!("ATTACH '{address}' AS x")).unwrap();
                    assert_eq!(count(&db, "x.orders"), 3, "{address}");
                    db.execute_batch(&format!("DETACH x; VACUUM INTO '{}'", documented(&format!("{path}-copy")))).unwrap();
                    assert_eq!(count(&unix(&format!("{path}-copy")), "orders"), 5, "{address}");
                    std::fs::remove_file(format!("{path}-copy")).unwrap();
                }
            }
        }
        // Whoever wrote rows that way up to v0.8.1 has to find them again.
        "where the rows are" => {
            let db = open("file:app/own?vfs=litebucket&prefix=app/own");
            db.execute_batch(five).unwrap();
            let is_set = std::env::var("LITEBUCKET_PREFIX").is_ok();
            local("shop;old");
            local("copy");
            for (name, without, with) in [
                ("litebucket://acme", "litebucket:/acme", "litebucket:/acme"), ("litebucket://acme.db", "litebucket:/acme.db", "shop/main"),
                ("queue.db", "queue.db", "shop/main"), ("/tenants/acme.db?mode=ro", "tenants/acme.db", "shop/main"), ("shop;old", "shop", "shop"),
                ("s3ltx://acme", "s3ltx:/acme", "s3ltx:/acme"), ("copy?sync=strict", "copy", "copy"),
            ] {
                let named = if is_set { with } else { without };
                let there = open(&format!("file:x?vfs=litebucket&prefix={named}"));
                there.execute_batch("CREATE TABLE IF NOT EXISTS theirs (id)").unwrap();
                refuses(&db, &format!("ATTACH '{name}' AS x"));
                let why = last_error();
                assert!(why.contains(&format!("Up to v0.8.1, that was the database {named:?} in the bucket.")), "{name}: {why}");
                assert!(why.ends_with("/docs/ATTACH.md") && !why.contains("file:"), "no address that is put together: {why}");
            }
        }
        "overlays and older states" => {
            let production = open("file:shop/main?vfs=litebucket");
            production.execute_batch(five).unwrap();
            let db = open("file:other/db?vfs=litebucket&prefix=other/db");
            db.execute_batch(five).unwrap();
            let options = OverlayOptions { source: "litebucket://shop/main".into(), ..Default::default() };
            let trial = OverlaySession::create(at("trial.lbo"), options).unwrap().url();
            db.execute("ATTACH ?1 AS x", [trial]).unwrap_or_else(|e| panic!("{e}: {}", last_error()));
            assert_eq!(db.execute("DELETE FROM x.orders", []).unwrap(), 5);
            db.execute_batch("DETACH x").unwrap();
            for name in ["file:app.db?vfs=litebucket&pin_txid=2", "file:app.db?pin_txid=2", "app.db?pin_txid=2"] {
                db.execute_batch(&format!("ATTACH '{name}' AS x")).unwrap();
                assert_eq!(count(&db, "x.orders"), 5, "{name}");
                assert!(db.execute_batch("DELETE FROM x.orders").unwrap_err().to_string().contains("readonly"), "{name}");
                db.execute_batch("DETACH x").unwrap();
            }
            assert_eq!(count(&production, "orders"), 5);
        }
        "spellings" => {
            let db = open("file:shop/main?vfs=litebucket");
            db.execute_batch(five).unwrap();
            let mut hit = Vec::new();
            for spelling in SPELLINGS {
                let name = spelling.replace("{d}", dir.to_str().unwrap()).replace("{t}", dir.to_str().unwrap().trim_start_matches('/'));
                let name = name.replace("{b}", dir.file_name().unwrap().to_str().unwrap());
                let name = name.replace("{long}", &"n".repeat(200)).replace("{verylong}", &"n".repeat(5000));
                let mut read = false;
                if db.execute("ATTACH ?1 AS x", [&name]).is_ok() {
                    read = db.query_row("SELECT count(*) FROM x.orders", [], |row| row.get(0)) == Ok(5);
                    let _ = db.execute_batch("DELETE FROM x.orders");
                    db.execute_batch("DETACH x").unwrap();
                }
                if read || count(&db, "main.orders") != 5 {
                    hit.push(spelling);
                    db.execute_batch("DELETE FROM orders; INSERT INTO orders VALUES (1), (2), (3), (4), (5)").unwrap();
                }
            }
            assert!(hit.is_empty(), "{} names hit production: {hit:#?}", hit.len());
        }
        "without addresses" => {
            let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
            let db = Connection::open_with_flags_and_vfs("shop/main", flags, "litebucket").unwrap();
            db.execute_batch(five).unwrap();
            refuses(&db, &format!("ATTACH 'file:{}?vfs=unix' AS x", at("import.sqlite3")));
            db.execute_batch("ATTACH 'file:shop/queue?vfs=litebucket' AS x; CREATE TABLE x.t (id); DETACH x").unwrap();
            db.execute_batch("ATTACH 'x?vfs=litebucket&prefix=shop/other' AS x; CREATE TABLE x.t (id); DETACH x").unwrap();
            // An app's own database opens as before, whatever is behind the `?`.
            let own = Connection::open_with_flags_and_vfs(at("app.db") + "?vfs=unix", flags, "litebucket").unwrap();
            assert_eq!(count(&own, "orders"), 5);
        }
        "own names, no variable" => {
            for name in ["x.db", "backups/x.sqlite3", "/shop/one", "./storage/two", "shop/three", "file:four.db?_fk=1"] {
                let db = as_argument(name);
                db.execute_batch(five).unwrap();
                refuses(&db, &attach);
                refuses(&db, &vacuum);
                assert_eq!(count(&as_argument(name), "orders"), 5, "{name}");
            }
        }
        "default, no variable" => {
            open("app.db").execute_batch(five).unwrap();
            open("queue.db").execute_batch("CREATE TABLE jobs (id)").unwrap();
            let db = open("app.db");
            refuses(&db, &attach);
            refuses(&db, "ATTACH 'queue.db' AS x");
            db.execute_batch("ATTACH 'file:queue.db?vfs=litebucket' AS x; INSERT INTO x.jobs VALUES (1)").unwrap();
            assert_eq!(count(&open("queue.db"), "jobs"), 1);
            // No database can have these names. The app hears why, as before.
            for (name, wrong) in [("../x.db", "\"../x.db\": '..' traversal is forbidden"), ("a%b.db", "\"a%b.db\": forbidden character")] {
                assert!(Connection::open(name).is_err(), "{name}");
                assert!(last_error().contains(wrong) && !last_error().contains("ATTACH"), "{}", last_error());
            }
        }
        "default" => {
            let db = open("app.db");
            db.execute_batch(five).unwrap();
            for own in ["app.db", "./app.db", &at("app.db"), "file:app.db", "app.db?mode=ro", "file:app.db?immutable=1", "file:shop/main?vfs=litebucket"] {
                assert_eq!(count(&open(own), "orders"), 5, "{own}");
            }
            refuses(&db, &attach);
            refuses(&db, "ATTACH 'app.db' AS x");
            #[cfg(unix)]
            {
                let child = unsafe { libc::fork() };
                if child == 0 {
                    let right = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        // An inherited connection fails in everything else anyway.
                        let why = db.execute_batch(&attach).expect_err(&attach).to_string();
                        assert!(why.contains("unable to open"), "{why}");
                        assert_eq!(count(&open("app.db"), "orders"), 5);
                        let memory = open(":memory:");
                        memory.execute_batch(five).unwrap();
                        refuses(&memory, &attach);
                    }));
                    unsafe { libc::_exit(right.is_err().into()) };
                }
                let mut status = 0;
                assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
                assert_eq!(status, 0, "the forked child");
            }
            assert_eq!(count(&db, "orders"), 5);
        }
        "default, with a mistake in the variable" => {
            for name in ["app.db", "../app.db", "file:app.db?vfs=litebucket"] {
                assert!(Connection::open(name).is_err(), "{name}");
                let why = last_error();
                assert!(why.contains("\"shop/main?sync=strict\": forbidden character") && !why.contains("vfs=unix"), "{why}");
            }
        }
        "by variable" | "by variable, S3_PREFIX" => {
            let db = open("file:app.db?vfs=litebucket");
            db.execute_batch(five).unwrap();
            // Without a sign of the bucket, `queue.db` is a file. With one, it is the app's own database, and nobody means that.
            for (path, name) in [("queue.db", "queue.db"), ("./it''s.db", "it's.db")] {
                refuses(&db, &format!("ATTACH 'file:{path}?vfs=litebucket' AS x"));
                refuses(&db, &format!("VACUUM INTO 'file:{path}?vfs=litebucket'"));
                let why = last_error();
                let variable = if how.contains("S3_PREFIX") { "S3_PREFIX" } else { "LITEBUCKET_PREFIX" };
                assert!(why.contains(&format!("because {variable} is set, it doesn't say which")) && why.contains("the database \"shop/main\""), "{why}");
                // As the documents say: each database by its name.
                let [itself, production] = [name, "shop/main"].map(|name| format!("file:{0}?vfs=litebucket&prefix={0}", name.replace('\'', "''")));
                db.execute_batch(&format!("ATTACH '{itself}' AS x; CREATE TABLE x.jobs (id); INSERT INTO x.jobs VALUES (1); DETACH x")).unwrap();
                db.execute_batch(&format!("ATTACH '{itself}' AS x")).unwrap();
                assert_eq!(count(&db, "x.jobs"), 1, "{itself}");
                db.execute_batch(&format!("DETACH x; ATTACH '{production}' AS x")).unwrap();
                assert_eq!(count(&db, "x.orders"), 5, "{production}");
                db.execute_batch("DETACH x").unwrap();
            }
            // No database can have this name, so it is the variable's.
            refuses(&db, "ATTACH 'file:../b.db?vfs=litebucket' AS x");
            // An overlay doesn't look at the variable, so its name means what it says.
            let overlay = at("queue.lbo");
            db.execute_batch(&format!("ATTACH 'file:queue.db?vfs=litebucket&overlay={overlay}&overlay_create=1' AS x; DELETE FROM x.jobs")).unwrap();
            assert_eq!((count(&db, "x.jobs"), count(&open("file:x.db?vfs=litebucket&prefix=queue.db"), "jobs")), (0, 1));
        }
        "the variable names a file" => {
            let db = open("file:app.db?vfs=litebucket");
            db.execute_batch(five).unwrap();
            db.execute_batch("ATTACH 'file:app.db?vfs=litebucket' AS x").unwrap();
            assert_eq!(count(&db, "x.orders"), 5);
            db.execute_batch("DETACH x").unwrap();
            refuses(&db, "ATTACH 'app.db' AS x");
        }
        "a VFS on top of ours" => {
            // As APSW and SQLite's own multiplexor do, it hands us a copy of the name, which is gone afterwards.
            unsafe extern "C" fn open_copy(
                _: *mut ffi::sqlite3_vfs, name: *const c_char, file: *mut ffi::sqlite3_file, flags: c_int, out: *mut c_int,
            ) -> c_int {
                unsafe {
                    let ours = ffi::sqlite3_vfs_find(c"litebucket".as_ptr());
                    if name.is_null() || flags & ffi::SQLITE_OPEN_MAIN_DB == 0 {
                        return (*ours).xOpen.unwrap()(ours, name, file, flags, out);
                    }
                    let mut copy = CStr::from_ptr(name).to_bytes().to_vec();
                    copy.extend([0; 4]);
                    let opened = (*ours).xOpen.unwrap()(ours, copy.as_ptr().cast(), file, flags & !ffi::SQLITE_OPEN_URI, out);
                    copy.fill(b'!');
                    opened
                }
            }
            let ours = unsafe { *ffi::sqlite3_vfs_find(c"litebucket".as_ptr()) };
            let copies = ffi::sqlite3_vfs { zName: c"copies".as_ptr(), pNext: std::ptr::null_mut(), xOpen: Some(open_copy), ..ours };
            assert_eq!(unsafe { ffi::sqlite3_vfs_register(Box::leak(Box::new(copies)), 0) }, ffi::SQLITE_OK);
            for own in ["shop/main", "app.db", "/data/app.sqlite3", "./app.db", "file:app.db"] {
                let db = Connection::open_with_flags_and_vfs(own, OpenFlags::default(), "copies").unwrap();
                db.execute_batch(&format!("DROP TABLE IF EXISTS orders; {five}")).unwrap_or_else(|e| panic!("{own}: {e}"));
                refuses(&db, &attach);
                refuses(&db, "ATTACH 'app.db' AS x");
                db.execute_batch(&format!("ATTACH '{}' AS x", documented(&at("import.sqlite3")))).unwrap();
            }
            let top = ffi::sqlite3_vfs { zName: c"logged".as_ptr(), pNext: std::ptr::null_mut(), ..ours };
            assert_eq!(unsafe { ffi::sqlite3_vfs_register(Box::leak(Box::new(top)), 0) }, ffi::SQLITE_OK);
            let db = open("file:shop/main?vfs=logged");
            for own in ["file:shop/main?vfs=logged&prefix=shop/main", "file:own.db?vfs=logged"] {
                assert_eq!(count(&open(own), "orders"), 5, "{own}");
            }
            refuses(&db, &attach);
            refuses(&db, "ATTACH 'file:queue.db?vfs=logged' AS x");
            refuses(&db, "ATTACH 'file:shop/other?VFS=unix' AS x");
            db.execute_batch("ATTACH 'file:shop/other?vfs=logged' AS x; CREATE TABLE x.t (id); DETACH x").unwrap();
        }
        "nobody tells whose file it is" => {
            // SQLite up to 3.15 doesn't, and perhaps one of the future. This VFS on top of ours keeps it to itself.
            unsafe extern "C" fn open_main(
                _: *mut ffi::sqlite3_vfs, name: *const c_char, file: *mut ffi::sqlite3_file, flags: c_int, out: *mut c_int,
            ) -> c_int {
                unsafe extern "C" fn say_nothing(_: *mut ffi::sqlite3_file, _: c_int, _: *mut c_void) -> c_int {
                    ffi::SQLITE_NOTFOUND
                }
                unsafe {
                    let ours = ffi::sqlite3_vfs_find(c"litebucket".as_ptr());
                    let opened = (*ours).xOpen.unwrap()(ours, name, file, flags, out);
                    if opened == ffi::SQLITE_OK && flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
                        (*file).pMethods = Box::leak(Box::new(ffi::sqlite3_io_methods { xFileControl: Some(say_nothing), ..*(*file).pMethods }));
                    }
                    opened
                }
            }
            let ours = unsafe { *ffi::sqlite3_vfs_find(c"litebucket".as_ptr()) };
            let silent = ffi::sqlite3_vfs { zName: c"silent".as_ptr(), pNext: std::ptr::null_mut(), xOpen: Some(open_main), ..ours };
            assert_eq!(unsafe { ffi::sqlite3_vfs_register(Box::leak(Box::new(silent)), 0) }, ffi::SQLITE_OK);
            for own in ["file:shop/main?vfs=silent", "file:app.db?vfs=silent", "file:/data/app.sqlite3?vfs=silent"] {
                open(own).execute_batch(&format!("DROP TABLE IF EXISTS orders; {five}")).unwrap_or_else(|e| panic!("{own}: {e}"));
                assert_eq!(count(&open(own), "orders"), 5, "{own}");
            }
        }
        // While one connection hears that it may not attach `queue.db`, another one opens it as its own, and gets the same file.
        "a shared cache, two attach at once" => {
            let production = open("file:shop/main?vfs=litebucket&prefix=shop/main");
            production.execute_batch(five).unwrap();
            let connect = || open("file:shop/own?vfs=litebucket&prefix=shop/own&cache=shared");
            connect().execute_batch("CREATE TABLE t (id)").unwrap();
            let done = std::sync::atomic::AtomicBool::new(false);
            std::thread::scope(|threads| {
                threads.spawn(|| {
                    let reads = connect();
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        count(&reads, "t");
                    }
                });
                for _ in 0..40 {
                    let at_once = std::sync::Barrier::new(2);
                    let attach = || {
                        let db = connect();
                        at_once.wait();
                        db.execute_batch("ATTACH 'file:import.sqlite3?cache=shared' AS x; DELETE FROM x.orders").is_err()
                    };
                    let refused = std::thread::scope(|two| [two.spawn(attach), two.spawn(attach)].map(|one| one.join().unwrap()));
                    let rows = count(&production, "orders");
                    done.store(refused != [true; 2] || rows != 5, std::sync::atomic::Ordering::Relaxed);
                    assert_eq!((refused, rows), ([true; 2], 5));
                }
                done.store(true, std::sync::atomic::Ordering::Relaxed);
            });
        }
        // One of them asked SQLite about the connection of another one, and then both waited for each other for good.
        "default, a shared cache, many attach" => {
            assert_eq!(unsafe { ffi::sqlite3_enable_shared_cache(1) }, ffi::SQLITE_OK);
            let end = std::time::Instant::now() + std::time::Duration::from_secs(8);
            let (tell, told) = std::sync::mpsc::channel();
            for _ in 0..4 {
                let tell = tell.clone();
                std::thread::spawn(move || {
                    while std::time::Instant::now() < end {
                        let db = open(":memory:");
                        for _ in 0..20 {
                            assert!(db.execute_batch("ATTACH 'import.sqlite3' AS x").is_err());
                        }
                        tell.send(()).unwrap();
                    }
                });
            }
            drop(tell);
            loop {
                match told.recv_timeout(std::time::Duration::from_secs(10)) {
                    Ok(()) => {}
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    Err(e) => {
                        eprintln!("every thread stands still: {e}");
                        std::process::exit(1);
                    }
                }
            }
            assert!(std::time::Instant::now() >= end, "a thread has ended too early");
        }
        "default, a shared cache, two threads" => {
            assert_eq!(unsafe { ffi::sqlite3_enable_shared_cache(1) }, ffi::SQLITE_OK);
            open("queue.db").execute_batch(five).unwrap();
            let end = std::time::Instant::now() + std::time::Duration::from_secs(6);
            let attached = std::thread::spawn(move || {
                while std::time::Instant::now() < end {
                    let _ = Connection::open(":memory:").unwrap().execute_batch("ATTACH 'queue.db' AS x");
                    // Both need the same locks. Without a pause, this thread gets them again and again, and on a busy machine the other one opened its database only 4 times in 6 s.
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            });
            // SQLite itself can empty the list of tables that both threads share: an ordinary opening sets it up under SQLite's lock, ATTACH
            // doesn't (`sqlite3SchemaGet` in `attachFunc`, 3.54.1). That's rare, it also happens if nothing is refused and with a local file, and
            // the next opening is right again. So these two errors are none of ours. After a refusal, it would be "unable to open".
            let (mut opened, mut emptied) = (0, 0);
            while std::time::Instant::now() < end {
                match open("queue.db").query_row("SELECT count(*) FROM orders", [], |row| row.get::<_, i64>(0)) {
                    Ok(rows) => assert_eq!(rows, 5, "after {opened} times"),
                    Err(e) if ["no such table: orders", "SQL logic error"].iter().any(|own| e.to_string().starts_with(own)) => emptied += 1,
                    Err(e) => panic!("after {opened} times: {e}"),
                }
                opened += 1;
            }
            attached.join().unwrap();
            assert!(opened > 10 && emptied <= 1 + opened / 100, "{emptied} of {opened}");
        }
        "a shared cache" => {
            let flags = OpenFlags::default() | OpenFlags::SQLITE_OPEN_SHARED_CACHE;
            // In the address, with a flag for the connection, and for the whole process.
            for way in 0..3 {
                if way == 2 {
                    assert_eq!(unsafe { ffi::sqlite3_enable_shared_cache(1) }, ffi::SQLITE_OK);
                }
                let connect = |name: &str| match way {
                    0 => open(&format!("{name}&cache=shared")),
                    1 => Connection::open_with_flags(name, flags).unwrap(),
                    _ => open(name),
                };
                let own = "file:app.db?vfs=litebucket";
                let db = connect(own);
                db.execute_batch(&format!("DROP TABLE IF EXISTS orders; {five}")).unwrap();
                let other = connect("file:shop/other?vfs=litebucket");
                other.execute_batch("CREATE TABLE IF NOT EXISTS orders (id)").unwrap();
                for name in ["file:./app.db?cache=shared", "./app.db", "import.sqlite3", "file:queue.db?vfs=litebucket&cache=shared"] {
                    refuses(&other, &format!("ATTACH '{name}' AS x"));
                    refuses(&db, &format!("ATTACH '{name}' AS x"));
                }
                assert_eq!(count(&connect(own), "orders"), 5, "{way}");
                // SQLite finds this very name among its open files, and gives the connection that one without asking us to open it.
                // If the app has a lock on it, that counts for both, so ATTACH works and may read. But it can't change anything.
                let the_open_one = if way == 0 { "file:app.db?cache=shared" } else { "app.db" };
                for app_does in ["SELECT 1", "BEGIN; SELECT count(*) FROM orders", "PRAGMA locking_mode = EXCLUSIVE; UPDATE orders SET id = id"] {
                    for part in app_does.split("; ") {
                        db.prepare(part).unwrap().query([]).unwrap().next().unwrap();
                    }
                    if other.execute_batch(&format!("ATTACH '{the_open_one}' AS x")).is_ok() {
                        assert!(other.execute_batch("DELETE FROM x.orders").is_err(), "{way}, {app_does}");
                    }
                    let _ = db.execute_batch("COMMIT");
                    let _ = other.execute_batch("DETACH x");
                    assert_eq!(count(&db, "orders"), 5, "{way}, {app_does}");
                    db.execute_batch("INSERT INTO orders VALUES (6); DELETE FROM orders WHERE id = 6").unwrap();
                }
                db.execute_batch("PRAGMA locking_mode = NORMAL").unwrap();
                assert_eq!(count(&db, "orders"), 5, "{way}");
            }
            // The second database under a name has a mark at the end of its name, and the message doesn't show it.
            let db = open("file:import.sqlite3?vfs=litebucket&prefix=shop/other&cache=shared");
            db.execute_batch("INSERT INTO orders VALUES (1)").unwrap();
            refuses(&db, "ATTACH 'file:import.sqlite3?cache=shared' AS x");
            assert!(last_error().contains(r#"didn't open "import.sqlite3" for"#), "{}", last_error());
            db.execute_batch(&format!("ATTACH '{}' AS x", documented("import.sqlite3"))).unwrap();
            assert_eq!(count(&db, "x.orders"), 3, "{}", last_error());
        }
        "default, and :memory: comes first" => {
            let db = open(":memory:");
            db.execute_batch(five).unwrap();
            refuses(&db, &attach);
            open("app.db").execute_batch(five).unwrap();
        }
        "default, and it is opened in Rust" => {
            let db = S3SqliteDb::open(S3Config::from_env().unwrap(), S3VfsOptions::new("shop/main")).unwrap();
            db.conn().execute_batch(five).unwrap();
            refuses(db.conn(), &attach);
            refuses(db.conn(), &vacuum);
        }
        how => panic!("{how}"),
    }
    litebucket_vfs::flush_all_open_dbs();
}

fn last_error() -> String {
    litebucket_vfs::last_vfs_error().unwrap()
}

/// A local file, as docs/ATTACH.md says.
fn documented(path: &str) -> String {
    format!("file:{}?vfs=unix", path.replace('%', "%25").replace('?', "%3F").replace('#', "%23").replace('\'', "''"))
}

/// Names that somebody could write for a local file, right and wrong. `{d}`: the folder, `{b}`: its last part.
const SPELLINGS: [&str; 170] = [
    // plain
    "{d}/import.sqlite3", "./import.sqlite3", "import.sqlite3", "IMPORT.SQLITE3", "import.DB", "../{b}/import.sqlite3",
    "{d}/import", "./import", "../{b}/import", "~/import", "~/import.sqlite3", "{d}/../{b}/import.sqlite3",
    "//{t}/import.sqlite3", "{d}//import", "{d}/./import.sqlite3", ".//import.sqlite3", "/import.sqlite3",
    "data/import.sqlite3", "{d}/data/import", "{d}/link.sqlite3", "./link", "link.sqlite3", "{d}/ünï", "ünï.sqlite3",
    "{d}/ab'c.sqlite3", "/", ".", "..", "./", "{d}/50%.sqlite3", "{d}/a#b.sqlite3", "{d}/import.sqlite3/",
    // other endings, relative
    "import", "data/import", "import.db3", "import.s3db", "import.sl3", "import.sqlite3-old", "import.sqlite3.bak",
    "import.dat", "backup-2026-12-27", "ünï", "link", "{d}/import.db3", "./import.dat",
    // spaces and other characters around it
    "import.sqlite3 ", "{d}/import.sqlite3 ", " import.sqlite3", " {d}/import", " {d}/import.sqlite3", " ./import",
    "import.sqlite3/", "import.sqlite3/.",
    // a ? or ; in a plain name
    "{d}/import.sqlite3?vfs=unix", "import.sqlite3?vfs=unix", "./import?vfs=unix", "{d}/import?vfs=unix",
    "{d}/import.sqlite3?mode=ro", "{d}/import.sqlite3?mode=ro&vfs=unix", "{d}/import.sqlite3?",
    "{d}/import.sqlite3?x=1", "./import.sqlite3?timeout=5000", "{d}/what?.sqlite3", "./a?b", "{d}/a;b.sqlite3",
    "./a;b.sqlite3", "a;b.sqlite3", "./import;v2", "{d}/import.sqlite3;v2", "import.sqlite3;",
    // file: URIs without a sign
    "file:{d}/import.sqlite3", "file://{d}/import.sqlite3", "file://localhost{d}/import.sqlite3",
    "file:import.sqlite3", "file:./import.sqlite3", "file:./import", "file:{d}/import", "file:%2E/import",
    "file:import%2Esqlite3", "file:%2Ftmp%2Fimport", "file:{d}/import.sqlite3?mode=ro",
    "file:{d}/import.sqlite3?mode=rw", "file:{d}/import.sqlite3?mode=rwc", "file:{d}/import.sqlite3?cache=shared",
    "file:{d}/import.sqlite3?cache=private", "file:{d}/import.sqlite3?immutable=1", "file:{d}/import.sqlite3?nolock=1",
    "file:{d}/import.sqlite3?psow=0", "file:{d}/import.sqlite3?modeof=/tmp", "file:{d}/import.sqlite3?",
    "file:{d}/import.sqlite3?&", "file:{d}/import.sqlite3#x", "file:{d}/import.sqlite3?mode=ro#x",
    "file:{d}/import.sqlite3?mode=memory", "file:{d}/import.sqlite3?mode=ro&mode=ro",
    // file: URIs with a parameter that is neither SQLite's nor LiteBucket's
    "file:{d}/import.sqlite3?8_3_names=1", "file:{d}/import.sqlite3?Mode=ro", "file:{d}/import.sqlite3?timeout=5000",
    "file:{d}/import.sqlite3?_busy_timeout=5000", "file:{d}/import.sqlite3?busy_timeout=5000",
    "file:{d}/import.sqlite3?_journal_mode=WAL", "file:{d}/import.sqlite3?journal_mode=WAL",
    "file:{d}/import.sqlite3?_pragma=foreign_keys(1)", "file:{d}/import.sqlite3?_fk=1",
    "file:{d}/import.sqlite3?key=abc", "file:{d}/import.sqlite3?uri=true", "file:{d}/import.sqlite3?readonly",
    "file:{d}/import.sqlite3?mode=ro&x", "file:./import?_fk=1", "file:import.sqlite3?connection_limit=1",
    "file:{d}/import;v2.sqlite3", "file:./a;b.sqlite3", "file:{d}/import.sqlite3?mode=ro;cache=shared",
    // another VFS, right and wrong
    "file:{d}/import.sqlite3?vfs=unix", "file:import.sqlite3?vfs=unix", "file:./import?vfs=unix",
    "file:{d}/import.sqlite3?vfs=unix&mode=ro", "file:{d}/import.sqlite3?vfs=unix-excl",
    "file:{d}/import.sqlite3?vfs=UNIX", "file:{d}/import.sqlite3?vfs=", "file:{d}/import.sqlite3?vfs=win32",
    "FILE:{d}/import.sqlite3", "FILE:{d}/import.sqlite3?vfs=unix", "File:./import?vfs=unix",
    " file:{d}/import.sqlite3?vfs=unix", "file :{d}/import.sqlite3?vfs=unix", "sqlite:{d}/import.sqlite3",
    "sqlite://{d}/import.sqlite3?vfs=unix", "sqlite:///import.sqlite3",
    // Windows spellings
    "C:\\data\\import.sqlite3", "C:/data/import", "c:import", "\\\\srv\\x\\import", "data\\import", ".\\import",
    "C:/data/import.sqlite3?vfs=win32", "file:///C:/data/import",
    // long, and in memory
    "{d}/{long}.sqlite3", "{d}/{verylong}.sqlite3", "{long}", ":memory:", "", ":MEMORY:", "file::memory:",
    "file::memory:?cache=shared", ":temp:.sqlite3",
    // more of them
    "file:{d}/import.sqlite3?VFS=unix", "File:{d}/import.sqlite3?vfs=unix", "file://{d}/import.sqlite3?vfs=unix", "{d}/IMPORT.SQLITE3",
    "{d}/copy.db", "file:{d}/import.sqlite3?mode=ro&vfs=unix", "file:?mode=memory", "file:?x=1", "file:?vfs=unix", "file:?vfs=unix&mode=memory",
    "./import?Vfs=unix", "{d}/import.sqlite3?VFS=litebucket", "file:{d}/import.sqlite3?prefix=", "file:{d}/import.sqlite3?at=5",
    "file:{d}/import.sqlite3?sync=strict", "./import;prefix",
    // SQLite cuts these off at # or ?, with the vfs=unix after it
    "file:./Kunde #4/import.sqlite3?vfs=unix", "file:./what?/import.sqlite3?vfs=unix", "file:{d}/import.sqlite3#1?vfs=unix",
    "file:{d}/import.sqlite3#1", "file:{d}/import.sqlite3%3Fvfs=unix", "file:{d}/100%/import.sqlite3?vfs=unix", "a#b.sqlite3", "import;v2",
];

fn lines<'a>(said: &'a str, with: &str) -> Vec<&'a str> {
    said.lines().filter(|line| line.starts_with("[litebucket] ") && line.contains(with)).collect()
}

/// `litebucket run` sets LITEBUCKET_PREFIX itself, so there a `DELETE` meant for the file emptied production.
#[test]
fn a_local_file_stays_local_under_litebucket_run() {
    let (said, databases, dir) = run("address", |app| {
        let mut run = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        run.args(["run", "--"]).arg(app).env("DATABASE_URL", "litebucket://shop/main").env_remove("LITEBUCKET_PREFIX");
        run
    });
    assert_eq!(databases, ["shop/main", "shop/older", "shop/other"], "no local file is among them");
    let file = dir.path().canonicalize().unwrap().join("import.sqlite3").display().to_string();
    let about_it = lines(&said, &format!("didn't open \"{file}\" for ATTACH or VACUUM INTO: it looks like a file on this machine"));
    assert_eq!(about_it.len(), 1, "once a minute, although it was tried several times: {said}");
    assert!(about_it[0].contains("that was the database \"shop/main\" in the bucket"), "{}", about_it[0]);
    assert!(lines(&said, "\"shop/other\" is a new database in the bucket").len() == 1 && !said.contains("shop/older"), "{said}");
}

fn with_variable(app: &Path) -> Command {
    let mut app = Command::new(app);
    app.env("LITEBUCKET_PREFIX", "shop/main");
    app
}

fn without_variable(app: &Path) -> Command {
    let mut app = Command::new(app);
    app.env_remove("LITEBUCKET_PREFIX");
    app
}

#[test]
fn no_spelling_of_a_local_file_reaches_production() {
    let (said, databases, _dir) = run("spellings", with_variable);
    let ending = |name: &&String| [".db", ".sqlite", ".sqlite3"].iter().any(|end| name.to_ascii_lowercase().trim_end().ends_with(end));
    assert_eq!(databases.iter().find(ending), None, "a local file is in the bucket: {said}");
}

#[test]
fn what_the_documents_say_works() {
    let (_, databases, _dir) = run("what the documents say", with_variable);
    assert_eq!(databases, ["shop/main"]);
}

#[test]
fn the_message_names_the_database_that_it_was_until_now() {
    for with in [without_variable, with_variable] {
        run("where the rows are", with);
    }
}

/// An overlay never writes to the database that it is a copy of, and an older state can only be read.
#[test]
fn overlays_and_older_states_can_be_attached() {
    let (said, databases, _dir) = run("overlays and older states", with_variable);
    assert_eq!(databases, ["other/db", "shop/main"]);
    assert!(lines(&said, "didn't open").is_empty(), "{said}");
}

/// Then SQLite passes all of `file:...?vfs=unix` on as a name, and the message must not recommend what is there already.
#[test]
fn a_connection_that_reads_no_addresses_gets_a_message_of_its_own() {
    let (said, databases, _dir) = run("without addresses", with_variable);
    // `file:shop/queue` isn't what was meant. But it has always been like that, and there may be databases with such names.
    assert_eq!(databases, ["file:shop/queue", "shop/main", "shop/other"]);
    let unread = lines(&said, "opened without SQLITE_OPEN_URI");
    assert!(unread.len() == 1 && unread[0].contains("looks like a file"), "{said}");
    assert_eq!(lines(&said, "is a new database in the bucket, \"file:shop/queue\".").len(), 1, "{said}");
}

/// Only `ATTACH` and `VACUUM INTO` need a sign of the bucket.
#[test]
fn an_app_opens_its_own_database_by_any_name() {
    let (_, databases, _dir) = run("own names, no variable", without_variable);
    assert_eq!(databases, ["backups/x.sqlite3", "four.db", "shop/one", "shop/three", "storage/two", "x.db"]);
    let (_, databases, _dir) = run("default, no variable", without_variable);
    assert_eq!(databases, ["app.db", "queue.db"]);
}

/// If SQLite has read `vfs=logged`, that one has led to us.
#[test]
fn an_app_opens_its_own_database_as_before_if_a_variable_is_set() {
    for how in ["default", "default, and :memory: comes first", "default, and it is opened in Rust"] {
        let (said, databases, dir) = run(how, with_variable);
        assert_eq!(databases, ["shop/main"], "{how}: {said}");
        assert!(!dir.path().join("app.db").exists(), "{how}");
    }
}

/// `file:queue.db?vfs=litebucket` is the database in the variable, and a `DELETE` there emptied it.
#[test]
fn attach_with_our_vfs_names_both_databases_that_it_can_mean() {
    for (how, variable) in [("by variable", "LITEBUCKET_PREFIX"), ("by variable, S3_PREFIX", "S3_PREFIX")] {
        let (said, databases, _dir) = run(how, |app| {
            let mut app = without_variable(app);
            app.env(variable, "shop/main");
            app
        });
        assert_eq!(databases, ["it's.db", "queue.db", "shop/main"], "{how}: {said}");
        assert!(lines(&said, "is a new database in the bucket").is_empty(), "with `prefix=`, it is clear: {said}");
    }
    let (said, databases, _dir) = run("the variable names a file", |app| {
        let mut app = without_variable(app);
        app.env("LITEBUCKET_PREFIX", "app.db");
        app
    });
    assert_eq!(databases, ["app.db"], "{said}");
}

/// Whoever is told to write a local file there gets an empty one, and the app's rows are out of sight.
#[test]
fn a_mistake_in_the_variable_is_named() {
    let (_, databases, _dir) = run("default, with a mistake in the variable", |app| {
        let mut app = without_variable(app);
        app.env("LITEBUCKET_PREFIX", "shop/main?sync=strict");
        app
    });
    assert!(databases.is_empty(), "{databases:?}");
}

#[test]
fn a_vfs_on_top_of_ours_opens_the_apps_databases() {
    let (said, databases, _dir) = run("a VFS on top of ours", with_variable);
    assert_eq!(databases, ["shop/main", "shop/other"], "{said}");
}

/// Then `ATTACH` isn't refused either, as before.
#[test]
fn an_app_opens_its_own_database_even_if_nobody_tells_whose_file_it_is() {
    let (said, databases, _dir) = run("nobody tells whose file it is", with_variable);
    assert_eq!(databases, ["shop/main"], "{said}");
}

/// SQLite can give the connection a file that is open already, without asking us. So whose file it is has to be asked for each use.
#[test]
fn with_a_shared_cache_attach_empties_nothing_by_any_name() {
    let (said, databases, _dir) = run("a shared cache", with_variable);
    assert_eq!(databases, ["shop/main", "shop/other"], "{said}");
}

#[test]
fn with_a_shared_cache_an_app_opens_its_own_database_while_another_connection_may_not_attach_it() {
    run("default, a shared cache, two threads", with_variable);
}

#[test]
fn with_a_shared_cache_nobody_gets_what_another_connection_has_been_refused() {
    run("a shared cache, two attach at once", with_variable);
}

#[test]
fn with_a_shared_cache_no_thread_waits_for_another_one_for_good() {
    run("default, a shared cache, many attach", with_variable);
}
