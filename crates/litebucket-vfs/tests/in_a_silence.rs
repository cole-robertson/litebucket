//! What an app hears while its bucket is silent, or refuses one database and serves the others. One question finds out, and until the bucket
//! answers again, nobody waits for minutes any more. A `COMMIT` that has sent nothing yet gives up. Then it's clear that nothing of it is saved.

use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use litebucket_vfs::last_vfs_error;
use rusqlite::{Connection, ErrorCode};
use silent_server::*;

#[allow(dead_code)]
#[path = "common/silent_server.rs"]
mod silent_server;

const AT_ONCE: Duration = Duration::from_millis(250);

fn took<T>(what: impl FnOnce() -> T) -> (Duration, T) {
    let began = Instant::now();
    let is = what();
    (began.elapsed(), is)
}

/// For those with many databases. Together, they would need more open files than some machines allow.
fn one_at_a_time() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn until(most: Duration, what: &str, mut is_so: impl FnMut() -> bool) {
    let began = Instant::now();
    while !is_so() {
        assert!(began.elapsed() < most, "{what}: not after {most:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The Ruby gem's way: a commit says OK from memory, and a moment later it's uploaded. That upload gets no answer, and the next `COMMIT` stands in
/// line behind it. It has sent nothing yet, so it says no. What said OK before is saved once the bucket is back, and nothing holds up the next one.
/// With a lease of 60 s it's the same, although that one lasts longer than the silence.
#[test]
fn a_commit_that_has_sent_nothing_gives_up() {
    std::thread::scope(|threads| {
        for ttl in [TTL, 60_000] {
            threads.spawn(move || gives_up_with_a_lease_of(ttl));
        }
    });
}

fn gives_up_with_a_lease_of(ttl: i64) {
    // Otherwise, the next `COMMIT` could be the first to send something.
    // With a lease that lasts, there's also one that only waits for its upload.
    let names = if ttl > TTL { &["app/db", "quiet/db"][..] } else { &["app/db"] };
    let (server, mut dbs) = uploads_in_a_silence(names, ttl);
    let (db, mut c) = dbs.remove(0);
    let insert = |c: &Connection, id: i64| took(|| c.execute_batch(&format!("INSERT INTO t VALUES ({id})")));
    let (began, mut there) = (Instant::now(), vec![1, 2]);
    let (waited, no) = loop {
        let id = there.len() as i64 + 1;
        let (waited, said) = insert(&c, id);
        assert!(waited < Duration::from_millis(12_500), "{ttl}: {waited:?}, {said:?}");
        match said {
            Ok(()) => there.push(id),
            Err(no) => break (waited, no),
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(no.sqlite_error_code(), Some(ErrorCode::SystemIoFailure), "{ttl}: {no}");
    assert!(last_vfs_error().is_some_and(|error| !error.contains("may have arrived")), "{ttl}: nothing of it was sent, and it says {:?}", last_vfs_error());
    // SQLite has ended the transaction by itself. So Rails can't roll back, and closes the connection.
    let (closed, _) = took(|| drop(std::mem::replace(&mut c, db.open_pooled_conn().unwrap())));
    assert!(closed < Duration::from_secs(1), "{ttl}: closing took {closed:?}");
    let (read, rows) = took(|| c.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap());
    assert!(read < AT_ONCE && rows == there.len() as i64, "{ttl}: {rows} rows after {read:?}");
    c.execute_batch("PRAGMA busy_timeout = 0").unwrap();
    // Until the uploads that went out into the silence have given up. After that, the background sends nothing any more, although a lease of 60 s
    // still lasts.
    std::thread::sleep(Duration::from_secs(36).saturating_sub(began.elapsed()));
    let (still, said) = insert(&c, 999);
    assert!(still < Duration::from_secs(1) && said.is_err(), "{ttl}: {still:?}, {said:?}");
    server.silent.store(false, SeqCst);
    let mut longest = Duration::ZERO;
    until(Duration::from_secs(10), "the next commit", || {
        let (waited, is) = insert(&c, 1_000);
        longest = longest.max(waited);
        is.is_ok()
    });
    println!("TOOK {ttl}: {waited:?} in the silence, {longest:?} after it, {} said OK", there.len());
    assert!(longest < Duration::from_secs(7), "{ttl}: after the silence, one still waited for {longest:?}");
    for (quiet, _) in &dbs {
        let (saved, _) = took(|| quiet.flush().unwrap());
        assert!(saved < Duration::from_secs(7), "{ttl}: the one that has only waited took {saved:?}");
    }
    db.flush().unwrap();
    there.push(1_000);
    let other = server.beside().open_strict("app/db", false);
    let ids: Vec<i64> = other.conn().prepare("SELECT id FROM t ORDER BY id").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(ids, there, "{ttl}");
}

/// S3 can slow down the requests for one database and serve all others. That one gives up, once after a few seconds and then at once. The healthy one
/// writes so rarely that nobody has heard anything for a while, and each of its commits uploads itself. None of them may fail because of the other one.
/// (With two seconds in between, somebody would always just have heard something.) A key that only sees its own folder gets a "no" for everything else,
/// and without the write lease, a database looks at nothing by itself. So there, nobody else can say that the bucket is well.
#[test]
fn a_database_that_hangs_fails_no_commit_of_a_healthy_one() {
    std::thread::scope(|threads| {
        for sees_only_its_own in [false, true] {
            threads.spawn(move || hangs_beside_a_healthy_one(sees_only_its_own));
        }
    });
}

fn hangs_beside_a_healthy_one(sees_only_its_own: bool) {
    let (server, mut dbs) = uploads_in_a_silence(&["hangs/db"], 60_000);
    let (_hangs, hangs) = dbs.remove(0);
    *server.only.lock().unwrap() = "hangs/".into();
    server.sees_only_its_own.store(sees_only_its_own, SeqCst);
    let fine = server.open_quiet_ttl("fine/db", if sees_only_its_own { 0 } else { 60_000 });
    fine.conn().execute_batch("CREATE TABLE t(id)").unwrap();
    fine.flush().unwrap();
    for i in 0..5 {
        // Its pages stand in line behind that upload.
        let (waited, said) = took(|| hangs.execute_batch(&format!("CREATE TABLE more{i}(id)")));
        let most = Duration::from_secs(if i == 0 { 12 } else { 4 }); // it would be 6 s each time
        assert!(said.is_err() && waited < most, "{sees_only_its_own}, {i}: {waited:?}, {said:?}");
        // So many pages that it uploads them itself.
        let uploads = server.uploads.load(SeqCst);
        let (waited, said) = took(|| fine.conn().execute_batch("INSERT INTO t VALUES (randomblob(400000))"));
        assert!(said.is_ok() && waited < Duration::from_secs(4), "{sees_only_its_own}, {i}: {waited:?}, {said:?}, {:?}", last_vfs_error());
        assert!(server.uploads.load(SeqCst) > uploads, "it waits in memory, so this shows nothing");
        std::thread::sleep(Duration::from_millis(2_500));
    }
    server.silent.store(false, SeqCst);
    until(Duration::from_secs(15), "the other one is served again", || hangs.execute_batch("CREATE TABLE more(id)").is_ok());
}

/// Then nobody would try again after it. So this close waits, as before.
#[test]
fn closing_without_a_background_uploader_waits_until_everything_is_saved() {
    let server = Server::start();
    let db = server.open_quiet("app/db");
    let c = db.open_pooled_conn().unwrap();
    c.execute_batch("CREATE TABLE t(id); INSERT INTO t VALUES (1)").unwrap();
    std::thread::sleep(Duration::from_millis(4_100)); // now it asks for the lease first, and that is tried four times
    server.silent.store(true, SeqCst);
    std::thread::scope(|threads| {
        threads.spawn(|| {
            std::thread::sleep(Duration::from_secs(8)); // whoever gives up does so after 6
            server.silent.store(false, SeqCst);
        });
        drop(c);
    });
    let other = server.beside().open_strict("app/db", false);
    assert_eq!(other.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
}

/// Whoever closes a database gives its lease back. After 3 s without an answer, it's over anyway.
#[test]
fn giving_the_lease_back_does_not_wait_for_a_silent_bucket() {
    let server = Server::start();
    let [first, second, asks] = ["first/db", "second/db", "asks/db"].map(|name| server.open(name));
    asks.release_write_lease();
    server.silent.store(true, SeqCst);
    let (waited, ()) = took(|| first.release_write_lease());
    assert!(waited < Duration::from_millis(3_700), "{waited:?}");
    begin(asks.conn()).unwrap_err(); // and now it's known
    let (waited, ()) = took(|| second.release_write_lease());
    assert!(waited < AT_ONCE, "{waited:?}");
}

fn begin(c: &Connection) -> rusqlite::Result<()> {
    c.execute_batch("BEGIN IMMEDIATE")?;
    c.execute_batch("ROLLBACK")
}

/// S3 refuses one database and serves all others. This process has never written to one of those before, so it has to ask for the lease there. Its
/// key may see the whole bucket, or only the folders of its own databases.
#[test]
fn a_first_write_beside_a_refused_database_works() {
    std::thread::scope(|threads| {
        for (silent, sees_only_its_own) in [(false, false), (false, true), (true, false), (true, true)] {
            threads.spawn(move || {
                let server = Server::start();
                server.sees_only_its_own.store(sees_only_its_own, SeqCst);
                drop(server.open("first/db"));
                // Nothing about this one or any other tells the process that the bucket answers.
                let (hot, first) = (server.open("hot/db"), server.open_quiet("first/db"));
                *server.only.lock().unwrap() = "hot".into();
                server.silent.store(silent, SeqCst);
                server.fails.store(if silent { 0 } else { 503 }, SeqCst);
                let began = Instant::now();
                while began.elapsed() < Duration::from_secs(16) {
                    let _ = begin(hot.conn());
                    std::thread::sleep(Duration::from_millis(100));
                }
                assert_eq!(begin(hot.conn()).unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseLocked));
                first.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                begin(first.conn()).unwrap();
            });
        }
    });
}

/// Each has asked for itself and got a 503. Then all of them are served again, or only one.
#[test]
fn whoever_is_served_again_writes_soon() {
    let _one = one_at_a_time();
    std::thread::scope(|threads| {
        for all in [true, false] {
            threads.spawn(move || {
                let server = Server::start();
                let mut dbs: Vec<_> = (0..30).map(|i| server.open(&format!("q{i}/db"))).collect();
                let back = server.open("back/db");
                back.release_write_lease();
                dbs.iter().for_each(|db| db.release_write_lease());
                server.fails.store(503, SeqCst);
                server.delay_ms.store(20, SeqCst);
                std::thread::scope(|threads| {
                    for db in dbs.iter_mut() {
                        threads.spawn(move || begin(db.conn()).unwrap_err());
                    }
                });
                begin(back.conn()).unwrap_err();
                std::thread::sleep(Duration::from_secs(2));
                let began = Instant::now();
                if all {
                    // One after the other, 30 questions of 200 ms would take six seconds.
                    server.delay_ms.store(200, SeqCst);
                    server.fails.store(0, SeqCst);
                    std::thread::scope(|threads| {
                        for db in dbs.iter_mut() {
                            threads.spawn(move || until(Duration::from_millis(4_500), "the first write", || begin(db.conn()).is_ok()));
                        }
                    });
                } else {
                    *server.only.lock().unwrap() = "q".into();
                    until(Duration::from_secs(8), "the only one that is served", || begin(back.conn()).is_ok());
                }
                println!("TOOK {:?} until {} could write", began.elapsed(), if all { "all of them" } else { "the one" });
            });
        }
    });
}

/// The bucket answers, but not for this database, and the process has no other one. Whoever wants to write there finds out once.
#[test]
fn a_database_that_is_refused_holds_up_one_write() {
    let server = Server::start();
    let db = server.open("app/db");
    db.release_write_lease();
    *server.only.lock().unwrap() = "app".into();
    server.silent.store(true, SeqCst);
    let (began, mut long) = (Instant::now(), Vec::new());
    while began.elapsed() < Duration::from_secs(12) {
        let (waited, _) = took(|| begin(db.conn()));
        long.extend((waited > Duration::from_secs(1)).then_some(waited));
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(long.len(), 1, "{long:?}");
}

/// The answers come after 3.5 s. That's too slow for a lease of 4 s, and doesn't matter to one of 60 s.
#[test]
fn a_short_lease_does_not_shut_out_a_long_one() {
    let server = Server::start();
    let (short, long) = (server.open("short/db"), server.open_ttl("long/db", 60_000));
    [&short, &long].iter().for_each(|db| db.release_write_lease());
    server.delay_ms.store(3_500, SeqCst);
    let ends = std::sync::atomic::AtomicBool::new(false);
    let c = short.open_pooled_conn().unwrap();
    std::thread::scope(|threads| {
        threads.spawn(|| {
            let (c, began) = (c, Instant::now());
            while !ends.load(SeqCst) && began.elapsed() < Duration::from_secs(60) { // or a red test would never end
                let _ = begin(&c);
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        std::thread::sleep(Duration::from_secs(4));
        until(Duration::from_secs(50), "the long one", || begin(long.conn()).is_ok());
        ends.store(true, SeqCst);
        server.delay_ms.store(0, SeqCst);
    });
}

/// Our question for the lease's file gets its answer. Something else that a claim needs doesn't. So each claim waits for 3 s, but not again and again.
#[test]
fn a_claim_that_gets_no_listing_does_not_wait_again_and_again() {
    std::thread::scope(|threads| {
        for only in ["list-type", "manifest.json"] {
            threads.spawn(move || {
                let server = Server::start();
                let db = server.open("app/db");
                db.release_write_lease();
                *server.only.lock().unwrap() = only.into();
                server.silent.store(true, SeqCst);
                let (began, mut long) = (Instant::now(), Vec::new());
                while began.elapsed() < Duration::from_secs(30) {
                    let (waited, _) = took(|| begin(db.conn()));
                    long.extend((waited > Duration::from_secs(1)).then_some(waited));
                    std::thread::sleep(Duration::from_millis(50));
                }
                assert!((2..=6).contains(&long.len()), "{only}: {long:?}");
                server.silent.store(false, SeqCst);
                until(Duration::from_secs(15), "after it", || begin(db.conn()).is_ok());
            });
        }
    });
}

/// It has its transaction, so waiting helps: `COMMIT` can be tried again, and nothing of it is lost. And the last error says from the beginning
/// that it's about the bucket.
#[test]
fn a_transaction_that_is_open_is_kept_for_as_long_as_it_takes() {
    let server = Server::start();
    let db = server.open("app/db");
    db.conn().execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (2)").unwrap();
    server.silent.store(true, SeqCst);
    std::thread::sleep(Duration::from_millis(3_500));
    let began = Instant::now();
    while began.elapsed() < Duration::from_secs(14) {
        let no = db.conn().execute_batch("COMMIT").unwrap_err();
        assert_eq!(no.sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "after {:?}: {no}", began.elapsed());
        assert!(last_vfs_error().is_some_and(|error| error.contains("the bucket doesn't answer")), "{:?}", last_vfs_error());
        std::thread::sleep(Duration::from_millis(100));
    }
    server.silent.store(false, SeqCst);
    until(Duration::from_secs(10), "COMMIT", || db.conn().execute_batch("COMMIT").is_ok());
    db.flush().unwrap();
    assert_eq!(server.beside().open_strict("app/db", false).conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 2);
}

/// Nothing at all comes back, so it's certain for every database, not only for those that somebody has asked for. A question goes out each second,
/// and it would take half a minute until all of these have had theirs.
#[test]
fn after_ten_seconds_of_silence_no_write_waits_in_any_database() {
    let _one = one_at_a_time();
    let server = Server::start();
    let dbs: Vec<_> = (0..30).map(|i| server.open(&format!("a{i}/db"))).collect();
    dbs.iter().for_each(|db| db.release_write_lease());
    server.silent.store(true, SeqCst);
    let _ = begin(dbs[0].conn());
    std::thread::sleep(Duration::from_secs(11));
    for db in &dbs {
        db.conn().execute_batch("PRAGMA busy_timeout = 5000").unwrap();
        let (waited, no) = took(|| begin(db.conn()).unwrap_err());
        assert!(waited < AT_ONCE && no.sqlite_error_code() == Some(ErrorCode::DatabaseLocked), "{waited:?}, {no}");
    }
    // It's over, and somebody has written. If it begins again, the ten seconds do, too.
    server.silent.store(false, SeqCst);
    let db = &dbs[0];
    until(Duration::from_secs(10), "after it", || begin(db.conn()).is_ok());
    db.release_write_lease();
    server.silent.store(true, SeqCst);
    db.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap();
    assert_eq!(begin(db.conn()).unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
}

/// 3.5 s for each answer are too long for the lease of any of them. So one of them waits for that, and not each one, again and again.
#[test]
fn a_bucket_that_is_too_slow_for_the_lease_holds_up_one_write() {
    let server = Server::start();
    let dbs: Vec<_> = (0..10).map(|i| server.open(&format!("a{i}/db"))).collect();
    dbs.iter().for_each(|db| db.release_write_lease());
    server.delay_ms.store(3_500, SeqCst);
    let (began, mut long) = (Instant::now(), Vec::new());
    while began.elapsed() < Duration::from_secs(20) {
        for db in &dbs {
            let (waited, _) = took(|| begin(db.conn()));
            long.extend((waited > Duration::from_secs(1)).then_some(waited));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(long.len() <= 2, "{long:?}");
}

/// Something still answers: a key that may only see its own databases gets a "no" at the door, and a cache remembers that the file of the last
/// question wasn't there. Neither means that the bucket is back. Each of these databases would wait for 3 s.
#[test]
fn whoever_answers_in_place_of_the_bucket_does_not_count() {
    let _one = one_at_a_time();
    std::thread::scope(|threads| {
        for cache in [false, true] {
            threads.spawn(move || {
                let server = Server::start();
                let first = server.open("a0/db");
                first.release_write_lease();
                server.sees_only_its_own.store(!cache, SeqCst);
                if cache {
                    // It has seen the question once: S3 has refused only this database. No other one is there yet that could get an answer.
                    *server.not_there.lock().unwrap() = Some(Default::default());
                    *server.only.lock().unwrap() = "a0".into();
                    server.fails.store(503, SeqCst);
                    begin(first.conn()).unwrap_err();
                    let has_seen_it = || server.not_there.lock().unwrap().iter().flatten().any(|target| target.contains("litebucket-asks"));
                    until(Duration::from_secs(5), "the question", has_seen_it);
                    server.fails.store(0, SeqCst);
                    until(Duration::from_secs(5), "the first one", || begin(first.conn()).is_ok());
                    first.release_write_lease();
                    server.only.lock().unwrap().clear();
                }
                let dbs: Vec<_> = std::iter::once(first).chain((1..10).map(|i| server.open(&format!("a{i}/db")))).collect();
                dbs.iter().for_each(|db| db.release_write_lease());
                server.silent.store(true, SeqCst);
                let (began, mut long) = (Instant::now(), Vec::new());
                while began.elapsed() < Duration::from_secs(20) {
                    for db in &dbs {
                        let (waited, _) = took(|| begin(db.conn()));
                        long.extend((waited > Duration::from_secs(1)).then_some(waited));
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
                assert!(long.len() <= 2, "a cache: {cache}, {long:?}");
                server.silent.store(false, SeqCst);
                until(Duration::from_secs(10), "after it", || dbs.iter().all(|db| begin(db.conn()).is_ok()));
            });
        }
    });
}

/// Four short silences, and in between, nobody writes to this one. A claim in vain makes the next pause longer only if others get their answers.
/// So after the last silence, there is no pause of 7 s left over.
#[test]
fn after_several_outages_nobody_waits_any_longer() {
    let server = Server::start();
    let (db, other) = (server.open("app/db"), server.open("other/db"));
    [&db, &other].iter().for_each(|db| db.release_write_lease());
    for longer_than_the_pause in [500, 1_600, 3_600, 0] {
        server.silent.store(true, SeqCst);
        let (waited, _) = took(|| begin(db.conn()).unwrap_err());
        assert!(waited > Duration::from_secs(2), "nobody has asked the bucket: {waited:?}");
        server.silent.store(false, SeqCst);
        until(Duration::from_secs(5), "the other one", || begin(other.conn()).is_ok());
        other.release_write_lease();
        std::thread::sleep(Duration::from_millis(longer_than_the_pause));
    }
    until(Duration::from_secs(4), "the first write after it", || begin(db.conn()).is_ok());
}

/// "Somebody else has the lease" is a good answer, too. So the ten seconds begin again after it.
#[test]
fn an_answer_that_somebody_else_has_the_lease_counts() {
    let server = Server::start();
    let db = server.open("app/db");
    db.release_write_lease();
    let other = server.beside().open_quiet("app/db");
    let refused = || {
        server.fails.store(503, SeqCst);
        let code = begin(db.conn()).unwrap_err().sqlite_error_code();
        server.fails.store(0, SeqCst);
        code
    };
    assert_eq!(refused(), Some(ErrorCode::DatabaseBusy));
    until(Duration::from_secs(10), "the other one's lease", || other.conn().execute_batch("BEGIN IMMEDIATE").is_ok());
    std::thread::sleep(Duration::from_secs(11));
    other.conn().execute_batch("ROLLBACK; BEGIN IMMEDIATE").unwrap(); // it's over after 4 s
    assert_eq!(begin(db.conn()).unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
    assert_eq!(refused(), Some(ErrorCode::DatabaseBusy));
}

/// Another server has written, and ours has noticed it. Before it writes again, it has to load that, and the app waits. If no answer comes, it hears
/// so after 3 s, and at once from then on. But nothing is written on the old state: the first write that works sees what the other one has written.
#[test]
fn loading_what_another_server_has_written_does_not_wait_for_a_silent_bucket() {
    let server = Server::start();
    let other = server.beside().open("app/db");
    other.release_write_lease();
    let db = server.open_quiet("app/db");
    db.conn().execute_batch("INSERT INTO t VALUES (2)").unwrap();
    db.flush().unwrap();
    db.release_write_lease();
    until(Duration::from_secs(10), "the other one writes", || other.conn().execute_batch("INSERT INTO t VALUES (3)").is_ok());
    other.flush().unwrap();
    other.release_write_lease();
    // Its claim works, and finds a commit that it doesn't know.
    db.conn().execute_batch("BEGIN; SELECT * FROM t").unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES (4)").unwrap_err();
    db.conn().execute_batch("ROLLBACK").unwrap();
    server.silent.store(true, SeqCst);
    let (waited, no) = took(|| begin(db.conn()).unwrap_err());
    assert!(waited > Duration::from_secs(2) && waited < Duration::from_millis(3_700), "{waited:?}, {no}");
    for _ in 0..20 {
        let (waited, no) = took(|| begin(db.conn()).unwrap_err());
        assert!(waited < AT_ONCE, "{waited:?}, {no}");
        let (waited, rows) = took(|| db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap());
        assert!(waited < AT_ONCE && rows == 2, "{waited:?}, {rows} rows");
    }
    server.silent.store(false, SeqCst);
    let sees = "INSERT INTO t SELECT 100 + count(*) FROM t";
    until(Duration::from_secs(10), "after it", || db.conn().execute_batch(sees).is_ok());
    db.flush().unwrap();
    let ids: Vec<i64> = server.beside().open_strict("app/db", false).conn().prepare("SELECT id FROM t ORDER BY id").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(ids, [1, 2, 3, 103]);
}

/// The upload has landed, and then the bucket falls silent. Whether it counts is still a question, and `COMMIT` waits for the answer. It gets it soon
/// after the bucket is back. If that takes too long, it says no although its rows are saved, and the last error says so. After that, the process goes on
/// from what is in the bucket: nobody uploads it once more, and nobody takes it back.
#[test]
fn a_commit_that_has_landed_does_not_wait_for_minutes() {
    std::thread::scope(|threads| {
        for is_short in [true, false] {
            for uploads_later in [true, false] {
                threads.spawn(move || lands_before_a_silence(is_short, uploads_later));
            }
        }
    });
}

/// `uploads_later`: as with the Ruby gem, there's a thread that uploads in the background.
fn lands_before_a_silence(is_short: bool, uploads_later: bool) {
    let what = format!("short {is_short}, in the background {uploads_later}");
    let server = Server::start();
    let db = if uploads_later { server.open("app/db") } else { server.open_quiet("app/db") };
    db.conn().execute_batch("CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY); INSERT OR IGNORE INTO t VALUES (1)").unwrap();
    db.flush().unwrap();
    *server.only.lock().unwrap() = "manifest.json".into();
    server.silent.store(true, SeqCst);
    if is_short {
        let back = std::sync::Arc::clone(&server);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(8));
            back.silent.store(false, SeqCst);
        });
    }
    let before = server.uploads.load(SeqCst);
    // It changes the schema, so it uploads itself.
    let (waited, said) = took(|| db.conn().execute_batch("BEGIN IMMEDIATE; CREATE TABLE more(id); INSERT INTO more VALUES (1); INSERT INTO t VALUES (2); COMMIT"));
    if is_short {
        assert!(waited > Duration::from_secs(7) && waited < Duration::from_secs(14) && said.is_ok(), "{what}: {waited:?}, {said:?}");
    } else {
        let no = said.unwrap_err();
        assert!(waited > Duration::from_secs(35) && waited < Duration::from_secs(46), "{what}: {waited:?}, {no}");
        assert_eq!(no.sqlite_error_code(), Some(ErrorCode::SystemIoFailure), "{what}");
        assert!(last_vfs_error().is_some_and(|error| error.contains("its upload may have arrived")), "{what}: {:?}", last_vfs_error());
        server.silent.store(false, SeqCst);
    }
    until(Duration::from_secs(10), "the next write", || db.conn().execute_batch("INSERT INTO t VALUES (3)").is_ok());
    db.flush().unwrap();
    assert_eq!(server.uploads.load(SeqCst), before + 2, "{what}: something was sent twice");
    let seen = |c: &Connection| c.query_row("SELECT (SELECT group_concat(id) FROM t), (SELECT count(*) FROM more), integrity_check FROM pragma_integrity_check", [], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?))
    });
    let new = server.beside().open_strict("app/db", false);
    for (who, c) in [("the same process", db.conn()), ("a new one", new.conn())] {
        assert_eq!(seen(c).unwrap(), ("1,2,3".into(), 1, "ok".into()), "{what}: {who}");
    }
}

/// SQLite has only "disk I/O error" for all of these. The last error tells them apart.
#[test]
fn the_last_error_says_whether_a_commit_can_be_there_all_the_same() {
    let server = Server::start();
    let db = server.open_strict("app/db", false);
    db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)").unwrap();
    *server.only.lock().unwrap() = "/ltx/".into();
    for (status, may_be_there) in [(503, true), (403, false)] {
        server.fails.store(status, SeqCst);
        let no = db.conn().execute_batch(&format!("INSERT INTO t VALUES ({status})")).unwrap_err();
        let error = last_vfs_error().unwrap();
        assert_eq!((no.sqlite_error_code(), error.contains("its upload may have arrived")), (Some(ErrorCode::SystemIoFailure), may_be_there), "{status}: {error}");
        server.fails.store(0, SeqCst);
    }
}
