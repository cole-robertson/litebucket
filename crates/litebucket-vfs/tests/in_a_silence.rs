//! What an app hears while its bucket is silent, or refuses one database and serves the others. One question finds out, and until the bucket
//! answers again, nobody waits for minutes any more.

use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rusqlite::Connection;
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

fn begin(c: &Connection) -> rusqlite::Result<()> {
    c.execute_batch("BEGIN IMMEDIATE")?;
    c.execute_batch("ROLLBACK")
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
