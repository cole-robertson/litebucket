//! A pool whose passes don't wait for a database that takes long: `WalReplicatorPool::sync_whoever_is_free`.

mod common;

use common::{Bucket, Op, unavailable};
use litebucket_vfs::{
    ReplicateDbTarget, ReplicatePoolConfig, VfsError, WalReplicatorPool, WalSyncReport, pull_sqlite_file_with_store_opts,
};
use parking_lot::Mutex;
use rusqlite::Connection;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

type Results = Vec<Result<WalSyncReport, (String, VfsError)>>;
/// A tenant, and who lets its commit go.
type Waits = Option<(String, Receiver<()>)>;

/// Nobody is silent for longer. A pool waits for everybody when it's dropped, so a test that fails would never end.
const AT_MOST: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, PartialEq)]
enum Commits {
    GetNoAnswer,
    AreRefused,
    /// So many ms.
    Take(u64),
    /// Instead of a fault in the replicator.
    Panic,
}

/// What the bucket has seen: how many commits of each tenant are on their way, and the most at once, of one and of all.
#[derive(Default)]
struct Seen {
    now: BTreeMap<String, usize>,
    most_of_one: usize,
    most: usize,
    /// Who has sent one, one after the other.
    order: Vec<String>,
}

struct Shop {
    dir: PathBuf,
    bucket: Arc<Bucket>,
    how: Arc<Mutex<BTreeMap<String, Commits>>>,
    seen: Arc<Mutex<Seen>>,
    /// The next commit of this tenant is on its way until somebody lets it go.
    waits: Arc<Mutex<Waits>>,
    /// Named in the options. The others are found in the folder.
    named: Option<&'static str>,
}

impl Shop {
    fn new(tenants: usize, named: Option<&'static str>) -> Self {
        let shop = Self {
            dir: std::env::temp_dir().join(format!("lb-shop-{}", uuid::Uuid::new_v4())),
            bucket: Bucket::new(),
            how: Arc::default(),
            seen: Arc::default(),
            waits: Arc::default(),
            named,
        };
        std::fs::create_dir_all(shop.dir.join("tenants")).unwrap();
        (0..tenants).for_each(|n| shop.write(&name(n)));
        let (how, seen, waits, opened) = (Arc::clone(&shop.how), Arc::clone(&shop.seen), Arc::clone(&shop.waits), Instant::now());
        shop.bucket.on_request(move |op, key| {
            let Some(tenant) = key.split('/').nth(1).filter(|_| op == Op::Put && key.contains("/ltx/")) else { return Ok(()) };
            {
                let mut seen = seen.lock();
                *seen.now.entry(tenant.into()).or_default() += 1;
                seen.most_of_one = seen.most_of_one.max(seen.now[tenant]);
                seen.most = seen.most.max(seen.now.values().sum());
                seen.order.push(tenant.into());
            }
            let go = waits.lock().take_if(|(who, _)| who == tenant);
            if let Some((_, go)) = go {
                let _ = go.recv_timeout(AT_MOST);
            }
            // So long that others can come meanwhile.
            std::thread::sleep(Duration::from_millis(3));
            while how.lock().get(tenant) == Some(&Commits::GetNoAnswer) && opened.elapsed() < AT_MOST {
                std::thread::sleep(Duration::from_millis(3));
            }
            if let Some(Commits::Take(ms)) = how.lock().get(tenant).copied() {
                std::thread::sleep(Duration::from_millis(ms));
            }
            *seen.lock().now.get_mut(tenant).unwrap() -= 1;
            let how = how.lock().get(tenant).copied();
            assert!(how != Some(Commits::Panic), "a fault of ours, on purpose");
            if matches!(how, None | Some(Commits::Take(_))) { Ok(()) } else { Err(unavailable(key)) }
        });
        shop
    }

    /// With the same places in the bucket.
    fn another_server(&self) -> Self {
        let dir = std::env::temp_dir().join(format!("lb-shop-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("tenants")).unwrap();
        let (bucket, how, seen, waits) = (Arc::clone(&self.bucket), Arc::clone(&self.how), Arc::clone(&self.seen), Arc::clone(&self.waits));
        Self { dir, bucket, how, seen, waits, named: self.named }
    }

    fn pool(&self, max_workers: usize) -> WalReplicatorPool {
        let dbs = self.named.iter().map(|tenant| ReplicateDbTarget {
            path: self.file(tenant),
            prefix: format!("tenants/{tenant}"),
            tenant_key_id: None,
        });
        let config = ReplicatePoolConfig { dbs: dbs.collect(), tenants_dir: Some(self.dir.join("tenants")), max_workers, ..Default::default() };
        WalReplicatorPool::new(self.bucket.clone(), None, config)
    }

    fn file(&self, tenant: &str) -> PathBuf {
        let folder = if self.named == Some(tenant) { self.dir.clone() } else { self.dir.join("tenants") };
        folder.join(format!("{tenant}.sqlite3"))
    }

    fn write(&self, tenant: &str) {
        write_to(&self.file(tenant));
    }

    fn grows(&self, tenant: &str) {
        let app = Connection::open(self.file(tenant)).unwrap();
        app.execute_batch("PRAGMA synchronous = OFF; INSERT INTO t VALUES (hex(randomblob(800000)))").unwrap();
    }

    fn commits(&self, tenant: &str) -> usize {
        self.bucket.keys(&format!("tenants/{tenant}/ltx/")).len()
    }

    /// From now on, and waits until a commit is on its way.
    fn falls_silent(&self, tenant: &str, pool: &mut WalReplicatorPool) -> Results {
        self.how.lock().insert(tenant.into(), Commits::GetNoAnswer);
        self.write(tenant);
        let results = pool.sync_whoever_is_free();
        assert_eq!(self.seen.lock().now[tenant], 1);
        results
    }

    fn answers_again(&self, tenant: &str) {
        self.how.lock().remove(tenant);
    }

    fn assert_backed_up(&self, tenants: impl IntoIterator<Item = String>) {
        for tenant in tenants {
            assert_eq!(self.backup(&tenant), rows(&self.file(&tenant)), "{tenant}");
        }
        assert_eq!(self.seen.lock().most_of_one, 1, "two uploads for the same place at once");
    }

    fn backup(&self, tenant: &str) -> Vec<String> {
        let copy = self.dir.join(format!("copy-{}", uuid::Uuid::new_v4()));
        pull_sqlite_file_with_store_opts(self.bucket.clone(), &format!("tenants/{tenant}"), &copy, None, None).unwrap();
        rows(&copy)
    }
}

impl Drop for Shop {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn write_to(file: &Path) {
    let app = Connection::open(file).unwrap();
    app.busy_timeout(Duration::from_secs(10)).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (x); INSERT INTO t VALUES (hex(randomblob(50)))").unwrap();
}

fn moves(from: &Path, to: &Path) {
    for end in ["", "-wal", "-shm"] {
        let of = |file: &Path| PathBuf::from(format!("{}{end}", file.display()));
        let _ = std::fs::remove_file(of(to));
        let _ = std::fs::rename(of(from), of(to));
    }
}

fn name(n: usize) -> String {
    format!("t{n:02}")
}

fn rows(file: &Path) -> Vec<String> {
    let db = Connection::open(file).unwrap();
    let mut rows = db.prepare("SELECT x FROM t ORDER BY rowid").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// Whose upload went well.
fn who(results: &Results) -> Vec<String> {
    let prefixes = results.iter().flatten().map(|report| report.prefix.clone());
    prefixes.map(|prefix| prefix.trim_start_matches("tenants/").to_string()).collect()
}

fn metric(pool: &WalReplicatorPool, name: &str, tenant: Option<&str>) -> Option<u64> {
    let of = tenant.map(|tenant| format!("{{prefix=\"tenants/{tenant}\"}}")).unwrap_or_default();
    let line = format!("litebucket_wal_{name}{of} ");
    pool.prometheus_metrics().lines().find_map(|l| l.strip_prefix(&line)?.parse().ok())
}

/// Passes as the program does them, until it is so.
fn until(pool: &mut WalReplicatorPool, mut is_so: impl FnMut(&WalReplicatorPool, &Results) -> bool) {
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let results = pool.sync_whoever_is_free();
        if is_so(pool, &results) {
            return;
        }
        assert!(Instant::now() < end, "{results:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A silent one never ends by itself here, so whoever waits for it never comes back.
#[test]
fn whoever_takes_long_is_left_out_until_it_is_through() {
    let shop = Shop::new(30, None);
    let mut pool = shop.pool(8);
    assert_eq!(who(&pool.sync_pass()), (0..30).map(name).collect::<Vec<_>>());
    let txid = metric(&pool, "prefix_txid", Some("t00"));
    assert!(txid > Some(0));
    let others: Vec<_> = (1..30).map(name).collect();
    assert_eq!(who(&shop.falls_silent("t00", &mut pool)), others);
    let second = Duration::from_secs(1);
    assert!(pool.longest_turn(AT_MOST) >= second && pool.longest_turn(second) < second, "for whoever has to know whether another one fits");
    for _ in 0..4 {
        let before: Vec<_> = others.iter().map(|tenant| shop.commits(tenant)).collect();
        others.iter().for_each(|tenant| shop.write(tenant));
        assert_eq!(who(&pool.sync_whoever_is_free()), others);
        assert!(others.iter().zip(before).all(|(tenant, before)| shop.commits(tenant) > before));
        assert_eq!(metric(&pool, "active_databases", None), Some(30), "it doesn't disappear");
        assert_eq!(metric(&pool, "prefix_txid", Some("t00")), txid);
    }
    shop.write("t00");
    shop.answers_again("t00");
    until(&mut pool, |_, results| who(results).contains(&name(0)));
    pool.sync_pass();
    assert!(metric(&pool, "prefix_txid", Some("t00")) > txid);
    shop.assert_backed_up((0..30).map(name));
}

/// With as many silent ones as there are threads, the others wait as before. There are never more threads.
#[test]
fn there_are_never_more_threads_than_allowed() {
    let shop = Shop::new(8, None);
    let mut pool = shop.pool(2);
    pool.sync_pass();
    shop.falls_silent("t00", &mut pool);
    shop.how.lock().insert(name(1), Commits::GetNoAnswer);
    let before = shop.commits("t07");
    (1..8).for_each(|n| shop.write(&name(n)));
    std::thread::scope(|s| {
        let pass = s.spawn(|| pool.sync_whoever_is_free());
        std::thread::sleep(Duration::from_millis(1500));
        assert!(!pass.is_finished() && shop.commits("t07") == before);
        shop.answers_again("t00");
        let through = who(&pass.join().unwrap());
        assert!((2..8).all(|n| through.contains(&name(n))) && !through.contains(&name(1)), "{through:?}");
    });
    for _ in 0..3 {
        (2..8).for_each(|n| shop.write(&name(n)));
        pool.sync_whoever_is_free();
    }
    shop.answers_again("t01");
    pool.sync_pass();
    shop.assert_backed_up((0..8).map(name));
    assert_eq!(shop.seen.lock().most, 2);
}

/// Otherwise a few large or silent ones at the front of the alphabet have all threads, and in the last pass before a kill, nobody else gets a turn.
#[test]
fn whoever_has_little_to_do_goes_first() {
    let shop = Shop::new(5, None);
    let mut pool = shop.pool(1);
    let mut who_is_last = || {
        shop.seen.lock().order.clear();
        (0..5).for_each(|n| shop.write(&name(n)));
        pool.sync_pass();
        let order = std::mem::take(&mut shop.seen.lock().order);
        assert_eq!(order.len(), 5, "{order:?}");
        order[4].clone()
    };
    shop.grows("t00");
    assert_eq!(who_is_last(), "t00", "all of a new database has to go up");
    // As long as somebody has it open, everything stays in the WAL.
    let _app = Connection::open(shop.file("t01")).unwrap();
    _app.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
    (0..3).for_each(|_| shop.grows("t01"));
    assert_eq!(who_is_last(), "t01", "it has the largest WAL");
    (0..5).for_each(|_| shop.grows("t03"));
    assert_eq!(who_is_last(), "t03", "all of it has to be compared, because its WAL is gone");
    for how in [Commits::AreRefused, Commits::Take(1100)] {
        shop.how.lock().insert(name(2), how);
        who_is_last();
        shop.answers_again("t02");
        assert_eq!(who_is_last(), "t02", "it can be the same again");
        assert_ne!(who_is_last(), "t02", "all was well the last time");
    }
    shop.assert_backed_up((0..5).map(name));
}

/// But the others never keep a large one waiting for good, however much they write.
#[test]
fn a_large_one_gets_its_turn_beside_many_that_write_all_the_time() {
    let shop = Shop::new(41, None);
    let mut pool = shop.pool(2);
    let writes = AtomicBool::new(true);
    std::thread::scope(|s| {
        for half in [0..20, 20..40] {
            let (shop, writes) = (&shop, &writes);
            s.spawn(move || while writes.load(SeqCst) { half.clone().for_each(|n| shop.write(&name(n))) });
        }
        // Its first backup, and then what is new.
        let passes = [1, 2].map(|commits| {
            shop.grows("t40");
            (1..=20).find(|_| {
                pool.sync_whoever_is_free();
                shop.commits("t40") >= commits
            })
        });
        writes.store(false, SeqCst);
        assert!(passes.iter().all(|passes| passes.is_some_and(|passes| passes <= 3)), "after so many passes: {passes:?}");
    });
    pool.sync_pass();
    shop.assert_backed_up((0..41).map(name));
}

/// With one thread, each of them has to wait for the one before. As long as somebody is through within a second, all belong to the same pass.
#[test]
fn a_pass_ends_a_second_after_the_last_one_that_came_back() {
    let shop = Shop::new(4, None);
    shop.how.lock().extend((0..4).map(|n| (name(n), Commits::Take(700))));
    assert_eq!(who(&shop.pool(1).sync_whoever_is_free()).len(), 4);
}

/// Its first upload is on its way when another file comes that has the same place in the bucket, and even the better name for it.
#[test]
fn a_busy_one_keeps_its_place() {
    let shop = Shop::new(1, None);
    let mut pool = shop.pool(8);
    let (busy, other) = (shop.dir.join("tenants/T50.sqlite3"), shop.dir.join("tenants/t50/main.sqlite3"));
    write_to(&busy);
    shop.how.lock().insert("t50".into(), Commits::GetNoAnswer);
    pool.sync_whoever_is_free();
    std::fs::create_dir(other.with_file_name("")).unwrap();
    (0..3).for_each(|_| write_to(&other));
    pool.sync_whoever_is_free();
    shop.answers_again("t50");
    // Also after the next start: whoever has lost it once never gets it back.
    for mut pool in [pool, shop.pool(8)] {
        write_to(&busy);
        pool.sync_pass();
        assert_eq!(shop.backup("t50"), rows(&busy));
    }
}

/// The last pass waits for everybody. What was written during a long upload goes up as well, and the others don't wait for that one with their last rows.
#[test]
fn at_the_end_every_row_goes_up() {
    let shop = Shop::new(10, None);
    let mut pool = shop.pool(8);
    pool.sync_pass();
    shop.falls_silent("t00", &mut pool);
    let before = shop.commits("t09");
    (0..10).for_each(|n| shop.write(&name(n)));
    std::thread::scope(|s| {
        let last = s.spawn(|| pool.sync_pass());
        let end = Instant::now() + Duration::from_secs(20);
        while shop.commits("t09") == before {
            assert!(Instant::now() < end, "the others wait for it");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(1500));
        assert!(!last.is_finished(), "it doesn't wait");
        shop.answers_again("t00");
        assert!(last.join().unwrap().iter().all(Result::is_ok));
    });
    shop.assert_backed_up((0..10).map(name));
}

/// What `/ready` and the metrics say, while the others have nothing to upload and while they do.
#[test]
fn the_status_stays_true() {
    for named in [None, Some("t00")] {
        let shop = Shop::new(3, named);
        let mut pool = shop.pool(8);
        let is_ready = |pool: &WalReplicatorPool| pool.is_healthy(1);
        let quiet = |pool: &mut WalReplicatorPool| {
            let begin = Instant::now();
            until(pool, |_, _| begin.elapsed() > Duration::from_millis(2100));
        };
        // The first upload of one of them takes long.
        shop.falls_silent("t00", &mut pool);
        assert_eq!(is_ready(&pool), named.is_none(), "{named:?}");
        shop.answers_again("t00");
        until(&mut pool, |pool, _| is_ready(pool));

        shop.falls_silent("t00", &mut pool);
        quiet(&mut pool);
        assert!(!is_ready(&pool), "it is busy, and nobody else shows that the bucket works: {named:?}");
        shop.write("t01");
        pool.sync_whoever_is_free();
        assert_eq!(is_ready(&pool), named.is_none(), "another one shows it: {named:?}");
        assert!(metric(&pool, "lag_seconds", None) >= Some(2), "{named:?}");
        assert_eq!(metric(&pool, "prefix_failing", Some("t00")), Some(0));

        shop.how.lock().insert(name(0), Commits::AreRefused);
        until(&mut pool, |pool, _| metric(pool, "prefix_failing", Some("t00")) == Some(1));
        shop.how.lock().insert(name(0), Commits::GetNoAnswer);
        quiet(&mut pool);
        assert!(!is_ready(&pool), "it has failed: {named:?}");
        assert_eq!(metric(&pool, "prefix_failing", Some("t00")), Some(1), "busy again, and it still fails: {named:?}");
        assert!(metric(&pool, "lag_seconds", None) >= Some(4), "since the first try: {named:?}");
        shop.write("t01");
        pool.sync_whoever_is_free();
        assert_eq!(is_ready(&pool), named.is_none(), "another one shows that the bucket works: {named:?}");

        shop.answers_again("t00");
        until(&mut pool, |pool, _| metric(pool, "prefix_failing", Some("t00")) == Some(0));
        until(&mut pool, |pool, _| is_ready(pool) && metric(pool, "lag_seconds", None) <= Some(1));
        // A new customer with a large database.
        shop.falls_silent("t50", &mut pool);
        for _ in 0..3 {
            std::thread::sleep(Duration::from_millis(1000));
            shop.write("t01");
            pool.sync_whoever_is_free();
            assert!(is_ready(&pool), "{named:?}");
        }
        assert_eq!((metric(&pool, "active_databases", None), metric(&pool, "prefix_txid", Some("t50"))), (Some(4), Some(0)));
        shop.answers_again("t50");
        pool.sync_pass();
        shop.assert_backed_up([0, 1, 2, 50].map(name));
    }
}

/// Somebody has to hear of it, and the others go on.
#[test]
fn a_pass_that_panics_has_failed() {
    for named in [None, Some("t00")] {
        let shop = Shop::new(3, named);
        let mut pool = shop.pool(8);
        pool.sync_pass();
        shop.how.lock().insert(name(0), Commits::Panic);
        for _ in 0..2 {
            (0..3).for_each(|n| shop.write(&name(n)));
            let errors = metric(&pool, "errors_total", None).unwrap();
            let results = pool.sync_whoever_is_free();
            assert_eq!(who(&results), [name(1), name(2)]);
            let failed: Vec<_> = results.iter().filter_map(|result| result.as_ref().err()).collect();
            assert!(matches!(&failed[..], [(prefix, why)] if prefix == "tenants/t00" && why.to_string().contains("has crashed")), "{failed:?}");
            assert_eq!((metric(&pool, "prefix_failing", Some("t00")), metric(&pool, "errors_total", None)), (Some(1), Some(errors + 1)));
        }
        std::thread::sleep(Duration::from_millis(2100));
        shop.write("t01");
        pool.sync_whoever_is_free();
        assert_eq!(pool.is_healthy(1), named.is_none(), "{named:?}");
        shop.answers_again("t00");
        pool.sync_pass();
        assert_eq!(metric(&pool, "prefix_failing", Some("t00")), Some(0));
        shop.assert_backed_up((0..3).map(name));
    }
}

/// A named one whose uploads always take a little longer than a pass waits is always busy, and all is well.
#[test]
fn a_slow_named_one_is_ready() {
    let shop = Shop::new(2, Some("t00"));
    let mut pool = shop.pool(8);
    pool.sync_pass();
    let (mut through, is_over, begin) = (0, AtomicBool::new(false), Instant::now());
    std::thread::scope(|s| {
        s.spawn(|| {
            while !is_over.load(SeqCst) && begin.elapsed() < Duration::from_secs(60) {
                shop.how.lock().insert(name(0), Commits::GetNoAnswer);
                std::thread::sleep(Duration::from_millis(1300));
                shop.answers_again("t00");
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        until(&mut pool, |pool, results| {
            shop.write("t00");
            let state = (pool.is_healthy(3), pool.lag_seconds(), begin.elapsed());
            assert!(state.0 && state.1 <= 4, "{state:?} after {through} times: {results:?}");
            through += usize::from(who(results).contains(&name(0)));
            through == 4
        });
        is_over.store(true, SeqCst);
    });
}

/// Meanwhile, somebody deletes, renames or replaces its file. It keeps its place until it's through, and then all is as if it hadn't been busy.
#[test]
fn a_file_that_goes_while_it_is_busy() {
    for what in ["deleted", "renamed", "replaced"] {
        let state = |is_busy: bool| {
            let shop = Shop::new(3, None);
            let mut pool = shop.pool(8);
            pool.sync_pass();
            if is_busy {
                shop.falls_silent("t00", &mut pool);
            } else {
                shop.write("t00");
                pool.sync_pass();
            }
            let (file, other) = (shop.file("t00"), shop.dir.join("other"));
            match what {
                "deleted" => moves(&file, &other),
                "renamed" => moves(&file, &shop.file("t70")),
                _ => {
                    (0..40).for_each(|_| shop.write("t60"));
                    moves(&shop.file("t60"), &file);
                }
            }
            for _ in 0..3 {
                pool.sync_whoever_is_free();
            }
            let names = |pool: &WalReplicatorPool| ["t00", "t70"].map(|tenant| metric(pool, "prefix_txid", Some(tenant)).is_some());
            assert_eq!(names(&pool), [is_busy || what == "replaced", what == "renamed"], "{what}, busy: {is_busy}");
            if what == "renamed" {
                assert_eq!(shop.backup("t70"), rows(&shop.file("t70")));
            }
            shop.answers_again("t00");
            pool.sync_pass();
            pool.sync_pass();
            assert_eq!(names(&pool), [what == "replaced", what == "renamed"], "{what}, busy: {is_busy}");
            assert_eq!(pool.uploaded().lock().contains_key("tenants/t00"), what == "replaced", "for the line at a stop");
            if what == "replaced" {
                assert_eq!(shop.backup("t00"), rows(&file), "busy: {is_busy}");
            }
            shop.assert_backed_up([1, 2].map(name));
            shop.backup("t00").len()
        };
        assert_eq!(state(true), state(false), "{what}");
    }
}

/// Its new file has the same place in the bucket. The rows that come after the move have to go up as well, also if the next pass is the last one.
#[test]
fn a_file_that_moves_right_before_the_end() {
    for is_busy in [true, false] {
        let shop = Shop::new(3, None);
        let mut pool = shop.pool(8);
        if is_busy {
            shop.falls_silent("t00", &mut pool);
        } else {
            pool.sync_pass();
        }
        let file = shop.dir.join("tenants/t00/main.sqlite3");
        std::fs::create_dir(file.with_file_name("")).unwrap();
        moves(&shop.file("t00"), &file);
        (0..5).for_each(|_| write_to(&file));
        shop.answers_again("t00");
        let results = pool.sync_pass();
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(shop.backup("t00"), rows(&file), "busy: {is_busy}");
        shop.assert_backed_up([1, 2].map(name));
    }
}

/// So the lag begins anew as well.
#[test]
fn a_tenant_that_failed_and_comes_back_is_a_new_one() {
    let shop = Shop::new(2, None);
    let mut pool = shop.pool(8);
    pool.sync_pass();
    shop.how.lock().insert(name(0), Commits::AreRefused);
    shop.write("t00");
    pool.sync_whoever_is_free();
    assert_eq!(metric(&pool, "prefix_failing", Some("t00")), Some(1));
    std::thread::sleep(Duration::from_millis(3000));
    moves(&shop.file("t00"), &shop.dir.join("other"));
    pool.sync_whoever_is_free();
    shop.falls_silent("t00", &mut pool);
    let lag = metric(&pool, "lag_seconds", None);
    assert!(lag <= Some(2), "{lag:?}");
    shop.answers_again("t00");
    pool.sync_pass();
    shop.assert_backed_up((0..2).map(name));
}

/// Whoever ends the pool may start another one, and then two would upload to the same place.
#[test]
fn a_pool_does_not_leave_anybody_behind() {
    let shop = Shop::new(3, None);
    let mut pool = shop.pool(8);
    pool.sync_pass();
    shop.falls_silent("t00", &mut pool);
    std::thread::scope(|s| {
        let end = s.spawn(move || drop(pool));
        std::thread::sleep(Duration::from_millis(300));
        assert!(!end.is_finished());
        shop.answers_again("t00");
        end.join().unwrap();
    });
    assert_eq!(shop.seen.lock().now["t00"], 0);
    shop.pool(8).sync_pass();
    shop.assert_backed_up((0..3).map(name));
}

/// Another server commits to the same place while our upload is on its way, and nobody waits for that one. From then on, the backup is the other one's. Our next turn
/// would look for the last commit, find theirs, and upload our whole database on top of it.
#[test]
fn whoever_has_lost_its_place_never_uploads_again() {
    let cases = [None, Some("t00")].into_iter().flat_map(|named| [(named, true, false), (named, true, true), (named, false, false), (named, false, true)]);
    let went_wrong = |case: &(_, _, _)| std::panic::catch_unwind(|| loses_its_place(case.0, case.1, case.2)).is_err();
    let wrong: Vec<_> = cases.filter(went_wrong).collect();
    assert!(wrong.is_empty(), "named, our first upload, then our last pass: {wrong:?}");
}

fn loses_its_place(named: Option<&'static str>, is_first: bool, is_last: bool) {
    let ours = Shop::new(1, named);
    let theirs = ours.another_server();
    let (mut pool, mut their_pool) = (ours.pool(8), theirs.pool(8));
    if !is_first {
        pool.sync_pass();
        // As after a move to another server.
        pull_sqlite_file_with_store_opts(ours.bucket.clone(), "tenants/t00", &theirs.file("t00"), None, None).unwrap();
        ours.write("t00");
    }
    let (go, may_go) = channel();
    *ours.waits.lock() = Some(("t00".into(), may_go));
    assert!(pool.sync_whoever_is_free().is_empty());
    for _ in 0..2 {
        theirs.write("t00");
        assert!(their_pool.sync_pass().iter().all(Result::is_ok));
    }
    go.send(()).unwrap();
    // Its result is there before our next pass begins.
    std::thread::sleep(Duration::from_millis(300));
    let results = if is_last {
        pool.sync_pass()
    } else {
        pool.sync_whoever_is_free()
    };
    assert!(matches!(&results[..], [Err((_, VfsError::Fenced))]), "{results:?}");
    for _ in 0..2 {
        ours.write("t00");
        theirs.write("t00");
        assert!(pool.sync_pass().is_empty());
        let results = their_pool.sync_pass();
        assert!(results.iter().all(Result::is_ok), "{results:?}");
    }
    assert_eq!((pool.fenced_prefixes().len(), their_pool.fenced_prefixes().len()), (1, 0));
    assert_eq!(theirs.backup("t00"), rows(&theirs.file("t00")));
}
