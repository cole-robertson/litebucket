//! The write lease, one step at a time. What several processes make of it is in `tests/rolling_deploy.rs`.

use super::*;
use bytes::Bytes;
use litebucket_cas::{ListedObject, ObjectData};
use std::collections::BTreeMap;

const LOCK: &str = "app/write_lock.json";
const TTL: i64 = 4_000;

type Hook = Box<dyn FnMut(&Store) + Send>;

/// A bucket in memory. `hook` runs before each request `at` a key with this in it.
#[derive(Default)]
struct Store {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    count: AtomicU64,
    asked: Mutex<Vec<String>>,
    /// Commits get a 503, and are not stored.
    uploads_fail: AtomicBool,
    /// So many writes of the lease's file get a 503, and are not stored.
    lease_fails: AtomicUsize,
    lists_fail: AtomicBool,
    hook: Mutex<Option<(&'static str, Hook)>>,
    /// The stopwatch stands still here, until the test goes on.
    time: Mutex<Option<Instant>>,
}

impl Store {
    fn asks(&self, what: String) {
        // Taken out while it runs: it may ask for something, too.
        let hook = self.hook.lock().take_if(|(at, _)| what.contains(*at));
        self.asked.lock().push(what);
        if let Some((at, mut run)) = hook {
            run(self);
            self.hook.lock().get_or_insert((at, run));
        }
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock();
        if !ok(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.count.fetch_add(1, Ordering::SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn uploads(&self) -> usize {
        self.asked.lock().iter().filter(|what| what.starts_with("put app/ltx/")).count()
    }
    fn lease(&self) -> WriteLockRecord {
        serde_json::from_slice(&self.objects.lock()[LOCK].0).unwrap()
    }
    /// Somebody else changes the lease's file.
    fn change(&self, change: impl FnOnce(&mut WriteLockRecord)) {
        let mut lease = self.lease();
        change(&mut lease);
        self.put(LOCK, serde_json::to_vec(&lease).unwrap(), |_| true).unwrap();
    }
}

impl BlockingObjectStore for Store {
    fn now(&self) -> Instant {
        self.time.lock().unwrap_or_else(Instant::now)
    }
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.asks(format!("get {key}"));
        let objects = self.objects.lock();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.asks(format!("put {key}"));
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.asks(format!("put {key}"));
        if key.contains("/ltx/") && self.uploads_fail.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "try later".into() });
        }
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.asks(format!("put {key}"));
        let left = self.lease_fails.load(Ordering::SeqCst);
        if key == LOCK && left > 0 {
            self.lease_fails.store(left - 1, Ordering::SeqCst);
            return Err(S3Error::Status { status: 503, key: key.into(), body: "try later".into() });
        }
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.asks(format!("delete {key}"));
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.asks(format!("list {prefix}"));
        if self.lists_fail.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 503, key: prefix.into(), body: "try later".into() });
        }
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found.map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> litebucket_cas::S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

fn now() -> i64 {
    Utc::now().timestamp_millis()
}

/// The owner, with one commit that said OK and waits for its upload. Nothing runs by itself here.
fn owner_with_a_waiting_commit() -> (Arc<Store>, S3SqliteDb, Arc<Mutex<DbInner>>) {
    owner_on(Arc::new(Store::default()))
}

/// Makes the database if there is none.
fn owner_on(store: Arc<Store>) -> (Arc<Store>, S3SqliteDb, Arc<Mutex<DbInner>>) {
    let mut o = S3VfsOptions::new("app");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    db.conn().execute_batch("CREATE TABLE IF NOT EXISTS t(v); PRAGMA litebucket_flush; INSERT INTO t VALUES(1)").unwrap();
    let inner = Arc::clone(&db.state.inner);
    assert!(inner.lock().has_staged() && inner.lock().lease_held_until.is_some());
    no_turn(&inner);
    leave_alone(&inner);
    (store, db, inner)
}

/// As if it had claimed the lease long ago: whoever asks for it gets it at once.
fn no_turn(inner: &Mutex<DbInner>) {
    let mut g = inner.lock();
    (g.lease_unused_since, g.lease_claimed_at) = (None, None);
}

fn leave_alone(inner: &Arc<Mutex<DbInner>>) {
    // Other tests flush all databases that are open in this process, and give their leases back.
    open_dbs().lock().retain(|open| !open.db.ptr_eq(&Arc::downgrade(inner)));
    // The regular check looks busy from now on, so it stays away.
    let regular = Arc::clone(&inner.lock().lease_poll_in_flight);
    while regular.swap(true, Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(1));
    }
    inner.lock().last_lease_poll = None; // or it would look like one that never comes back
}

/// Others wait. The owner has 70 % of its time left: it begins now, as it can take several tries. What it writes down stays
/// true: who waits, and how many commits do. And the next check tries the handover again.
#[test]
fn a_renewal_begins_early_and_keeps_the_wish() {
    let (store, _db, inner) = owner_with_a_waiting_commit();
    let end = now() + TTL * 7 / 10;
    store.change(|lease| (lease.yield_to, lease.takes_turn, lease.expires_at_ms) = (Some("other".into()), true, end));
    let handover = poll_write_lease(&inner).expect("nobody hands it over");
    let lease = store.lease();
    assert!(lease.expires_at_ms > end, "it wasn't renewed");
    assert_eq!((lease.yield_to.as_deref(), lease.takes_turn, lease.unsaved), (Some("other"), true, Some(1)));
    drop(handover); // it gave up, for example because a transaction was open
    assert!(poll_write_lease(&inner).is_some(), "the next check has forgotten who waits");
}

/// Up to v0.8.1, each one that waits writes over the wishes of the others, so the file changes between any two requests.
#[test]
fn a_renewal_gets_through_between_many_wishes() {
    let (store, _db, inner) = owner_with_a_waiting_commit();
    let end = now() + TTL / 10;
    store.change(|lease| (lease.yield_to, lease.expires_at_ms) = (Some("other 0".into()), end));
    let mut wishes = 0;
    *store.hook.lock() = Some(("put app/write_lock.json", Box::new(move |store| {
        wishes += 1;
        if wishes <= 8 {
            store.change(|lease| lease.yield_to = Some(format!("other {wishes}")));
        }
    })));
    let _handover = poll_write_lease(&inner);
    assert!(store.lease().expires_at_ms > end, "not renewed, and there was no time for another check");
}

/// Something takes long between the look and the renewal, for example a stderr that nobody reads. Whoever believes the bucket
/// must not take the lease before we stop using it.
#[test]
fn a_renewal_counts_from_its_own_request() {
    let (store, _db, inner) = owner_with_a_waiting_commit();
    store.change(|lease| lease.expires_at_ms = now() + TTL / 10);
    let busy = Arc::clone(&inner);
    let mut first = true;
    *store.hook.lock() = Some(("get app/write_lock.json", Box::new(move |_| {
        if std::mem::take(&mut first) {
            let (busy, (has_it, wait)) = (Arc::clone(&busy), std::sync::mpsc::channel());
            std::thread::spawn(move || {
                let _g = busy.lock();
                has_it.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(900));
            });
            wait.recv().unwrap();
        }
    })));
    inner.lock().lease_etag = None;
    let _ = poll_write_lease(&inner);
    let theirs = store.lease().expires_at_ms - now();
    let ours = inner.lock().lease_held_until.unwrap().saturating_duration_since(Instant::now()).as_millis() as i64;
    assert!(theirs - ours >= 900, "only {} ms between our end and theirs", theirs - ours);
}

/// Makes a database with so many commits. One that was made by a push or a clone has a number for its life. Each has rows of its own:
/// a commit is known by its content and the millisecond, and a fast machine makes two databases in one.
fn make(store: &Arc<Store>, commits: u64, snapshot: bool, life: Option<u64>) {
    static MADE: AtomicU64 = AtomicU64::new(1);
    let first = 1_000 * MADE.fetch_add(1, Ordering::SeqCst);
    let mut o = S3VfsOptions::new("app");
    o.sync_mode = SyncMode::Strict;
    let new = S3SqliteDb::open_with_store(Arc::clone(store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    new.conn().execute_batch("CREATE TABLE t(v)").unwrap();
    (1..commits).for_each(|n| assert!(insert(&new, (first + n) as i64)));
    assert_eq!(new.current_txid(), commits);
    if snapshot {
        new.compact_and_gc().unwrap();
        let (body, _) = store.objects.lock()["app/manifest.json"].clone();
        let mut manifest: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(manifest["snapshot_txid"], commits);
        if let Some(life) = life {
            manifest["life"] = life.into();
        }
        store.put("app/manifest.json", serde_json::to_vec(&manifest).unwrap(), |_| true).unwrap();
    }
}

#[derive(Debug, PartialEq, Clone, Copy)]
enum Meanwhile {
    Nothing,
    TheyWrote,
    TheyWroteAndCleanedUp,
    ARestoreBegan,
    /// Somebody has deleted the database, and made one with so many commits.
    MadeAnew { commits: u64, snapshot: bool, life: Option<u64> },
}

/// This process stood still in the middle of a handover, and its time is over. Another one has the lease by now. As long as that
/// one hasn't written, our commit still has its place. After that it hasn't, even if a cleanup has freed the number again. And
/// it never gets into another database, whoever has made that, and however many commits it has.
#[test]
fn commits_wait_until_somebody_else_has_written() {
    use Meanwhile::*;
    // Ours has three commits, and the fourth one waits.
    let mut all = vec![Nothing, TheyWrote, TheyWroteAndCleanedUp, ARestoreBegan];
    for commits in [2, 3, 4, 5] {
        all.extend([(false, None), (true, None), (true, Some(8))].map(|(snapshot, life)| MadeAnew { commits, snapshot, life }));
    }
    for (what, (snapshot, life)) in all.into_iter().flat_map(|what| [(false, None), (true, None), (true, Some(7))].map(|ours| (what, ours))) {
        let name = format!("{what:?}. Ours: snapshot {snapshot}, life {life:?}");
        let store = Arc::new(Store::default());
        make(&store, 3, snapshot, life);
        let (store, _db, inner) = owner_on(store);
        store.change(|lease| lease.yield_to = Some("other".into()));
        let handover = poll_write_lease(&inner).expect("nobody hands it over");
        inner.lock().lease_held_until = Instant::now().checked_sub(Duration::from_secs(1));
        let owner = if what == ARestoreBegan { "__ops_fence__" } else { "other" };
        store.change(|lease| (lease.owner, lease.epoch, lease.yield_to) = (owner.into(), lease.epoch + 1, None));
        let open = || {
            let mut o = S3VfsOptions::new("app");
            o.retain_txids = 1;
            S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap()
        };
        match what {
            Nothing | ARestoreBegan => {}
            TheyWrote => assert!(insert(&open(), 100)),
            TheyWroteAndCleanedUp => {
                let other = open();
                for ids in [100..120, 120..160] {
                    ids.for_each(|id| assert!(insert(&other, id)));
                    other.compact_and_gc().unwrap();
                }
                let there: Vec<_> = store.objects.lock().keys().filter(|key| key.contains("/ltx/")).cloned().collect();
                assert!(!there.iter().any(|key| key == "app/ltx/0000000000000004.ltx"), "the number isn't free: {there:?}");
            }
            MadeAnew { commits, snapshot, life } => {
                store.objects.lock().retain(|key, _| key == LOCK);
                make(&store, commits, snapshot, life);
            }
        }
        let before = store.uploads();
        handover.run();
        assert_eq!(stored(&store).contains(&1), what == Nothing, "{name}");
        assert_eq!(inner.lock().commits_that_wait(), 0, "{name}");
        let tries = usize::from(matches!(what, Nothing | TheyWrote));
        assert_eq!(store.uploads() - before, tries, "{name}");
        assert_eq!(store.lease().owner, owner, "{name}");
    }
}

/// After a commit of more than 16 MB, for example, we don't know what our last commit looks like. Then any database can be another one.
#[test]
fn without_our_last_commit_we_know_no_database() {
    let store = Arc::new(Store::default());
    make(&store, 3, false, None);
    let last = "app/ltx/0000000000000003.ltx";
    let tag = fetch_ltx_header_and_index_store(store.as_ref(), last).unwrap().0.tag();
    let is_the_same = |tag| DbInner::is_the_same_database(store.as_ref(), None, None, last, tag).unwrap();
    assert!(is_the_same(Some(tag)) && !is_the_same(Some(tag ^ 1)) && !is_the_same(None));
}

/// In a fault for everybody, the lease goes to and fro. Nobody's confirmed commits are lost for somebody who can't upload either.
#[test]
fn a_fault_for_everybody_costs_no_commits() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    let mut o = S3VfsOptions::new("app");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
    let other = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    store.uploads_fail.store(true, Ordering::SeqCst);
    no_uploads_for(&db, &inner, 10);
    store.change(|lease| lease.expires_at_ms = now() - 1);
    inner.lock().lease_held_until = Instant::now().checked_sub(Duration::from_millis(1));
    other.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    assert!(!insert(&other, 100), "nobody has uploaded this");
    assert_ne!(store.lease().owner, inner.lock().node_id, "the other one has to have the lease");
    db.flush().unwrap_err();
    assert_eq!(inner.lock().commits_that_wait(), 1, "dropped for somebody who can't upload either");
    store.uploads_fail.store(false, Ordering::SeqCst);
    db.flush().unwrap();
    assert!((0..5).any(|_| insert(&other, 101)));
    other.flush().unwrap();
    assert_eq!(stored(&store), [1, 101]);
}

/// Whoever has just claimed the lease gets a quarter of a second to begin, although somebody waits. After the handover,
/// nobody waits here any more.
#[test]
fn a_turn_lasts_long_enough_to_begin() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    db.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
    store.change(|lease| (lease.yield_to, lease.takes_turn) = (Some("other".into()), true));
    inner.lock().lease_etag = None;
    // Claimed just now, however slow this machine is.
    inner.lock().lease_unused_since = Some(Instant::now() + Duration::from_secs(60));
    assert!(poll_write_lease(&inner).is_none(), "gone before it could begin");
    inner.lock().lease_unused_since = Instant::now().checked_sub(Duration::from_millis(260));
    std::thread::sleep(Duration::from_millis(20));
    let handover = poll_write_lease(&inner).expect("it keeps the lease for good");
    assert!(Wait::ms(&inner.lock().lease_wanted, Instant::now()) >= 20);
    assert!(handover.run());
    let lease = store.lease();
    assert_eq!((lease.owner.as_str(), lease.given, lease.takes_turn), ("other", true, true));
    assert_eq!(Wait::ms(&inner.lock().lease_wanted, Instant::now()), 0, "nobody waits for ours any more");
}

/// The owner has claimed the lease just now, and somebody waits for it. Time only passes with the second value.
fn its_turn(sync_mode: SyncMode) -> (Arc<Store>, S3SqliteDb, impl Fn(u64)) {
    let (store, db, inner) = owner_with_a_waiting_commit();
    db.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
    db.release_write_lease();
    *store.time.lock() = Some(Instant::now());
    db.conn().execute_batch("UPDATE t SET v = 1; PRAGMA litebucket_flush").unwrap();
    db.conn().busy_timeout(Duration::ZERO).unwrap();
    store.change(|lease| (lease.yield_to, lease.takes_turn) = (Some("other".into()), true));
    inner.lock().sync_mode = sync_mode;
    let clock = Arc::clone(&store);
    (store, db, move |ms| *clock.time.lock().as_mut().unwrap() += Duration::from_millis(ms))
}

/// A handover takes longer than a commit. With one after each commit, two busy processes hardly got to write.
#[test]
fn whoever_goes_on_writing_keeps_the_lease_for_a_turn() {
    let (store, db, pass) = its_turn(SyncMode::Batched);
    for v in 2..18 {
        assert!(!db.poll_write_lease_once() && insert(&db, v), "gone after {} commits", v - 2);
        pass(15);
    }
    // 240 ms. It would go on writing, but its turn is over.
    pass(10);
    assert!(db.poll_write_lease_once());
    assert_eq!((store.lease().owner.as_str(), stored(&store)), ("other", (1..18).collect()));
    assert!(!insert(&db, 18));
}

#[test]
fn a_turn_ends_early() {
    // Without a write for 20 ms. An open transaction is one, however long its COMMIT takes.
    let (_store, db, pass) = its_turn(SyncMode::Batched);
    db.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    pass(60);
    assert!(!db.poll_write_lease_once() && db.state.inner.lock().turn_is_awaited, "in the middle of a transaction");
    db.conn().execute_batch("ROLLBACK").unwrap();
    assert!(db.poll_write_lease_once());
    // If it stops.
    let (store, db, _) = its_turn(SyncMode::Batched);
    assert!(!db.poll_write_lease_once());
    db.release_write_lease();
    assert_eq!(store.lease().owner, "other");
    // In strict mode, there is none.
    let (_store, db, _) = its_turn(SyncMode::Strict);
    assert!(db.poll_write_lease_once());
}

/// Whoever waits for the end of a turn doesn't also have to wait for the next regular look.
#[test]
fn the_end_of_a_turn_is_noticed() {
    let (_store, db, pass) = its_turn(SyncMode::Batched);
    let due = || {
        let mut g = db.state.inner.lock();
        g.last_lease_poll = Some(g.s3.now());
        g.lease_poll_is_due(Duration::from_secs(1))
    };
    assert!(!db.poll_write_lease_once() && !due());
    pass(60);
    assert!(due() && !due(), "if the bucket doesn't answer, it would look again and again");
    assert!(db.poll_write_lease_once());
}

/// Nobody may write any more when the lease's own time is over, whatever the turn says.
#[test]
fn the_leases_own_time_counts_during_a_turn() {
    let (_store, db, pass) = its_turn(SyncMode::Batched);
    pass(3_100);
    let inner = &db.state.inner;
    {
        let mut g = inner.lock();
        (g.lease_claimed_at, g.last_write_at) = (Some(g.s3.now()), Some(g.s3.now()));
    }
    assert!(inner.lock().is_our_turn() && !insert(&db, 2));
}

/// Others write their wishes into the lease's file, each one right before a try to hand it over.
#[test]
fn many_wishes_during_a_handover() {
    let (store, db, pass) = its_turn(SyncMode::Batched);
    pass(250);
    let mut left = 7;
    let wish = move |store: &Store| {
        if left > 0 {
            left -= 1;
            store.change(|lease| lease.yield_to = Some(format!("other {left}")));
        }
    };
    *store.hook.lock() = Some(("put app/write_lock", Box::new(wish)));
    assert!(db.poll_write_lease_once());
    assert_eq!(store.lease().owner, "other 0");
}

/// Who waits, and how they write it down.
#[test]
fn a_wish_for_the_lease() {
    let lease = |yield_to: Option<&str>, given: bool, takes_turn: bool| WriteLockRecord {
        owner: "owner".into(),
        epoch: 3,
        expires_at_ms: now() + 60_000,
        yield_to: yield_to.map(String::from),
        owner_addr: None,
        unsaved: None,
        given,
        takes_turn,
    };
    let cases = [
        ("nobody has asked yet", lease(None, false, false), false, Some("me")),
        ("somebody has, so one wish is enough", lease(Some("other"), false, true), false, Some("other")),
        ("but they can be gone, so ours now and then", lease(Some("other"), false, true), true, Some("me")),
        // Up to v0.8.1, nobody takes a lease that somebody wants back already.
        ("an older version was just given it", lease(None, true, false), true, None),
        ("a newer version was, and takes its turn", lease(None, true, true), false, Some("me")),
    ];
    for (name, lease, insist, wish) in cases {
        let store = Arc::new(Store::default());
        store.put(LOCK, serde_json::to_vec(&lease).unwrap(), |_| true).unwrap();
        let dynamic = Arc::clone(&store) as Arc<dyn BlockingObjectStore>;
        let me = Claimant { node_id: "me", advertise_addr: None, ttl_ms: TTL, last_epoch: 0, insist, stuck: false };
        let claim = try_claim_or_request_yield(&dynamic, LOCK, me, |_| panic!("{name}: nobody was killed"));
        assert!(matches!(claim, LeaseClaim::Busy { .. }), "{name}");
        assert_eq!(store.lease().yield_to.as_deref(), wish, "{name}");
    }
    // Ours, and somebody else has asked. If our uploads don't work, they get it. But if it was only just given to us, we have to
    // try, because nobody else can use it before it has run out.
    for (given, stuck, claims) in [(false, false, false), (false, true, false), (true, false, true), (true, true, true)] {
        let store = Arc::new(Store::default());
        let lease = WriteLockRecord { owner: "me".into(), ..lease(Some("other"), given, true) };
        store.put(LOCK, serde_json::to_vec(&lease).unwrap(), |_| true).unwrap();
        let dynamic = Arc::clone(&store) as Arc<dyn BlockingObjectStore>;
        // Whoever gives it away counts the epoch up. So one that is given has another epoch than the last one we had.
        let last_epoch = if given { 1 } else { 3 };
        let me = Claimant { node_id: "me", advertise_addr: None, ttl_ms: TTL, last_epoch, insist: false, stuck };
        let claim = try_claim_or_request_yield(&dynamic, LOCK, me, |_| panic!("nobody was killed"));
        assert_eq!(matches!(claim, LeaseClaim::Claimed { .. }), claims, "given: {given}, stuck: {stuck}");
        assert_eq!(store.lease().yield_to.as_deref(), Some("other"), "given: {given}, stuck: {stuck}");
    }
    // Nobody can read the lease's file, so nobody knows whether the owner has given it back with everything uploaded.
    let store = Arc::new(Store::default());
    store.put(LOCK, b"broken".to_vec(), |_| true).unwrap();
    let dynamic = Arc::clone(&store) as Arc<dyn BlockingObjectStore>;
    let me = Claimant { node_id: "me", advertise_addr: None, ttl_ms: TTL, last_epoch: 0, insist: false, stuck: false };
    let mut unclean = false;
    let claim = try_claim_or_request_yield(&dynamic, LOCK, me, |last| unclean = last.is_none());
    assert!(matches!(claim, LeaseClaim::Claimed { .. }) && unclean, "it was taken for a lease that was given back");
    // Now and then: not at first, then once per quarter of the lease's time.
    let mut wait = None;
    let now = Instant::now();
    Wait::goes_on(&mut wait, 40_000, now);
    assert!(!Wait::insists(&mut wait, 40_000, now));
    wait.as_mut().unwrap().insisted = now.checked_sub(Duration::from_secs(10)).unwrap();
    assert!(Wait::insists(&mut wait, 40_000, now) && !Wait::insists(&mut wait, 40_000, now));
}

/// Somebody waited, got the lease when it had run out, and has it no more. Now they wait again: that is a new wait, and not one of
/// 4 seconds.
#[test]
fn a_wait_ends_when_the_lease_was_away() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    db.flush().unwrap();
    inner.lock().lease_wanted = Some(Wait { since: Instant::now().checked_sub(Duration::from_secs(4)).unwrap(), last: Instant::now(), told: false, insisted: Instant::now() });
    store.change(|lease| (lease.owner, lease.epoch, lease.expires_at_ms) = ("other".into(), lease.epoch + 1, now() - 1));
    inner.lock().lease_held_until = Instant::now().checked_sub(Duration::from_millis(1));
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    assert!(insert(&db, 2));
    assert!(Wait::ms(&inner.lock().lease_wanted, Instant::now()) < 4_000, "it goes on counting");
}

/// A process that ends gives the lease to whoever waits. It says that it was given, so nobody asks an older version for it back at once.
#[test]
fn a_lease_given_back_at_the_end_says_so() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    db.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
    store.change(|lease| lease.yield_to = Some("other".into()));
    release_write_lease_unlocked(&inner);
    let lease = store.lease();
    assert_eq!((lease.owner.as_str(), lease.given, lease.takes_turn), ("other", true, false));
}

/// While it is given back, others write their wishes into its file, or the bucket has a hiccup. If that was the end of it,
/// everybody would wait until the lease has run out.
#[test]
fn a_lease_is_given_back_between_many_wishes() {
    for (wishes, hiccups, slow) in [(3, 0, 0), (3, 0, 400), (0, 3, 0)] {
        let (store, db, inner) = owner_with_a_waiting_commit();
        db.conn().execute_batch("PRAGMA litebucket_flush").unwrap();
        let mut n = 0;
        *store.hook.lock() = Some(("put app/write_lock.json", Box::new(move |store| {
            n += 1;
            std::thread::sleep(Duration::from_millis(slow));
            if n <= wishes {
                store.change(|lease| lease.yield_to = Some(format!("other {n}")));
            }
        })));
        store.lease_fails.store(hiccups, Ordering::SeqCst);
        release_write_lease_unlocked(&inner);
        let lease = store.lease();
        let to = if wishes > 0 { "other 3" } else { "" };
        assert_eq!((lease.owner.as_str(), lease.given), (to, wishes > 0), "{wishes} wishes, {hiccups} hiccups, {slow} ms");
    }
}

/// All hooks of a process that ends share one limit, however late one of them comes. What the process has waited for before,
/// while it was running, doesn't count.
#[test]
fn a_process_that_ends_waits_only_once() {
    let limit = Duration::from_secs(2);
    let left = |ago: u64, ended: bool, ends: bool| {
        let shared = SharedLimit(Mutex::new(Instant::now().checked_sub(Duration::from_secs(ago)).map(|until| (until, ended))));
        shared.until(limit, ends).saturating_duration_since(Instant::now()) > Duration::from_secs(1)
    };
    assert!(!left(1, true, true) && !left(9, true, true), "a late hook gets more time");
    assert!(left(1, false, true) && left(9, false, true), "no time at the end, because of an earlier wait");
    assert!(!left(1, false, false) && left(9, false, false), "a process that goes on");
}

/// As the packages have it: this connection is the last one that has the database open. `inner` stands for work in the background,
/// which holds the database, too.
fn last_connection(store: &Arc<Store>, set: impl FnOnce(&mut S3VfsOptions)) -> (Connection, Arc<Mutex<DbInner>>) {
    let mut o = S3VfsOptions::new("app");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
    set(&mut o);
    let db = S3SqliteDb::open_with_store(Arc::clone(store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    let (last, inner) = (db.open_pooled_conn().unwrap(), Arc::clone(&db.state.inner));
    if db.state.inner.lock().flush_interval_ms == 0 {
        // Other tests flush all databases that are open in this process. The uploader needs the list for its next try.
        open_dbs().lock().retain(|open| !open.db.ptr_eq(&Arc::downgrade(&inner)));
    }
    let regular = Arc::clone(&inner.lock().lease_poll_in_flight);
    while regular.swap(true, Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(db);
    last.execute_batch("CREATE TABLE t(v); PRAGMA litebucket_flush").unwrap();
    assert!(store.lease().expires_at_ms > now());
    (last, inner)
}

/// The next request at a key with this in it is held back.
fn hold(store: &Store, at: &'static str) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let ((there, is_there), (go_on, may_go_on)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    let mut once = Some((there, may_go_on));
    *store.hook.lock() = Some((at, Box::new(move |_| {
        if let Some((there, may_go_on)) = once.take() {
            there.send(()).unwrap();
            let _ = may_go_on.recv_timeout(Duration::from_secs(30));
        }
    })));
    (is_there, go_on)
}

fn until(what: &str, so: impl Fn() -> bool) {
    let started = Instant::now();
    while !so() {
        assert!(started.elapsed() < Duration::from_secs(30), "not in 30 s: {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Somebody else's write to the disk cache, which all databases of a process share, hangs. Whoever waited for that with a database in hand couldn't renew its write
/// lease, and commits that said OK are still in memory then.
#[test]
fn nobody_waits_for_somebody_elses_write_to_the_disk_cache() {
    let dir = std::env::temp_dir().join(format!("lb-busy-cache-{}", uuid::Uuid::new_v4().simple()));
    let store = Arc::new(Store::default());
    let open = |prefix: &str, sync_mode, write_lease| {
        let mut o = S3VfsOptions::new(prefix);
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (sync_mode, write_lease, 60_000, 0);
        (o.cache_pages, o.disk_cache_dir, o.disk_cache_bytes) = (4, Some(dir.clone()), 8 << 20);
        S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap()
    };
    let (batched, strict) = (open("app", SyncMode::Batched, true), open("strict", SyncMode::Strict, true));
    for db in [&batched, &strict] {
        let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t SELECT zeroblob(1000) FROM n";
        db.conn().execute_batch(&format!("CREATE TABLE t(v); {rows}")).unwrap();
        db.flush().unwrap();
        leave_alone(&db.state.inner);
    }
    open("later", SyncMode::Strict, true).conn().execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES(1)").unwrap();
    let reader = Mutex::new(open("app", SyncMode::Batched, false));
    leave_alone(&reader.lock().state.inner);
    let cache = batched.state.inner.lock().disk_cache.clone().unwrap();
    let rows = |db: &S3SqliteDb| db.conn().query_row("SELECT count(*) FROM t WHERE length(v) > 0", [], |r| r.get::<_, i64>(0)).unwrap();
    // This can run on a thread that renews leases.
    let refresh = "what another process has written";
    let steps: [(&str, &dyn Fn()); 8] = [
        ("a COMMIT that uploads itself", &|| assert!(insert(&strict, 1))),
        ("an upload in the background", &|| assert!(insert(&batched, 1) && batched.flush().is_ok())),
        (refresh, &|| assert!(reader.lock().catch_up().is_ok())),
        ("a page that is read", &|| assert_eq!((rows(&batched), rows(&strict), rows(&reader.lock())), (301, 301, 301))),
        ("a cleanup", &|| _ = batched.compact_and_gc().unwrap()),
        ("the lease", &|| _ = batched.poll_write_lease_once()),
        ("a database that is opened", &|| assert_eq!(rows(&open("later", SyncMode::Batched, false)), 1)),
        ("the status", &|| assert!(batched.stats().disk_cache_pages > 0)),
    ];
    let mut waited = Vec::new();
    for (what, step) in steps {
        // A refresh leaves its pages to a thread. If that still writes, it would be the one that is held up here.
        until("nobody writes for the step before", || cache.on_their_way() == 0);
        if what == refresh {
            cache.forget_all(); // or its pages are there already
        }
        let ((has_it, is_taken), (go_on, may_go)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        let was_free_to_go = Arc::new(AtomicBool::new(false));
        let (is_free, first) = (Arc::clone(&was_free_to_go), Mutex::new(Some((has_it, may_go))));
        *cache.before_disk.lock() = Some(Arc::new(move |_| {
            let first = first.lock().take();
            // Whoever waits for it lets it run into this limit. A slow machine doesn't matter then.
            if let Some((has_it, may_go)) = first {
                has_it.send(()).unwrap();
                is_free.store(may_go.recv_timeout(Duration::from_secs(10)).is_ok(), Ordering::SeqCst);
            }
        }));
        std::thread::scope(|threads| {
            threads.spawn(|| cache.insert(what, 0, &[0; 4096]));
            is_taken.recv().unwrap();
            step();
            let _ = go_on.send(());
        });
        if !was_free_to_go.load(Ordering::SeqCst) {
            waited.push(what);
        }
    }
    *cache.before_disk.lock() = None;
    assert!(waited.is_empty(), "waited for the disk: {waited:?}");
    // The next commit gets there before the upload is over, so whoever closes the database then leaves nothing behind.
    let before = cache.len();
    assert!(insert(&batched, 2) && batched.flush().unwrap());
    assert!(cache.len() > before);
    assert_eq!(rows(&batched), 302);
    drop((batched, strict, reader));
    let file = cache.path().to_path_buf();
    drop(cache);
    assert!(!file.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The upload is over, and only the write to the disk cache hangs, or takes long. The next commits say OK, so they have to go up as well.
#[test]
fn commits_go_up_while_the_disk_hangs() {
    for hangs in [true, false] {
        let dir = std::env::temp_dir().join(format!("lb-goes-on-{}", uuid::Uuid::new_v4().simple()));
        let store = Arc::new(Store::default());
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, 60_000, 0);
        (o.disk_cache_dir, o.disk_cache_bytes) = (Some(dir.clone()), 8 << 20);
        let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
        db.conn().execute_batch("CREATE TABLE t(v)").unwrap();
        db.flush().unwrap();
        leave_alone(&db.state.inner);
        let cache = db.state.inner.lock().disk_cache.clone().unwrap();
        let (is_well, now, most) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (well, writers, at_most, began) = (Arc::clone(&is_well), Arc::clone(&now), Arc::clone(&most), Instant::now());
        *cache.before_disk.lock() = Some(Arc::new(move |op| {
            if op == "write" {
                at_most.fetch_max(writers.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                let waits = if hangs { Duration::from_secs(20).saturating_sub(began.elapsed()) } else { Duration::from_millis(200) };
                let until = Instant::now() + waits;
                while !well.load(Ordering::SeqCst) && Instant::now() < until {
                    std::thread::sleep(Duration::from_millis(5));
                }
                writers.fetch_sub(1, Ordering::SeqCst);
            }
        }));
        for n in 1..=4 {
            let before = store.uploads();
            let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30) INSERT INTO t SELECT zeroblob(3500) FROM n";
            db.conn().execute_batch(rows).unwrap();
            assert!(db.flush().unwrap() && store.uploads() > before, "commit {n}, hangs: {hangs}");
        }
        assert!(began.elapsed() < Duration::from_secs(15), "they waited for the disk, hangs: {hangs}");
        assert_eq!(most.load(Ordering::SeqCst), 1, "only one thread stays behind, hangs: {hangs}");
        is_well.store(true, Ordering::SeqCst);
        // The one that has waited is still written.
        until("it writes again", || now.load(Ordering::SeqCst) == 0 && cache.len() > 20);
        *cache.before_disk.lock() = None;
        drop((db, cache));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Each connection has a state of its own here, as with `sync=strict`, but the disk cache is there for all of them. One has an open read while another one commits,
/// and the cleanups after that delete the files of the old version. Its pages are only on the disk then.
#[test]
fn an_open_read_goes_on_after_another_connections_cleanups() {
    let dir = std::env::temp_dir().join(format!("lb-open-read-{}", uuid::Uuid::new_v4().simple()));
    let store = Arc::new(Store::default());
    let open = |write_lease| {
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.cache_pages, o.retain_txids) = (SyncMode::Strict, write_lease, 60_000, 4, 1);
        (o.disk_cache_dir, o.disk_cache_bytes) = (Some(dir.clone()), 8 << 20);
        S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap()
    };
    let writer = open(true);
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t SELECT zeroblob(3500) FROM n";
    writer.conn().execute_batch(&format!("CREATE TABLE t(v); {rows}")).unwrap();
    writer.compact_and_gc().unwrap();
    let mut reader = open(false);
    leave_alone(&reader.state.inner);
    // Other databases have filled the cache before, so each new page pushes out an old one.
    let cache = reader.state.inner.lock().disk_cache.clone().unwrap();
    (0..cache.max_slots() as u64).for_each(|n| cache.insert("another", n, &[0; 4096]));
    let read = |db: &S3SqliteDb| db.conn().query_row("SELECT count(*) FROM t WHERE length(v) > 0", [], |r| r.get::<_, i64>(0));
    let files = || store.objects.lock().keys().filter(|key| key.starts_with("app/snapshots/")).cloned().collect::<Vec<_>>();
    reader.conn().execute_batch("PRAGMA cache_size = 1").unwrap();
    assert_eq!(read(&reader).unwrap(), 300);
    reader.conn().execute_batch("BEGIN; SELECT * FROM t LIMIT 1").unwrap();
    let before = files();
    for round in 1..=3 {
        assert!(insert(&writer, round));
        writer.compact_and_gc().unwrap();
    }
    let now = files();
    assert!(!before.is_empty() && before.iter().all(|file| !now.contains(file)), "the old files are still there: {before:?}, {now:?}");
    assert_eq!(read(&reader).unwrap(), 300);
    reader.conn().execute_batch("COMMIT").unwrap();
    reader.catch_up().unwrap();
    assert_eq!(read(&reader).unwrap(), 303);
    assert_eq!(cache.len(), cache.max_slots());
    drop((writer, reader, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same if the pages have come only while the cleanup was running, whoever has fetched them. The cleanup still knows them by the same names. They are also needed by a read
/// that begins right after it, if its connection hasn't looked for a newer version yet.
#[test]
fn what_another_connection_needs_stays_on_the_disk_after_a_cleanup() {
    for (begins_after_it, somebody_else_fetches) in [(false, false), (true, false), (false, true)] {
        let dir = std::env::temp_dir().join(format!("lb-fetched-meanwhile-{}", uuid::Uuid::new_v4().simple()));
        let store = Arc::new(Store::default());
        let open = |write_lease| {
            let mut o = S3VfsOptions::new("app");
            (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.cache_pages, o.retain_txids) = (SyncMode::Strict, write_lease, 60_000, 4, 1);
            (o.disk_cache_dir, o.disk_cache_bytes) = (Some(dir.clone()), 8 << 20);
            S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap()
        };
        let writer = open(true);
        let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t SELECT zeroblob(3500) FROM n";
        writer.conn().execute_batch(&format!("CREATE TABLE t(v); {rows}")).unwrap();
        writer.compact_and_gc().unwrap();
        let (reader, third) = (open(false), open(false));
        let cache = reader.state.inner.lock().disk_cache.clone().unwrap();
        cache.forget_all();
        // Other databases have filled the cache before.
        (0..cache.max_slots() as u64).for_each(|n| cache.insert("another", n, &[0; 4096]));
        let conn = reader.open_pooled_conn().unwrap();
        conn.execute_batch("PRAGMA cache_size = 1").unwrap();
        let another = somebody_else_fetches.then(|| third.open_pooled_conn().unwrap());
        let begin = "BEGIN; SELECT * FROM t LIMIT 1";
        if !begins_after_it {
            conn.execute_batch(begin).unwrap();
        }
        let read = |conn: &Connection| conn.query_row("SELECT count(*) FROM t WHERE length(v) > 0", [], |r| r.get::<_, i64>(0));
        let files = || store.objects.lock().keys().filter(|key| key.starts_with("app/snapshots/")).cloned().collect::<Vec<_>>();
        let before = files();
        assert!(insert(&writer, 1));
        let (tells, seen) = std::sync::mpsc::channel();
        let mut once = Some(conn);
        *store.hook.lock() = Some(("put app/snapshots/", Box::new(move |_| once.take().into_iter().for_each(|conn| tells.send((read(another.as_ref().unwrap_or(&conn)), conn)).unwrap()))));
        writer.compact_and_gc().unwrap();
        let (rows, conn) = seen.try_recv().expect("the cleanup has uploaded nothing");
        assert_eq!(rows.unwrap(), 300);
        if begins_after_it {
            conn.execute_batch(begin).unwrap();
        }
        for round in 2..=3 {
            assert!(insert(&writer, round));
            writer.compact_and_gc().unwrap();
        }
        let now = files();
        assert!(!before.is_empty() && before.iter().all(|file| !now.contains(file)), "the old files are still there: {before:?}, {now:?}");
        assert_eq!(read(&conn), Ok(300), "the read begins after the cleanup: {begins_after_it}, somebody else has fetched the pages: {somebody_else_fetches}");
        conn.execute_batch("COMMIT").unwrap();
        drop((conn, writer, reader, third, cache));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// This server only follows. What it learns along with the other one's commits is worth a place on the disk, too: its memory is small, and once the other one has cleaned
/// up, an open read gets these pages from nowhere else. But nobody waits for the disk there: that can be the thread that renews leases.
#[test]
fn what_a_refresh_brings_goes_to_the_disk_and_nobody_waits_for_that() {
    let dir = std::env::temp_dir().join(format!("lb-follows-{}", uuid::Uuid::new_v4().simple()));
    let store = Arc::new(Store::default());
    let open = |follows: bool| {
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.cache_pages, o.retain_txids) = (SyncMode::Strict, 4, 1);
        if follows {
            (o.disk_cache_dir, o.disk_cache_bytes) = (Some(dir.clone()), 8 << 20);
        }
        S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap()
    };
    let writer = open(false);
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t SELECT i, zeroblob(3500) FROM n";
    writer.conn().execute_batch(&format!("CREATE TABLE t(id INTEGER PRIMARY KEY, v); {rows}")).unwrap();
    writer.compact_and_gc().unwrap();
    let mut follower = open(true);
    let read = |db: &S3SqliteDb| db.conn().query_row("SELECT count(*) FROM t WHERE length(v) > 0", [], |r| r.get::<_, i64>(0));
    follower.conn().execute_batch("PRAGMA cache_size = 1").unwrap();
    assert_eq!(read(&follower).unwrap(), 300);
    let cache = follower.state.inner.lock().disk_cache.clone().unwrap();
    let before = cache.len();
    // One right after the other, so the disk isn't through with the last one yet.
    for id in 1..=40 {
        writer.conn().execute("UPDATE t SET v = zeroblob(3400) WHERE id = ?1", [id * 7]).unwrap();
        follower.catch_up().unwrap();
    }
    let began = Instant::now();
    while cache.len() < before + 80 && began.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5)); // each has two pages: this one, and the first one of the database
    }
    follower.conn().execute_batch("BEGIN; SELECT * FROM t LIMIT 1").unwrap();
    for id in 1..=2 {
        writer.conn().execute("UPDATE t SET v = zeroblob(3300) WHERE id = ?1", [id]).unwrap();
        writer.compact_and_gc().unwrap();
    }
    assert_eq!(read(&follower), Ok(300));
    follower.conn().execute_batch("COMMIT").unwrap();
    // Now the disk hangs.
    let (hangs, writes) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicUsize::new(0)));
    let (still, counts) = (Arc::clone(&hangs), Arc::clone(&writes));
    *cache.before_disk.lock() = Some(Arc::new(move |op| {
        if op == "write" {
            counts.fetch_add(1, Ordering::SeqCst);
            until("the disk is well", || !still.load(Ordering::SeqCst));
        }
    }));
    let began = Instant::now();
    for id in 1..=20 {
        writer.conn().execute("UPDATE t SET v = zeroblob(3200) WHERE id = ?1", [id]).unwrap();
        follower.catch_up().unwrap();
    }
    assert!(began.elapsed() < Duration::from_secs(10), "it waited for the disk: {:?}", began.elapsed());
    until("a write has begun", || writes.load(Ordering::SeqCst) > 0);
    assert_eq!(writes.load(Ordering::SeqCst), 1, "only one thread stays behind");
    hangs.store(false, Ordering::SeqCst);
    *cache.before_disk.lock() = None;
    assert_eq!(read(&follower).unwrap(), 300);
    drop((writer, follower, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Some databases with one disk cache for all of them, and what a test sends there.
fn with_a_disk_cache(dir: &std::path::Path, names: &[&str]) -> (Vec<S3SqliteDb>, Arc<DiskPageCache>) {
    let store = Arc::new(Store::default());
    let open = |name: &&str| {
        let mut o = S3VfsOptions::new(*name);
        (o.sync_mode, o.flush_interval_ms, o.cache_pages) = (SyncMode::Batched, 0, 4);
        (o.disk_cache_dir, o.disk_cache_bytes) = (Some(dir.to_path_buf()), 64 << 20);
        let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
        db.conn().execute_batch("CREATE TABLE t(n, v)").unwrap();
        db.flush().unwrap();
        db
    };
    let dbs: Vec<_> = names.iter().map(open).collect();
    let cache = dbs[0].state.inner.lock().disk_cache.clone().unwrap();
    until("the first pages are there", || cache.on_their_way() == 0);
    (dbs, cache)
}

fn one_page(db: &S3SqliteDb, name: &str) -> ForDiskCache {
    let mut file = db.state.inner.lock().for_disk_cache(name.into()).unwrap();
    file.pages.push((0, vec![7; 4096]));
    file
}

/// Each database has a line of its own for the disk, and a process can have a hundred of them. While the disk hangs, all these lines together may not fill the memory.
#[test]
fn while_the_disk_hangs_all_databases_together_keep_16_mb() {
    let dir = std::env::temp_dir().join(format!("lb-all-together-{}", uuid::Uuid::new_v4().simple()));
    let (dbs, cache) = with_a_disk_cache(&dir, &["a", "b", "c", "d"]);
    let (is_well, stuck) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
    let (well, counts) = (Arc::clone(&is_well), Arc::clone(&stuck));
    *cache.before_disk.lock() = Some(Arc::new(move |op| {
        if op == "write" && !well.load(Ordering::SeqCst) {
            counts.fetch_add(1, Ordering::SeqCst);
            until("the disk is well", || well.load(Ordering::SeqCst));
        }
    }));
    let began = Instant::now();
    dbs.iter().for_each(|db| assert!(ForDiskCache::hand_over(vec![one_page(db, "stuck")]).is_ok()));
    // In the first second, a read would write what it has fetched as well, and get stuck.
    until("each has a write that is stuck, and the others know it", || stuck.load(Ordering::SeqCst) == 4 && cache.hangs());
    let mut most = 0;
    // About 1.6 MB each, so 6 MB from each database, and 26 MB from all of them.
    for n in 1..=4 {
        for db in &dbs {
            let rows = format!("WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 400) INSERT INTO t SELECT {n}, zeroblob(3500) FROM i");
            db.conn().execute_batch(&rows).unwrap();
            db.flush().unwrap(); // if the COMMIT hasn't uploaded it already, because it's large
            most = most.max(cache.on_their_way());
        }
    }
    assert!(began.elapsed() < Duration::from_secs(15), "they waited for the disk");
    assert!((12 << 20..=16 << 20).contains(&most), "they kept {most} bytes");
    is_well.store(true, Ordering::SeqCst);
    until("all of it is written", || cache.on_their_way() == 0);
    *cache.before_disk.lock() = None;
    for db in &dbs {
        let rows: String = db.conn().query_row("SELECT group_concat(n || ':' || c) FROM (SELECT n, count(*) c FROM t WHERE v = zeroblob(3500) GROUP BY n ORDER BY n)", [], |r| r.get(0)).unwrap();
        assert_eq!(rows, "1:400,2:400,3:400,4:400");
        assert_eq!(db.conn().query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
        insert_one_more(db, &cache);
    }
    drop((dbs, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

fn insert_one_more(db: &S3SqliteDb, cache: &DiskPageCache) {
    let before = cache.len();
    db.conn().execute_batch("INSERT INTO t VALUES (9, zeroblob(3500))").unwrap();
    assert!(db.flush().unwrap());
    until("the disk gets it", || cache.len() > before);
}

/// The disk is well, and only has a lot to do for another database. An open read can need these pages, so an upload waits for a place. A refresh doesn't: it can be on
/// the thread that renews leases.
#[test]
fn an_upload_waits_for_room_while_the_disk_is_busy() {
    let dir = std::env::temp_dir().join(format!("lb-busy-disk-{}", uuid::Uuid::new_v4().simple()));
    let (dbs, cache) = with_a_disk_cache(&dir, &["app"]);
    let slow = Mutex::new(Some(()));
    *cache.before_disk.lock() = Some(Arc::new(move |op| {
        if op == "write" && slow.lock().take().is_some() {
            std::thread::sleep(Duration::from_millis(500));
        }
    }));
    let anothers = cache.makes_room(crate::disk_cache::AT_MOST_ON_THEIR_WAY, false);
    assert!(ForDiskCache::hand_over(vec![one_page(&dbs[0], "first")]).is_ok_and(|is_done| is_done.is_some()), "nobody is before it");
    assert!(ForDiskCache::hand_over(vec![one_page(&dbs[0], "refresh")]).is_err());
    std::thread::scope(|threads| {
        threads.spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            drop(anothers);
        });
        one_page(&dbs[0], "upload").write();
    });
    until("all of it is written", || cache.on_their_way() == 0);
    assert_eq!(["first", "refresh", "upload"].map(|name| cache.get(name, 0).is_some()), [true, false, true]);
    drop((dbs, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Whatever goes wrong with one of them: those behind it are written, those of other databases as well, and nothing stays taken.
#[test]
fn a_write_to_the_disk_that_panics_gives_everything_back() {
    let dir = std::env::temp_dir().join(format!("lb-panics-{}", uuid::Uuid::new_v4().simple()));
    let (dbs, cache) = with_a_disk_cache(&dir, &["app", "other"]);
    let ((go_on, may_go), first) = (std::sync::mpsc::channel::<()>(), Mutex::new(true));
    let may_go = Mutex::new(may_go);
    *cache.before_disk.lock() = Some(Arc::new(move |op| {
        if op == "write" && std::mem::take(&mut *first.lock()) {
            let _ = may_go.lock().recv_timeout(Duration::from_secs(20));
            panic!("on purpose");
        }
    }));
    for name in ["panics", "behind it"] {
        assert!(ForDiskCache::hand_over(vec![one_page(&dbs[0], name)]).is_ok());
    }
    go_on.send(()).unwrap();
    until("nothing is on its way", || cache.on_their_way() == 0);
    assert_eq!(["panics", "behind it"].map(|name| cache.get(name, 0).is_some()), [false, true]);
    // A slot that nobody gives back looks like a write that takes this long.
    std::thread::sleep(crate::disk_cache::HANGS);
    dbs.iter().rev().for_each(|db| insert_one_more(db, &cache));
    drop((dbs, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The parent's disk hangs, and all the room is taken. A forked child has none of the parent's threads, so nobody would ever give it back there.
#[cfg(unix)]
#[test]
#[ignore = "forks, so it must run alone"]
fn a_forked_child_has_its_own_room_for_the_disk() {
    let dir = std::env::temp_dir().join(format!("lb-forked-{}", uuid::Uuid::new_v4().simple()));
    let (dbs, cache) = with_a_disk_cache(&dir, &["app"]);
    let all = cache.makes_room(crate::disk_cache::AT_MOST_ON_THEIR_WAY, false);
    // SAFETY: the child uses nothing of its parent's, and exits without unwinding or running exit handlers.
    let status = unsafe {
        let pid = libc::fork();
        if pid == 0 {
            libc::alarm(60); // ends the child if it hangs
            // After a panic, its only thread would end, and the process would say that all is well.
            let ok = std::panic::catch_unwind(|| {
                let (dbs, cache) = with_a_disk_cache(&dir, &["app"]);
                *cache.before_disk.lock() = Some(Arc::new(|_| std::thread::sleep(Duration::from_millis(100))));
                let has_room = ["first", "behind it"].map(|name| ForDiskCache::hand_over(vec![one_page(&dbs[0], name)]).is_ok());
                until("both are written", || cache.on_their_way() == 0);
                has_room == [true; 2] && ["first", "behind it"].iter().all(|name| cache.get(name, 0).is_some())
            });
            libc::_exit(if matches!(ok, Ok(true)) { 0 } else { 1 });
        }
        let mut status = 0;
        assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
        status
    };
    assert!(!libc::WIFSIGNALED(status), "the child hangs or crashes: signal {}", libc::WTERMSIG(status));
    assert_eq!(libc::WEXITSTATUS(status), 0);
    drop((all, dbs, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Not even for the second that an upload waits: it can be on the thread that renews leases, and it has its database in hand. Whoever waits does so each time, and a busy
/// machine isn't slow five times in a row.
#[test]
fn a_refresh_does_not_wait_a_second_for_the_disk() {
    let dir = std::env::temp_dir().join(format!("lb-no-second-{}", uuid::Uuid::new_v4().simple()));
    let store = Arc::new(Store::default());
    let open = |follows: bool| {
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.cache_pages) = (SyncMode::Strict, 4);
        if follows {
            (o.disk_cache_dir, o.disk_cache_bytes) = (Some(dir.clone()), 8 << 20);
        }
        S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap()
    };
    let writer = open(false);
    writer.conn().execute_batch("CREATE TABLE t(v)").unwrap();
    let mut follower = open(true);
    let cache = follower.state.inner.lock().disk_cache.clone().unwrap();
    let took = (1..=5).map(|id| {
        until("nothing is on its way", || cache.on_their_way() == 0);
        let (hangs, begun) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicBool::new(false)));
        let (still, begins) = (Arc::clone(&hangs), Arc::clone(&begun));
        *cache.before_disk.lock() = Some(Arc::new(move |op| {
            if op == "write" {
                begins.store(true, Ordering::SeqCst);
                until("the disk is well", || !still.load(Ordering::SeqCst));
            }
        }));
        assert!(insert(&writer, id));
        let began = Instant::now();
        follower.catch_up().unwrap();
        let took = began.elapsed();
        until("it was on its way to the disk", || begun.load(Ordering::SeqCst));
        hangs.store(false, Ordering::SeqCst);
        took
    });
    let took: Vec<_> = took.collect();
    assert!(took.iter().any(|took| *took < crate::disk_cache::HANGS / 2), "it waits each time: {took:?}");
    *cache.before_disk.lock() = None;
    drop((writer, follower, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Reads go on during a cleanup. What they fetch has its old name, and nobody asks for that any more afterwards. It must not push out pages that are needed.
#[test]
fn what_is_fetched_during_a_cleanup_doesnt_stay_on_the_disk() {
    let dir = std::env::temp_dir().join(format!("lb-old-names-{}", uuid::Uuid::new_v4().simple()));
    let store = Arc::new(Store::default());
    let mut o = S3VfsOptions::new("app");
    (o.cache_pages, o.disk_cache_dir, o.disk_cache_bytes) = (4, Some(dir.clone()), 8 << 20);
    let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t SELECT zeroblob(3500) FROM n";
    db.conn().execute_batch(&format!("CREATE TABLE t(v); {rows}")).unwrap();
    assert!(insert(&db, 1)); // or there is nothing to clean up
    let cache = db.state.inner.lock().disk_cache.clone().unwrap();
    let reader = db.open_pooled_conn().unwrap();
    let its_cache = Arc::downgrade(&cache);
    let mut once = Some(move || {
        let cache = its_cache.upgrade().unwrap();
        cache.forget_all(); // so all of them come from the bucket now
        let rows = reader.query_row("SELECT count(*) FROM t WHERE length(v) > 0", [], |r| r.get::<_, i64>(0)).unwrap();
        (rows, cache.len())
    });
    let (tells, seen) = std::sync::mpsc::channel();
    *store.hook.lock() = Some(("put app/snapshots/", Box::new(move |_| once.take().into_iter().for_each(|reads| tells.send(reads()).unwrap()))));
    db.compact_and_gc().unwrap();
    let (rows, fetched) = seen.try_recv().expect("the cleanup has uploaded nothing");
    assert!(rows == 301 && fetched >= 300, "{rows} rows, {fetched} pages");
    // Only the new ones, and a few that weren't in this cleanup.
    let (there, pages) = (cache.len(), db.stats().commit_pages as usize);
    assert!((pages..pages + 10).contains(&there), "{there} pages on the disk, and the database has {pages}");
    drop((db, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A page can leave the disk cache between the look into its index and the read. Then it comes from the bucket, and SQLite notices nothing.
#[test]
fn a_page_that_has_just_left_the_disk_comes_from_the_bucket() {
    let dir = std::env::temp_dir().join(format!("lb-just-left-{}", uuid::Uuid::new_v4().simple()));
    let mut o = S3VfsOptions::new("app");
    (o.cache_pages, o.disk_cache_dir, o.disk_cache_bytes) = (4, Some(dir.clone()), 8 << 20);
    let db = S3SqliteDb::open_with_store(Arc::new(Store::default()) as Arc<dyn BlockingObjectStore>, o).unwrap();
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t SELECT zeroblob(3500) FROM n";
    db.conn().execute_batch(&format!("CREATE TABLE t(v); {rows}; PRAGMA cache_size = 1")).unwrap();
    let read = || db.conn().query_row("SELECT count(*) FROM t WHERE length(v) > 0", [], |r| r.get::<_, i64>(0));
    assert_eq!(read().unwrap(), 300);
    let cache = db.state.inner.lock().disk_cache.clone().unwrap();
    let (its_cache, times) = (Arc::downgrade(&cache), Arc::new(AtomicUsize::new(0)));
    let counts = Arc::clone(&times);
    *cache.before_disk.lock() = Some(Arc::new(move |op| {
        if op == "read" {
            its_cache.upgrade().unwrap().forget_all();
            counts.fetch_add(1, Ordering::SeqCst);
        }
    }));
    assert_eq!(read().unwrap(), 300);
    assert!(times.load(Ordering::SeqCst) > 0, "no page came from the disk");
    *cache.before_disk.lock() = None;
    drop((db, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// While one connection reads a page from the disk, another one finds a file gone from the bucket, and loads the newer version. The page from the disk is an old one
/// then, and must not get into the memory cache.
#[test]
fn a_page_that_was_replaced_while_it_was_read_is_not_kept() {
    let dir = std::env::temp_dir().join(format!("lb-replaced-page-{}", uuid::Uuid::new_v4().simple()));
    let store = Arc::new(Store::default());
    let open = |write_lease| {
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.cache_pages) = (SyncMode::Strict, write_lease, 60_000, 64);
        (o.disk_cache_dir, o.disk_cache_bytes) = (Some(dir.clone()), 8 << 20);
        S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap()
    };
    let mut writer = open(true);
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) INSERT INTO t SELECT i, 1, zeroblob(3500) FROM n";
    writer.conn().execute_batch(&format!("CREATE TABLE t(id INTEGER PRIMARY KEY, v, pad); {rows}")).unwrap();
    let reader = open(false);
    leave_alone(&reader.state.inner);
    let read = |sql: &str| {
        reader.conn().execute_batch("PRAGMA shrink_memory").unwrap(); // SQLite's own copies
        reader.conn().query_row(sql, [], |r| r.get::<_, i64>(0))
    };
    assert_eq!(read("SELECT sum(v) FROM t WHERE length(pad) > 0").unwrap(), 300);
    let cache = reader.state.inner.lock().disk_cache.clone().unwrap();
    let ((reads, is_reading), (go_on, may_go)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    let first = Mutex::new(Some((reads, may_go)));
    *cache.before_disk.lock() = Some(Arc::new(move |op| {
        let first = (op == "read").then(|| first.lock().take()).flatten();
        if let Some((reads, may_go)) = first {
            reads.send(()).unwrap();
            may_go.recv_timeout(Duration::from_secs(20)).unwrap();
        }
    }));
    let (inner, writer) = (Arc::clone(&reader.state.inner), &mut writer);
    std::thread::scope(|threads| {
        threads.spawn(move || {
            is_reading.recv_timeout(Duration::from_secs(10)).expect("the page isn't on the disk");
            writer.conn().execute("UPDATE t SET v = 2", []).unwrap();
            inner.lock().load_initial_index().unwrap();
            go_on.send(()).unwrap();
        });
        // It can fail: its transaction began with the old version.
        let _ = read("SELECT v FROM t WHERE id = 150");
    });
    *cache.before_disk.lock() = None;
    assert_eq!(read("SELECT v FROM t WHERE id = 150").unwrap(), 2);
    assert_eq!(read("SELECT sum(v) FROM t WHERE length(pad) > 0").unwrap(), 600);
    drop((reader, cache));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The disk hangs, once at each place where a database writes there or reads from it. Another one in the same process uploads and renews its lease
/// meanwhile, and the first one could renew its own.
#[test]
fn a_disk_that_hangs_costs_no_lease() {
    let dir = std::env::temp_dir().join(format!("lb-hanging-disk-{}", uuid::Uuid::new_v4().simple()));
    let (store, memory) = (Arc::new(Store::default()), SharedRamCache::new(256 << 10));
    let open = |prefix: &str, sync_mode| {
        let mut o = S3VfsOptions::new(prefix);
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (sync_mode, true, 60_000, 0);
        (o.shared_ram_cache, o.disk_cache_dir, o.disk_cache_bytes) = (Some(memory.clone()), Some(dir.clone()), 8 << 20);
        let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
        leave_alone(&db.state.inner);
        db
    };
    let new = |prefix: &str, sync_mode, rows: usize| {
        let db = open(prefix, sync_mode);
        let rows = format!("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) INSERT INTO t SELECT zeroblob(1000) FROM n");
        db.conn().execute_batch(&format!("CREATE TABLE t(v); {rows}")).unwrap();
        db.flush().unwrap();
        db
    };
    drop(new("later", SyncMode::Strict, 1)); // small, so opening it loads all of it
    let (batched, strict, mut other) = (new("app", SyncMode::Batched, 400), new("strict", SyncMode::Strict, 1), new("other", SyncMode::Batched, 1));
    let cache = other.state.inner.lock().disk_cache.clone().unwrap();
    // SQLite forgets its own pages first. Our memory cache holds only a part of them.
    let read = |db: &S3SqliteDb| {
        db.conn().execute_batch("PRAGMA shrink_memory").unwrap();
        db.conn().query_row("SELECT count(*) FROM t WHERE length(v) > 0", [], |r| r.get::<_, i64>(0)).unwrap()
    };
    // What happens, how it touches the disk, and whose lease it is.
    type Step<'a> = (&'static str, &'static str, &'a S3SqliteDb, &'a dyn Fn());
    let steps: [Step; 5] = [
        ("an upload", "write", &batched, &|| assert!(insert(&batched, 1) && batched.flush().is_ok())),
        ("a COMMIT that uploads itself", "write", &strict, &|| assert!(insert(&strict, 1))),
        ("a page from the disk", "read", &batched, &|| assert!(read(&batched) > 400)),
        ("a database that is opened", "write", &strict, &|| {
            cache.forget_all();
            drop(open("later", SyncMode::Strict));
        }),
        ("a page from the bucket", "write", &batched, &|| {
            cache.forget_all();
            assert!(read(&batched) > 400);
        }),
    ];
    let mut held_up = Vec::new();
    for (what, hangs, own, step) in steps {
        let ((hung, is_hanging), (go_on, may_go)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        let (first, still_hangs) = (Mutex::new(Some((hung, may_go))), Arc::new(AtomicBool::new(true)));
        let hangs_for_long = Arc::clone(&still_hangs);
        *cache.before_disk.lock() = Some(Arc::new(move |op| {
            let first = (op == hangs).then(|| first.lock().take()).flatten();
            if let Some((hung, may_go)) = first {
                hung.send(()).unwrap();
                hangs_for_long.store(may_go.recv_timeout(Duration::from_secs(20)).is_ok(), Ordering::SeqCst);
            }
        }));
        let (other, own) = (&mut other, Arc::clone(&own.state.inner));
        let went_on = std::thread::scope(|threads| {
            let goes_on = threads.spawn(move || {
                is_hanging.recv_timeout(Duration::from_secs(10)).unwrap_or_else(|_| panic!("the disk wasn't touched: {what}"));
                // An upload waits for the disk only for `HANGS`. A database that isn't free before that has waited along.
                let own_is_free = own.try_lock_until(Instant::now() + crate::disk_cache::HANGS / 2).is_some();
                assert!(insert(other, 2) && other.flush().is_ok());
                other.poll_write_lease_once();
                // All of that while the disk still hangs. How long it takes on a slow machine doesn't matter.
                own_is_free && still_hangs.load(Ordering::SeqCst) && go_on.send(()).is_ok()
            });
            step();
            goes_on.join().unwrap()
        });
        *cache.before_disk.lock() = None;
        if !went_on {
            held_up.push(what);
        }
    }
    assert!(held_up.is_empty(), "held up a lease while the disk was hanging: {held_up:?}");
    drop((batched, strict, other));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The last connection is closed while something in the background still has a request under way. The next process can write at once,
/// and what comes back later harms nobody.
#[test]
fn the_last_close_gives_the_lease_back_whatever_goes_on_in_the_background() {
    for what in ["get app/write_lock.json", "list app/ltx/", "put app/snapshots/"] {
        let store = Arc::new(Store::default());
        let compacts = what.contains("snapshots");
        let (last, inner) = last_connection(&store, |o| (o.compact_every_txids, o.async_compact) = (if compacts { 2 } else { 0 }, true));
        let (is_there, go_on) = hold(&store, what);
        let look = Arc::clone(&inner);
        let look = std::thread::spawn(move || match what {
            "get app/write_lock.json" => drop(poll_write_lease(&look)),
            "list app/ltx/" => spawn_background_catch_up(look),
            _ => {} // the second commit begins it
        });
        if compacts {
            last.execute_batch("INSERT INTO t VALUES(1); PRAGMA litebucket_flush").unwrap();
        }
        is_there.recv_timeout(Duration::from_secs(30)).unwrap_or_else(|_| panic!("{what} never came"));
        last.execute_batch("INSERT INTO t VALUES(2)").unwrap();
        drop(last);
        assert_eq!((store.lease().owner.as_str(), store.lease().expires_at_ms), ("", 0), "{what}: the next one has to wait");
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
        let next = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
        next.conn().busy_timeout(Duration::ZERO).unwrap();
        assert!(insert(&next, 3), "{what}");
        next.flush().unwrap();
        let lease = store.lease();
        go_on.send(()).unwrap();
        look.join().unwrap();
        until("the background is done", || {
            let g = inner.lock();
            !g.refresh_in_flight.load(Ordering::SeqCst) && !g.compacting_in_flight.load(Ordering::SeqCst)
        });
        assert_eq!((store.lease().owner, store.lease().epoch), (lease.owner, lease.epoch), "{what}: it came back for the lease");
        assert!(inner.lock().lease_held_until.is_none(), "{what}: it believes that it has the lease");
        assert!(insert(&next, 4));
        next.flush().unwrap();
        assert_eq!(stored(&store), if compacts { vec![1, 2, 3, 4] } else { vec![2, 3, 4] }, "{what}");
    }
}

/// While a commit that said OK isn't uploaded, the lease stays, also after the last close.
#[test]
fn the_last_close_keeps_the_lease_for_commits_that_wait() {
    // An upload is under way: the close waits for it.
    let store = Arc::new(Store::default());
    let (last, _inner) = last_connection(&store, |o| o.flush_interval_ms = 20);
    let (is_there, go_on) = hold(&store, "put app/ltx/");
    last.execute_batch("INSERT INTO t VALUES(1)").unwrap();
    is_there.recv_timeout(Duration::from_secs(30)).expect("nobody uploads");
    let closing = std::thread::spawn(move || drop(last));
    std::thread::sleep(Duration::from_millis(200));
    assert!(!closing.is_finished() && store.lease().expires_at_ms > 0, "the lease went before the commit was saved");
    go_on.send(()).unwrap();
    closing.join().unwrap();
    assert_eq!((stored(&store), store.lease().expires_at_ms), (vec![1], 0));
    // Uploads fail. The process keeps the commit and goes on trying, and the lease goes back once it has got through.
    let store = Arc::new(Store::default());
    let (last, inner) = last_connection(&store, |o| o.flush_interval_ms = 20);
    store.uploads_fail.store(true, Ordering::SeqCst);
    last.execute_batch("INSERT INTO t VALUES(1)").unwrap();
    drop(last);
    assert!(store.lease().expires_at_ms > 0 && store.lease().owner == inner.lock().node_id, "given away while a commit waits");
    store.uploads_fail.store(false, Ordering::SeqCst);
    until("the lease goes back", || store.lease().expires_at_ms == 0);
    assert_eq!((stored(&store), inner.lock().commits_that_wait()), (vec![1], 0));
    // A handover is about to write the lease's file. It gives the lease back itself, and the close doesn't wait for it.
    let store = Arc::new(Store::default());
    let (last, inner) = last_connection(&store, |_| ());
    inner.lock().handing_over = true;
    drop(last);
    assert!(store.lease().expires_at_ms > 0, "the close did the handover's work");
}

/// Uploads don't work, and commits have been waiting for so long.
fn no_uploads_for(db: &S3SqliteDb, inner: &Arc<Mutex<DbInner>>, secs: u64) {
    db.flush().unwrap_err();
    let mut g = inner.lock();
    g.lease_held_until = Some(Instant::now() + Duration::from_secs(60));
    g.no_upload.as_mut().expect("a commit waits").since = Instant::now().checked_sub(Duration::from_secs(secs)).unwrap();
}

fn insert(db: &S3SqliteDb, id: i64) -> bool {
    db.conn().execute("INSERT INTO t VALUES(?1)", [id]).is_ok()
}

fn stored(store: &Arc<Store>) -> Vec<i64> {
    let db = S3SqliteDb::open_with_store(Arc::clone(store) as Arc<dyn BlockingObjectStore>, S3VfsOptions::new("app")).unwrap();
    let mut rows = db.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
    rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

/// A server stood still with a commit in its memory. Somebody else has taken the lease, written, and is gone. Without the uploader, nobody uploaded
/// here, so that commit was never found to be lost, and every write said "database is locked" until the app flushed. An app that only flushes after a
/// write that worked never got there.
#[test]
fn without_the_uploader_a_lost_commit_does_not_keep_the_app_from_writing() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    store.change(|lease| lease.expires_at_ms = now() - 1);
    inner.lock().lease_held_until = Instant::now().checked_sub(Duration::from_millis(1));
    let mut o = S3VfsOptions::new("app");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
    let other = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    assert!((0..5).any(|_| insert(&other, 100)));
    other.flush().unwrap();
    drop(other);
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    assert!(insert(&db, 2), "it can never write again");
    assert!(matches!(db.flush(), Err(VfsError::Fenced)), "it doesn't say that a commit is lost");
    // It has been told now, and goes on.
    assert!(insert(&db, 3));
    db.flush().unwrap();
    assert_eq!(stored(&store), [2, 3, 100]);
}

/// The lease goes on, but no upload gets through. After a while the app must hear it. What said OK until then waits, and is
/// saved once the bucket is well.
#[test]
fn without_uploads_a_commit_soon_stops_saying_ok() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    store.uploads_fail.store(true, Ordering::SeqCst);
    no_uploads_for(&db, &inner, 9);
    assert!(insert(&db, 2), "a short fault is nobody's business");
    no_uploads_for(&db, &inner, 10);
    assert!(!insert(&db, 3) && !insert(&db, 4), "it says OK, and nothing gets out of here");
    assert_eq!(inner.lock().commits_that_wait(), 2);
    store.uploads_fail.store(false, Ordering::SeqCst);
    assert!(insert(&db, 5));
    assert_eq!(stored(&store), [1, 2, 5]);
    // From here on, the time begins with the next commit that waits. An idle app doesn't use it up.
    assert!(inner.lock().no_upload.is_none());
    store.uploads_fail.store(true, Ordering::SeqCst);
    assert!(insert(&db, 6), "the first commit after a quiet time");
}

/// Its commits were lost, because somebody else has written. When it gets the lease back, nothing waits any more. But since its
/// last upload that worked, there was only the fault, so the app mustn't hear OK for another ten seconds.
#[test]
fn the_time_without_uploads_goes_on_after_a_loss() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    store.uploads_fail.store(true, Ordering::SeqCst);
    no_uploads_for(&db, &inner, 10);
    // Its lease has run out, and somebody else takes it and writes.
    store.uploads_fail.store(false, Ordering::SeqCst);
    store.change(|lease| lease.expires_at_ms = now() - 1);
    inner.lock().lease_held_until = Instant::now().checked_sub(Duration::from_millis(1));
    let mut o = S3VfsOptions::new("app");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
    let other = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    for db in [&other, &db] {
        db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    }
    assert!(insert(&other, 100));
    other.flush().unwrap();
    db.flush().unwrap_err();
    assert_eq!((stored(&store), inner.lock().commits_that_wait()), (vec![100], 0), "its commit has no place any more");
    other.release_write_lease();
    // The other one has just written, so each commit uploads itself anyway. This would still be true after that.
    assert!(inner.lock().is_stuck(), "it would say OK for another ten seconds");
    store.uploads_fail.store(true, Ordering::SeqCst);
    assert!(!insert(&db, 3));
    store.uploads_fail.store(false, Ordering::SeqCst);
    assert!(insert(&db, 4));
    assert_eq!(stored(&store), [4, 100]);
    inner.lock().lease_shared_at = None;
    store.uploads_fail.store(true, Ordering::SeqCst);
    assert!(insert(&db, 5), "one has got through, so the time begins again");
}

/// None of its uploads gets through, and somebody else has asked for the lease. After ten seconds they get it, although commits
/// wait here, and although this app goes on writing. As long as nobody asks, the lease stays.
#[test]
fn without_uploads_whoever_asks_gets_the_lease() {
    for (asked, secs, renewed) in [(true, 9, true), (true, 10, false), (false, 10, true)] {
        let (store, db, inner) = owner_with_a_waiting_commit();
        store.uploads_fail.store(true, Ordering::SeqCst);
        let end = now() + TTL / 10;
        store.change(|lease| (lease.expires_at_ms, lease.yield_to) = (end, asked.then(|| "other".into())));
        no_uploads_for(&db, &inner, secs);
        {
            let mut g = inner.lock();
            (g.lease_etag, g.lease_held_until) = (None, Some(Instant::now() + Duration::from_millis(500)));
        }
        let _handover = poll_write_lease(&inner);
        assert_eq!(store.lease().expires_at_ms > end, renewed, "asked: {asked}, {secs} s without uploads");
    }
    for asked in [true, false] {
        let (store, db, inner) = owner_with_a_waiting_commit();
        store.uploads_fail.store(true, Ordering::SeqCst);
        store.change(|lease| (lease.expires_at_ms, lease.yield_to) = (now() - 1, asked.then(|| "other".into())));
        no_uploads_for(&db, &inner, 10);
        inner.lock().lease_held_until = Instant::now().checked_sub(Duration::from_millis(1));
        let epoch = store.lease().epoch;
        db.conn().busy_timeout(Duration::from_millis(200)).unwrap();
        assert!(!insert(&db, 2));
        assert_eq!(store.lease().epoch == epoch, asked, "asked: {asked}. Who claims it when it has run out?");
        // Its uploads work again before the other one has come, so it can go on, too.
        store.uploads_fail.store(false, Ordering::SeqCst);
        db.flush().unwrap();
        db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
        assert!(insert(&db, 3), "asked: {asked}");
        db.flush().unwrap();
        assert_eq!(stored(&store), [1, 3]);
    }
}

/// Whoever has asked for the lease may be gone, for example after a deploy that was rolled back. If nothing waits here any more, or
/// the app has no background uploader, no upload shows that the bucket works again. So the owner takes its lease back once there
/// was enough time to fetch it.
#[test]
fn a_lease_that_nobody_fetches_goes_back_to_its_owner() {
    for (ago, writes) in [(TTL / 2, false), (TTL + 1, true)] {
        for waits in [false, true] {
            let (store, db, inner) = owner_that_was_cut_off(ago, waits);
            db.conn().busy_timeout(Duration::from_millis(200)).unwrap();
            assert_eq!(insert(&db, 2), writes, "its time was over {ago} ms ago, a commit waits: {waits}");
            assert_eq!(stored(&store), if writes { vec![1, 2] } else if waits { vec![] } else { vec![1] });
            drop(inner);
        }
    }
}

/// They were only slow: their claim is on its way when the owner takes its lease back. One of the two has it, and no commit is lost.
#[test]
fn a_late_claim_and_the_owner_who_takes_its_lease_back() {
    let (store, db, inner) = owner_that_was_cut_off(TTL + 1, true);
    let mut o = S3VfsOptions::new("app");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
    let other = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    let db = Arc::new(Mutex::new(db));
    let (owner, mut first) = (Arc::clone(&db), true);
    *store.hook.lock() = Some(("put app/write_lock.json", Box::new(move |_| {
        if std::mem::take(&mut first) {
            assert!(insert(&owner.lock(), 2));
        }
    })));
    other.conn().busy_timeout(Duration::ZERO).unwrap();
    assert!(!insert(&other, 100), "both have it");
    assert_eq!(store.lease().owner, inner.lock().node_id);
    // They ask again, and get it in the ordinary way.
    assert!(!insert(&other, 100));
    no_turn(&inner);
    assert!(poll_write_lease(&inner).expect("nobody hands it over").run());
    other.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    assert!(insert(&other, 100));
    other.flush().unwrap();
    assert_eq!(stored(&store), [1, 2, 100]);
}

/// Its last upload that worked was ten seconds ago, somebody else has asked for the lease, and that has run out so long ago. The
/// bucket works again.
fn owner_that_was_cut_off(ago: i64, a_commit_waits: bool) -> (Arc<Store>, S3SqliteDb, Arc<Mutex<DbInner>>) {
    let (store, db, inner) = owner_with_a_waiting_commit();
    if !a_commit_waits {
        db.flush().unwrap();
    }
    store.change(|lease| (lease.expires_at_ms, lease.yield_to) = (now() - ago, Some("other".into())));
    {
        let mut g = inner.lock();
        g.no_upload = Some(NoUpload { since: Instant::now().checked_sub(Duration::from_secs(10)).unwrap(), failed: Some("a test says so".into()) });
        g.lease_held_until = Instant::now().checked_sub(Duration::from_millis(1));
    }
    (store, db, inner)
}

/// As long as another process shares the lease, OK means that the commit is in the bucket, and an upload that fails is an error.
/// That process has asked for the lease, or has it, or has had it. Nothing is there to wait for a handover then.
#[test]
fn while_others_share_the_lease_ok_means_in_the_bucket() {
    let other = |lease: &mut WriteLockRecord, epochs: u64, owner: &str, expires_at_ms: i64| {
        (lease.owner, lease.epoch, lease.expires_at_ms) = (owner.into(), lease.epoch + epochs, expires_at_ms);
    };
    type Change<'a> = Box<dyn Fn(&mut WriteLockRecord) + 'a>;
    // How the owner learns it, and whether it still has the lease then.
    let ways: [(&str, bool, bool, Change); 8] = [
        ("nobody is there", true, false, Box::new(|_| ())),
        ("it has given the lease back itself", false, false, Box::new(|lease| other(lease, 1, "", 0))),
        ("somebody asks", true, true, Box::new(|lease| lease.yield_to = Some("other".into()))),
        ("somebody asks while we don't use it", false, true, Box::new(|lease| {
            (lease.expires_at_ms, lease.yield_to) = (now() - 1, Some("other".into()));
        })),
        ("somebody was killed with it", false, true, Box::new(|lease| other(lease, 1, "other", now() - 1))),
        ("somebody has had it, and gave it back", false, true, Box::new(|lease| other(lease, 3, "", 0))),
        ("somebody has had it, and gave it to us", false, true, Box::new(|lease| other(lease, 3, "", 0))),
        ("somebody has it", false, true, Box::new(|lease| other(lease, 1, "other", now() + 300))),
    ];
    for (way, has_it, shared, change) in ways {
        let (store, db, inner) = owner_with_a_waiting_commit();
        db.flush().unwrap();
        assert!(inner.lock().lease_shared_at.is_none(), "{way}: before");
        db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
        store.change(|lease| {
            change(lease);
            if way.ends_with("to us") {
                (lease.owner, lease.given, lease.expires_at_ms) = (inner.lock().node_id.clone(), true, now() + TTL);
            }
        });
        inner.lock().lease_etag = None;
        if has_it {
            // The handover would give it away. This is about the moment before.
            inner.lock().lease_unused_since = Some(Instant::now());
            assert!(poll_write_lease(&inner).is_none(), "{way}");
        } else {
            inner.lock().lease_held_until = None;
        }
        assert!(insert(&db, 2), "{way}");
        assert_eq!(stored(&store), if shared { vec![1, 2] } else { vec![1] }, "{way}: is it in the bucket?");
        assert_eq!(inner.lock().commits_that_wait(), u64::from(!shared), "{way}");
        db.flush().unwrap();
        store.uploads_fail.store(true, Ordering::SeqCst);
        assert_eq!(insert(&db, 3), !shared, "{way}: it can't upload");
        store.uploads_fail.store(false, Ordering::SeqCst);
        // Ten seconds after their last sign, it says OK from memory again.
        if shared {
            assert!(insert(&db, 4), "{way}: the bucket is well again");
            for (secs, waits) in [(9, 0), (10, 1)] {
                inner.lock().lease_shared_at = Instant::now().checked_sub(Duration::from_secs(secs));
                assert!(insert(&db, 5));
                assert_eq!(inner.lock().commits_that_wait(), waits, "{way}: {secs} s after the last sign");
            }
            db.flush().unwrap();
            assert_eq!(stored(&store), [1, 2, 4, 5, 5], "{way}");
        }
    }
}

/// A new process has waited for the lease. The other one has given it back since, and nobody has it. But it is still there.
#[test]
fn whoever_has_waited_for_the_lease_shares_it() {
    let (store, db, _inner) = owner_with_a_waiting_commit();
    db.flush().unwrap();
    let mut o = S3VfsOptions::new("app");
    (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
    let new = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
    new.conn().busy_timeout(Duration::ZERO).unwrap();
    assert!(!insert(&new, 2), "both have it");
    store.change(|lease| (lease.owner, lease.epoch, lease.expires_at_ms, lease.yield_to) = (String::new(), lease.epoch + 1, 0, None));
    assert!(insert(&new, 3));
    assert_eq!(stored(&store), [1, 3], "it said OK from memory");
}

/// Somebody else waits, and an upload hangs. The lease goes on for commits that said OK. A `COMMIT` that uploads itself hasn't, and
/// its app hears what became of it. So nobody has to wait for that.
#[test]
fn only_commits_that_said_ok_keep_the_lease_from_others() {
    for said_ok in [true, false] {
        let (store, db, inner) = owner_with_a_waiting_commit();
        if !said_ok {
            db.flush().unwrap();
            inner.lock().lease_shared_at = Some(Instant::now());
        }
        let renewed = Arc::new(Mutex::new(None));
        let (bucket, owner, result, mut first) = (Arc::clone(&store), Arc::clone(&inner), Arc::clone(&renewed), true);
        *store.hook.lock() = Some(("put app/ltx/", Box::new(move |_| {
            if std::mem::take(&mut first) {
                let end = now() + TTL / 10;
                bucket.change(|lease| (lease.expires_at_ms, lease.yield_to) = (end, Some("other".into())));
                owner.lock().lease_etag = None;
                let _handover = poll_write_lease(&owner);
                *result.lock() = Some(bucket.lease().expires_at_ms > end);
            }
        })));
        if said_ok {
            db.flush().unwrap();
        } else {
            assert!(insert(&db, 2));
        }
        *store.hook.lock() = None;
        assert_eq!(*renewed.lock(), Some(said_ok), "said OK: {said_ok}. Is the lease renewed?");
    }
}

/// The owner before was killed, and its last upload can still land. That doesn't end with the ten seconds: only once a commit of ours has the
/// number, nobody else's can get it any more.
#[test]
fn after_a_takeover_the_first_commit_is_uploaded_however_late_it_comes() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    db.flush().unwrap();
    store.change(|lease| (lease.owner, lease.epoch, lease.expires_at_ms) = ("other".into(), lease.epoch + 1, now() - 1));
    inner.lock().lease_held_until = None;
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db.conn().execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
    for (row, uploads_itself) in [(2, true), (3, false)] {
        inner.lock().lease_shared_at = None;
        assert!(insert(&db, row));
        assert_eq!(stored(&store).contains(&row), uploads_itself, "row {row}");
    }
}

/// How long an app hears OK from memory while nothing gets through. It doesn't matter whether an upload has failed or has no answer yet.
#[test]
fn how_long_commits_say_ok_without_uploads() {
    let (_store, _db, inner) = owner_with_a_waiting_commit();
    let mut g = inner.lock();
    g.flush_interval_ms = 10;
    for (failed, secs, stuck) in [(false, 9, false), (false, 10, true), (true, 9, false), (true, 10, true)] {
        let since = Instant::now().checked_sub(Duration::from_secs(secs)).unwrap();
        g.no_upload = Some(NoUpload { since, failed: failed.then(|| "a test says so".into()) });
        assert_eq!(g.is_stuck(), stuck, "failed: {failed}, {secs} s");
    }
    g.flush_interval_ms = 0;
}

/// Uploads are slow, but they get through. So the time begins again, although there is always a commit that waits.
#[test]
fn a_slow_upload_that_gets_through_is_no_outage() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    {
        let mut g = inner.lock();
        g.no_upload.as_mut().unwrap().since = Instant::now().checked_sub(Duration::from_secs(9)).unwrap();
        g.lease_held_until = Some(Instant::now() + Duration::from_secs(60));
    }
    let (writes, mut first) = (db.open_pooled_conn().unwrap(), true);
    *store.hook.lock() = Some(("put app/ltx/", Box::new(move |_| {
        if std::mem::take(&mut first) {
            writes.execute_batch("INSERT INTO t VALUES(2)").unwrap();
        }
    })));
    assert!(flush_staged_unlocked(&inner).unwrap());
    let g = inner.lock();
    assert_eq!(g.commits_that_wait(), 1, "the one from the middle of the upload");
    assert!(g.no_upload.as_ref().unwrap().since.elapsed() < Duration::from_secs(9));
}

/// Without a background uploader, the app decides when to upload. So nothing has failed.
#[test]
fn an_app_that_uploads_by_itself_has_all_the_time() {
    let (_store, db, inner) = owner_with_a_waiting_commit();
    {
        let mut g = inner.lock();
        g.no_upload.as_mut().unwrap().since = Instant::now().checked_sub(Duration::from_secs(60)).unwrap();
        g.lease_held_until = Some(Instant::now() + Duration::from_secs(60));
    }
    assert!(insert(&db, 2) && inner.lock().commits_that_wait() == 2);
}

/// What happens between our look what others wrote and the renewal of our claim.
#[derive(Debug, PartialEq, Clone, Copy)]
enum Between {
    Nothing,
    SomebodyWaits,
    TheyWrote,
    TheyHadItAndGaveItBack,
    TheyHadItAndGaveItToUs,
    TheFileIsGone,
    /// It was gone, and the new one counts from 1 again, too.
    TheyBeganANewFile,
    TheRenewalFails,
    /// It has landed all the same.
    TheAnswerGetsLost,
    TheRenewalIsTooSlow,
}

/// Nobody has the lease, so the next commit claims it. Whatever `asked` holds after that belongs to it.
fn before_a_claim(ttl_ms: i64) -> (Arc<Store>, S3SqliteDb, Arc<Mutex<DbInner>>) {
    let (store, db, inner) = owner_with_a_waiting_commit();
    db.flush().unwrap();
    store.change(|lease| (lease.owner, lease.epoch, lease.expires_at_ms) = (String::new(), lease.epoch + 1, 0));
    {
        let mut g = inner.lock();
        (g.lease_held_until, g.lease_etag, g.write_lease_ttl_ms, g.auto_refresh_on_lock) = (None, None, ttl_ms, false);
    }
    db.conn().busy_timeout(Duration::ZERO).unwrap();
    store.asked.lock().clear();
    (store, db, inner)
}

/// The bucket is so slow that our claim is over before we have looked what others wrote. It still counts if nobody else has had the lease
/// in between, and only then. Whatever isn't sure begins again.
#[test]
fn a_look_that_takes_longer_than_the_lease() {
    use Between::*;
    let still_ours = [Nothing, SomebodyWaits];
    let all = [
        Nothing, SomebodyWaits, TheyWrote, TheyHadItAndGaveItBack, TheyHadItAndGaveItToUs, TheFileIsGone, TheyBeganANewFile,
        TheRenewalFails, TheAnswerGetsLost, TheRenewalIsTooSlow,
    ];
    let ttl_ms = 2_000;
    let too_long = lease_use(ttl_ms) + Duration::from_millis(50);
    let case = |between: Between| {
        let (store, db, inner) = before_a_claim(ttl_ms);
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.write_lease) = (SyncMode::Strict, true);
        let other = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
        leave_alone(&other.state.inner);
        store.asked.lock().clear();
        let mut writes = 0;
        *store.hook.lock() = Some(("app/", Box::new(move |store| {
            let what = store.asked.lock().last().cloned().unwrap();
            writes += usize::from(what == "put app/write_lock.json");
            if what == "get app/manifest.json" && writes == 1 {
                std::thread::sleep(too_long);
            }
            if what != "put app/write_lock.json" || writes != 2 {
                return;
            }
            match between {
                Nothing => {}
                SomebodyWaits => store.change(|lease| lease.yield_to = Some("other".into())),
                TheyWrote => {
                    std::thread::sleep(Duration::from_millis((store.lease().expires_at_ms - now()).max(0) as u64 + 5));
                    other.conn().busy_timeout(Duration::from_secs(5)).unwrap();
                    assert!(insert(&other, 100));
                    release_write_lease_unlocked(&other.state.inner);
                }
                TheyHadItAndGaveItBack => {
                    store.change(|lease| (lease.owner, lease.epoch, lease.expires_at_ms) = (String::new(), lease.epoch + 2, 0));
                }
                TheyHadItAndGaveItToUs => store.change(|lease| (lease.epoch, lease.given) = (lease.epoch + 2, true)),
                TheFileIsGone => drop(store.objects.lock().remove(LOCK)),
                TheyBeganANewFile => store.change(|lease| lease.owner = "other".into()),
                TheRenewalFails => store.lease_fails.store(1, Ordering::SeqCst),
                TheAnswerGetsLost => {
                    store.change(|lease| lease.expires_at_ms = now() + ttl_ms);
                    store.lease_fails.store(1, Ordering::SeqCst);
                }
                TheRenewalIsTooSlow => std::thread::sleep(too_long),
            }
        })));
        let ok = insert(&db, 2);
        let asked = std::mem::take(&mut *store.asked.lock());
        assert_eq!(ok, still_ours.contains(&between), "{between:?}: {asked:?}");
        let held_until = inner.lock().lease_held_until;
        assert_eq!(held_until.is_some(), ok, "{between:?}");
        assert_eq!(inner.lock().commits_that_wait(), 0, "{between:?}: it said OK, and isn't uploaded");
        *store.hook.lock() = None;
        if let Some(until) = held_until {
            let (theirs, ours) = (store.lease().expires_at_ms - now(), until.saturating_duration_since(Instant::now()).as_millis() as i64);
            assert!(ours > 0 && theirs - ours >= 750, "{between:?}: ours ends in {ours} ms, for the others in {theirs} ms");
            assert_eq!(store.lease().yield_to.is_some(), between == SomebodyWaits);
            assert_eq!(inner.lock().lease_etag.is_none(), between == SomebodyWaits, "the next check has to see who waits");
        } else {
            db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
            assert!(insert(&db, 2), "{between:?}: never again");
        }
        db.flush().unwrap();
        assert_eq!(stored(&store), if between == TheyWrote { vec![1, 2, 100] } else { vec![1, 2] }, "{between:?}");
    };
    std::thread::scope(|s| all.map(|between| s.spawn(move || case(between))).map(|case| case.join().unwrap()));
}

/// Without an answer, we couldn't use the lease. So we don't keep it from others.
#[test]
fn a_claim_is_not_renewed_while_nobody_answers() {
    let (store, db, inner) = before_a_claim(1_000);
    *store.hook.lock() = Some(("list app/ltx/", Box::new(|_| std::thread::sleep(lease_use(1_000) + Duration::from_millis(50)))));
    store.lists_fail.store(true, Ordering::SeqCst);
    assert!(!insert(&db, 2));
    assert!(inner.lock().lease_held_until.is_none());
    assert_eq!(*store.asked.lock(), ["get app/write_lock.json", "put app/write_lock.json", "list app/ltx/"]);
}

/// Fast enough: a claim is two requests, and the look another two, as ever.
#[test]
fn a_claim_in_time_is_not_renewed() {
    let (store, db, _inner) = before_a_claim(TTL);
    assert!(insert(&db, 2));
    let claim = ["get app/write_lock.json", "put app/write_lock.json", "list app/ltx/", "get app/manifest.json"];
    assert_eq!(*store.asked.lock(), claim);
}

/// The bucket has become slow, and the first sign is a check of the lease that doesn't come back. Its renewal may come too late, so from
/// then on OK means uploaded. With an ordinary bucket, every check is back long before that.
#[test]
fn while_a_check_of_the_lease_does_not_come_back_ok_means_uploaded() {
    let (store, db, inner) = owner_with_a_waiting_commit();
    db.flush().unwrap();
    for (row, under_way, for_ms, uploads_itself) in [(2, true, 600, false), (3, true, 1_300, true), (4, false, 1_300, false)] {
        {
            let mut g = inner.lock();
            g.lease_held_until = Some(Instant::now() + Duration::from_secs(60));
            g.lease_poll_in_flight.store(under_way, Ordering::SeqCst);
            g.last_lease_poll = Instant::now().checked_sub(Duration::from_millis(for_ms));
        }
        assert!(insert(&db, row));
        assert_eq!(inner.lock().commits_that_wait() == 0, uploads_itself, "row {row}: under way {under_way}, for {for_ms} ms");
    }
    assert_eq!(stored(&store).last(), Some(&3));
}

/// Claiming the lease and loading what others wrote takes most of the time that we may use it. The next renewal can come too late then, so OK
/// means uploaded. Nothing else says so here: this process never had the lease, and the one before gave it back.
///
/// A direct call: SQLite always has a read lock first, and then the lease is claimed without loading.
#[test]
fn a_claim_that_loads_what_others_wrote_can_be_slow_too() {
    const TTL: i64 = 6_000; // too slow is more than 2.93 s, and after 4.5 s the claim is over
    for slow in [true, false] {
        let (store, other, _) = owner_with_a_waiting_commit();
        other.flush().unwrap();
        let mut o = S3VfsOptions::new("app");
        (o.sync_mode, o.write_lease, o.write_lease_ttl_ms, o.flush_interval_ms) = (SyncMode::Batched, true, TTL, 0);
        let db = S3SqliteDb::open_with_store(Arc::clone(&store) as Arc<dyn BlockingObjectStore>, o).unwrap();
        let inner = Arc::clone(&db.state.inner);
        leave_alone(&inner);
        assert!(insert(&other, 100));
        other.flush().unwrap();
        release_write_lease_unlocked(&other.state.inner);

        let (commits, version) = {
            let mut g = inner.lock();
            g.slow_lease = !slow; // what an earlier claim has left
            (g.commits, g.pager_reset_gen)
        };
        let mut waits = slow;
        *store.hook.lock() = Some(("list app/ltx/", Box::new(move |_| {
            if std::mem::take(&mut waits) {
                std::thread::sleep(Duration::from_millis(3_040));
            }
        })));
        let claim = ensure_write_lease_unlocked(&inner, 1, ffi::SQLITE_LOCK_NONE, commits, version, version, &Default::default());
        assert_eq!(claim, Err(ffi::SQLITE_BUSY), "it has loaded a newer version, so SQLite has to read again");
        {
            let mut g = inner.lock();
            assert!(g.lease_held_until.is_some() && !g.lease_is_shared(), "slow: {slow}");
            g.lease_held_until = Some(Instant::now() + Duration::from_secs(60));
        }
        db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
        assert!(insert(&db, 2));
        assert_eq!(inner.lock().commits_that_wait() == 0, slow, "slow: {slow}");
        db.flush().unwrap();
        assert_eq!(stored(&store), [1, 2, 100]);
    }
}

/// A claim is in time, but the first renewal may not be, if somebody writes their wish in between: each request takes 0.51 s, all of it before
/// the bucket acts. With 0.42 s it still is, so there OK comes from memory, as with a fast bucket.
#[test]
fn a_claim_just_in_time_can_be_too_slow_for_the_next_renewal() {
    let case = |per_request_ms: u64, slow: bool| {
        // Everything takes twice as long as with the usual lease, so a busy machine doesn't matter.
        let (store, db, inner) = before_a_claim(2 * TTL);
        let mut of_the_claim = 4;
        *store.hook.lock() = Some(("app/", Box::new(move |_| {
            if of_the_claim > 0 {
                of_the_claim -= 1;
                std::thread::sleep(Duration::from_millis(2 * per_request_ms));
            }
        })));
        assert!(insert(&db, 2));
        let asked = store.asked.lock();
        assert_eq!(asked[..4], ["get app/write_lock.json", "put app/write_lock.json", "list app/ltx/", "get app/manifest.json"]);
        assert_eq!(asked.iter().filter(|what| *what == "put app/write_lock.json").count(), 1, "it wasn't in time");
        assert_eq!(inner.lock().commits_that_wait() == 0, slow, "{per_request_ms} ms per request");
    };
    std::thread::scope(|s| {
        s.spawn(|| case(420, false));
        s.spawn(|| case(510, true));
        s.spawn(|| case(550, true));
    });
}
