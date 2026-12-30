//! The write lease for a command: it takes it like another server, keeps it for as long as it needs, and gives it back.

use super::*;

/// How long a command waits for the lease. In an app, whoever has called it stands still for as long, and in Node everybody.
pub(super) const WAITS: Duration = Duration::from_millis(if cfg!(test) { 1_500 } else { 2_000 });
static WAITS_LONGER: AtomicBool = AtomicBool::new(false);
pub(super) const TTL_MS: i64 = 4_000;
/// A command that takes longer says so, once.
const SHORT: Duration = Duration::from_secs(2);

/// For the command line, where nobody else stands still: 10 s. Even after a crash, that's enough.
pub fn wait_longer_for_leases() {
    WAITS_LONGER.store(true, Ordering::Relaxed);
}

/// Leases that we didn't get in time, and since when their owner hasn't renewed them. The next call goes on from there: after a crash, each one
/// would be too short to see it alone.
fn seen() -> &'static Mutex<HashMap<String, Watch>> {
    static SEEN: PerProcess<Mutex<HashMap<String, Watch>>> = PerProcess::new();
    SEEN.get_or_init(Default::default)
}

pub(crate) struct KeptLease {
    s3: Arc<dyn BlockingObjectStore>,
    db: String,
    lock_key: String,
    command: &'static str,
    node_id: String,
    epoch: AtomicU64,
    /// Our wish may be in the file of somebody else.
    pub(super) asked: AtomicBool,
    /// A request for it is on its way.
    asks: AtomicBool,
    /// Somebody else had it right before us.
    had_an_owner: AtomicBool,
    /// By a signal.
    stopped: AtomicBool,
    /// An upload may still arrive, and take the number of the next commit. Each commit under the lease sets it, and only its success clears it. So
    /// whoever takes over hears of it, whatever the command makes of an error.
    in_doubt: AtomicBool,
    /// What we have written into its file. Whoever locks this and `until` locks this one first.
    pub(super) written: Mutex<Option<(WriteLockRecord, String)>>,
    /// Until when we may use it. `None`: we don't have it.
    until: Mutex<Option<Instant>>,
    changed: Condvar,
}

/// What a Ctrl-C has to give back.
fn kept() -> &'static Mutex<Vec<Weak<KeptLease>>> {
    static KEPT: PerProcess<Mutex<Vec<Weak<KeptLease>>>> = PerProcess::new();
    KEPT.get_or_init(Default::default)
}

/// For a command that is stopped with Ctrl-C: whoever waits for its lease gets it at once. An upload of ours can still be on its way, so they
/// are told that it wasn't given back in good order.
pub fn give_up_kept_leases() {
    let leases = std::mem::take(&mut *kept().lock());
    leases.iter().filter_map(Weak::upgrade).for_each(|lease| lease.stop());
}

/// The one that is waited for, or used, in this bucket. Tests share the process.
#[cfg(test)]
pub(super) fn of(s3: &Arc<dyn BlockingObjectStore>) -> Arc<KeptLease> {
    kept().lock().iter().filter_map(Weak::upgrade).find(|lease| lease.s3.bucket_scope() == s3.bucket_scope()).unwrap()
}

/// Runs `write` with the write lease of the database at `ps`. Apps with the lease upload everything first, wait until it is done, and then see
/// what it has written. Without the lease, `write` doesn't run. It has to read what it builds on itself: until now, others could write.
pub(crate) fn with_kept_lease<T>(
    s3: &Arc<dyn BlockingObjectStore>,
    ps: &str,
    command: &'static str,
    write: impl FnOnce(&KeptLease) -> Result<T, VfsError>,
) -> Result<T, VfsError> {
    let lease = GivesBack(Arc::new(KeptLease {
        s3: Arc::clone(s3),
        db: ps.trim_matches('/').to_string(),
        lock_key: format!("{ps}write_lock.json"),
        command,
        node_id: format!("command-{command}-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
        epoch: AtomicU64::new(0),
        asked: AtomicBool::new(false),
        asks: AtomicBool::new(false),
        had_an_owner: AtomicBool::new(false),
        stopped: AtomicBool::new(false),
        in_doubt: AtomicBool::new(false),
        written: Mutex::new(None),
        until: Mutex::new(None),
        changed: Condvar::new(),
    }));
    kept().lock().push(Arc::downgrade(&lease.0));
    lease.0.take()?;
    let renews = Arc::clone(&lease.0);
    let thread = std::thread::Builder::new().name("litebucket-lease".into()).spawn(move || renews.keep());
    let done = match thread {
        Ok(_) => write(&lease.0),
        Err(e) => Err(VfsError::S3(S3Error::Config(format!("no thread to renew the write lease: {e}. Nothing was changed")))),
    };
    // After an error, an upload may still arrive.
    lease.0.give_back(done.is_err());
    done
}

/// Also if the command panics: in an app that goes on, it would be renewed for good.
struct GivesBack(Arc<KeptLease>);

impl Drop for GivesBack {
    fn drop(&mut self) {
        self.0.give_back(true);
        kept().lock().retain(|lease| lease.strong_count() > 0 && !lease.ptr_eq(&Arc::downgrade(&self.0)));
    }
}

impl KeptLease {
    fn take(&self) -> Result<(), VfsError> {
        let (db, lock_key) = (&self.db, &self.lock_key);
        let waits = if WAITS_LONGER.load(Ordering::Relaxed) { Duration::from_secs(10) } else { WAITS };
        let place = format!("{:?} {lock_key}", self.s3.bucket_scope());
        let mut watch = seen().lock().remove(&place).unwrap_or_default();
        let (began, mut wait) = (Instant::now(), None);
        loop {
            self.is_stopped()?;
            let now = self.s3.now();
            Wait::goes_on(&mut wait, TTL_MS, now);
            let insist = Wait::insists(&mut wait, TTL_MS, now);
            // The clocks of two servers can differ, so ours alone doesn't say that its owner is gone.
            let watch_it = Some(&mut watch);
            let claimant = Claimant { node_id: &self.node_id, advertise_addr: None, ttl_ms: TTL_MS, last_epoch: 0, insist, stuck: false, watch: watch_it };
            self.asks.store(true, Ordering::SeqCst);
            let asked = self.asked.swap(true, Ordering::SeqCst);
            // Then the last upload of its owner may still arrive.
            let claim = try_claim_or_request_yield(&self.s3, lock_key, claimant, |_| self.in_doubt.store(true, Ordering::SeqCst));
            self.asks.store(false, Ordering::SeqCst);
            let why = match claim {
                LeaseClaim::Claimed { written, shared, epoch } => {
                    self.epoch.store(epoch, Ordering::SeqCst);
                    self.had_an_owner.fetch_or(shared, Ordering::SeqCst);
                    *self.written.lock() = written;
                    *self.until.lock() = Some(now + lease_use(TTL_MS));
                    // Last: whoever stops us before that looks into the file, and finds that it's ours.
                    self.asked.store(false, Ordering::SeqCst);
                    return self.is_stopped();
                }
                LeaseClaim::Busy { owner_id: None, .. } => format!(
                    "the bucket refused each try to take the write lease of '{db}' for {} s. Nothing was changed. Run it again",
                    waits.as_secs()
                ),
                LeaseClaim::Busy { owner_id: Some(id), owner_addr, .. } => {
                    self.had_an_owner.store(true, Ordering::SeqCst);
                    let who = [Some(id), owner_addr].into_iter().flatten().collect::<Vec<_>>().join(" at ");
                    // In an app, it can be the caller itself.
                    let own = if waits == WAITS { ". If this app has a transaction open there itself, end that first" } else { "" };
                    format!(
                        "another process ({who}) has the write lease of '{db}' and didn't give it back within {} s. It may have commits that \
                         aren't uploaded yet. If it was killed, this works in a few seconds. Nothing was changed. Run it again, or stop that \
                         process first{own}",
                        waits.as_secs()
                    )
                }
                LeaseClaim::Error(e) => {
                    // Without a wish from an earlier round, there's nothing to take back, and asking for that would take as long again.
                    self.asked.store(asked, Ordering::SeqCst);
                    let why = format!("the write lease of '{db}' can't be had: {e}. Nothing was changed");
                    match e {
                        S3Error::Status { status: 401 | 403, .. } => {
                            return Err(VfsError::S3(S3Error::Config(format!("{why}. The key for the bucket has to be allowed to read and write {lock_key}"))));
                        }
                        e if !e.is_retryable() && !e.is_refused_for_now() => return Err(VfsError::S3(S3Error::Config(why))),
                        _ => why,
                    }
                }
            };
            if began.elapsed() >= waits {
                seen().lock().insert(place, watch);
                return Err(VfsError::S3(S3Error::Config(why)));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Whoever had it has uploaded everything before we got it, or is gone. If nobody had it, an app may write without it.
    pub(crate) fn had_an_owner(&self) -> bool {
        self.had_an_owner.load(Ordering::SeqCst)
    }

    pub(super) fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        // What is on its way would land after we have looked. The process has 2 s to end.
        let until = Instant::now() + Duration::from_secs(1);
        while self.asks.load(Ordering::SeqCst) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.give_back(true);
    }

    fn is_stopped(&self) -> Result<(), VfsError> {
        match self.stopped.load(Ordering::SeqCst) {
            true => Err(VfsError::S3(S3Error::Config(format!("`{}` was stopped. Nothing was changed in '{}'", self.command, self.db)))),
            false => Ok(()),
        }
    }

    fn has_time_left(&self) -> bool {
        self.until.lock().is_some_and(|until| until > self.s3.now())
    }

    /// The connection of the command itself doesn't use the lease. It needs no warning about that, and the app's own ones get theirs later.
    pub(crate) fn covers(&self, db: &S3SqliteDb) {
        db.state.inner.lock().look_for_lease = false;
    }

    /// Before each commit, and [`Self::has_landed`] after it. Whoever has the lease now may have written already. `uploaded`: what goes if there is
    /// no commit.
    pub(crate) fn is_still_ours(&self, uploaded: &[String]) -> Result<(), VfsError> {
        // If its time is over, nobody else may have taken it yet. Its file says so.
        if self.has_time_left() || self.renew() {
            self.in_doubt.store(true, Ordering::SeqCst);
            return Ok(());
        }
        for key in uploaded {
            let _ = self.s3.delete_object(key);
        }
        self.is_stopped()?;
        Err(overtaken_in_the_bucket(format!(
            "the write lease of '{}' ran out, because the bucket didn't answer for too long. Nothing was changed. Run it again",
            self.db
        )))
    }

    /// The commit is in the bucket, and has moved the database from txid `before` to `now`. An earlier one without an answer had the same number, so it
    /// can't land any more either. A `COMMIT` that has written nothing uploads nothing, and says nothing about an earlier one.
    pub(crate) fn has_landed(&self, before: u64, now: u64) {
        if now > before {
            self.in_doubt.store(false, Ordering::SeqCst);
        }
    }

    /// Whether we may use it after that.
    fn renew(&self) -> bool {
        let mut written = self.written.lock();
        if let Some(written) = written.as_mut().filter(|_| self.until.lock().is_some()) {
            let renewed = renew_claim(self.s3.as_ref(), &self.lock_key, TTL_MS, written);
            let mut until = self.until.lock();
            // Given back meanwhile. Without an answer, the next try comes in a second: nobody else gets it before it has run out.
            if until.is_some() && renewed.is_some() {
                *until = renewed;
            }
        }
        self.has_time_left()
    }

    fn keep(&self) {
        let (began, mut told) = (Instant::now(), false);
        loop {
            let mut until = self.until.lock();
            if until.is_some() {
                until = self.changed.wait_for(until, Duration::from_millis(TTL_MS as u64 / 4));
            }
            if until.is_none() {
                return;
            }
            drop(until);
            if !told && began.elapsed() >= SHORT {
                told = true;
                say_soon(&format!(
                    "{}: `{}` keeps the write lease until it is done. Until then, apps can read this database, but their writes end with \
                     \"database is locked\"",
                    self.db, self.command
                ));
            }
            self.renew();
        }
    }

    fn give_back(&self, in_doubt: bool) {
        let in_doubt = in_doubt || self.in_doubt.load(Ordering::SeqCst);
        if self.until.lock().take().is_some() {
            self.changed.notify_all();
            give_lease_back(self.s3.as_ref(), &self.lock_key, &self.node_id, self.epoch.load(Ordering::SeqCst), in_doubt);
        } else if self.asked.swap(false, Ordering::SeqCst) {
            take_wish_back(self.s3.as_ref(), &self.lock_key, &self.node_id);
        }
    }
}

/// We don't wait any more. Otherwise the owner would give it to us, and nobody could write until it had run out.
pub(super) fn take_wish_back(s3: &dyn BlockingObjectStore, lock_key: &str, node_id: &str) {
    let started = Instant::now();
    for _ in 0..RENEWAL_TRIES {
        let Ok(obj) = s3.get_object(lock_key) else { return };
        let Ok(mut rec) = serde_json::from_slice::<WriteLockRecord>(&obj.body) else { return };
        if rec.owner == node_id {
            // We have just got it.
            return give_lease_back(s3, lock_key, node_id, rec.epoch, !rec.given);
        }
        if rec.yield_to.as_deref() != Some(node_id) {
            return;
        }
        (rec.yield_to, rec.unsaved, rec.takes_turn) = (None, None, false);
        match s3.put_if_match(lock_key, serde_json::to_vec(&rec).unwrap(), &obj.etag) {
            Err(S3Error::PreconditionFailed(_)) => {}
            Err(_) if started.elapsed() < Duration::from_secs(1) => {}
            _ => return,
        }
    }
}
