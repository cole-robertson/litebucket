//! The write lease for a command: it takes it like another server, keeps it for as long as it needs, and gives it back.

use super::*;

/// How long a command waits for the lease. After a crash, it has to run out first.
const WAITS_FOR_IT: Duration = Duration::from_millis(if cfg!(test) { 1_500 } else { 10_000 });
const TTL_MS: i64 = 4_000;
/// A command that takes longer says so, once.
const SHORT: Duration = Duration::from_secs(2);

pub(crate) struct KeptLease {
    s3: Arc<dyn BlockingObjectStore>,
    db: String,
    lock_key: String,
    node_id: String,
    epoch: u64,
    /// Until when we may use it. `None`: we have given it up.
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
    leases.iter().filter_map(Weak::upgrade).for_each(|lease| lease.give_back(true));
}

/// Runs `write` with the write lease of the database at `ps`. Apps with the lease upload everything first, wait until it is done, and then see
/// what it has written. Without the lease, `write` doesn't run. It has to read what it builds on itself: until now, others could write.
pub(crate) fn with_kept_lease<T>(
    s3: &Arc<dyn BlockingObjectStore>,
    ps: &str,
    command: &'static str,
    write: impl FnOnce(&KeptLease) -> Result<T, VfsError>,
) -> Result<T, VfsError> {
    let (lease, written) = KeptLease::take(s3, ps, command)?;
    let lease = GivesBack(Arc::new(lease));
    kept().lock().push(Arc::downgrade(&lease.0));
    let renews = Arc::clone(&lease.0);
    let thread = std::thread::Builder::new().name("litebucket-lease".into()).spawn(move || renews.renew(written, command));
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
    fn take(s3: &Arc<dyn BlockingObjectStore>, ps: &str, command: &str) -> Result<(Self, (WriteLockRecord, String)), VfsError> {
        let (db, lock_key) = (ps.trim_matches('/').to_string(), format!("{ps}write_lock.json"));
        let node_id = format!("command-{command}-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let (began, mut wait) = (Instant::now(), None);
        loop {
            let now = s3.now();
            Wait::goes_on(&mut wait, TTL_MS, now);
            let insist = Wait::insists(&mut wait, TTL_MS, now);
            let claimant = Claimant { node_id: &node_id, advertise_addr: None, ttl_ms: TTL_MS, last_epoch: 0, insist, stuck: false };
            let who = match try_claim_or_request_yield(s3, &lock_key, claimant, |_| {}) {
                LeaseClaim::Claimed { written: Some(written), epoch, .. } => {
                    let until = Mutex::new(Some(now + lease_use(TTL_MS)));
                    let lease = Self { s3: Arc::clone(s3), db, lock_key, node_id, epoch, until, changed: Condvar::new() };
                    return Ok((lease, written));
                }
                LeaseClaim::Busy { owner_id: Some(id), owner_addr, .. } => Some(owner_addr.map_or(id.clone(), |addr| format!("{id} at {addr}"))),
                _ => None,
            };
            if began.elapsed() >= WAITS_FOR_IT {
                return Err(VfsError::S3(S3Error::Config(match who {
                    Some(who) => format!(
                        "another process ({who}) has the write lease of '{db}' and didn't give it back within {} s. It may have commits that \
                         aren't uploaded yet. Nothing was changed. Run it again, or stop that process first",
                        WAITS_FOR_IT.as_secs()
                    ),
                    None => format!("the bucket gives no answer about {lock_key}. Nothing was changed"),
                })));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Before each commit. Whoever has the lease now may have written already. `uploaded`: what goes if there is no commit.
    pub(crate) fn is_still_ours(&self, uploaded: &[String]) -> Result<(), VfsError> {
        if self.until.lock().is_some_and(|until| until > self.s3.now()) {
            return Ok(());
        }
        for key in uploaded {
            let _ = self.s3.delete_object(key);
        }
        Err(overtaken_in_the_bucket(format!(
            "the write lease of '{}' ran out, because the bucket didn't answer for too long. Nothing was changed. Run it again",
            self.db
        )))
    }

    fn renew(&self, mut written: (WriteLockRecord, String), command: &str) {
        let (began, mut told) = (Instant::now(), false);
        let mut until = self.until.lock();
        while until.is_some() {
            until = self.changed.wait_for(until, Duration::from_millis(TTL_MS as u64 / 4));
            if until.is_none() {
                return;
            }
            drop(until);
            if !told && began.elapsed() >= SHORT {
                told = true;
                say_soon(&format!(
                    "{}: `{command}` keeps the write lease until it is done. Until then, apps can read this database, but their writes end with \
                     \"database is locked\"",
                    self.db
                ));
            }
            let renewed = renew_claim(self.s3.as_ref(), &self.lock_key, TTL_MS, &mut written);
            until = self.until.lock();
            // Given back meanwhile. Without an answer, the next try comes in a second: nobody else gets it before it has run out.
            if until.is_some() && renewed.is_some() {
                *until = renewed;
            }
        }
    }

    fn give_back(&self, in_doubt: bool) {
        if self.until.lock().take().is_some() {
            self.changed.notify_all();
            give_lease_back(self.s3.as_ref(), &self.lock_key, &self.node_id, self.epoch, in_doubt);
        }
    }
}
