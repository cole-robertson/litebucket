//! A process ends, and commits that said OK still wait for their upload. If the bucket says no just then, the next try often gets through, so
//! it goes on trying for a while. And stderr says what waits: whoever kills the process before that loses it, and has to be able to know it.
use super::*;

/// Before anybody loses patience: Docker kills after 10 s.
const SAYS_SO_AFTER: Duration = Duration::from_secs(5);
/// After the first error, for all databases together. Most platforms kill after 30 s.
const GOES_ON_FOR: Duration = Duration::from_secs(25);
/// Without an answer, a try takes as long as the client's own limit.
const ONE_TRY: Duration = Duration::from_secs(30);

#[derive(Default)]
struct TheEnd {
    /// So many databases haven't had a try yet.
    without_a_try: AtomicUsize,
    first_error: Mutex<Option<Instant>>,
    /// The last line had no room on stderr for a second.
    nobody_reads: AtomicBool,
}

fn the_end() -> &'static TheEnd {
    static END: PerProcess<TheEnd> = PerProcess::new();
    END.get_or_init(TheEnd::default)
}

pub(super) fn wait_for_their_first_try(databases: usize) {
    the_end().without_a_try.fetch_add(databases, Ordering::SeqCst);
}

pub(super) fn one_gets_its_first_try() {
    the_end().without_a_try.fetch_sub(1, Ordering::SeqCst);
}

fn goes_on_until() -> Instant {
    *the_end().first_error.lock().get_or_insert_with(Instant::now) + GOES_ON_FOR
}

/// Only in a database that uses the write lease. Without it, others write as soon as they are there, or the database is deleted and made anew, and
/// a late upload would cost them commits that said OK. With it, our time may be over, and somebody else may have the lease by now. That's no harm:
/// whoever takes it over from a process that hasn't given it back (`unclean_takeover`) says OK only after an upload of their own has landed. Then
/// our number is taken, and our upload is refused. And if nobody is there at all, another try doesn't get through.
pub(super) fn is_worth_a_try(db: &Arc<Mutex<DbInner>>, error: &VfsError) -> bool {
    let VfsError::S3(error) = error else { return false };
    error.is_retryable()
        && !matches!(error, S3Error::Http(e) if e.is_connect() && !e.is_timeout())
        && db.lock().write_lease_enabled
        && Instant::now() < goes_on_until()
}

/// An upload has failed, and so many before it. Waits a little, if it's worth another try.
pub(super) fn tries_again(db: &Arc<Mutex<DbInner>>, error: &VfsError, failed: u32) -> bool {
    if !is_draining() || !is_worth_a_try(db, error) {
        return false;
    }
    // Each one gets a try before any gets its second. Otherwise, 16 that can't be saved would hold up all others.
    if the_end().without_a_try.load(Ordering::SeqCst) > 0 {
        return false;
    }
    // Often, the next one gets through.
    if failed > 0 {
        say_what_waits(std::slice::from_ref(db), &format!("the bucket says no ({})", in_short(&error.to_string())), goes_on_until());
    }
    std::thread::sleep(Duration::from_millis(250 << failed.min(3)));
    true
}

/// Uploads wait while this waits for room on stderr. So only the first line does, until one gets through again.
pub(super) fn say(line: &str) -> bool {
    let nobody_reads = &the_end().nobody_reads;
    let wait = if nobody_reads.load(Ordering::Relaxed) { Duration::ZERO } else { STDERR_WAIT };
    let said = say_on_stderr(line, Instant::now() + wait);
    nobody_reads.store(!said, Ordering::Relaxed);
    said
}

/// Once for each of these databases, until its commits are saved. Again if there are more by now. They can't be saved while the line is
/// on its way, so that line comes after this one. One that is stuck in a query has its turn the next time.
fn say_what_waits(dbs: &[Arc<Mutex<DbInner>>], why: &str, goes_on_until: Instant) {
    for db in dbs {
        let Some(mut g) = db.try_lock_until(Instant::now() + Duration::from_millis(20)) else { continue };
        let commits = g.commits_that_wait();
        if commits <= g.said_that_wait.0 {
            continue;
        }
        let (n, are) = if commits == 1 { ("1 commit".into(), "isn't") } else { (format!("{commits} commits"), "aren't") };
        let line = format!(
            "{}: {why}, and {n} that said OK {are} saved yet. Whoever kills this process now loses them. It goes on trying for up \
             to {} s.",
            g.prefix.trim_matches('/'),
            goes_on_until.saturating_duration_since(Instant::now()).as_secs()
        );
        if !say(&line) {
            return;
        }
        g.said_that_wait = (commits, g.commits);
    }
}

/// While it's there, somebody waits for the uploads of these databases, so that the process, or a connection, can end. If that takes long,
/// stderr says so.
pub(super) struct SaysWhatWaits(Option<(std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>)>);

impl SaysWhatWaits {
    pub(super) fn of(dbs: &[Arc<Mutex<DbInner>>]) -> Self {
        // One that is busy can hold its lock for as long as a request takes. Nobody waits for that.
        let may_wait = |db: &&Arc<Mutex<DbInner>>| db.try_lock().is_none_or(|g| g.commits_that_wait() > 0);
        let dbs: Vec<_> = dbs.iter().filter(may_wait).cloned().collect();
        if dbs.is_empty() {
            return Self(None);
        }
        let ((over, is_over), one_try) = (std::sync::mpsc::channel(), Instant::now() + ONE_TRY);
        let thread = std::thread::Builder::new().name("litebucket-waits".into()).spawn(move || {
            while is_over.recv_timeout(SAYS_SO_AFTER) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                let first_error = the_end().first_error.lock().unwrap_or(one_try);
                say_what_waits(&dbs, "an upload gets no answer", if is_draining() { first_error + GOES_ON_FOR } else { one_try });
            }
        });
        Self(thread.ok().map(|thread| (over, thread)))
    }
}

impl Drop for SaysWhatWaits {
    fn drop(&mut self) {
        if let Some((over, thread)) = self.0.take() {
            drop(over);
            let _ = thread.join();
        }
    }
}
