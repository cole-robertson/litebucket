//! Buckets that don't answer, or only with errors.
//!
//! Whoever wants to write asks for the write lease first. In Ruby, no other thread of the process runs meanwhile, so while the bucket was silent,
//! one `BEGIN IMMEDIATE` stopped a whole web server for four minutes. Now the first one waits for 3 seconds, and then this list knows. As long as
//! a bucket is in it, writes say `database is locked` at once. The app's own `timeout` does the waiting, and there the others get their turn.
//!
//! After ten seconds, nobody waits any more. Three orders that wait are all the threads that Puma has by default, and then nobody gets a page.
//!
//! S3 can also slow down the requests for one database and serve all others. So whoever is told to wait because of another one is the next to be
//! asked for. With a good answer, only those have to wait on that got none themselves.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use litebucket_cas::fork::PerProcess;
use litebucket_cas::{BlockingObjectStore, S3Error, with_patience};

use crate::sync::Mutex;
use crate::vfs::{DbInner, say_on_stderr, say_what_waits};

/// Between two questions whether it answers again.
const PAUSE: Duration = Duration::from_millis(250);

/// Then stderr says which commits aren't saved yet. Before anybody loses patience: Docker kills after 10 s.
pub(crate) const SAYS_SO_AFTER: Duration = Duration::from_secs(5);

/// After that, a write fails at once instead of waiting for its `timeout`. By then, batched commits don't say OK from memory any more, either.
const NOBODY_WAITS_AFTER: Duration = Duration::from_secs(10);

struct Away {
    /// As far as we know, nobody gets an answer. Since when, and whether stderr has said that nobody waits any more.
    for_all: Option<(Instant, bool)>,
    /// These wanted to write. The first one is asked for next. Never empty for long: without anybody, the thread ends.
    waiting: VecDeque<Waits>,
}

struct Waits {
    /// The file with its write lease.
    key: String,
    db: Weak<Mutex<DbInner>>,
    since: Instant,
    /// It has asked for itself, and got no answer. The others only wait because of these.
    refused: bool,
    said: bool,
}

impl Away {
    fn since(&self, key: &str) -> Option<Instant> {
        self.waiting.iter().find(|w| w.key == key).map(|w| w.since).or(self.for_all.map(|(since, _)| since))
    }

    fn next_is(&mut self, key: &str, db: &Arc<Mutex<DbInner>>, since: Instant, refused: bool) {
        match self.waiting.iter_mut().find(|w| w.key == key) {
            Some(this) => this.refused |= refused,
            None => self.waiting.push_front(Waits { key: key.into(), db: Arc::downgrade(db), since, refused, said: false }),
        }
    }
}

fn buckets() -> &'static Mutex<HashMap<String, Away>> {
    static BUCKETS: PerProcess<Mutex<HashMap<String, Away>>> = PerProcess::new();
    BUCKETS.get_or_init(Default::default)
}

/// Whether this database needs to ask nobody, because the answer would only come much later, or not at all. `key`: the file with its write lease.
pub(crate) fn is_away(s3: &dyn BlockingObjectStore, key: &str, db: &Arc<Mutex<DbInner>>) -> bool {
    let mut buckets = buckets().lock();
    if buckets.is_empty() {
        return false;
    }
    let Some(away) = s3.bucket_scope().and_then(|bucket| buckets.get_mut(&bucket)) else { return false };
    let since = away.since(key);
    since.map(|since| away.next_is(key, db, since, false)).is_some()
}

pub(crate) fn for_how_long(s3: &dyn BlockingObjectStore, key: &str) -> Option<Duration> {
    let buckets = buckets().lock();
    if buckets.is_empty() { None } else { buckets.get(&s3.bucket_scope()?)?.since(key).map(|since| since.elapsed()) }
}

/// For how long, if waiting is of no use any more. `timeout`: what the app wants to wait, if we know it. Whoever wants to wait for longer may.
pub(crate) fn nobody_waits(s3: &dyn BlockingObjectStore, key: &str, timeout: Duration) -> Option<Duration> {
    for_how_long(s3, key).filter(|away| *away >= NOBODY_WAITS_AFTER.max(timeout))
}

/// Nobody has answered the question for `key` within `patience`. One thread for all databases asks on until somebody does, or until those that
/// wait are closed.
pub(crate) fn begins(s3: Arc<dyn BlockingObjectStore>, key: &str, patience: Duration, db: &Arc<Mutex<DbInner>>) {
    let (Some(bucket), now) = (s3.bucket_scope(), Instant::now()) else { return };
    let is_known = {
        let mut buckets = buckets().lock();
        let is_known = buckets.contains_key(&bucket);
        let away = buckets.entry(bucket.clone()).or_insert_with(|| Away { for_all: None, waiting: VecDeque::new() });
        // Until somebody else gets an answer.
        away.for_all.get_or_insert((now, false));
        away.next_is(key, db, now, true);
        is_known
    };
    let asks = {
        let bucket = bucket.clone();
        move || while asks_for_the_next(&bucket, s3.as_ref(), patience) {}
    };
    if !is_known && std::thread::Builder::new().name("litebucket-silence".into()).spawn(asks).is_err() {
        buckets().lock().remove(&bucket);
    }
}

/// `false`: nobody waits any more.
fn asks_for_the_next(bucket: &str, s3: &dyn BlockingObjectStore, patience: Duration) -> bool {
    let (key, db) = {
        let mut buckets = buckets().lock();
        let Some(next) = buckets.get(bucket).and_then(|away| away.waiting.front()) else {
            buckets.remove(bucket);
            return false;
        };
        (next.key.clone(), next.db.clone())
    };
    // Work in the background holds a closed database, too, and with errors of the bucket for up to half a minute. If it's locked, it's in use.
    let is_open = db.upgrade().is_some_and(|db| db.try_lock().is_none_or(|g| !g.is_left_behind()));
    let answers = is_open && !with_patience(patience, || s3.get_object(&key)).is_err_and(|e| no_answer(&e));
    {
        let mut buckets = buckets().lock();
        let Some(away) = buckets.get_mut(bucket) else { return false };
        let Some(mut this) = away.waiting.iter().position(|w| w.key == key).and_then(|at| away.waiting.remove(at)) else { return true };
        let (name, db) = (bucket.rsplit('|').next().unwrap_or(bucket), key.trim_end_matches("/write_lock.json"));
        // It doesn't wait for a full stderr. Then it says so in a moment.
        let say = |line: String| say_on_stderr(&line, Instant::now());
        if answers {
            let for_all = away.for_all.take();
            if let Some((since, _)) = for_all {
                away.waiting.retain(|w| w.refused);
                // These few are asked for right away. Until then, their `timeout` helps again.
                away.waiting.iter_mut().filter(|w| w.since >= since).for_each(|w| w.since = Instant::now());
            }
            if for_all.is_some_and(|(_, said)| said) {
                say(format!("the bucket \"{name}\" answers again"));
            } else if this.said {
                say(format!("{db}: the bucket answers again"));
            }
        } else if is_open {
            let fails = "Until it does, writes fail at once with \"database table is locked\"";
            match &mut away.for_all {
                Some((since, said)) if !*said && since.elapsed() >= NOBODY_WAITS_AFTER => {
                    let seconds = since.elapsed().as_secs();
                    *said = say(format!("the bucket \"{name}\" hasn't answered for {seconds} s, or only with errors. {fails}"));
                }
                None if !this.said && this.since.elapsed() >= NOBODY_WAITS_AFTER => {
                    let seconds = this.since.elapsed().as_secs();
                    this.said = say(format!("{db}: the bucket hasn't answered for {seconds} s, or only with errors, but others get answers. {fails}"));
                }
                _ => {}
            }
            away.waiting.push_back(this);
        }
    }
    if is_open && !answers {
        say_what_waits(bucket);
        std::thread::sleep(PAUSE);
    }
    true
}

/// It took too long, the line broke, or the bucket has a fault (5xx). A "no" is an answer, for example to a wrong key: nobody has to wait for it.
pub(crate) fn no_answer(e: &S3Error) -> bool {
    e.is_retryable()
}

/// For a PUT with a condition, which is only tried once. A single error (5xx) says nothing yet: everything else has had four tries.
pub(crate) fn took_too_long(e: &S3Error) -> bool {
    matches!(e, S3Error::Http(e) if e.is_timeout())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    /// A forked child has the list, but not the thread that asks on. If it believed the list, nobody there could ever write again.
    #[test]
    fn a_forked_child_forgets() {
        buckets().lock().insert("a bucket of this test".into(), Away { for_all: None, waiting: VecDeque::new() });
        let knows = || buckets().lock().contains_key("a bucket of this test");
        assert!(knows());
        let child = unsafe { libc::fork() };
        if child == 0 {
            unsafe { libc::_exit(i32::from(knows())) };
        }
        let mut status = 0;
        assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0, "the child believes it: {status}");
        assert!(knows());
        buckets().lock().remove("a bucket of this test");
    }
}
