//! Buckets that don't answer, or only with errors.
//!
//! Whoever wants to write asks for the write lease first. In Ruby, no other thread of the process runs meanwhile, so while the bucket was silent,
//! one `BEGIN IMMEDIATE` stopped a whole web server for four minutes. Now the first one waits for 3 seconds, and then this list knows. As long as
//! a bucket is in it, writes say `database is locked` at once. The app's own `timeout` does the waiting, and there the others get their turn.
//!
//! After ten seconds, nobody waits any more. Three orders that wait are all the threads that Puma has by default, and then nobody gets a page.
//!
//! "Nobody gets an answer" is a guess from one database, and any good answer ends it: to an upload, a query or a question, for whichever database
//! (see [`Heard`]). S3 can also slow down the requests for one database and serve all others. So the first question is for a file that belongs to
//! none. If that one gets its answer, only the one database stays in the list. A key that may not see it gets a "no", and that decides nothing: then
//! it's the answers to the databases themselves.
//!
//! Too slow for the lease isn't silent yet. Before it has sent anything, a `COMMIT` only gives up if nothing at all comes back. And only if its own
//! database got no answer: what another one hears, or doesn't, says nothing about it.

use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::channel;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use chrono::Utc;
use litebucket_cas::fork::PerProcess;
use litebucket_cas::{BlockingObjectStore, Heard, ObjectData, S3Error, heard, with_patience};

use crate::sync::Mutex;
use crate::vfs::{DbInner, say_on_stderr, say_what_waits};

/// Files that belong to no database. They aren't there, and that's a good answer. Each question has a new name, because a cache between us and the
/// bucket can keep a "not there", and answers also while the bucket is away.
const NOBODYS: &str = "litebucket-asks-whether-the-bucket-answers/";

/// After every database that waits has had its question, and none has got a good answer.
const PAUSE: Duration = Duration::from_millis(250);

/// So long nobody waits for an answer before the next question goes out. The one before can have gone out into the silence, and then nobody
/// ever answers it.
const ASKS_EVERY: Duration = Duration::from_secs(1);

/// If somebody else has got a good answer in that time, it isn't the whole bucket.
const LATELY: Duration = Duration::from_secs(2);

/// No database that is served again waits for longer.
const LONGEST: Duration = Duration::from_secs(10);

/// Then stderr says which commits aren't saved yet. Before anybody loses patience: Docker kills after 10 s.
pub(crate) const SAYS_SO_AFTER: Duration = Duration::from_secs(5);

/// So long an answer can take from a bucket that is only slow. One that says nothing for longer gets one more question, the smallest there is.
pub(crate) const SLOW: Duration = Duration::from_secs(5);

/// After that, a write fails at once instead of waiting for its `timeout`. By then, batched commits don't say OK from memory any more, either.
const NOBODY_WAITS_AFTER: Duration = Duration::from_secs(10);

/// A database that wants something of its bucket.
#[derive(Clone)]
pub(crate) struct Asker {
    pub(crate) s3: Arc<dyn BlockingObjectStore>,
    /// The file with its write lease. Asking for that one is the smallest question there is. "It isn't there" is an answer, too.
    pub(crate) key: String,
    /// After that, an answer is of no use for the lease any more. `None`: it has none.
    pub(crate) lease: Option<Duration>,
    pub(crate) db: Weak<Mutex<DbInner>>,
}

#[derive(Default)]
struct Away {
    /// As far as we know, nobody gets a good answer.
    nobody: Option<Nobody>,
    /// When the smallest question got no answer at all, not even an error, and nobody else had heard anything lately. That's a guess from one
    /// database, so it's only good enough for a close: that one loses nothing by giving up.
    seems_silent: Option<Instant>,
    /// These want something. The first one is asked for next. Never empty for long: without anybody, the thread ends.
    waiting: VecDeque<Waits>,
    is_asked_for: bool,
}

struct Nobody {
    since: Instant,
    /// When we came to believe it.
    at: Instant,
    /// The question for one of [`NOBODYS`] files has got no good answer either. Until then, it's only a guess.
    sure: bool,
    /// Stderr has said that nobody waits any more.
    said: bool,
    /// Stderr has said what becomes of the commits that a closed database leaves behind.
    said_what_stays: bool,
}

struct Waits {
    who: Asker,
    since: Instant,
    /// Others got good answers while this one got none.
    alone: bool,
    /// Somebody has asked for this one, and got no good answer.
    asked: bool,
    /// Nor any other, not even an error.
    silent: bool,
    /// Before that, an answer to our own question doesn't free it.
    until: Instant,
    said: bool,
}

fn say(line: String) -> bool {
    say_on_stderr(&line, Instant::now()) // it doesn't wait for a full stderr
}

#[derive(PartialEq)]
enum Answer {
    Good,
    /// For example to a key that may only see the folders of its own databases. It says nothing about the bucket, see [`Heard::good`].
    No,
    /// None at all, an error of the bucket, or too late for the lease.
    Bad,
}

impl Away {
    /// Takes in what the process has heard from this bucket.
    fn hears(&mut self, bucket: &str, heard: &Heard) {
        if let Some(over) = self.nobody.take_if(|nobody| heard.good().is_some_and(|good| good > nobody.at)) {
            // All of them ask for themselves again, and nobody waits for their turn. But if it was a wrong guess, those that made us believe it are the
            // only ones without answers.
            self.waiting.retain_mut(|w| {
                w.alone |= !over.sure && w.asked;
                w.alone
            });
            if over.said {
                say(format!("the bucket \"{}\" answers again", name(bucket)));
            }
        }
        self.seems_silent.take_if(|at| heard.any().is_some_and(|any| any > *at));
    }

    fn of(&mut self, key: &str) -> Option<&mut Waits> {
        self.waiting.iter_mut().find(|w| w.who.key == key)
    }

    fn since(&mut self, key: &str) -> Option<Instant> {
        let alone = self.of(key).filter(|w| w.alone).map(|w| w.since);
        alone.or(self.nobody.as_ref().map(|nobody| nobody.since))
    }

    /// It's the next one to be asked for, unless it waits already.
    fn waits(&mut self, who: &Asker, since: Instant) {
        if self.of(&who.key).is_none() {
            self.waiting.push_front(Waits { who: who.clone(), since, alone: false, asked: false, silent: false, until: since, said: false });
        }
    }

    /// The answer to our own question for `key`. `any`: something came back, even if it was an error, or late. Whether it was of any use.
    fn answers(&mut self, bucket: &str, heard: &Heard, key: &str, answer: Answer, any: bool) -> bool {
        if answer == Answer::Good {
            heard.good_now();
        }
        self.hears(bucket, heard);
        self.of(key).into_iter().for_each(|w| w.silent &= !any);
        if answer == Answer::Bad {
            self.of(key).into_iter().for_each(|w| w.asked = true);
            self.nobody.iter_mut().for_each(|nobody| nobody.sure |= key.starts_with(NOBODYS));
            return false;
        }
        let Some(at) = self.waiting.iter().position(|w| w.who.key == key) else { return answer == Answer::Good };
        if self.waiting[at].until > Instant::now() {
            return false;
        }
        if self.waiting.remove(at).is_some_and(|w| w.said) {
            say(format!("{}: the bucket answers again", database(key)));
        }
        true
    }

    fn says_that_writes_fail(&mut self, bucket: &str) {
        let fails = "Until it does, writes fail with \"database table is locked\"";
        // Without the lease, a write only fails with its upload.
        if let Some(nobody) = &mut self.nobody
            && !nobody.said
            && nobody.since.elapsed() >= NOBODY_WAITS_AFTER
            && self.waiting.iter().any(|w| w.who.lease.is_some())
        {
            let (bucket, seconds) = (name(bucket), nobody.since.elapsed().as_secs());
            nobody.said = say(format!("the bucket \"{bucket}\" hasn't answered for {seconds} s, or only with errors. {fails}"));
        }
        for w in self.waiting.iter_mut().filter(|w| w.alone && !w.said && w.who.lease.is_some() && w.since.elapsed() >= NOBODY_WAITS_AFTER) {
            let (db, seconds) = (database(&w.who.key), w.since.elapsed().as_secs());
            w.said = say(format!("{db}: the bucket hasn't answered for {seconds} s, or only with errors, but others get answers. {fails}"));
        }
    }
}

fn name(bucket: &str) -> &str {
    bucket.rsplit('|').next().unwrap_or(bucket)
}

fn database(key: &str) -> &str {
    key.trim_end_matches("/write_lock.json")
}

fn buckets() -> &'static Mutex<HashMap<String, Away>> {
    static BUCKETS: PerProcess<Mutex<HashMap<String, Away>>> = PerProcess::new();
    BUCKETS.get_or_init(Default::default)
}

/// Only looks if a bucket is in the list. As a rule, none is.
fn known<T>(s3: &dyn BlockingObjectStore, look: impl FnOnce(&mut Away) -> Option<T>) -> Option<T> {
    let mut buckets = buckets().lock();
    if buckets.is_empty() {
        return None;
    }
    let bucket = s3.bucket_scope()?;
    let away = buckets.get_mut(&bucket)?;
    away.hears(&bucket, &heard(&bucket));
    look(away)
}

/// Whether this database needs to ask nobody, because a good answer would only come much later, or not at all.
pub(crate) fn is_away(who: &Asker) -> bool {
    known(who.s3.as_ref(), |away| away.since(&who.key).map(|since| away.waits(who, since))).is_some()
}

pub(crate) fn for_how_long(s3: &dyn BlockingObjectStore, key: &str) -> Option<Duration> {
    known(s3, |away| away.since(key)).map(|since| since.elapsed())
}

/// For how long, if waiting is of no use any more. `timeout`: what the app wants to wait, if we know it. Whoever wants to wait for longer may.
pub(crate) fn nobody_waits(who: &Asker, timeout: Duration) -> Option<Duration> {
    known(who.s3.as_ref(), |away| {
        let since = away.since(&who.key)?;
        // Another database can be the only one that gets no answers. This one has its turn in a moment.
        let is_sure = away.of(&who.key)?.asked || away.nobody.as_ref().is_some_and(|nobody| nobody.sure);
        (is_sure && since.elapsed() >= NOBODY_WAITS_AFTER.max(timeout)).then(|| since.elapsed())
    })
}

/// Whether stderr should say that a closed database has left commits behind. In an outage only once (`Some(true)`, and then `None`): an app can close
/// hundreds of them, and [`say_what_waits`] names each one with its number of commits.
pub(crate) fn says_what_stays(s3: &dyn BlockingObjectStore) -> Option<bool> {
    let said = known(s3, |away| away.nobody.as_mut().map(|nobody| std::mem::replace(&mut nobody.said_what_stays, true)));
    (said != Some(true)).then(|| said.is_some())
}

/// Whether this database needs to ask nobody, because its last question got no answer at all. The thread that asks on finds out when that's over.
pub(crate) fn is_silent(who: &Asker) -> bool {
    known(who.s3.as_ref(), |away| away.of(&who.key).filter(|w| w.silent).map(|_| ())).is_some()
}

/// The same for a close, also if only another database has asked. An app can close hundreds of them.
pub(crate) fn seems_silent(who: &Asker) -> bool {
    is_silent(who) || known(who.s3.as_ref(), |away| away.seems_silent.map(|at| away.waits(who, at))).is_some()
}

/// Somebody has waited in vain, `since` then. Is the bucket silent, or only slow? One small question decides.
pub(crate) fn falls_silent(who: &Asker, since: Instant) -> bool {
    asks_a_silent_one(who, since).is_err_and(|e| took_too_long(&e))
}

/// The smallest question there is. If nothing comes back for [`SLOW`], the bucket is silent for this database, `since` then.
pub(crate) fn asks_a_silent_one(who: &Asker, since: Instant) -> Result<ObjectData, S3Error> {
    let answer = with_patience(SLOW, || who.s3.get_object(&who.key));
    if answer.as_ref().is_err_and(took_too_long) {
        begins(who, since, since, 0);
        falls_silent_now(who);
    }
    answer
}

fn falls_silent_now(who: &Asker) {
    let bucket = who.s3.bucket_scope().unwrap_or_default();
    let others_hear = heard(&bucket).any().is_some_and(|any| any.elapsed() < LATELY);
    if let Some(away) = buckets().lock().get_mut(&bucket) {
        away.of(&who.key).into_iter().for_each(|w| w.silent = true);
        if !others_hear {
            away.seems_silent = Some(Instant::now());
        }
    }
}

/// For whoever doesn't even ask.
pub(crate) fn silence() -> S3Error {
    S3Error::TooSlow("the bucket hasn't answered at all for a while".into())
}

/// This one has got no good answer to something that `began` then. It's the same `since` then. One thread for all databases asks on until
/// somebody gets one, or until those that wait are closed.
///
/// Our question can get its answer although a claim gets none, for example if only the listings hang. Then each claim would wait for 3 s again.
/// So this one waits longer from time to time: 0, 1, 3, 7 and 10 s. `times`: so often it was like that before. Whether it's one more. While the
/// whole bucket is away, nothing gets a good answer, and then nobody has to wait any longer after it.
pub(crate) fn begins(who: &Asker, began: Instant, since: Instant, times: u32) -> bool {
    let Some(bucket) = who.s3.bucket_scope() else { return false };
    let (heard, now) = (heard(&bucket), Instant::now());
    let has_heard_since = |then: Instant| heard.good().is_some_and(|good| good > then);
    let (alone, others_do) = (has_heard_since(now - (now - began).min(LATELY)), has_heard_since(began));
    let pause = if others_do { Duration::from_secs((1 << times.min(4)) - 1).min(LONGEST) } else { Duration::ZERO };
    let until = now + pause;
    let is_asked_for = {
        let mut buckets = buckets().lock();
        let away = buckets.entry(bucket.clone()).or_default();
        away.hears(&bucket, &heard);
        if !alone && away.nobody.is_none() {
            away.nobody = Some(Nobody { since, at: now, sure: false, said: false, said_what_stays: false });
            // One that began just before the outage has seen the last good answers of the others. It must not wait for its own turn after it.
            away.waiting.iter_mut().for_each(|w| w.alone = false);
        }
        away.waits(who, since);
        away.of(&who.key).into_iter().for_each(|w| (w.alone, w.asked, w.until) = (w.alone || alone, true, until));
        std::mem::replace(&mut away.is_asked_for, true)
    };
    let asks = { let bucket = bucket.clone(); move || asks_on(&bucket) };
    if !is_asked_for && std::thread::Builder::new().name("litebucket-silence".into()).spawn(asks).is_err() {
        buckets().lock().remove(&bucket);
    }
    others_do
}

/// Asks for one database after the other, and as long as nobody seems to get an answer, for nobody's file in between. An error comes back soon,
/// and then it's the turn of the next one.
fn asks_on(bucket: &str) {
    let ((tell, hears), heard) = (channel::<(String, Answer, bool)>(), heard(bucket));
    let (mut in_vain, mut in_between) = (0, false);
    loop {
        in_between = !in_between;
        let (mut who, waiting) = {
            let mut buckets = buckets().lock();
            let Some(away) = buckets.get_mut(bucket) else { return };
            away.hears(bucket, &heard);
            in_between &= away.nobody.is_some();
            let Some(next) = away.waiting.pop_front() else {
                buckets.remove(bucket);
                return;
            };
            let who = next.who.clone();
            if in_between { away.waiting.push_front(next) } else { away.waiting.push_back(next) }
            (who, away.waiting.len() * if away.nobody.is_some() { 2 } else { 1 })
        };
        // Work in the background holds a closed database, too, and with errors of the bucket for up to half a minute. If it's locked, it's in use.
        if !who.db.upgrade().is_some_and(|db| db.try_lock().is_none_or(|g| !g.is_left_behind())) {
            buckets().lock().get_mut(bucket).into_iter().for_each(|away| away.waiting.retain(|w| w.who.key != who.key));
            continue;
        }
        if in_between {
            who.key = format!("{NOBODYS}{}", Utc::now().timestamp_millis());
        }
        let ask = {
            let tell = tell.clone();
            move || {
                let asked = Instant::now();
                let answer = match who.s3.get_range_once(&who.key, 0, 0, SLOW) {
                    Err(e) if no_answer(&e) => Answer::Bad,
                    _ if asked.elapsed() >= who.lease.unwrap_or(SLOW) => Answer::Bad,
                    Ok(_) | Err(S3Error::NotFound(_)) => Answer::Good,
                    Err(_) => Answer::No,
                };
                let _ = tell.send((who.key, answer, asked.elapsed() < SLOW));
            }
        };
        if std::thread::Builder::new().name("litebucket-asks".into()).spawn(ask).is_err() {
            std::thread::sleep(ASKS_EVERY);
        }
        let first = hears.recv_timeout(ASKS_EVERY);
        let is_silent = first.is_err();
        for (key, answer, any) in first.into_iter().chain(hears.try_iter()) {
            let helps = buckets().lock().get_mut(bucket).is_some_and(|away| away.answers(bucket, &heard, &key, answer, any));
            in_vain = if helps { 0 } else { in_vain + 1 };
        }
        if is_silent || in_vain >= waiting {
            buckets().lock().get_mut(bucket).into_iter().for_each(|away| away.says_that_writes_fail(bucket));
            say_what_waits(bucket);
        }
        if in_vain >= waiting {
            in_vain = 0;
            std::thread::sleep(PAUSE);
        }
    }
}

/// It took too long, the line broke, or the bucket has a fault (5xx). A "no" is an answer, for example to a wrong key: nobody has to wait for it.
pub(crate) fn no_answer(e: &S3Error) -> bool {
    e.is_retryable()
}

/// For a PUT with a condition, which is only tried once. A single error (5xx) says nothing yet: everything else has had four tries.
pub(crate) fn took_too_long(e: &S3Error) -> bool {
    matches!(e, S3Error::Http(e) if e.is_timeout())
}

/// For tests with a bucket in memory: its questions have no limit. It stays silent until one of them gets an answer, or an error.
#[cfg(test)]
pub(crate) fn silent_from_now(who: &Asker) {
    begins(who, Instant::now(), Instant::now(), 0);
    falls_silent_now(who);
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    /// A forked child has the list, but not the thread that asks on. If it believed the list, nobody there could ever write again. CI runs this by
    /// its name: a child keeps the file locks of other tests for a moment.
    #[test]
    #[ignore = "forks, so it must run alone"]
    fn a_forked_child_forgets() {
        buckets().lock().insert("a bucket of this test".into(), Away::default());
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
