//! How long a thread waits for an answer. The client has 30 s for each request, and tries it four times. That's right for an upload, but
//! whoever asks for something while an app waits can need an answer sooner, or none.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::fork::PerProcess;

thread_local! {
    static LIMIT: Cell<Option<Duration>> = const { Cell::new(None) };
}

/// Each request that `ask` makes on this thread gets no more than `limit`, and is tried again only within it. A bucket that answers slower
/// than that counts as silent. For the requests of a [`BlockingS3Client`](crate::BlockingS3Client); stores in memory don't wait.
pub fn with_patience<T>(limit: Duration, ask: impl FnOnce() -> T) -> T {
    struct Restore(Option<Duration>);
    impl Drop for Restore {
        fn drop(&mut self) {
            LIMIT.set(self.0);
        }
    }
    let _restore = Restore(LIMIT.replace(Some(limit)));
    ask()
}

/// The limit of this thread, for whoever has a store of their own.
pub fn patience() -> Option<Duration> {
    LIMIT.get()
}

/// `timeout`: what this request gets anyway, if not the client's 30 s.
pub(crate) fn limited(request: reqwest::blocking::RequestBuilder, timeout: Option<Duration>) -> reqwest::blocking::RequestBuilder {
    match timeout.into_iter().chain(patience()).min() {
        Some(timeout) => request.timeout(timeout),
        None => request,
    }
}

/// Whether one more try is still within it. `began`: the first one.
pub(crate) fn goes_on(began: Instant) -> bool {
    patience().is_none_or(|limit| began.elapsed() < limit)
}

/// An answer that took longer is of no use for a write lease of the usual 4 s.
const IN_TIME: Duration = Duration::from_secs(3);

/// When a bucket has answered this process last, whoever asked and whatever for. So nobody has to guess from one file how the bucket is.
#[derive(Debug, Default)]
pub struct Heard {
    /// Microseconds since the first time anybody asked for this. 0: never.
    any: AtomicU64,
    good: AtomicU64,
}

impl Heard {
    /// Anything at all, also an error, but no "no".
    pub fn any(&self) -> Option<Instant> {
        at(self.any.load(Relaxed))
    }

    /// In time, and not an error of the bucket itself (5xx). Nor a "no" (403): that can come from the door, also while nothing behind it works.
    pub fn good(&self) -> Option<Instant> {
        at(self.good.load(Relaxed))
    }

    pub fn good_now(&self) {
        let now = now();
        self.any.store(now, Relaxed);
        self.good.store(now, Relaxed);
    }

    pub(crate) fn note(&self, status: u16, took: Duration) {
        match status {
            400 | 401 | 403 => {}
            408 | 429 | 500.. => self.any.store(now(), Relaxed),
            _ if took < IN_TIME => self.good_now(),
            _ => self.any.store(now(), Relaxed),
        }
    }
}

fn start() -> Instant {
    static START: PerProcess<Instant> = PerProcess::new();
    *START.get_or_init(Instant::now)
}

/// Never 0.
fn now() -> u64 {
    start().elapsed().as_micros() as u64 + 1
}

fn at(micros: u64) -> Option<Instant> {
    (micros > 0).then(|| start() + Duration::from_micros(micros))
}

/// `bucket`: its [`bucket_scope`](crate::BlockingObjectStore::bucket_scope).
pub fn heard(bucket: &str) -> Arc<Heard> {
    static ALL: PerProcess<Mutex<HashMap<String, Arc<Heard>>>> = PerProcess::new();
    let mut all = ALL.get_or_init(Default::default).lock().unwrap_or_else(PoisonError::into_inner);
    match all.get(bucket) {
        Some(heard) => Arc::clone(heard),
        None => Arc::clone(all.entry(bucket.into()).or_default()),
    }
}
