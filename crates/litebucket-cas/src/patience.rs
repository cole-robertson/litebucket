//! How long a thread waits for an answer. The client has 30 s for each request, and tries it four times. That's right for an upload, but
//! whoever asks for something while an app waits can need an answer sooner, or none.

use std::cell::Cell;
use std::time::{Duration, Instant};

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
