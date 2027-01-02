//! Threads that the system may refuse: a container, a service or a user can have only so many.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{Builder, Result, Scope, ScopedJoinHandle};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};

use crate::patience::carried;

/// Work that runs beside its caller, or that is done already.
pub struct Work<'scope, T> {
    runs: Option<ScopedJoinHandle<'scope, T>>,
    done: Option<Result<T>>,
}

impl<T> Work<'_, T> {
    pub fn join(mut self) -> Result<T> {
        match (self.runs.take(), self.done.take()) {
            (Some(thread), _) => thread.join(),
            (None, done) => done.expect("without a thread, it is done"),
        }
    }

    pub fn has_a_thread(&self) -> bool {
        self.runs.is_some()
    }
}

/// If work panics and nobody asks for its result, the scope panics at its end. So does this, or the caller would go on with half of it.
impl<T> Drop for Work<'_, T> {
    fn drop(&mut self) {
        if let Some(Err(why)) = self.done.take()
            && !std::thread::panicking()
        {
            resume_unwind(why);
        }
    }
}

/// Like [`Scope::spawn`], but that one panics without a thread, and a panic ends `litebucket replicate`. This does the work right here then, before it returns. So the work must not
/// wait for anything that its caller only does later.
///
/// Several workers that take one job after the other from the same list are fine: the first one that gets no thread does what is left, together with those that have one.
pub fn beside<'scope, T: Send + 'scope>(scope: &'scope Scope<'scope, '_>, work: impl FnOnce() -> T + Send + 'scope) -> Work<'scope, T> {
    // If there is no thread, the closure that it should have got is gone.
    let ours = Arc::new(Mutex::new(Some(carried(work))));
    let take = |from: &Mutex<Option<_>>| from.lock().unwrap_or_else(PoisonError::into_inner).take().expect("only one of the two does it");
    let theirs = Arc::clone(&ours);
    match Builder::new().spawn_scoped(scope, move || take(&theirs)()) {
        Ok(thread) => Work { runs: Some(thread), done: None },
        Err(_) => {
            let work = take(&ours);
            Work { runs: None, done: Some(catch_unwind(AssertUnwindSafe(work))) }
        }
    }
}

/// Looks up the address of the bucket. `reqwest` does that in threads of Tokio, for each new connection, and Tokio gives them back after 10 s without work. If the system refuses a
/// new one then, Tokio panics, and so does the request that waits for the address.
pub(crate) struct Names;

impl Resolve for Names {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let (tells, told) = tokio::sync::oneshot::channel();
            let theirs = host.clone();
            let found = match Builder::new().name("litebucket-names".into()).spawn(move || tells.send(look_up(&theirs))) {
                Ok(_) => told.await.unwrap_or_else(|_| Err(io::Error::other("the lookup has crashed"))),
                // Meanwhile, the other requests of this client wait.
                Err(_) => look_up(&host),
            };
            Ok(Box::new(found?.into_iter()) as Addrs)
        })
    }
}

fn look_up(host: &str) -> io::Result<Vec<SocketAddr>> {
    (host, 0).to_socket_addrs().map(Iterator::collect)
}
