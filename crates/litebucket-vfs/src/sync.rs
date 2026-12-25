//! `std` locks with the calls of `parking_lot`: no poisoning, and [`Condvar::wait`] borrows the guard.
//!
//! `parking_lot` itself can't be used in a library that lives in Puma or gunicorn. It lists all
//! waiting threads of the process in one global table. In a forked child that table points into
//! stacks of threads that no longer exist, and starting enough threads there walks it and crashes.
//! A `std` lock has no state outside itself, so the child is safe once it stops using its parent's.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{self, PoisonError, TryLockError, WaitTimeoutResult};
use std::time::{Duration, Instant};

use litebucket_cas::fork::PerProcess;

pub type MutexGuard<'a, T> = sync::MutexGuard<'a, T>;
pub type RwLockReadGuard<'a, T> = sync::RwLockReadGuard<'a, T>;
pub type RwLockWriteGuard<'a, T> = sync::RwLockWriteGuard<'a, T>;

/// How long others may still get a lock ahead of the thread that has waited longest.
const PATIENCE_US: u64 = 500;

/// A `std` mutex lets the thread that just gave it up take it again before a waiting one has woken
/// up. Some threads hold a database's lock during an S3 request and come straight back for it, so
/// the others would wait for many round trips. Here, as in `parking_lot`, waiting pays off.
#[derive(Debug, Default)]
pub struct Mutex<T> {
    lock: sync::Mutex<T>,
    /// Held by the thread that is next. All others wait behind it.
    next: sync::Mutex<()>,
    /// Since when that thread waits, from [`micros`]. 0: nobody waits.
    waiting_since: AtomicU64,
}

impl<T> Mutex<T> {
    pub const fn new(value: T) -> Self {
        Self {
            lock: sync::Mutex::new(value),
            next: sync::Mutex::new(()),
            waiting_since: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn lock(&self) -> MutexGuard<'_, T> {
        if self.waiting_since.load(Ordering::Relaxed) == 0
            && let Some(guard) = self.try_lock()
        {
            return guard;
        }
        self.lock_contended()
    }

    #[cold]
    fn lock_contended(&self) -> MutexGuard<'_, T> {
        // Most locks are held for less time than it takes to put a thread to sleep and wake it.
        for round in 1..=10 {
            let since = self.waiting_since.load(Ordering::Relaxed);
            if since != 0 && micros().saturating_sub(since) >= PATIENCE_US {
                break;
            }
            if let Some(guard) = self.try_lock() {
                return guard;
            }
            if round <= 3 {
                (0..1 << round).for_each(|_| std::hint::spin_loop());
            } else {
                std::thread::yield_now();
            }
        }
        let _next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        self.waiting_since.store(micros(), Ordering::Relaxed);
        let guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.waiting_since.store(0, Ordering::Relaxed);
        guard
    }

    #[inline]
    fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        match self.lock.try_lock() {
            Ok(guard) => Some(guard),
            Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.lock.get_mut().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn into_inner(self) -> T {
        self.lock.into_inner().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Never 0.
fn micros() -> u64 {
    static START: PerProcess<Instant> = PerProcess::new();
    START.get_or_init(Instant::now).elapsed().as_micros() as u64 + 1
}

#[derive(Debug, Default)]
pub struct RwLock<T>(sync::RwLock<T>);

impl<T> RwLock<T> {
    pub const fn new(value: T) -> Self {
        Self(sync::RwLock::new(value))
    }

    #[inline]
    pub fn read(&self) -> RwLockReadGuard<'_, T> {
        self.0.read().unwrap_or_else(PoisonError::into_inner)
    }

    #[inline]
    pub fn try_read(&self) -> Option<RwLockReadGuard<'_, T>> {
        match self.0.try_read() {
            Ok(guard) => Some(guard),
            Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }

    #[inline]
    pub fn write(&self) -> RwLockWriteGuard<'_, T> {
        self.0.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Notifying costs nothing while nobody waits, where `std` always makes a system call. That matters:
/// each read notifies once, with the database locked.
#[derive(Debug, Default)]
pub struct Condvar {
    cond: sync::Condvar,
    /// Changes only while the caller's mutex is held. Whoever changed what a thread waits for has
    /// held that mutex too, so it either sees the thread here or was seen by it before the wait.
    waiting: AtomicU64,
}

impl Condvar {
    pub const fn new() -> Self {
        Self { cond: sync::Condvar::new(), waiting: AtomicU64::new(0) }
    }

    pub fn wait<T>(&self, guard: &mut MutexGuard<'_, T>) {
        self.waiting.fetch_add(1, Ordering::Relaxed);
        replace(guard, |g| (self.cond.wait(g).unwrap_or_else(PoisonError::into_inner), ()));
        self.waiting.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn wait_for<T>(&self, guard: &mut MutexGuard<'_, T>, limit: Duration) -> WaitTimeoutResult {
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let result = replace(guard, |g| {
            self.cond.wait_timeout(g, limit).unwrap_or_else(PoisonError::into_inner)
        });
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        result
    }

    #[inline]
    pub fn notify_one(&self) {
        if self.waiting.load(Ordering::Relaxed) != 0 {
            self.cond.notify_one();
        }
    }

    #[inline]
    pub fn notify_all(&self) {
        if self.waiting.load(Ordering::Relaxed) != 0 {
            self.cond.notify_all();
        }
    }
}

/// Passes the guard through `f`, which gives back a guard of the same lock.
fn replace<'a, T, R>(
    guard: &mut MutexGuard<'a, T>,
    f: impl FnOnce(MutexGuard<'a, T>) -> (MutexGuard<'a, T>, R),
) -> R {
    struct AbortOnUnwind;
    impl Drop for AbortOnUnwind {
        fn drop(&mut self) {
            std::process::abort();
        }
    }
    let unwinding = AbortOnUnwind;
    // SAFETY: `guard` is a moved-out copy only until `write` below. If `f` unwinds in between, the
    // process aborts before anyone can drop that copy and unlock twice.
    let result = unsafe {
        let (new, result) = f(std::ptr::read(guard));
        std::ptr::write(guard, new);
        result
    };
    std::mem::forget(unwinding);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn a_waiter_gives_the_lock_up_and_holds_it_again_afterwards() {
        let pair = Arc::new((Mutex::new(0), Condvar::new()));
        let mut n = pair.0.lock();
        let other = Arc::clone(&pair);
        let thread = std::thread::spawn(move || {
            *other.0.lock() = 1; // only possible while the test waits
            other.1.notify_one();
        });
        while *n == 0 {
            pair.1.wait(&mut n);
        }
        thread.join().unwrap();
        assert!(pair.0.try_lock().is_none(), "held again after wait");
        assert!(pair.1.wait_for(&mut n, Duration::from_millis(5)).timed_out());
        assert!(pair.0.try_lock().is_none(), "held again after a timeout");
        drop(n);
        assert_eq!(*pair.0.lock(), 1);
    }

    #[test]
    fn no_wakeup_is_lost_between_threads_that_take_turns() {
        let turn = Arc::new((Mutex::new(0u32), Condvar::new()));
        let threads: Vec<_> = (0..3)
            .map(|me| {
                let turn = Arc::clone(&turn);
                std::thread::spawn(move || {
                    for _ in 0..3_000 {
                        let mut n = turn.0.lock();
                        while *n % 3 != me {
                            turn.1.wait(&mut n); // hangs the test if a notification went missing
                        }
                        *n += 1;
                        drop(n);
                        turn.1.notify_all();
                    }
                })
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
        assert_eq!((*turn.0.lock(), turn.1.waiting.load(Ordering::Relaxed)), (9_000, 0));
    }

    #[test]
    fn a_waiting_thread_is_not_passed_over_and_over() {
        let turns = Arc::new(Mutex::new(0u32));
        let stop = Arc::new(AtomicU64::new(0));
        let greedy: Vec<_> = (0..2)
            .map(|_| {
                let (turns, stop) = (Arc::clone(&turns), Arc::clone(&stop));
                std::thread::spawn(move || {
                    while stop.load(Ordering::Relaxed) == 0 {
                        let mut n = turns.lock();
                        *n += 1;
                        std::thread::sleep(Duration::from_millis(2)); // like a request to S3
                    }
                })
            })
            .collect();
        let mut passed: Vec<u32> = (0..25)
            .map(|_| {
                let before = *turns.lock();
                std::thread::sleep(Duration::from_millis(1));
                *turns.lock() - before
            })
            .collect();
        stop.store(1, Ordering::Relaxed);
        greedy.into_iter().for_each(|t| t.join().unwrap());
        passed.sort();
        // One turn each for the thread that holds the lock, the one that is next, and one that
        // came before our patience ran out.
        assert!(passed[passed.len() / 2] <= 4, "turns of others before ours: {passed:?}");
    }

    #[test]
    fn a_panic_while_locked_does_not_poison() {
        let m = Arc::new(Mutex::new(1));
        let l = Arc::new(RwLock::new(1));
        let (m2, l2) = (Arc::clone(&m), Arc::clone(&l));
        let panicked = std::thread::spawn(move || {
            let _held = (m2.lock(), l2.write());
            panic!("on purpose");
        });
        assert!(panicked.join().is_err());
        assert_eq!((*m.lock(), *l.read(), *l.try_read().unwrap()), (1, 1, 1));
        let held = l.write();
        assert!(l.try_read().is_none());
        drop(held);
    }
}
