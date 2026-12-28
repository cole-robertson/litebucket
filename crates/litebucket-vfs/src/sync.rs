//! `std` locks for everything that runs in an app's process.
//!
//! `parking_lot` can't be used there. It lists all waiting threads of the process in one global table. After a fork,
//! that table still points at the stacks of the parent's threads, and the child gives those stacks to its own new
//! threads. Then it hangs, because a wake-up gets lost, or it crashes. A `std` lock keeps its waiting threads to itself,
//! so the child is safe as long as it doesn't use its parent's locks (see `litebucket_cas::fork`).
//!
//! As in `parking_lot`, a panic doesn't poison a lock.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{self, Arc, PoisonError, TryLockError};
use std::time::{Duration, Instant};

use litebucket_cas::fork::PerProcess;

pub type MutexGuard<'a, T> = sync::MutexGuard<'a, T>;
pub type RwLockReadGuard<'a, T> = sync::RwLockReadGuard<'a, T>;

/// How long others may still get a lock ahead of the thread that waits for it.
const PATIENCE: Duration = Duration::from_micros(500);

/// A `std` mutex lets the thread that has just given it up take it again before a waiting one has woken up. Some
/// threads hold a database's lock during a request to the bucket and come straight back for it. The others would wait
/// for many requests. So here, a thread that has waited for a while gets its turn, as in `parking_lot`.
#[derive(Debug, Default)]
pub struct Mutex<T> {
    lock: sync::Mutex<T>,
    /// Whoever waits, in the order they came. Each thread has a signal of its own and is woken up only for its turn. With
    /// a `std` mutex here, those who come later would get ahead of a thread that has yet to wake up.
    line: sync::Mutex<VecDeque<Arc<sync::Condvar>>>,
    /// Since when the first in line waits, from [`micros`]. 0: nobody waits.
    waits_since: AtomicU64,
    /// How often somebody has begun to try for it in [`Mutex::try_lock_until`], and how often that has ended.
    tries_begun: AtomicUsize,
    tries_ended: AtomicUsize,
}

impl<T> Mutex<T> {
    pub const fn new(value: T) -> Self {
        Self {
            lock: sync::Mutex::new(value),
            line: sync::Mutex::new(VecDeque::new()),
            waits_since: AtomicU64::new(0),
            tries_begun: AtomicUsize::new(0),
            tries_ended: AtomicUsize::new(0),
        }
    }

    #[inline]
    pub fn lock(&self) -> MutexGuard<'_, T> {
        if self.waits_since.load(Ordering::Relaxed) == 0
            && self.nobody_tries_since_before(self.tries_begun.load(Ordering::Relaxed))
            && let Some(guard) = self.try_lock()
        {
            return guard;
        }
        self.lock_contended()
    }

    #[cold]
    fn lock_contended(&self) -> MutexGuard<'_, T> {
        // Whoever tries can't wait asleep for the lock, so it gets the lock only if the others leave it alone. Not for a
        // fixed time: on a busy machine, that would be over before the thread gets a core.
        let begun = self.tries_begun.load(Ordering::Relaxed);
        while !self.nobody_tries_since_before(begun) {
            std::thread::sleep(Duration::from_micros(50));
        }
        // Most locks are free again sooner than a thread falls asleep and wakes up.
        for round in 1..=10 {
            let since = self.waits_since.load(Ordering::Relaxed);
            if since != 0 && micros().saturating_sub(since) >= PATIENCE.as_micros() as u64 {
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
        let my_turn = Arc::new(sync::Condvar::new());
        let mut line = self.line.lock().unwrap_or_else(PoisonError::into_inner);
        line.push_back(Arc::clone(&my_turn));
        while !line.front().is_some_and(|first| Arc::ptr_eq(first, &my_turn)) {
            line = my_turn.wait(line).unwrap_or_else(PoisonError::into_inner);
        }
        drop(line);
        self.waits_since.store(micros(), Ordering::Relaxed);
        let guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.waits_since.store(0, Ordering::Relaxed);
        let mut line = self.line.lock().unwrap_or_else(PoisonError::into_inner);
        line.pop_front();
        if let Some(next) = line.front() {
            next.notify_one();
        }
        drop(line);
        guard
    }

    /// Whether as many tries have ended as had begun when the caller looked. Later ones don't hold it up.
    #[inline]
    fn nobody_tries_since_before(&self, begun: usize) -> bool {
        self.tries_ended.load(Ordering::Relaxed).wrapping_sub(begun) as isize >= 0
    }

    #[inline]
    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        unless_busy(self.lock.try_lock())
    }

    /// `std` can't wait for a limited time, so this asks again and again. The others let it go first meanwhile: a thread
    /// that comes straight back for the lock leaves it free only for moments. The scheduler that renews the write leases
    /// would miss them all until a lease runs out.
    pub fn try_lock_until(&self, until: Instant) -> Option<MutexGuard<'_, T>> {
        struct Ended<'a>(&'a AtomicUsize);
        impl Drop for Ended<'_> {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.tries_begun.fetch_add(1, Ordering::Relaxed);
        let _ended = Ended(&self.tries_ended);
        // But whoever waits already was here before. Threads that try again and again would shut it out.
        let first = self.waits_since.load(Ordering::Relaxed);
        loop {
            if (first == 0 || self.waits_since.load(Ordering::Relaxed) != first)
                && let Some(guard) = self.try_lock()
            {
                return Some(guard);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            std::thread::sleep(left.min(Duration::from_micros(100)));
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

/// When a `std` lock becomes free, it wakes up a writer but keeps nothing for it: until that thread has a core, new readers
/// take the lock again. With many readers, a writer can wait for seconds. So here, new readers wait behind a writer that
/// waits. There is no strict order: next to many writers without a pause, somebody could wait for long. Ours write for
/// microseconds.
#[derive(Debug, Default)]
pub struct RwLock<T> {
    lock: sync::RwLock<T>,
    /// How many writers wait.
    writers: AtomicUsize,
    /// Held by the writer whose turn it is, until it has the lock.
    turn: Mutex<()>,
}

impl<T> RwLock<T> {
    pub const fn new(value: T) -> Self {
        Self { lock: sync::RwLock::new(value), writers: AtomicUsize::new(0), turn: Mutex::new(()) }
    }

    #[inline]
    pub fn read(&self) -> RwLockReadGuard<'_, T> {
        if self.writers.load(Ordering::Relaxed) != 0 {
            drop(self.turn.lock());
        }
        self.lock.read().unwrap_or_else(PoisonError::into_inner)
    }

    #[inline]
    pub fn try_read(&self) -> Option<RwLockReadGuard<'_, T>> {
        if self.writers.load(Ordering::Relaxed) != 0 {
            return None;
        }
        unless_busy(self.lock.try_read())
    }

    #[inline]
    pub fn write(&self) -> sync::RwLockWriteGuard<'_, T> {
        if let Some(guard) = unless_busy(self.lock.try_write()) {
            return guard;
        }
        self.writers.fetch_add(1, Ordering::Relaxed);
        let _turn = self.turn.lock();
        let guard = self.lock.write().unwrap_or_else(PoisonError::into_inner);
        self.writers.fetch_sub(1, Ordering::Relaxed);
        guard
    }
}

fn unless_busy<G>(tried: Result<G, TryLockError<G>>) -> Option<G> {
    match tried {
        Ok(guard) => Some(guard),
        Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(TryLockError::WouldBlock) => None,
    }
}

/// Telling nobody costs nothing here, where `std` always makes a system call. Every read does that once, with the
/// database locked.
#[derive(Debug, Default)]
pub struct Condvar {
    cond: sync::Condvar,
    /// Only changes while the caller holds the mutex. Whoever changed what a thread waits for has held it too: either
    /// they see the thread here, or it has seen the change before it waited.
    waiting: AtomicUsize,
}

impl Condvar {
    pub const fn new() -> Self {
        Self { cond: sync::Condvar::new(), waiting: AtomicUsize::new(0) }
    }

    pub fn wait<'a, T>(&self, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let guard = self.cond.wait(guard).unwrap_or_else(PoisonError::into_inner);
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        guard
    }

    /// Gets the lock back without standing in line, so next to a thread that comes straight back for it, that can take very
    /// long. A commit waits like this while somebody reads. So whoever keeps a database locked during a request to the
    /// bucket has to check first that nobody reads.
    pub fn wait_for<'a, T>(&self, guard: MutexGuard<'a, T>, limit: Duration) -> MutexGuard<'a, T> {
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let (guard, _) = self.cond.wait_timeout(guard, limit).unwrap_or_else(PoisonError::into_inner);
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        guard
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

#[cfg(test)]
mod tests {
    use super::*;

    fn wait_until(done: impl Fn() -> bool) {
        let limit = Instant::now() + Duration::from_secs(60);
        while !done() {
            assert!(Instant::now() < limit, "that never happens");
            std::thread::sleep(Duration::from_micros(100)); // on a busy machine, `yield_now` takes much longer
        }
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
                            n = turn.1.wait(n); // hangs the test if a wake-up went missing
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
        drop(turn.1.wait_for(turn.0.lock(), Duration::from_millis(5))); // nobody wakes it
        assert_eq!(turn.1.waiting.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_thread_that_waits_for_a_limited_time_is_woken_up_too() {
        for notify in [Condvar::notify_one, Condvar::notify_all] {
            let flag = Arc::new((Mutex::new(()), Condvar::new()));
            let waits = std::thread::spawn({
                let flag = Arc::clone(&flag);
                move || {
                    let began = Instant::now();
                    drop(flag.1.wait_for(flag.0.lock(), Duration::from_secs(600)));
                    began.elapsed()
                }
            });
            wait_until(|| flag.1.waiting.load(Ordering::Relaxed) == 1);
            drop(flag.0.lock()); // whoever has this lock now knows that the other one has given it back, so it's waiting
            notify(&flag.1);
            wait_until(|| waits.is_finished());
            assert!(waits.join().unwrap() < Duration::from_secs(300));
        }
    }

    /// `parking_lot` sorts all waiting threads of the process into one table, by the address of their lock. After a fork,
    /// the places where the parent's threads waited are broken: whoever waits there in the child is never woken up.
    /// This parent breaks 16 of 64 places, and the child waits for so many locks that it meets them again and again. One
    /// after the other: with many threads at once the table grows, and that often repairs it. CI runs the test by its name.
    #[cfg(unix)]
    #[test]
    #[ignore = "forks, so it must run alone"]
    fn a_child_is_woken_up_at_every_lock_although_threads_of_its_parent_were_waiting() {
        fn waits_for(flag: &Arc<(Mutex<bool>, Condvar)>) -> std::thread::JoinHandle<()> {
            let flag = Arc::clone(flag);
            std::thread::spawn(move || {
                let mut set = flag.0.lock();
                while !*set {
                    set = flag.1.wait(set);
                }
            })
        }
        fn set(flag: &(Mutex<bool>, Condvar)) {
            *flag.0.lock() = true;
            flag.1.notify_all();
        }
        let parents: Vec<Arc<(Mutex<bool>, Condvar)>> = (0..16).map(|_| Arc::default()).collect();
        let waiting: Vec<_> = parents.iter().map(waits_for).collect();
        wait_until(|| parents.iter().all(|flag| flag.1.waiting.load(Ordering::Relaxed) == 1));
        std::thread::sleep(Duration::from_millis(100)); // now they sleep

        // SAFETY: the child uses nothing of its parent's, and exits without unwinding or running exit handlers.
        let status = unsafe {
            let pid = libc::fork();
            if pid == 0 {
                libc::alarm(60); // ends the child if it hangs
                // Together, these threads get the memory of all threads that the parent had.
                let new: Vec<_> = (0..64).map(|_| std::thread::spawn(|| std::thread::sleep(Duration::from_millis(50)))).collect();
                let woken = new.into_iter().all(|t| t.join().is_ok());
                let flags: Vec<Arc<(Mutex<bool>, Condvar)>> = (0..150).map(|_| Arc::default()).collect();
                let woken = woken && flags.iter().all(|flag| {
                    let thread = waits_for(flag);
                    while flag.1.waiting.load(Ordering::Relaxed) == 0 {
                        std::thread::sleep(Duration::from_micros(100));
                    }
                    set(flag);
                    thread.join().is_ok()
                });
                libc::_exit(if woken { 0 } else { 1 });
            }
            let mut status = 0;
            assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
            status
        };
        parents.iter().for_each(|flag| set(flag));
        waiting.into_iter().for_each(|t| t.join().unwrap());
        assert!(!libc::WIFSIGNALED(status), "the child hangs or crashes: signal {}", libc::WTERMSIG(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);
    }

    #[test]
    fn whoever_waits_gets_its_turn_in_order() {
        for _ in 0..20 {
            let lock = Arc::new(Mutex::new(Vec::new()));
            let held = lock.lock();
            let waiting = ["first", "second", "third"];
            let threads: Vec<_> = (1..)
                .zip(waiting)
                .map(|(place, name)| {
                    let theirs = Arc::clone(&lock);
                    let thread = std::thread::spawn(move || theirs.lock().push(name));
                    wait_until(|| lock.line.lock().unwrap().len() == place);
                    thread
                })
                .collect();
            wait_until(|| lock.waits_since.load(Ordering::Relaxed) != 0);
            std::thread::sleep(Duration::from_millis(1)); // longer than our patience
            drop(held);
            lock.lock().push("comes straight back");
            threads.into_iter().for_each(|t| t.join().unwrap());
            let mut went = lock.lock().clone();
            // Behind the first one, it may get ahead of a thread that has yet to wake up.
            let back = went.iter().position(|name| *name == "comes straight back").unwrap();
            assert!(back > 0, "it got ahead: {went:?}");
            went.remove(back);
            assert_eq!(went, waiting);
        }
    }

    /// Tries for the lock in another thread, and returns once that has begun.
    fn tries(lock: &Arc<Mutex<Vec<&'static str>>>) -> std::thread::JoinHandle<()> {
        let theirs = Arc::clone(lock);
        let limit = Instant::now() + Duration::from_secs(60);
        let thread = std::thread::spawn(move || theirs.try_lock_until(limit).unwrap().push("tries"));
        wait_until(|| lock.tries_begun.load(Ordering::Relaxed) == 1);
        thread
    }

    /// The scheduler that renews the write leases only tries. A thread that comes straight back for the lock must not get
    /// ahead of it: the lock is free only for moments then, and the scheduler would miss them all.
    #[test]
    fn a_thread_that_comes_straight_back_lets_one_that_tries_go_first() {
        for _ in 0..20 {
            let lock = Arc::new(Mutex::new(Vec::new()));
            let held = lock.lock();
            let tries = tries(&lock);
            drop(held);
            lock.lock().push("comes back");
            tries.join().unwrap();
            assert_eq!(*lock.lock(), ["tries", "comes back"]);
        }
    }

    #[test]
    fn a_thread_that_only_tries_gets_its_turn_in_order() {
        for _ in 0..80 {
            let lock = Arc::new(Mutex::new(Vec::new()));
            let held = lock.lock();
            let push = |what| {
                let lock = Arc::clone(&lock);
                std::thread::spawn(move || lock.lock().push(what))
            };
            let waits = push("waits");
            wait_until(|| lock.waits_since.load(Ordering::Relaxed) != 0);
            let tries = tries(&lock);
            let comes_later = push("comes later");
            std::thread::sleep(Duration::from_millis(1)); // it's there now, too
            drop(held);
            [waits, tries, comes_later].into_iter().for_each(|t| t.join().unwrap());
            assert_eq!(*lock.lock(), ["waits", "tries", "comes later"]);
            // Otherwise every thread would stand in line from now on, and whoever only tries would never get the lock.
            assert_eq!(lock.waits_since.load(Ordering::Relaxed), 0);
        }
    }

    /// New threads try all the time here, and there is always one that is first in line. Nobody waits for all of them.
    #[test]
    fn nobody_waits_for_those_who_came_later() {
        let lock = Arc::new(Mutex::new(()));
        let run = |f: fn(&Mutex<()>) -> bool| {
            let theirs = Arc::clone(&lock);
            std::thread::spawn(move || f(&theirs))
        };
        lock.tries_begun.store(3, Ordering::Relaxed);
        let comes = run(|lock| {
            drop(lock.lock());
            true
        });
        wait_until(|| {
            lock.tries_begun.fetch_add(1, Ordering::Relaxed);
            lock.tries_ended.fetch_add(1, Ordering::Relaxed);
            comes.is_finished()
        });
        lock.waits_since.store(1, Ordering::Relaxed);
        let tries = run(|lock| lock.try_lock_until(Instant::now() + Duration::from_secs(600)).is_some());
        wait_until(|| {
            lock.waits_since.fetch_add(1, Ordering::Relaxed);
            tries.is_finished()
        });
        assert!(comes.join().unwrap() && tries.join().unwrap());
    }

    #[test]
    fn waiting_for_a_lock_ends_at_the_limit_or_when_it_is_free() {
        let m = Arc::new(Mutex::new(1));
        let held = m.lock();
        let began = Instant::now();
        assert!(m.try_lock_until(began + Duration::from_millis(20)).is_none());
        assert!(began.elapsed() >= Duration::from_millis(20));
        let waits = std::thread::spawn({
            let m = Arc::clone(&m);
            move || m.try_lock_until(Instant::now() + Duration::from_secs(60)).map(|n| *n)
        });
        std::thread::sleep(Duration::from_millis(20));
        drop(held);
        assert_eq!(waits.join().unwrap(), Some(1));
    }

    #[test]
    fn new_readers_wait_behind_a_writer() {
        let lock = Arc::new(RwLock::new(()));
        let went = Arc::new(Mutex::new(Vec::new()));
        let held = lock.read();
        let writes = std::thread::spawn({
            let (lock, went) = (Arc::clone(&lock), Arc::clone(&went));
            move || {
                let _held = lock.write();
                went.lock().push("writes");
            }
        });
        wait_until(|| lock.turn.try_lock().is_none()); // it keeps that until it has the lock
        assert!(lock.try_read().is_none());
        let reads = std::thread::spawn({
            let (lock, went) = (Arc::clone(&lock), Arc::clone(&went));
            move || {
                let _held = lock.read();
                went.lock().push("reads");
            }
        });
        wait_until(|| lock.turn.line.lock().unwrap().len() == 1);
        drop(held);
        writes.join().unwrap();
        reads.join().unwrap();
        assert_eq!(*went.lock(), ["writes", "reads"]);

        // The lock is free, but the writer has yet to wake up.
        lock.writers.store(1, Ordering::Relaxed);
        assert!(lock.try_read().is_none(), "a reader gets ahead of a writer");
        lock.writers.store(0, Ordering::Relaxed);
        assert!(lock.try_read().is_some());
    }

    #[test]
    fn a_panic_does_not_poison_a_lock() {
        let locks = Arc::new((Mutex::new(1), RwLock::new(1)));
        let panicked = std::thread::spawn({
            let locks = Arc::clone(&locks);
            move || {
                let _held = (locks.0.lock(), locks.1.write());
                wait_until(|| locks.0.waits_since.load(Ordering::Relaxed) != 0);
                panic!("on purpose");
            }
        });
        wait_until(|| locks.0.try_lock().is_none());
        assert_eq!(*locks.0.lock(), 1); // it stood in line for it
        assert!(panicked.join().is_err());
        assert_eq!((*locks.0.lock(), *locks.1.read(), *locks.1.try_read().unwrap()), (1, 1, 1));
        let held = locks.1.write();
        assert!(locks.1.try_read().is_none());
        drop(held);
    }
}
