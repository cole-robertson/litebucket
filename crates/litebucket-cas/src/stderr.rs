//! Lines on stderr that never hold anybody up.
//!
//! `poll` can say that there is room, and the `write` right after it waits for good, if nobody reads: another thread of the app has taken the room, or, on a Mac, `poll`
//! counts room that a small pipe would only get later. Whoever says a line may hold a database's lock, or end the process. So one thread of ours writes them all, and nobody
//! waits for it for long. If the app takes another stderr while a line is stuck inside of `write`, the lines after it are left out until that `write` ends.

use std::io::Write;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::fork::PerProcess;

/// With room, a line is out at once. A `write` that takes longer than this is stuck.
const GOES_OUT_WITHIN: Duration = Duration::from_secs(1);
/// For a program's own log. Nothing of it is left out if its reader is only slow. But Docker kills ten seconds after SIGTERM, and until then, there is still work to do.
const LOG_WAITS_FOR: Duration = Duration::from_secs(5);
/// So many lines at most wait for the one that is being written. Hundreds of databases can say one at the same moment.
const AT_MOST: usize = 4096;

/// To stderr, because nobody sees our log in Python and Node. If its reader is gone, the line is left out: writing would
/// end every process that doesn't ignore SIGPIPE, and `eprintln!` would panic. If the pipe is full and nobody reads it
/// until `until`, too. `false`: left out.
///
/// When it returns, the line is out, so whoever kills the process then doesn't lose it. Only a line that is stuck comes later, once somebody reads again. Until then, all others
/// are left out at once, and the first one after it says how many.
///
/// NEVER with a lock in hand that a commit, an upload or a lease needs: this can wait for seconds, and they would, too. [`say_soon`] is for that.
pub fn say(line: &str, until: Instant) -> bool {
    let out = Out::of_this_process();
    if out.has_no_room_and_counts() || !stderr_takes_a_line(until) {
        return false;
    }
    let until = until.max(Instant::now() + GOES_OUT_WITHIN);
    out.puts(format!("[litebucket] {line}\n").into_bytes(), GOES_OUT_WITHIN, Some(until))
}

/// Doesn't wait at all: the line is out a moment later, or once somebody reads. Lines come out in the order in which they were said. `false`: left out, because too many wait
/// already, one is stuck, or nobody has the other end.
pub fn say_soon(line: &str) -> bool {
    let out = Out::of_this_process();
    if out.has_no_room_and_counts() || has_room(Duration::ZERO) == Some(false) {
        return false;
    }
    match out.adds(format!("[litebucket] {line}\n").into_bytes(), false, false) {
        Ok(_) => true,
        Err(text) => stderr_takes_a_line(Instant::now()) && write_to_stderr(&text).is_ok(),
    }
}

/// Where the log of our programs goes: the same way.
pub struct Log;

impl Write for Log {
    fn write(&mut self, text: &[u8]) -> std::io::Result<usize> {
        Out::of_this_process().puts(text.to_vec(), LOG_WAITS_FOR, None);
        Ok(text.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Waits until all lines are out, for a second at most, and not for one that is stuck: the end of the process has its own second for that.
pub fn wait_for_the_lines() {
    let out = Out::of_this_process();
    let _ = out.changed.wait_timeout_while(out.lock(), GOES_OUT_WITHIN, |lines| lines.has_some() && !lines.is_stuck());
}

/// At the end of a process: waits until all lines are out. If one is stuck, it gets a second for that, and only once, however often this is called.
pub extern "C" fn let_them_out() {
    static ENDS_SINCE: PerProcess<Instant> = PerProcess::new();
    let (out, ends_since) = (Out::of_this_process(), ENDS_SINCE.get_or_init(Instant::now));
    let is_worth_it = |lines: &mut Lines| lines.has_some() && !(lines.is_stuck() && ends_since.elapsed() >= GOES_OUT_WITHIN);
    let _ = out.changed.wait_timeout_while(out.lock(), GOES_OUT_WITHIN, is_worth_it);
}

/// Empty again in a forked child: it has no thread, and its parent's can have held the lock.
#[derive(Default)]
struct Out {
    lines: Mutex<Lines>,
    changed: Condvar,
}

#[derive(Default)]
struct Lines {
    has_a_thread: bool,
    list: Vec<Line>,
    last_number: u64,
    /// The thread is inside of a `write`.
    writes_since: Option<Instant>,
    left_out: usize,
}

struct Line {
    number: u64,
    text: Vec<u8>,
    fate: Fate,
    /// Whoever said it waits, and takes it off the list.
    is_awaited: bool,
    is_log: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Fate {
    Waits,
    IsWritten,
    /// Whether it's out, or stderr has refused it.
    Done(bool),
}

impl Out {
    fn of_this_process() -> &'static Self {
        static OUT: PerProcess<Out> = PerProcess::new();
        OUT.get_or_init(Self::default)
    }

    fn lock(&self) -> MutexGuard<'_, Lines> {
        self.lines.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn has_no_room_and_counts(&self) -> bool {
        let mut lines = self.lock();
        let has_no_room = lines.is_stuck() || lines.list.len() >= AT_MOST;
        lines.left_out += usize::from(has_no_room);
        has_no_room
    }

    /// Gives it back if the system gives no thread.
    fn adds(&'static self, text: Vec<u8>, is_awaited: bool, is_log: bool) -> Result<(MutexGuard<'static, Lines>, u64), Vec<u8>> {
        let mut lines = self.lock();
        if !lines.has_a_thread {
            lines.has_a_thread = starts(|| self.writes());
            if !lines.has_a_thread {
                return Err(text);
            }
        }
        lines.last_number += 1;
        let number = lines.last_number;
        lines.list.push(Line { number, text, fate: Fate::Waits, is_awaited, is_log });
        self.changed.notify_all();
        Ok((lines, number))
    }

    /// Waits until it's out, but not if the thread has been inside of one `write` for `patience`, and not after `until`.
    fn puts(&'static self, text: Vec<u8>, patience: Duration, until: Option<Instant>) -> bool {
        let (mut lines, number) = match self.adds(text, true, until.is_none()) {
            Ok(added) => added,
            Err(text) => return write_to_stderr(&text).is_ok(),
        };
        loop {
            let at = lines.list.iter().position(|line| line.number == number).expect("only we take it off the list");
            let fate = lines.list[at].fate;
            if let Fate::Done(is_out) = fate {
                lines.list.remove(at);
                return is_out;
            }
            let left = lines.writes_since.map_or(patience, |since| patience.saturating_sub(since.elapsed()));
            // Once it's being written, whoever gives up knows that it's stuck, and so do all others.
            let until = until.filter(|_| fate == Fate::Waits);
            let left = until.map_or(left, |until| left.min(until.saturating_duration_since(Instant::now())));
            if left.is_zero() {
                lines.left_out += usize::from(fate == Fate::Waits);
                lines.list.remove(at);
                return false;
            }
            lines = self.changed.wait_timeout(lines, left).unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    /// The thread. Nobody waits for it when the process ends.
    fn writes(&self) {
        let mut lines = self.lock();
        loop {
            let (number, is_log, text) = if lines.left_out > 0 {
                let missing = std::mem::take(&mut lines.left_out);
                (0, false, format!("[litebucket] stderr had no room for a while, so {missing} of our lines are missing here\n").into_bytes())
            } else if let Some(line) = lines.list.iter_mut().find(|line| line.fate == Fate::Waits) {
                line.fate = Fate::IsWritten;
                (line.number, line.is_log, std::mem::take(&mut line.text))
            } else {
                lines = self.changed.wait(lines).unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            lines.writes_since = Some(Instant::now());
            drop(lines);
            // Each time anew: the app can have another stderr by now.
            let has_a_reader = loop {
                if let Some(is_there) = has_room(GOES_OUT_WITHIN) {
                    break is_there;
                }
            };
            // A Mac sends the SIGPIPE to the whole process, so it's no use that it's blocked here. Our programs ignore it, and `poll` can't tell about every device there.
            let is_out = (has_a_reader || is_log) && write_to_stderr(&text).is_ok();
            lines = self.lock();
            lines.writes_since = None;
            lines.list.retain(|line| line.number != number || line.is_awaited);
            if let Some(line) = lines.list.iter_mut().find(|line| line.number == number) {
                line.fate = Fate::Done(is_out);
            }
            self.changed.notify_all();
        }
    }
}

impl Lines {
    fn is_stuck(&self) -> bool {
        self.writes_since.is_some_and(|since| since.elapsed() >= GOES_OUT_WITHIN)
    }

    fn has_some(&self) -> bool {
        self.writes_since.is_some() || self.left_out > 0 || self.list.iter().any(|line| line.fate == Fate::Waits)
    }
}

/// `false`: the system gives no thread. All signals are blocked in it, so that the app's handlers never run there. When the process ends, it gets a moment for what is still on
/// the list.
fn starts(work: impl FnOnce() + Send + 'static) -> bool {
    let thread = std::thread::Builder::new().name("litebucket-says".into());
    #[cfg(unix)]
    // SAFETY: both sets are written before they are read, and only this thread's mask changes.
    unsafe {
        let (mut all, mut before) = (std::mem::zeroed(), std::mem::zeroed());
        libc::sigfillset(&mut all);
        libc::pthread_sigmask(libc::SIG_SETMASK, &all, &mut before);
        let is_there = thread.spawn(work).is_ok();
        libc::pthread_sigmask(libc::SIG_SETMASK, &before, std::ptr::null_mut());
        if is_there {
            libc::atexit(let_them_out);
        }
        is_there
    }
    #[cfg(not(unix))]
    thread.spawn(work).is_ok()
}

/// Without the lock of `std::io::stderr()`: a thread that ends the process may hold it, and wait for this line.
#[cfg(unix)]
fn write_to_stderr(line: &[u8]) -> std::io::Result<()> {
    use std::os::fd::FromRawFd;
    // SAFETY: never dropped, so it stays open.
    std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(libc::STDERR_FILENO) }).write_all(line)
}

#[cfg(not(unix))]
fn write_to_stderr(line: &[u8]) -> std::io::Result<()> {
    std::io::stderr().write_all(line)
}

fn stderr_takes_a_line(until: Instant) -> bool {
    has_room(until.saturating_duration_since(Instant::now())) == Some(true)
}

/// `None`: not within that time. `false`: nobody has the other end any more.
#[cfg(unix)]
fn has_room(within: Duration) -> Option<bool> {
    let until = Instant::now() + within;
    loop {
        let mut stderr = libc::pollfd { fd: libc::STDERR_FILENO, events: libc::POLLOUT, revents: 0 };
        let left = until.saturating_duration_since(Instant::now()).as_millis() as libc::c_int;
        let ready = unsafe { libc::poll(&mut stderr, 1, left) };
        if ready >= 0 || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted {
            return (ready != 0).then_some(ready == 1 && stderr.revents == libc::POLLOUT);
        }
    }
}

#[cfg(not(unix))]
fn has_room(_: Duration) -> Option<bool> {
    Some(true)
}
