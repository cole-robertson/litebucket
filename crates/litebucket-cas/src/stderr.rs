//! Lines on stderr that never hold anybody up.
use std::io::Write;
use std::time::Instant;

/// To stderr, because nobody sees our log in Python and Node. If its reader is gone, the line is left out: writing would
/// end every process that doesn't ignore SIGPIPE, and `eprintln!` would panic. If the pipe is full and nobody reads it
/// until `until`, too: writing would wait for good. `false`: left out.
pub fn say(line: &str, until: Instant) -> bool {
    stderr_takes_a_line(until) && write_to_stderr(format!("[litebucket] {line}\n").as_bytes()).is_ok()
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

#[cfg(unix)]
fn stderr_takes_a_line(until: Instant) -> bool {
    loop {
        let mut stderr = libc::pollfd { fd: libc::STDERR_FILENO, events: libc::POLLOUT, revents: 0 };
        let left = until.saturating_duration_since(Instant::now()).as_millis() as libc::c_int;
        let ready = unsafe { libc::poll(&mut stderr, 1, left) };
        if ready >= 0 || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted {
            // With an error beside it, nobody has the other end any more.
            return ready == 1 && stderr.revents == libc::POLLOUT;
        }
    }
}

#[cfg(not(unix))]
fn stderr_takes_a_line(_: Instant) -> bool {
    true
}
