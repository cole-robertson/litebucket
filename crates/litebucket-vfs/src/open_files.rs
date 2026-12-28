//! How many files a replicator may open. systemd and Docker often start a program with 1,024, but let it raise that itself.

#[cfg(unix)]
use std::{io::Error, sync::OnceLock};

/// What a database costs from its first commit on, while the replicator runs: the file, its `-wal` and `-shm`, and one more.
/// See `WalReplicator::release_read_mark`.
const PER_DATABASE: u64 = 4;
/// For the bucket, the endpoints and the databases that are being uploaded.
const FOR_THE_REST: u64 = 100;
/// Enough for 16,000 databases. Some programs go through every possible file number when they start, and need minutes with a billion.
#[cfg(unix)]
const MOST: u64 = 65_536;

#[cfg(unix)]
static GIVEN: OnceLock<libc::rlimit> = OnceLock::new();

#[cfg(unix)]
fn limit() -> Option<libc::rlimit> {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: it only writes to the struct that it gets.
    (unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0).then_some(limit)
}

/// Only for a process that does nothing but replicate, never for an app that has loaded us: a program that uses `select` breaks with
/// more than 1,024. If the system says no, it goes on with what it has.
#[cfg(unix)]
pub fn allow_many_open_files() {
    let Some(given) = limit() else { return };
    // A Mac says "unlimited" and can still refuse that many. It takes 10,240.
    for most in [given.rlim_max.min(MOST), 10_240] {
        let more = libc::rlimit { rlim_cur: most, ..given };
        // SAFETY: it only reads the struct that it gets.
        if most > given.rlim_cur && unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &more) } == 0 {
            let _ = GIVEN.set(given);
            return;
        }
    }
}

/// For a command that we start, between `fork` and `exec`: it gets exactly what we were given.
#[cfg(unix)]
pub fn go_back_to_the_given_limit() -> std::io::Result<()> {
    match GIVEN.get() {
        // SAFETY: it only reads the struct that it gets.
        Some(given) if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, given) } != 0 => Err(Error::last_os_error()),
        _ => Ok(()),
    }
}

#[cfg(not(unix))]
pub fn allow_many_open_files() {}

/// What to say if that many databases can need more files than we may open.
#[cfg(unix)]
pub(crate) fn too_few_for(databases: usize) -> Option<String> {
    let (allowed, needed) = (limit()?.rlim_cur, databases as u64 * PER_DATABASE + FOR_THE_REST);
    (allowed < needed).then(|| {
        format!(
            "ONLY {allowed} OPEN FILES ARE ALLOWED HERE, but {databases} databases can need {needed}. Once they are used up, new rows \
             of any database may not be backed up any more. Raise the limit and restart: LimitNOFILE={needed} (systemd), \
             --ulimit nofile={needed}:{needed} (Docker), ulimit -n {needed} (shell)"
        )
    })
}

#[cfg(not(unix))]
pub(crate) fn too_few_for(_: usize) -> Option<String> {
    None
}
