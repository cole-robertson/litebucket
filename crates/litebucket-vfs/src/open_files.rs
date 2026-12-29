//! How many files a replicator may open. systemd and Docker often start a program with 1,024, but let it raise that itself.

#[cfg(unix)]
use std::{io::Error, sync::OnceLock};

/// What a database costs between two passes: the file, its `-wal` and `-shm` for the connection that stays open (see
/// `WalReplicator::release_read_mark`), and the file three times more. Closing a file gives up all locks that the process has on it, so
/// while that connection has one, SQLite keeps the files of all others that we close, and only uses them again for the same purpose: one
/// for reading, and two for writing, because a checkpoint needs two connections at once. `tests/open_files.rs` counts them.
#[doc(hidden)]
pub const PER_DATABASE: u64 = 6;
/// For the bucket, the endpoints, a command that we start, and the databases that are being uploaded. That was 52 at most with 8 uploads
/// at a time, and 16 are possible.
const FOR_THE_REST: u64 = 200;
/// Uploads that were given up can go on for a while, see `StillOnTheWay`: at most four for each database. Each has a connection, and three more files for
/// its runtime. If the bucket is silent, it's one for each, and on a slow line, it can be all four.
const FOR_UPLOADS_THAT_GO_ON: u64 = 4 * 4;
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

/// What to ask for, one after the other. A Mac says "unlimited" and can still refuse 65,536. It takes 10,240.
#[cfg(unix)]
fn wanted(soft: u64, hard: u64) -> impl Iterator<Item = u64> {
    [hard.min(MOST), hard.min(10_240)].into_iter().filter(move |most| *most > soft)
}

/// Only for a process that does nothing but replicate, never for an app that has loaded us: a program that uses `select` breaks with
/// more than 1,024. If the system says no, it goes on with what it has.
#[cfg(unix)]
pub fn allow_many_open_files() {
    let Some(given) = limit() else { return };
    for most in wanted(given.rlim_cur, given.rlim_max) {
        let more = libc::rlimit { rlim_cur: most, ..given };
        // SAFETY: it only reads the struct that it gets.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &more) } == 0 {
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

/// How many databases may keep a connection between two passes.
#[cfg(unix)]
pub(crate) fn connections() -> usize {
    limit().map_or(usize::MAX, |limit| (limit.rlim_cur.saturating_sub(FOR_THE_REST) / PER_DATABASE) as usize)
}

#[cfg(not(unix))]
pub(crate) fn connections() -> usize {
    usize::MAX
}

/// What to say if there are more databases than [`connections`]. `connections` leaves out the uploads that go on: without a file for one of those, it goes
/// over the connection that all others use.
pub(crate) fn too_few_for(databases: usize) -> String {
    let needed = databases as u64 * (PER_DATABASE + FOR_UPLOADS_THAT_GO_ON) + FOR_THE_REST;
    format!(
        "TOO FEW OPEN FILES ARE ALLOWED HERE for {databases} databases: enough for {}, and all of them need {needed} files. They are still \
         backed up, but many writes upload a whole database instead of only the new rows. Raise the limit and restart: \
         LimitNOFILE={needed} (systemd), --ulimit nofile={needed}:{needed} (Docker), ulimit -n {needed} (shell)",
        connections()
    )
}

#[cfg(all(test, unix))]
#[test]
fn it_wants_what_is_allowed_but_not_more_than_65536() {
    let all = |soft, hard| wanted(soft, hard).collect::<Vec<_>>();
    assert_eq!(all(1024, 524_288), [65_536, 10_240]);
    assert_eq!(all(256, u64::MAX), [65_536, 10_240], "a Mac");
    assert_eq!(all(1024, 4096), [4096, 4096]);
    assert!(all(1024, 1024).is_empty() && all(100_000, 524_288).is_empty(), "never less than before");
}
