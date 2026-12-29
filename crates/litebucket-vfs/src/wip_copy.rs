//! Unfinished database copies: written under a name of their own, renamed into place once complete,
//! and swept up if their process died.
//!
//! In `.litebucket/<db>/{revisions,branches}`, a copy is `.wip-<id>.sqlite3`. A restore writes
//! `<db>.restoring.<id>` beside the database.
//!
//! Beside the copy, from before it exists until after it is renamed or removed, its writer holds an
//! OS lock (`flock`) on `.wip-<id>.lock` or `<db>.restoring.<id>.lock`. The OS drops that lock when
//! the writer dies, however it dies, so a sweep may remove a copy exactly when it can take its lock.
//!
//! - The lock is on a file of its own because closing ANY descriptor of a database drops all the
//!   POSIX locks SQLite holds on it in this process.
//! - A copy without a lock file is how a writer says that its lock would mean nothing to others: see
//!   [`only_this_machine_writes`]. `.wip-*` without one is never swept. A restore's goes when nobody
//!   has written to it for a day.
//! - Restores of releases up to 0.8.3 write `<db without extension>.sqlite3.tmp.<id>` and take no
//!   lock. If such a copy goes while its writer is only stopped, the writer goes on with an empty
//!   database and puts that in place. So we never remove them, and only say that they are there.
//! - Commands of releases up to 0.8.3 write copies that only they need into folders `tmp-*` beside the
//!   catalog, and take no lock either. The same goes for them: `gc-branches` says that they are there.
//! - Releases up to 0.8.0 use `.tmp-snap-*` and `.tmp-br-*`, and delete all files with those names
//!   whenever they open a repo. They leave `.wip-*` alone.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

const PREFIX: &str = ".wip-";
const EXT: &str = ".sqlite3";
const RESTORING: &str = ".restoring.";
const A_DAY: Duration = Duration::from_secs(24 * 60 * 60);
const LOCK_EXT: &str = ".lock";
/// Short, so that no name of a database is too long for us that older releases could restore.
const ID_LEN: usize = 16;
const OLD_PREFIXES: [&str; 2] = [".tmp-snap-", ".tmp-br-"];
const OLD_FOLDERS: [&str; 6] = ["tmp-diff-", "tmp-fp-", "tmp-merge-", "tmp-mexec-", "tmp-val-", "tmp-verify-"];

/// The right to write one unfinished copy. Dropping it removes the copy, unless it was renamed.
pub(crate) struct WipCopy {
    path: PathBuf,
    lock: Option<(PathBuf, File)>,
}

impl WipCopy {
    /// Reserve a name in `dir`. The file itself is for the caller to create.
    pub(crate) fn new_in(dir: &Path) -> io::Result<Self> {
        Self::named(dir, PREFIX, EXT)
    }

    /// The same for a copy that will replace `db`, in the same folder.
    pub(crate) fn beside(db: &Path) -> io::Result<Self> {
        let (dir, name) = folder_and_name(db);
        // Not with the ending of a database: `--tenants-dir` would take it for one.
        Self::named(dir, &format!("{name}{RESTORING}"), "")
    }

    fn named(dir: &Path, prefix: &str, ext: &str) -> io::Result<Self> {
        let new_id = || format!("{prefix}{}", &uuid::Uuid::new_v4().simple().to_string()[..ID_LEN]);
        if only_this_machine_writes(dir) {
            // More than one round only if a sweep hits the instant between create and lock.
            for _ in 0..100 {
                let id = new_id();
                let lock_path = dir.join(format!("{id}{LOCK_EXT}"));
                let lock = OpenOptions::new().write(true).create_new(true).open(&lock_path)?;
                let locked = lock.try_lock();
                // A sweep that locked the file first has removed it, or is about to. If it is still
                // there once we hold the lock, no sweep can touch it or the copy.
                if locked.is_ok() && lock_path.exists() {
                    let path = dir.join(format!("{id}{ext}"));
                    return Ok(Self { path, lock: Some((lock_path, lock)) });
                }
                let _ = fs::remove_file(&lock_path);
                if let Err(TryLockError::Error(_)) = locked {
                    break; // No locks here after all: go without, under a name never locked.
                }
            }
        }
        Ok(Self { path: dir.join(format!("{}{ext}", new_id())), lock: None })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for WipCopy {
    fn drop(&mut self) {
        // The lock file goes last, and is unlocked (closed) after that.
        if remove_copy(&self.path).is_ok()
            && let Some((lock_path, _)) = &self.lock
        {
            let _ = fs::remove_file(lock_path);
        }
    }
}

/// Remove the unfinished copies in `dir` whose writer is dead. Leaves alone whatever it can't judge.
pub(crate) fn sweep(dir: &Path) {
    if !only_this_machine_writes(dir) {
        return;
    }
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if OLD_PREFIXES.iter().any(|p| name.starts_with(p)) {
            if !is_open_somewhere(&entry.path()) {
                let _ = fs::remove_file(entry.path());
            }
        } else if name.starts_with(PREFIX)
            && let Some(id) = name.strip_suffix(LOCK_EXT)
        {
            remove_if_dead(&dir.join(format!("{id}{EXT}")), &entry.path());
        }
    }
}

/// Remove what killed restores of `db` have left beside it. Each can be as large as the database, and
/// a server that is killed while it restores usually tries again at once.
///
/// `just_made` is a file that we have just created there. Its time is what the volume calls "now": the clock of a file
/// server can differ from ours, and some volumes keep no times.
pub(crate) fn sweep_beside(db: &Path, just_made: &File) {
    let now = just_made.metadata().and_then(|m| m.modified()).unwrap_or(SystemTime::UNIX_EPOCH);
    let of_older_releases = sweep_dead(db, now, only_this_machine_writes(folder_and_name(db).0));
    say_what_is_left("restores by v0.8.3 or older were stopped and have left", &of_older_releases);
}

/// Name what killed commands have left in a catalog, and nobody clears away: the folders of older releases, revisions that the catalog
/// doesn't know, and copies from a volume where locks say nothing.
pub(crate) fn say_what_is_left_beside(catalog: &Path, revisions: &Path, branches: &Path, is_known: impl Fn(&str) -> bool) {
    say_what_is_left("commands were killed and have left", &left_beside(catalog, revisions, branches, SystemTime::now(), is_known));
}

fn left_beside(catalog: &Path, revisions: &Path, branches: &Path, now: SystemTime, is_known: impl Fn(&str) -> bool) -> Vec<PathBuf> {
    let in_dir = |dir: &Path| fs::read_dir(dir).into_iter().flatten().flatten().filter_map(|e| Some((e.file_name().into_string().ok()?, e.path())));
    let folders = in_dir(catalog).filter(|(name, _)| OLD_FOLDERS.iter().any(|p| name.strip_prefix(p).is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())));
    let copies = in_dir(revisions).filter(|(name, _)| name.strip_suffix(EXT).is_some_and(|id| id.starts_with("rev-") && !is_known(id)));
    // One with a lock file is for `sweep` to judge.
    let without_a_lock = in_dir(revisions).chain(in_dir(branches)).filter(|(name, path)| {
        name.strip_prefix(PREFIX).and_then(|name| name.strip_suffix(EXT)).is_some_and(is_id) && !path.with_extension(&LOCK_EXT[1..]).exists()
    });
    let mut left: Vec<_> = folders.chain(copies).chain(without_a_lock).map(|(_, path)| path).filter(|path| is_old(path, now)).collect();
    left.sort();
    left
}

fn say_what_is_left(who: &str, copies: &[PathBuf]) {
    if let Some(line) = what_is_left(who, copies) {
        crate::vfs::say_on_stderr(&line, Instant::now() + Duration::from_secs(1));
    }
}

/// Returns the copies of older releases that nobody has written to for a day.
fn sweep_dead(db: &Path, now: SystemTime, locks_count: bool) -> Vec<PathBuf> {
    let mut of_older_releases = Vec::new();
    let (dir, name) = folder_and_name(db);
    let (ours, older) = (format!("{name}{RESTORING}"), folder_and_name(&db.with_extension("sqlite3.tmp.")).1);
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let file = entry.file_name();
        let Some(file) = file.to_str() else { continue };
        let copy = file.strip_suffix(LOCK_EXT).unwrap_or(file);
        let is_ours = copy.strip_prefix(&ours).is_some_and(is_id);
        let is_older = copy.strip_prefix(&older).is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
        let (copy, lock) = (dir.join(copy), dir.join(format!("{copy}{LOCK_EXT}")));
        if is_ours && lock.exists() {
            if locks_count {
                remove_if_dead(&copy, &lock);
            }
        } else if (is_ours || is_older) && is_old(&copy, now) {
            if is_ours {
                let _ = remove_copy(&copy);
            } else {
                of_older_releases.push(copy);
            }
        }
    }
    of_older_releases
}

/// A line for whoever knows whether an older release is still at it.
fn what_is_left(who: &str, copies: &[PathBuf]) -> Option<String> {
    let (named, more) = copies.split_at(copies.len().min(3));
    if named.is_empty() {
        return None;
    }
    let size = |path: &Path| path.metadata().map_or(0, |m| if m.is_file() { m.len() } else { 0 });
    let within = |path: &Path| fs::read_dir(path).into_iter().flatten().flatten().map(|e| size(&e.path())).sum::<u64>();
    let bytes: u64 = copies.iter().map(|copy| size(copy) + within(copy)).sum();
    let named: Vec<_> = named.iter().map(|copy| crate::ops::in_quotes(&copy.display().to_string())).collect();
    let more = if more.is_empty() { String::new() } else { format!(" and {} more with such a name", more.len()) };
    Some(format!(
        "{who} {} MB here: {}{more}. If none of them is still running, delete these",
        bytes.div_ceil(1 << 20),
        named.join(", ")
    ))
}

fn is_id(id: &str) -> bool {
    id.len() == ID_LEN && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Whether nobody has written to this for a day.
fn is_old(path: &Path, now: SystemTime) -> bool {
    let written = fs::symlink_metadata(path).and_then(|m| m.modified());
    written.is_ok_and(|at| now.duration_since(at).is_ok_and(|age| age > A_DAY))
}

fn folder_and_name(db: &Path) -> (&Path, String) {
    let dir = db.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new("."));
    (dir, db.file_name().unwrap_or_default().to_string_lossy().into_owned())
}

/// Remove a copy whose lock is free, and the lock file after it.
fn remove_if_dead(copy: &Path, lock_path: &Path) {
    if let Ok(lock) = File::open(lock_path)
        && lock.try_lock().is_ok()
        && remove_copy(copy).is_ok()
    {
        // Still locked, so its writer can't start on this name. Ids are never used twice.
        let _ = fs::remove_file(lock_path);
    }
}

/// Whether a clone of this file can lack pages. On btrfs with Linux 6.13 to 7.3.7, a clone of a file that was just written can hold
/// old pages or zeros between the new ones (CVE-2026-143728), and FIEMAP asks btrfs in the same way. `fsync` before it is no cure.
/// `copy_file_range`, `fs::copy` and `io::copy` clone, too. Only reading always gives the file as it is.
#[cfg(target_os = "linux")]
pub(crate) fn clones_can_lack_pages(file: &File) -> bool {
    #[cfg(test)]
    if let Some((file_system, kernel)) = AS_IF_ON.get() {
        return can_lack_pages(file_system, kernel);
    }
    can_lack_pages(file_system(file), &kernel())
}

#[cfg(target_os = "linux")]
fn file_system(file: &File) -> u32 {
    use std::os::fd::AsRawFd;
    let mut st = std::mem::MaybeUninit::<libc::statfs>::zeroed();
    // SAFETY: an open file and a buffer of the right type; all-zero bytes are a valid `statfs`, so it is initialized if the call fails, too.
    let st = unsafe {
        libc::fstatfs(file.as_raw_fd(), st.as_mut_ptr());
        st.assume_init()
    };
    st.f_type as u32
}

/// In a container, that of its host.
#[cfg(target_os = "linux")]
fn kernel() -> String {
    fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default()
}

/// Say once why this file isn't cloned. The caller may hold a lock that the app waits for, so if stderr is full, the line is left out at once.
#[cfg(target_os = "linux")]
pub(crate) fn say_that_it_copies(file: &File) {
    use std::sync::atomic::{AtomicBool, Ordering};
    static SAID: AtomicBool = AtomicBool::new(false);
    if !SAID.swap(true, Ordering::Relaxed) {
        crate::vfs::say_on_stderr(&why_it_copies(file_system(file), kernel().trim()), Instant::now());
    }
}

#[cfg(all(test, target_os = "linux"))]
thread_local! {
    /// For tests: another file system and kernel than this machine has.
    pub(crate) static AS_IF_ON: std::cell::Cell<Option<(u32, &'static str)>> = const { std::cell::Cell::new(None) };
}

#[cfg(target_os = "linux")]
fn why_it_copies(file_system: u32, kernel: &str) -> String {
    let instead = "copies the whole database instead. That takes more space, and it can take longer. Linux 7.3.8 cures it";
    if file_system == 0x9123_683E {
        format!("Linux {kernel} can leave out pages when it clones a file on btrfs, as here, so LiteBucket {instead}")
    } else {
        format!("Linux {kernel} can leave out pages when it clones a file on btrfs. Only on XFS can LiteBucket be sure that it isn't btrfs, so here it {instead}")
    }
}

/// Anything but XFS can be btrfs: in a container, it's behind an overlayfs. A number we can't read counts as one with the fault, and so does
/// every test version, because 7.4 has the cure only from rc5 on: `7.4.0-rc1`, `7.4.0-0.rc4.33.fc46`, `7.4.0-070400rc4`, but not `arch1`.
#[cfg(target_os = "linux")]
fn can_lack_pages(file_system: u32, kernel: &str) -> bool {
    const XFS: u32 = 0x5846_5342;
    let mut numbers = kernel.trim().split(|c: char| !c.is_ascii_digit()).map(|n| n.parse::<u32>().ok());
    let mut next = || numbers.next().flatten();
    let faulty = match (next(), next(), next()) {
        (Some(a), Some(b), c) => ((6, 13, 0)..(7, 3, 8)).contains(&(a, b, c.unwrap_or(0))),
        _ => true,
    };
    let test_version = kernel.split("rc").skip(1).any(|after| after.starts_with(|c: char| c.is_ascii_digit()));
    file_system != XFS && (faulty || test_version)
}

/// Remove a copy and the files SQLite may have put beside it.
fn remove_copy(path: &Path) -> io::Result<()> {
    for suffix in ["", "-journal", "-wal", "-shm"] {
        let mut file = path.as_os_str().to_os_string();
        file.push(suffix);
        match fs::remove_file(PathBuf::from(file)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// Whether `dir` is on a filesystem that only one running kernel can have mounted, so that every
/// process that could be writing here sees the same locks (containers included). Over a network or
/// a host-to-VM share, a lock can look free while its holder is alive on the other side. A
/// filesystem we don't know counts as shared.
fn only_this_machine_writes(dir: &Path) -> bool {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::unix::ffi::OsStrExt;
        let Ok(dir) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
            return false;
        };
        let mut st = std::mem::MaybeUninit::<libc::statfs>::zeroed();
        // SAFETY: a NUL-terminated path and a buffer of the right type; all-zero bytes are a valid
        // `statfs`, so it is initialized whether or not the call fills it in.
        let (rc, st) = unsafe { (libc::statfs(dir.as_ptr(), st.as_mut_ptr()), st.assume_init()) };
        #[cfg(target_os = "linux")]
        let local = matches!(
            st.f_type as u32,
            0xEF53            // ext2, ext3, ext4
                | 0x5846_5342 // xfs
                | 0x9123_683E // btrfs
                | 0xF2F5_2010 // f2fs
                | 0x2FC1_2FC1 // zfs
                | 0xCA45_1A4E // bcachefs
                | 0x794C_7630 // overlayfs
                | 0x0102_1994 // tmpfs
        );
        #[cfg(target_os = "macos")]
        // SAFETY: the kernel NUL-terminates this fixed-size name, and zeroed bytes are a valid "".
        let local = matches!(
            unsafe { std::ffi::CStr::from_ptr(st.f_fstypename.as_ptr()) }.to_bytes(),
            b"apfs" | b"hfs"
        );
        rc == 0 && local
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = dir;
        false
    }
}

/// Whether any process has a file of an older release open, which then is still being written: those
/// releases take no lock we could try. Linux only grants a write lease on a file nobody else has
/// open. Elsewhere we can't ask, and treat the file as abandoned, as those releases do.
fn is_open_somewhere(path: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        const F_SETSIG: libc::c_int = 10;
        let Ok(file) = File::open(path) else { return true };
        // SAFETY: fcntl on a descriptor we own. If someone opens the file before we close it, the
        // kernel signals us: ask for SIGURG, which is ignored by default. SIGIO would kill us.
        unsafe {
            libc::fcntl(file.as_raw_fd(), F_SETSIG, libc::SIGURG) != 0
                || libc::fcntl(file.as_raw_fd(), libc::F_SETLEASE, libc::F_WRLCK) != 0
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Dir(PathBuf);
    impl Dir {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!("lb-wip-{}", uuid::Uuid::new_v4()));
            fs::create_dir_all(&dir).unwrap();
            assert!(only_this_machine_writes(&dir), "run these tests on a local filesystem");
            Self(dir)
        }
        fn names(&self) -> Vec<String> {
            let mut names: Vec<_> = fs::read_dir(&self.0)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
        PathBuf::from(format!("{}{suffix}", path.display()))
    }

    /// What `SIGKILL` leaves: the files stay, the descriptor (and so the lock) goes.
    fn die(mut copy: WipCopy) -> PathBuf {
        drop(copy.lock.take());
        let path = copy.path.clone();
        std::mem::forget(copy);
        path
    }

    #[test]
    fn a_sweep_in_the_same_process_spares_live_copies_and_removes_dead_ones() {
        let dir = Dir::new();
        let live = WipCopy::new_in(&dir.0).unwrap();
        fs::write(live.path(), b"live").unwrap();
        fs::write(with_suffix(live.path(), "-journal"), b"live").unwrap();
        let before = dir.names();
        assert_eq!(before.len(), 3);

        let dead = die(WipCopy::new_in(&dir.0).unwrap());
        for suffix in ["", "-journal", "-wal", "-shm"] {
            fs::write(with_suffix(&dead, suffix), b"dead").unwrap();
        }
        // Killed before it created the copy.
        die(WipCopy::new_in(&dir.0).unwrap());
        assert_eq!(dir.names().len(), 3 + 5 + 1);

        sweep(&dir.0);
        assert_eq!(dir.names(), before);

        let done = dir.0.join("rev-1.sqlite3");
        fs::rename(live.path(), &done).unwrap();
        drop(live);
        assert_eq!(dir.names(), ["rev-1.sqlite3"]);
        assert_eq!(fs::read(done).unwrap(), b"live");
    }

    #[test]
    fn dropping_an_unfinished_copy_removes_it() {
        let dir = Dir::new();
        let copy = WipCopy::new_in(&dir.0).unwrap();
        fs::write(copy.path(), b"x").unwrap();
        fs::write(with_suffix(copy.path(), "-wal"), b"x").unwrap();
        drop(copy);
        assert_eq!(dir.names(), Vec::<String>::new());
    }

    #[test]
    fn a_restore_removes_only_what_killed_restores_of_the_same_database_left() {
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        let now = SystemTime::now();
        let write = |name: &str, at: SystemTime| {
            let file = File::create(dir.0.join(name)).unwrap();
            file.set_modified(at).unwrap();
            file
        };
        let ours = |db: &str| format!("{db}.restoring.{}", &uuid::Uuid::new_v4().simple().to_string()[..ID_LEN]);
        let older = |db: &str| format!("{db}.sqlite3.tmp.{}", uuid::Uuid::new_v4());
        let live = WipCopy::beside(&db).unwrap();
        // The check of a large database can take long, and nothing is written meanwhile.
        fs::write(live.path(), b"live").unwrap();
        File::options().write(true).open(live.path()).unwrap().set_modified(SystemTime::UNIX_EPOCH).unwrap();
        for name in [
            "app.sqlite3",
            "app.sqlite3-wal",
            "app.sqlite3.damaged",
            "app.sqlite3-wal.orphaned-20261228T101112123Z",
            "app.sqlite3.tmp.mine",
            "app.sqlite3.restoring.notes",
            "app.sqlite3.restoring.notes.lock",
            &format!("{}.gz", older("app")),
            // Of other databases.
            &ours("other-app.sqlite3"),
            &older("other-app"),
        ] {
            write(name, now - 9 * A_DAY);
        }
        // Somebody may be writing these: an older release, or a server that sees none of our locks. Or its clock is wrong.
        for at in [now - A_DAY / 2, now + A_DAY] {
            write(&older("app"), at);
            write(&ours("app.sqlite3"), at);
        }
        let before = dir.names();

        // A restore was killed: its lock is free, whenever it was.
        let dead = || {
            let dead = die(WipCopy::beside(&db).unwrap());
            for suffix in ["", "-wal", "-shm"] {
                fs::write(with_suffix(&dead, suffix), b"dead").unwrap();
            }
        };
        dead();
        dead();
        let without_a_lock = || drop(write(&ours("app.sqlite3"), now - 2 * A_DAY));
        without_a_lock();
        assert_eq!(dir.names().len(), before.len() + 2 * 4 + 1);
        let of_older_releases = sweep_dead(&db, now, true);
        assert_eq!(dir.names(), before);
        assert!(of_older_releases.is_empty(), "{of_older_releases:?}");

        // Where locks say nothing, a free one doesn't either.
        let copy = die(WipCopy::beside(&db).unwrap());
        fs::write(&copy, b"written on another server").unwrap();
        without_a_lock();
        sweep_dead(&db, now, false);
        assert_eq!(dir.names().len(), before.len() + 2);
        sweep_dead(&db, now, true);
        assert_eq!(dir.names(), before);

        // A restore of an older release may only be stopped. Without its copy, it would go on with an empty database and
        // put that in the place of ours. Those releases have left out the ending of the database.
        let shop = dir.0.join("my shop.db");
        let mut left: Vec<_> = (0..5).map(|_| older("my shop")).collect();
        left.iter().for_each(|name| drop(write(name, now - 9 * A_DAY)));
        write(&older("my shop"), now - A_DAY / 2);
        for locks_count in [true, false] {
            let mut said = sweep_dead(&shop, now, locks_count);
            said.sort();
            left.sort();
            assert_eq!(said, left.iter().map(|name| dir.0.join(name)).collect::<Vec<_>>());
            assert_eq!(dir.names().len(), before.len() + 6);
        }
        fs::write(dir.0.join(&left[0]), vec![0; (2 << 20) + 1]).unwrap();
        let all: Vec<_> = left.iter().map(|name| dir.0.join(name)).collect();
        let named = |n: usize| format!("'{}'", all[n].display());
        assert_eq!(what_is_left("they have left", &[]), None);
        let line = what_is_left("they have left", &all[..1]).unwrap();
        assert!(line.contains(&format!("left 3 MB here: {}. If", named(0))), "{line}");
        let line = what_is_left("they have left", &all).unwrap();
        assert!(line.contains(&format!("3 MB here: {}, {}, {} and 2 more", named(0), named(1), named(2))), "{line}");
    }

    /// They took no lock, or it says nothing on this volume, so the command may still run. Nobody deletes them, but `gc-branches` says how much
    /// there is.
    #[test]
    fn what_killed_commands_have_left_without_a_lock_is_named() {
        let dir = Dir::new();
        let [revisions, branches] = ["revisions", "branches"].map(|name| dir.0.join(name));
        fs::create_dir(&revisions).unwrap();
        fs::create_dir(&branches).unwrap();
        let now = SystemTime::now() + 2 * A_DAY;
        let folder = |name: String| {
            let path = dir.0.join(name);
            fs::create_dir(&path).unwrap();
            fs::write(path.join("a.sqlite3"), vec![0; 1 << 20]).unwrap();
            path
        };
        let mut left: Vec<_> = OLD_FOLDERS.iter().map(|p| folder(format!("{p}{}", uuid::Uuid::new_v4().simple()))).collect();
        folder("tmp-fp-of-the-user".into());
        for name in ["rev-1.sqlite3", "rev-2.sqlite3", "rev-1.merkle.json", ".wip-1.sqlite3", "notes.sqlite3"] {
            fs::write(revisions.join(name), vec![0; 1 << 20]).unwrap();
        }
        left.push(revisions.join("rev-2.sqlite3"));
        for dir in [&revisions, &branches] {
            // Killed where locks say nothing.
            left.push(dir.join(".wip-0123456789abcdef.sqlite3"));
            fs::write(left.last().unwrap(), vec![0; 1 << 20]).unwrap();
            // With its lock file, it's cleared away or in use.
            fs::write(die(WipCopy::new_in(dir).unwrap()), vec![0; 1 << 20]).unwrap();
        }
        left.sort();
        let found = left_beside(&dir.0, &revisions, &branches, now, |id| id == "rev-1");
        assert_eq!(found, left);
        let line = what_is_left("they have left", &found).unwrap();
        assert!(line.contains("left 9 MB here: ") && line.contains(" and 6 more"), "{line}");
        // Written a moment ago: such a command may be running right now.
        assert!(left_beside(&dir.0, &revisions, &branches, SystemTime::now(), |_| false).is_empty());
    }

    #[test]
    fn a_copy_without_a_lock_file_is_left_alone() {
        let dir = Dir::new();
        // What a writer leaves where locks don't work, and names that only look like ours.
        for name in [".wip-1.sqlite3", ".wip-2.sqlite3-journal", "x.wip-3.lock", "rev-1.sqlite3"] {
            fs::write(dir.0.join(name), b"x").unwrap();
        }
        let before = dir.names();
        sweep(&dir.0);
        assert_eq!(dir.names(), before);
    }

    /// `/proc` is a filesystem we don't know, like a network share.
    #[cfg(target_os = "linux")]
    #[test]
    fn unknown_filesystems_count_as_shared() {
        assert!(!only_this_machine_writes(Path::new("/proc")));
        assert!(!only_this_machine_writes(Path::new("/does/not/exist")));
    }

    #[test]
    fn files_of_older_releases_go_once_nobody_has_them_open() {
        let dir = Dir::new();
        let snap = dir.0.join(".tmp-snap-1.sqlite3");
        let branch = dir.0.join(".tmp-br-1.sqlite3");
        for path in [&snap, &branch, &with_suffix(&snap, "-journal")] {
            fs::write(path, b"x").unwrap();
        }
        let being_written = OpenOptions::new().append(true).open(&snap).unwrap();
        sweep(&dir.0);
        assert!(!branch.exists());
        assert_eq!(snap.exists(), cfg!(target_os = "linux"));
        drop(being_written);
        // Another test may have forked while the file was open: its child closes it on exec.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !dir.names().is_empty() && Instant::now() < deadline {
            sweep(&dir.0);
        }
        assert_eq!(dir.names(), Vec::<String>::new());
    }

    /// Hits the gaps between creating and locking, and between a sweep's check and its delete.
    #[test]
    fn writers_never_lose_a_copy_to_sweeps_running_all_the_time() {
        let dir = Dir::new();
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    while !stop.load(Ordering::Relaxed) {
                        sweep(&dir.0);
                    }
                });
            }
            let writers: Vec<_> = (0..4)
                .map(|w| {
                    let dir = &dir;
                    s.spawn(move || {
                        let until = Instant::now() + Duration::from_secs(1);
                        let mut n = 0;
                        while Instant::now() < until {
                            let copy = WipCopy::new_in(&dir.0).unwrap();
                            // Or nobody could clean up after us if we died now.
                            assert!(copy.lock.as_ref().unwrap().0.exists());
                            fs::write(copy.path(), b"x").unwrap();
                            std::thread::yield_now();
                            let done = dir.0.join(format!("rev-{w}-{n}"));
                            fs::rename(copy.path(), &done).unwrap();
                            fs::remove_file(done).unwrap();
                            n += 1;
                        }
                    })
                })
                .collect();
            let results: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
            stop.store(true, Ordering::Relaxed);
            assert!(results.iter().all(Result::is_ok));
        });
        sweep(&dir.0);
        assert_eq!(dir.names(), Vec::<String>::new());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn nothing_is_cloned_where_btrfs_can_leave_out_pages() {
        const BTRFS: u32 = 0x9123_683E;
        const OVERLAY: u32 = 0x794C_7630; // a container, on whatever file system
        const XFS: u32 = 0x5846_5342;
        for faulty in ["6.13", "6.13.0-rc1", "6.18.3", "7.0.0-1021-aws", "7.2.5-3-omarchy", "7.3.7", "7.3.7-arch1-1\n", "7.4.0-rc1", "7.4.0-rc4", "7.4.0-0.rc4.33.fc46.x86_64", "7.4.0-070400rc4-generic", "", "unknown", "7"] {
            assert!(can_lack_pages(BTRFS, faulty) && can_lack_pages(OVERLAY, faulty), "{faulty:?}");
            assert!(!can_lack_pages(XFS, faulty), "{faulty:?}");
        }
        for right in ["5.15.0", "6.8.0-149-generic", "6.12.99", "7.3.8", "7.3.8-arch1-1", "7.3.8-2-omarchy", "7.4.2-200.fc46.aarch64", "7.3.10", "7.4", "7.4.1", "7.10.0", "10.0.1"] {
            assert!(!can_lack_pages(BTRFS, right) && !can_lack_pages(OVERLAY, right), "{right:?}");
        }
        // In a container on such a host, for a file.
        let dir = Dir::new();
        let file = File::create(dir.0.join("copy")).unwrap();
        for (kernel, faulty) in [("7.2.5-3-omarchy", true), ("7.3.8-2-omarchy", false)] {
            AS_IF_ON.set(Some((OVERLAY, kernel)));
            assert_eq!(clones_can_lack_pages(&file), faulty, "{kernel}");
        }
        // Nobody blames btrfs where it's another one. ZFS: 0x2FC1_2FC1.
        assert!(why_it_copies(BTRFS, "7.2.5").contains("btrfs, as here"));
        for other in [OVERLAY, 0x2FC1_2FC1] {
            assert!(!why_it_copies(other, "7.2.5").contains("as here"));
        }
        AS_IF_ON.set(None);
        assert!(kernel().starts_with(|c: char| c.is_ascii_digit()), "{:?}", kernel());
    }
}
