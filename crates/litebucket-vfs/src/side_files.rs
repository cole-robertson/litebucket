//! Which files lie under the names of the `-wal` and the `-shm` of a database.
//!
//! SQLite opens both once per process, and keeps them as long as one connection of the process is open, also if somebody deletes them
//! meanwhile or puts others in their place. Programs that open the database afterwards use the new ones. From then on, the two sides see
//! neither each other's commits nor each other's locks.
//!
//! Never open a `-shm` file to look into it: closing it again would drop all locks that SQLite holds on it in this process.

use std::path::Path;

use crate::wal_replicator::{beside_real_file, real_path};

/// Device and inode.
type FileId = (u64, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SideFiles {
    db: Option<FileId>,
    wal: Option<FileId>,
    shm: Option<FileId>,
}

impl SideFiles {
    pub(crate) fn of(db_path: &Path) -> Self {
        Self {
            db: file_id(&real_path(db_path)),
            wal: file_id(&beside_real_file(db_path, "-wal")),
            shm: file_id(&beside_real_file(db_path, "-shm")),
        }
    }

    pub(crate) fn are_both_there(&self) -> bool {
        self.wal.is_some() && self.shm.is_some()
    }

    /// Whether the database itself is another file now, for example a restored one. Whoever opens it from now on has nothing to do with
    /// the files from before.
    ///
    /// Some file systems give a file another number each time. There, nobody can tell, here and below.
    pub(crate) fn are_of_another_database(&self, db_path: &Path) -> bool {
        let db_path = real_path(db_path);
        let now = file_id(&db_path);
        now.is_some() && self.db.is_some() && now != self.db && now == file_id(&db_path)
    }

    /// Whether they are gone, or others lie there now. A file that wasn't there when we looked doesn't count: SQLite has made it since.
    pub(crate) fn were_exchanged(&self, db_path: &Path) -> bool {
        let another = |then: Option<FileId>, now: Option<FileId>| then.is_some() && then != now;
        let now = Self::of(db_path);
        now.db == self.db && (another(self.wal, now.wal) || another(self.shm, now.shm)) && now == Self::of(db_path)
    }
}

/// What to do about it is the same for everybody.
pub(crate) fn exchanged_line(db_path: &Path, so: &str) -> String {
    format!(
        "somebody has deleted or replaced the -shm or -wal file of {} while it was in use{so}. Stop every program that uses this database, litebucket last, and start them \
         again. Never delete these two files",
        db_path.display()
    )
}

#[cfg(unix)]
fn file_id(path: &Path) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

/// Whether SQLite has another `-shm` open here than the one that lies there now, or that one is gone. Only for a database that is open in WAL mode.
///
/// Within a process, SQLite has one `-shm` for all connections to a database. So a new connection gets the old one, and what lies beside the database when it begins says
/// nothing about that. This looks at what is really open, whatever anybody has noted.
///
/// `None`: nobody can tell. The list of open files can't be read (that needs a free number as well), or the database isn't in it, or somebody exchanges the `-shm` again and
/// again while we look. Whoever only wants to be helpful leaves it alone then. For everybody else, what we have noted has to do.
#[cfg(unix)]
pub(crate) fn has_another_shm(db_path: &Path) -> Option<bool> {
    let (db, shm) = (real_path(db_path), beside_real_file(db_path, "-shm"));
    (0..2).find_map(|_| {
        let (now, open) = (file_id(&shm), open_files()?);
        let can_tell = open.contains(&file_id(&db)?) && now == file_id(&shm);
        can_tell.then(|| !now.is_some_and(|now| open.contains(&now)))
    })
}

/// What a test does at each look, and whether the list can be read then. Only for its own thread.
#[cfg(test)]
type WhileLooking = Box<dyn FnMut() -> bool>;
#[cfg(test)]
thread_local! {
    pub(crate) static WHILE_LOOKING: std::cell::RefCell<Option<WhileLooking>> = const { std::cell::RefCell::new(None) };
}

/// Every file that this process has open. Linux and macOS both have `/dev/fd`.
///
/// NEVER OPEN ONE OF THEM, not even through `/dev/fd/5`. Closing it again would drop every lock that this process has on that file, also those of SQLite, and others would
/// write into the database at the same time. So this only asks for the number and the inode of what is open already.
#[cfg(unix)]
fn open_files() -> Option<std::collections::HashSet<FileId>> {
    use std::os::fd::FromRawFd;
    use std::os::unix::fs::MetadataExt;
    #[cfg(test)]
    if WHILE_LOOKING.with_borrow_mut(|act| act.as_mut().is_some_and(|act| !act())) {
        return None;
    }
    let all = std::fs::read_dir("/dev/fd").ok()?;
    let numbers = all.flatten().filter_map(|entry| entry.file_name().to_str()?.parse::<i32>().ok());
    let files = numbers
        .filter_map(|number| {
            // SAFETY: it's never closed, and only asked which file it is. If somebody closes it just now, the answer is an error, or that of another file.
            let file = std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(number) });
            file.metadata().ok().map(|m| (m.dev(), m.ino()))
        })
        .collect();
    Some(files)
}

/// Windows doesn't let anybody delete a file that is open.
#[cfg(not(unix))]
fn file_id(_: &Path) -> Option<FileId> {
    None
}

/// Windows doesn't let anybody delete a file that is open, so here it is always the right one.
#[cfg(not(unix))]
pub(crate) fn has_another_shm(_: &Path) -> Option<bool> {
    Some(false)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use rusqlite::Connection;

    #[test]
    fn only_another_file_or_none_counts_as_exchanged() {
        let dir = std::env::temp_dir().join(format!("lb-side-files-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.db");
        let app = Connection::open(&db).unwrap();
        app.execute_batch("CREATE TABLE t (x)").unwrap();
        let before = SideFiles::of(&db);
        app.execute_batch("PRAGMA journal_mode = WAL; INSERT INTO t VALUES (1)").unwrap();
        assert!(!before.are_both_there() && !before.were_exchanged(&db), "SQLite has made them since");

        let files = SideFiles::of(&db);
        assert!(files.are_both_there());
        Connection::open(&db).unwrap().execute_batch("INSERT INTO t VALUES (2)").unwrap();
        app.execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE); INSERT INTO t VALUES (3)").unwrap();
        assert!(!files.were_exchanged(&db), "SQLite keeps both as long as a connection is open");

        for name in ["app.db-shm", "app.db-wal"] {
            let (file, aside) = (dir.join(name), dir.join("aside"));
            std::fs::rename(&file, &aside).unwrap();
            assert!(files.were_exchanged(&db), "{name} is gone");
            std::fs::copy(&aside, &file).unwrap();
            assert!(files.were_exchanged(&db), "{name} is a copy");
            std::fs::rename(&aside, &file).unwrap();
            assert!(!files.were_exchanged(&db), "{name} is back");
        }

        // What is really open says the same about the `-shm`, also to somebody who has only just come.
        let shm = dir.join("app.db-shm");
        assert_eq!(has_another_shm(&db), Some(false));
        std::fs::rename(&shm, dir.join("aside")).unwrap();
        assert_eq!(has_another_shm(&db), Some(true), "it is gone");
        std::fs::copy(dir.join("aside"), &shm).unwrap();
        let new = Connection::open(&db).unwrap();
        new.execute_batch("SELECT * FROM t").unwrap();
        assert!(!SideFiles::of(&db).were_exchanged(&db));
        assert_eq!(has_another_shm(&db), Some(true), "a new connection gets the old one, and finds the new one beside the database");
        // Somebody exchanges it while we look: once, and then again and again.
        for (times, tells) in [(1, Some(true)), (9, None)] {
            let (shm, aside, mut left) = (shm.clone(), dir.join("aside"), times);
            WHILE_LOOKING.set(Some(Box::new(move || {
                if left > 0 {
                    left -= 1;
                    let next = aside.with_extension("next");
                    std::fs::copy(&aside, &next).unwrap();
                    std::fs::rename(next, &shm).unwrap();
                }
                true
            })));
            assert_eq!(has_another_shm(&db), tells, "exchanged {times} times");
        }
        WHILE_LOOKING.set(Some(Box::new(|| false)));
        assert_eq!(has_another_shm(&db), None, "nobody can read which files are open");
        WHILE_LOOKING.set(None);
        drop((app, new));
        assert_eq!(has_another_shm(&db), None, "nobody has the database open here");
        let app = Connection::open(&db).unwrap();
        app.execute_batch("INSERT INTO t VALUES (4)").unwrap();
        assert_eq!(has_another_shm(&db), Some(false));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
