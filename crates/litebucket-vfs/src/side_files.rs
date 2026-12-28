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

#[cfg(unix)]
fn file_id(path: &Path) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

/// Windows doesn't let anybody delete a file that is open.
#[cfg(not(unix))]
fn file_id(_: &Path) -> Option<FileId> {
    None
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
        let _ = std::fs::remove_dir_all(&dir);
    }
}
