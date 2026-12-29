//! A backup of a file that isn't there.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::local_snapshot::read_db_header;
use crate::wal_replicator::{ReplicateDbTarget, database_stem, real_path};

/// Databases that lie directly in `folder`, without those that somebody has given. Whoever gives a folder thinks that everything in it is backed up.
///
/// Not those of Solid Cache and Solid Cable: nobody needs them back, and a line that comes at every start isn't read. Nor what we've made ourselves.
/// Our copies end with `.txid-…`, or they are hidden.
pub fn other_databases_in(folder: &Path, given: &[PathBuf]) -> Vec<PathBuf> {
    let mut seen: HashSet<PathBuf> = given.iter().map(|path| real_path(path)).collect();
    let mut files: Vec<_> = std::fs::read_dir(folder).into_iter().flatten().flatten().map(|entry| entry.path()).collect();
    files.sort();
    files.retain(|path| {
        let is_hidden = path.file_name().is_some_and(|name| name.to_string_lossy().starts_with('.'));
        let is_wanted = |stem: String| !is_hidden && !stem.ends_with("_cache") && !stem.ends_with("_cable");
        // One that is just being made has no header yet.
        database_stem(path).is_some_and(is_wanted) && std::fs::metadata(path).is_ok_and(|m| m.is_file()) && read_db_header(path).is_some() && seen.insert(real_path(path))
    });
    files
}

/// The files that somebody has given for a backup: with `--db`, as `dbs`, or `production.sqlite3` in a given folder. An app may make its database later, so a file that isn't
/// there is no error. But a typo looks just the same, and then nobody would hear that there's no backup.
pub struct GivenFiles {
    /// And whether it has been there at some time.
    files: Vec<(PathBuf, bool)>,
    /// We looked for them by ourselves, as for `production.sqlite3` or those of Solid Queue. If there are other databases, nobody misses them, and if there
    /// are none, the first one is enough.
    is_a_guess: bool,
    since: Instant,
    said: Option<Instant>,
}

impl GivenFiles {
    const BEFORE_IT_SAYS_SO: Duration = Duration::from_secs(10);
    const UNTIL_IT_SAYS_SO_AGAIN: Duration = Duration::from_secs(300);

    pub fn new(dbs: &[ReplicateDbTarget], is_a_guess: bool) -> Self {
        Self { files: dbs.iter().map(|db| (db.path.clone(), false)).collect(), is_a_guess, since: Instant::now(), said: None }
    }

    /// Those that have never been there, or why we can't know. `with_backup`: how many databases there are now.
    pub fn missing(&mut self, with_backup: usize) -> Vec<(String, Option<std::io::Error>)> {
        let mut missing = Vec::new();
        for (path, was_there) in &mut self.files {
            let error = match path.try_exists() {
                Ok(is_there) => {
                    *was_there |= is_there;
                    None
                }
                Err(e) => Some(e),
            };
            if !*was_there {
                // The whole path: a relative one often is right in another folder.
                let whole = std::path::absolute(&path).unwrap_or_else(|_| path.clone());
                missing.push((crate::ops::in_quotes(&whole.display().to_string()), error));
            }
        }
        if self.is_a_guess {
            // Once one of them has been there, the others aren't missed any more.
            let nobody_misses_them = with_backup > 0 || missing.len() < self.files.len();
            missing.truncate(usize::from(!nobody_misses_them));
        }
        missing
    }

    pub fn say(&mut self, with_backup: usize, it_is_over: bool) {
        for (path, error) in self.missing(with_backup) {
            let why = match (error, it_is_over) {
                (None, false) => "there's no such file yet. The backup begins by itself as soon as it's there. If your app has made it already, this path is wrong".into(),
                (None, true) => "there's no such file, so nothing of it was backed up. If it should be there, this path is wrong".into(),
                (Some(e), false) => format!("it can't be read ({e}). The backup begins by itself as soon as the user who runs this may read it"),
                (Some(e), true) => format!("it can't be read ({e}), so nothing of it was backed up"),
            };
            crate::vfs::say_on_stderr(&format!("NO BACKUP of {path}: {why}"), Instant::now() + Duration::from_secs(1));
        }
    }

    /// After each pass.
    pub fn look(&mut self, with_backup: usize) {
        if self.said.map_or(self.since.elapsed() >= Self::BEFORE_IT_SAYS_SO, |at| at.elapsed() >= Self::UNTIL_IT_SAYS_SO_AGAIN) {
            self.said = Some(Instant::now());
            self.say(with_backup, false);
        }
    }

    /// Without any backup, it hasn't ended well. The app's own error comes first.
    pub fn at_the_end(&mut self, with_backup: usize, code: u8) -> u8 {
        self.say(with_backup, true);
        let none_was_there = !self.is_a_guess && !self.files.is_empty() && self.missing(with_backup).len() == self.files.len();
        if none_was_there && with_backup == 0 { code.max(1) } else { code }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn other_databases_in_a_folder() {
        let dir = std::env::temp_dir().join(format!("lb-others-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("folder.sqlite3")).unwrap();
        for name in ["production.sqlite3", "production_queue.sqlite3", "production_cache.sqlite3", "production_cable.sqlite3", "jobs.db", "production.sqlite3.txid-41", ".hidden.sqlite3"] {
            rusqlite::Connection::open(dir.join(name)).unwrap().execute_batch("CREATE TABLE t (x)").unwrap();
        }
        for (name, content) in [("empty.sqlite3", ""), ("text.sqlite3", "no database"), ("notes.txt", "SQLite format 3\0")] {
            std::fs::write(dir.join(name), content).unwrap();
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink(dir.join("production.sqlite3"), dir.join("a-link.sqlite3")).unwrap();
        let names = |given: &[&str]| {
            let given = given.iter().map(|name| dir.join(name)).collect::<Vec<_>>();
            other_databases_in(&dir, &given).into_iter().map(|path| path.file_name().unwrap().to_str().unwrap().to_string()).collect::<Vec<_>>()
        };
        assert_eq!(names(&["production.sqlite3"]), ["jobs.db", "production_queue.sqlite3"]);
        assert_eq!(names(&["production.sqlite3", "jobs.db", "production_queue.sqlite3"]), [""; 0]);
        assert_eq!(other_databases_in(&dir.join("gone"), &[]), Vec::<PathBuf>::new());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A missing file is named after 10 s, and then every 5 minutes. Not one that was there, and `production.sqlite3` only if there's nothing else.
    #[test]
    fn a_given_file_that_isnt_there_is_named_again_and_again() {
        let there = std::env::current_exe().unwrap();
        let db = |path: &std::path::Path| ReplicateDbTarget { path: path.into(), prefix: "p".into(), tenant_key_id: None };
        let mut given = GivenFiles::new(&[db(&there), db("typo.sqlite3".as_ref())], false);
        let names = |missing: Vec<(String, Option<std::io::Error>)>| missing.into_iter().map(|(path, error)| (path, error.is_some())).collect::<Vec<_>>();
        assert_eq!(names(given.missing(1)), [(format!("'{}/typo.sqlite3'", std::env::current_dir().unwrap().display()), false)]);
        // Nobody can look into a folder that is a file. That's no typo.
        let nobody_knows = there.join("app.sqlite3");
        assert_eq!(names(GivenFiles::new(&[db(&nobody_knows)], false).missing(0)), [(format!("'{}'", nobody_knows.display()), true)]);
        for (seconds, says) in [(9, false), (10, true)] {
            given.since = Instant::now().checked_sub(Duration::from_secs(seconds)).unwrap();
            given.look(1);
            assert_eq!(given.said.is_some(), says, "{seconds} s");
        }
        for (seconds, says) in [(290, false), (300, true)] {
            let before = Instant::now().checked_sub(Duration::from_secs(seconds)).unwrap();
            given.said = Some(before);
            given.look(1);
            assert_eq!(given.said != Some(before), says, "{seconds} s");
        }
        assert_eq!(given.at_the_end(1, 0), 0, "the other one has a backup");
        let mut only = GivenFiles::new(&[db("typo.sqlite3".as_ref())], false);
        assert_eq!([0, 3].map(|code| only.at_the_end(0, code)), [1, 3]);
        let mut guess = GivenFiles::new(&[db("production.sqlite3".as_ref())], true);
        assert_eq!([0, 1].map(|others| (guess.missing(others).len(), guess.at_the_end(others, 0))), [(1, 0), (0, 0)]);
        let mut solid = GivenFiles::new(&[db("production.sqlite3".as_ref()), db("production_queue.sqlite3".as_ref())], true);
        assert_eq!(names(solid.missing(0)).len(), 1);
        // None are given with `--tenants-dir` alone.
        assert_eq!(GivenFiles::new(&[], true).at_the_end(0, 0), 0);
    }
}
