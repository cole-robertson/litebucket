//! Cloud `merge` and `diff` may look only at the frames after the common ancestor, but only when
//! both sides count their transactions from the same history. Every way to make a branch is merged
//! here twice, once as a user would and once reading every table in full, and must end the same.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    LogicalMergeOptions, MergeConflictPolicy, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_ttl,
    clone_sqlite_prefix_with_store, diff_connections, diff_prefixes_with_store_opts,
    merge_branch_with_store_opts, push_sqlite_file_with_store,
};
use parking_lot::RwLock;

#[path = "support/random_changes.rs"]
mod random_changes;
use random_changes::{Rng, backfill, change, key_of, tables};

type Objects = BTreeMap<String, (Bytes, String)>;

#[derive(Default)]
struct Bucket {
    objects: RwLock<Objects>,
    etags: AtomicU64,
    scope: OnceLock<String>,
    /// 1: main takes everything up to its next manifest. 2: nothing any more.
    closing: AtomicU64,
    asked: AtomicU64,
}

impl Bucket {
    fn insert(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        match self.closing.load(Ordering::Relaxed) {
            1 if key == "t/main/manifest.json" => self.closing.store(2, Ordering::Relaxed),
            2 if key.starts_with(MAIN) => return Err(S3Error::Config("the bucket is gone".into())),
            _ => {}
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, Ordering::Relaxed));
        self.objects.write().insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
    fn etag(&self, key: &str) -> Option<String> {
        self.objects.read().get(key).map(|(_, etag)| etag.clone())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        let g = self.objects.read();
        let (body, etag) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.insert(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        match self.etag(key) {
            Some(_) => Err(S3Error::PreconditionFailed(key.into())),
            None => self.insert(key, body),
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        match self.etag(key) {
            Some(current) if current == etag => self.insert(key, body),
            _ => Err(S3Error::PreconditionFailed(key.into())),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.read();
        let listed = g.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(listed
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn reset_metrics(&self) {}
    /// A real bucket has a scope, and with it the library caches listings for a few seconds.
    fn bucket_scope(&self) -> Option<String> {
        Some(self.scope.get_or_init(|| uuid::Uuid::new_v4().to_string()).clone())
    }
}

const MAIN: &str = "t/main";
const BRANCH: &str = "t/branch";

struct World {
    bucket: Arc<Bucket>,
    chunk_pages: u32,
}

/// `branch_rows` and `main_rows` are edited on one side only, `untouched` on neither.
fn seed(filler_mb: usize) -> String {
    format!(
        "BEGIN;
         CREATE TABLE branch_rows(id INTEGER PRIMARY KEY, v TEXT);
         CREATE TABLE main_rows(id INTEGER PRIMARY KEY, v TEXT);
         CREATE TABLE untouched(id INTEGER PRIMARY KEY, v BLOB);
         WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<1500)
             INSERT INTO branch_rows SELECT n, 'as seeded, and long enough to need some pages' FROM i;
         INSERT INTO main_rows SELECT * FROM branch_rows;
         WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<={filler_mb})
             INSERT INTO untouched SELECT n, zeroblob(1048576) FROM i;
         COMMIT;"
    )
}

impl World {
    fn new(chunk_pages: u32) -> Self {
        Self { bucket: Arc::default(), chunk_pages }
    }

    /// `t/main` with a compacted snapshot and two commits on top of it.
    fn compacted() -> Self {
        let w = Self::new(8);
        w.sql(MAIN, &seed(0));
        w.compact(MAIN, 32);
        w.sql(MAIN, "UPDATE main_rows SET v='before the fork' WHERE id=1");
        w.sql(MAIN, "UPDATE branch_rows SET v='before the fork' WHERE id=1");
        w
    }

    fn store(&self) -> Arc<dyn BlockingObjectStore> {
        Arc::clone(&self.bucket) as _
    }

    fn open(&self, prefix: &str, retain_txids: u64) -> S3SqliteDb {
        let mut o = S3VfsOptions::new(prefix);
        o.snapshot_chunk_pages = self.chunk_pages;
        o.retain_txids = retain_txids;
        S3SqliteDb::open_with_store(self.store(), o).unwrap()
    }

    fn sql(&self, prefix: &str, sql: &str) {
        self.open(prefix, 32).conn().execute_batch(sql).unwrap();
    }

    fn compact(&self, prefix: &str, retain_txids: u64) {
        self.open(prefix, retain_txids).compact_and_gc().unwrap();
    }

    fn head(&self, prefix: &str) -> u64 {
        self.open(prefix, 32).stats().current_txid
    }

    /// `litebucket branch`, or `branch --at` with a `pin`. Returns the txid of the fork.
    fn branch(&self, from: &str, to: &str, pin: Option<u64>) -> u64 {
        let store = self.store();
        branch_sqlite_prefix_with_store_ttl(store, from, to, pin, false, None, None, true, None)
            .unwrap()
            .source_txid
    }

    /// `n` commits on each side, each in rows and tables of its own.
    fn edit(&self, branch: &str, target: &str, n: usize) {
        for i in 0..n {
            let id = 10 + i * (1400 / n);
            self.sql(branch, &format!("UPDATE branch_rows SET v='branch' WHERE id={id}"));
            self.sql(target, &format!("UPDATE main_rows SET v='main' WHERE id={id}"));
        }
    }

    /// Merges on a copy of the bucket. Returns the report without the count of skipped tables, that
    /// count, and every row of the target afterwards.
    fn merge(&self, from: &str, to: &str, base: Option<u64>, full: bool) -> (String, usize, String) {
        let copy = World { bucket: Arc::default(), chunk_pages: self.chunk_pages };
        *copy.bucket.objects.write() = self.bucket.objects.read().clone();
        copy.bucket.etags.store(1 << 32, Ordering::Relaxed);
        let mut opts = LogicalMergeOptions::default();
        if full {
            // A hint that names every table and no rows makes the planner read everything.
            let names = ["branch_rows", "main_rows", "untouched"];
            opts.dirty_tables_hint = Some(names.iter().map(|n| n.to_string()).collect::<BTreeSet<_>>());
        }
        let merged = merge_branch_with_store_opts(copy.store(), from, to, base, None, &opts, None, None);
        let (report, skipped) = match merged {
            Ok(mut r) => {
                let skipped = std::mem::take(&mut r.tables_skipped);
                (serde_json::to_string(&r).unwrap(), skipped)
            }
            Err(e) => (format!("refused: {e}"), 0),
        };
        let db = copy.open(to, 32);
        let mut rows = String::new();
        for table in ["branch_rows", "main_rows"] {
            let mut q = db.conn().prepare(&format!("SELECT id, v FROM {table} ORDER BY id")).unwrap();
            let mut all = q.query([]).unwrap();
            while let Some(r) = all.next().unwrap() {
                let (id, v): (i64, String) = (r.get(0).unwrap(), r.get(1).unwrap());
                rows += &format!("{table} {id} {v}\n");
            }
        }
        (report, skipped, rows)
    }

    /// The merge must end as a full read does, and with all `n` edits of both sides.
    fn check(&self, what: &str, from: &str, to: &str, base: Option<u64>, n: usize) -> usize {
        let (report, skipped, rows) = self.merge(from, to, base, false);
        for (side, v) in [("branch_rows", " branch\n"), ("main_rows", " main\n")] {
            let kept = rows.split_inclusive('\n').filter(|r| r.starts_with(side) && r.ends_with(v));
            assert_eq!(kept.count(), n, "{what}: edits in {side} after the merge\n{report}");
        }
        let full = self.merge(from, to, base, true);
        assert_eq!(report, full.0, "{what}: report of a full read");
        assert_eq!(rows, full.2, "{what}: target after a full read");
        self.check_diff(what, to, from);
        skipped
    }

    fn check_diff(&self, what: &str, base: &str, branch: &str) {
        let fast = diff_prefixes_with_store_opts(self.store(), base, branch, None, None, true, true, 9999)
            .unwrap();
        let (a, b) = (self.open(base, 32), self.open(branch, 32));
        let full = diff_connections(Some(a.conn()), Some(b.conn()), true, true, 9999, None).unwrap();
        assert_eq!(
            serde_json::to_string(&(fast.changed_tables, fast.row_diffs)).unwrap(),
            serde_json::to_string(&(full.changed_tables, full.row_diffs)).unwrap(),
            "{what}: diff"
        );
    }
}

#[test]
fn a_virtual_branch_still_skips_untouched_tables() {
    let w = World::compacted();
    w.branch(MAIN, BRANCH, None);
    w.edit(BRANCH, MAIN, 3);
    assert_eq!(w.check("virtual", BRANCH, MAIN, None, 3), 1);
    // An older ancestor than the fork is still an ancestor. The branch holds copies of those frames.
    let fork = w.head(MAIN) - 3;
    assert_eq!(w.check("virtual, older base", BRANCH, MAIN, Some(fork - 1), 3), 1);
}

#[test]
fn a_branch_at_a_txid_of_a_pushed_database() {
    // Larger than one 16 MB chunk, so that a push writes a manifest. Both sides then have a snapshot
    // at txid 1, but the branch is a copy with txids of its own. No flag is needed to lose rows.
    let w = World::new(4096);
    let dir = std::env::temp_dir().join(format!("merge-history-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("app.sqlite3");
    let local = rusqlite::Connection::open(&file).unwrap();
    local.execute_batch(&seed(17)).unwrap();
    drop(local);
    push_sqlite_file_with_store(w.store(), MAIN, &file, false).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    for i in 1..=4 {
        w.sql(MAIN, &format!("UPDATE untouched SET v='before the fork' WHERE id={i}"));
    }
    // The target has already moved on when the branch is made.
    w.sql(MAIN, "UPDATE main_rows SET v='after the fork' WHERE id=1490");
    assert_eq!(w.branch(MAIN, BRANCH, Some(5)), 5);
    assert_eq!(w.head(BRANCH), 1);
    for (commits, all) in [(1, 1), (6, 6)] {
        w.edit(BRANCH, MAIN, commits);
        w.check(&format!("--at a pushed database, {all} rows"), BRANCH, MAIN, None, all);
        let (_, _, rows) = w.merge(BRANCH, MAIN, None, false);
        assert!(rows.contains("main_rows 1490 after the fork"));
    }
}

#[test]
fn a_plain_branch_of_a_database_that_was_never_compacted() {
    // There is no snapshot to share, so `branch` makes a full copy without being asked to.
    let w = World::new(4096);
    w.sql(MAIN, &seed(0));
    w.sql(MAIN, "UPDATE main_rows SET v='before the fork' WHERE id=1");
    w.sql(MAIN, "UPDATE main_rows SET v='before the fork' WHERE id=2");
    let fork = w.branch(MAIN, BRANCH, None);
    assert_eq!((fork, w.head(BRANCH)), (3, 1));
    w.edit(BRANCH, MAIN, 1);
    w.check("plain branch, one commit", BRANCH, MAIN, Some(fork), 1);
}

#[test]
fn full_copies_merged_with_a_base_txid() {
    // Never compacted, so neither side has a manifest.
    let w = World::new(4096);
    w.sql(MAIN, &seed(0));
    for i in 1..=4 {
        w.sql(MAIN, &format!("UPDATE main_rows SET v='before the fork' WHERE id={i}"));
    }
    let fork = w.branch(MAIN, BRANCH, Some(w.head(MAIN)));
    // While the branch's own txids are still below the fork, its range ends before it starts.
    w.edit(BRANCH, MAIN, 2);
    w.check("--at, 2 commits", BRANCH, MAIN, Some(fork), 2);
    w.edit(BRANCH, MAIN, 6);
    w.check("--at, 8 commits, one row twice", BRANCH, MAIN, Some(fork), 7);

    // `clone` and `branch --copy` copy the chunks and frames, and keep the txids.
    let w = World::compacted();
    clone_sqlite_prefix_with_store(w.store(), MAIN, BRANCH, None, None, false, None).unwrap();
    let fork = w.head(MAIN);
    w.edit(BRANCH, MAIN, 3);
    w.check("clone", BRANCH, MAIN, Some(fork), 3);
}

#[test]
fn compaction_on_either_side() {
    for (main, branch) in [(true, false), (false, true), (true, true)] {
        let w = World::compacted();
        w.branch(MAIN, BRANCH, None);
        w.edit(BRANCH, MAIN, 3);
        if main {
            w.compact(MAIN, 32);
        }
        if branch {
            w.compact(BRANCH, 32);
        }
        w.check(&format!("compacted main={main} branch={branch}"), BRANCH, MAIN, None, 3);
    }
}

#[test]
fn both_sides_compacted_at_the_same_txid() {
    // What a client that compacts every few commits does on both sides. The snapshot txids are equal
    // and mean nothing, and the branch has already dropped the frames of its first commits.
    let w = World::compacted();
    w.branch(MAIN, BRANCH, None);
    w.edit(BRANCH, MAIN, 6);
    assert_eq!(w.head(MAIN), w.head(BRANCH));
    w.compact(MAIN, 2);
    w.compact(BRANCH, 2);
    w.sql(BRANCH, "UPDATE branch_rows SET v='branch' WHERE id=1450");
    w.sql(MAIN, "UPDATE main_rows SET v='main' WHERE id=1450");
    w.check("compacted at the same txid", BRANCH, MAIN, None, 7);
}

#[test]
fn a_branch_of_a_branch() {
    let w = World::compacted();
    let forked_from_main = w.branch(MAIN, "t/child", None);
    w.sql("t/child", "UPDATE branch_rows SET v='branch' WHERE id=5");
    w.sql("t/child", "UPDATE branch_rows SET v='branch' WHERE id=6");
    w.branch("t/child", BRANCH, None);

    // Into its parent.
    w.edit(BRANCH, "t/child", 3);
    let (_, _, rows) = w.merge(BRANCH, "t/child", None, false);
    assert_eq!(rows.matches(" branch\n").count(), 5);
    assert_eq!(rows.matches(" main\n").count(), 3);
    w.check_diff("into the parent", "t/child", BRANCH);

    // Into its grandparent. The recorded fork is a txid of `t/child`: as a txid of `t/main` it names
    // some later commit, and using that as the ancestor undoes what `t/main` did before it.
    for id in 20..26 {
        w.sql(MAIN, &format!("INSERT INTO main_rows VALUES({}, 'main')", id * 1000));
    }
    let (report, _, rows) = w.merge(BRANCH, MAIN, None, false);
    assert_eq!(rows.matches(" main\n").count(), 6, "rows of the grandparent\n{report}");
    assert!(report.contains("pass --base-txid"), "{report}");
    // With the right ancestor it works.
    let (report, _, rows) = w.merge(BRANCH, MAIN, Some(forked_from_main), false);
    assert_eq!(rows.matches(" main\n").count(), 6, "{report}");
    assert_eq!(rows.matches(" branch\n").count(), 5, "{report}");
    assert_eq!((report, rows), {
        let full = w.merge(BRANCH, MAIN, Some(forked_from_main), true);
        (full.0, full.2)
    });
}

#[test]
fn merging_again_brings_back_what_an_earlier_merge_skipped() {
    let w = World::compacted();
    w.branch(MAIN, BRANCH, None);
    w.edit(BRANCH, MAIN, 4);
    // What such a merge left behind: two of the branch's four rows, and later work on the target.
    w.sql(MAIN, "UPDATE branch_rows SET v='branch' WHERE id IN (710, 1060)");
    w.sql(MAIN, "UPDATE main_rows SET v='main' WHERE id=1450");
    let (report, _, rows) = w.merge(BRANCH, MAIN, None, false);
    assert!(report.contains("\"rows_updated\":2"), "{report}");
    assert_eq!(rows.matches(" branch\n").count(), 4, "{report}");
    assert_eq!(rows.matches(" main\n").count(), 5, "{report}");
}

#[test]
fn a_target_that_was_pushed_again() {
    // The new history starts at txid 1 and then passes the txid of the fork.
    let w = World::compacted();
    let fork = w.head(MAIN);
    clone_sqlite_prefix_with_store(w.store(), MAIN, BRANCH, None, None, false, None).unwrap();
    let dir = std::env::temp_dir().join(format!("merge-history-force-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("app.sqlite3");
    let local = rusqlite::Connection::open(&file).unwrap();
    local.execute_batch(&seed(0)).unwrap();
    drop(local);
    push_sqlite_file_with_store(w.store(), MAIN, &file, true).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    litebucket_vfs::invalidate_prefetched_prefix(MAIN);
    w.edit(BRANCH, MAIN, 6);
    w.compact(MAIN, 32);
    w.check_diff("pushed again", MAIN, BRANCH);
    let (report, _, rows) = w.merge(BRANCH, MAIN, Some(fork), false);
    let full = w.merge(BRANCH, MAIN, Some(fork), true);
    assert_eq!((report, rows), (full.0, full.2));
}

/// `AUTOINCREMENT` never gives a number twice, also not after a merge.
#[test]
fn a_merge_keeps_the_higher_number_of_autoincrement() {
    const POSTS: &str = "CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);";
    const COME_AND_GONE: &str = "INSERT INTO posts (v) VALUES ('new'); DELETE FROM posts WHERE id = 6;";
    for (what, on_branch, on_main, number, mode) in [
        ("inserted and deleted again", COME_AND_GONE.to_string(), "", 6, "fast_forward"),
        ("the same, and main has moved", COME_AND_GONE.to_string(), "CREATE TABLE other (v)", 6, "three_way"),
        ("the same, and main has more", COME_AND_GONE.to_string(), "INSERT INTO posts (v) VALUES ('m'), ('m'), ('m')", 8, "noop"),
        ("dropped and made again", format!("DROP TABLE posts; {POSTS} INSERT INTO posts (v) VALUES ('new');"), "", 5, "fast_forward"),
        ("dropped and made again, and main has moved", format!("DROP TABLE posts; {POSTS}"), "CREATE TABLE other (v)", 5, "three_way"),
    ] {
        let w = World::new(8);
        w.sql(MAIN, &format!("{POSTS} INSERT INTO posts (v) VALUES ('a'), ('b'), ('c'), ('d'), ('e');"));
        w.branch(MAIN, BRANCH, None);
        w.sql(BRANCH, &on_branch);
        w.sql(MAIN, on_main);
        let merged = merge_branch_with_store_opts(w.store(), BRANCH, MAIN, None, None, &LogicalMergeOptions::default(), None, None).unwrap();
        assert_eq!(merged.mode, mode, "{what}: {merged:?}");
        assert!(merged.conflicts.is_empty(), "{what}: {merged:?}");
        let db = w.open(MAIN, 32);
        db.conn().execute("INSERT INTO posts (v) VALUES ('next')", []).unwrap();
        assert_eq!(db.conn().last_insert_rowid(), number + 1, "{what}");
    }
}

/// A migration has added a column to main, and somebody has written there. The branch doesn't know it, so it can't delete that row without a word.
#[test]
fn a_merge_never_deletes_what_somebody_has_written_into_a_later_column() {
    for (person, policy, gone) in [("", "fail", true), ("UPDATE posts SET tier = 'silver' WHERE id = 2", "fail", false), ("UPDATE posts SET tier = 'silver' WHERE id = 2", "branch-wins", true)] {
        let w = World::new(8);
        w.sql(MAIN, "CREATE TABLE posts (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO posts VALUES (1, 'a'), (2, 'b');");
        w.branch(MAIN, BRANCH, None);
        w.sql(BRANCH, "DELETE FROM posts WHERE id = 2");
        w.sql(MAIN, "ALTER TABLE posts ADD COLUMN tier TEXT DEFAULT 'gold'");
        w.sql(MAIN, person);
        let opts = LogicalMergeOptions { policy: litebucket_vfs::MergeConflictPolicy::parse(policy).unwrap(), ..Default::default() };
        let merged = merge_branch_with_store_opts(w.store(), BRANCH, MAIN, None, None, &opts, None, None).unwrap();
        assert_eq!((merged.applied, merged.conflicts.iter().map(|c| c.conflicting_columns.join(",")).collect::<Vec<_>>()), (gone, vec!["tier".to_string(); usize::from(!person.is_empty())]), "{person}, {policy}: {merged:?}");
        let db = w.open(MAIN, 32);
        let there: String = db.conn().query_row("SELECT group_concat(id || tier) FROM posts", [], |r| r.get(0)).unwrap();
        assert_eq!(there, if gone { "1gold" } else { "1gold,2silver" }, "{person}, {policy}");
    }
}

/// The branch replaces main, and then the numbers are raised in a commit of their own. If that one fails, the
/// merge is done all the same, and a line on stderr names the numbers.
#[test]
fn a_merge_is_done_even_if_the_numbers_cant_be_raised() {
    let w = World::new(8);
    w.sql(MAIN, "CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT UNIQUE); INSERT INTO posts (v) VALUES ('a'), ('b'), ('c');");
    w.branch(MAIN, BRANCH, None);
    // Row by row, this can't be merged: 1 gets the text that 2 still has.
    w.sql(BRANCH, "DROP TABLE posts; CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT UNIQUE); INSERT INTO posts (v) VALUES ('b'), ('c');");
    w.bucket.closing.store(1, Ordering::Relaxed);
    let merged = merge_branch_with_store_opts(w.store(), BRANCH, MAIN, None, None, &LogicalMergeOptions::default(), None, None).unwrap();
    assert!(merged.applied && merged.mode == "fast_forward", "{merged:?}");
    assert_eq!(w.bucket.closing.swap(0, Ordering::Relaxed), 2, "main got no manifest");
    let db = w.open(MAIN, 32);
    let there: String = db.conn().query_row("SELECT group_concat(id || v) || (SELECT seq FROM sqlite_sequence) FROM posts", [], |r| r.get(0)).unwrap();
    assert_eq!(there, "1b,2c2");
}

/// Everything but the rows: tables, indexes, views, triggers, and the number that apps count their migrations with.
fn schema(db: &S3SqliteDb) -> Vec<String> {
    let mut all = db.conn().prepare("SELECT type || ' ' || name || ' on ' || tbl_name || ': ' || coalesce(sql, '') FROM sqlite_master ORDER BY 1").unwrap();
    let mut all: Vec<String> = all.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    all.push(format!("user_version {}", db.conn().query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap()));
    all
}

/// Whether main has moved or not: after the merge it has the whole schema of the branch.
#[test]
fn a_merge_in_the_bucket_brings_the_whole_schema() {
    const MIGRATION: &str = "CREATE UNIQUE INDEX users_email ON users (email); CREATE VIEW names AS SELECT email FROM users;
        CREATE TRIGGER never BEFORE DELETE ON posts BEGIN SELECT raise(ABORT, 'no'); END; PRAGMA user_version = 2;";
    for (what, on_branch) in [
        ("only the schema", ""),
        ("and rows", "INSERT INTO users (email) VALUES ('c'); UPDATE posts SET v = 'x';"),
        ("and a table that was dropped and made again", "DROP TABLE posts; CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); INSERT INTO posts (v) VALUES ('new');"),
        ("and a row that has come and gone", "INSERT INTO users (email) VALUES ('c'); DELETE FROM users WHERE email = 'c';"),
    ] {
        for moved in [false, true] {
            let w = World::new(8);
            w.sql(MAIN, "CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT); INSERT INTO users (email) VALUES ('a'), ('b');
                         CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); INSERT INTO posts (v) VALUES ('a'), ('b'); CREATE TABLE other (v); PRAGMA user_version = 1;");
            w.branch(MAIN, BRANCH, None);
            w.sql(BRANCH, on_branch);
            w.sql(BRANCH, MIGRATION);
            if moved {
                w.sql(MAIN, "INSERT INTO other VALUES (1)");
            }
            let merged = merge_branch_with_store_opts(w.store(), BRANCH, MAIN, None, None, &LogicalMergeOptions::default(), None, None);
            let merged = merged.unwrap_or_else(|e| panic!("{what}, {moved}: {e}"));
            assert!(merged.applied && merged.conflicts.is_empty() && merged.schema_changes.len() == 4, "{what}, {moved}: {merged:?}");
            let (main, branch) = (w.open(MAIN, 32), w.open(BRANCH, 32));
            assert_eq!(schema(&main), schema(&branch), "{what}, {moved}: {merged:?}");
        }
    }
}

/// Main has moved, so the merge goes row by row. The branch has loaded its seeds again in another order, and each row has the text of
/// another one.
#[test]
fn a_merge_in_the_bucket_lets_rows_exchange_a_unique_value() {
    let w = World::new(8);
    w.sql(MAIN, "CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT UNIQUE); INSERT INTO posts VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'); CREATE TABLE other (v)");
    w.branch(MAIN, BRANCH, None);
    w.sql(BRANCH, "DELETE FROM posts; INSERT INTO posts VALUES (1, 'b'), (2, 'a'), (3, 'd')");
    w.sql(MAIN, "INSERT INTO other VALUES (1)");
    let merged = merge_branch_with_store_opts(w.store(), BRANCH, MAIN, None, None, &LogicalMergeOptions::default(), None, None).unwrap();
    assert!(merged.applied && merged.mode == "three_way", "{merged:?}");
    let db = w.open(MAIN, 32);
    let there: String = db.conn().query_row("SELECT group_concat(id || title) FROM (SELECT * FROM posts ORDER BY id)", [], |r| r.get(0)).unwrap();
    assert_eq!(there, "1b,2a,3d");
}

/// Every table of both sides, and every row of them.
fn all_rows(db: &S3SqliteDb) -> BTreeMap<String, Vec<String>> {
    let names: Vec<String> = db.conn().prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY 1").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    let read = |t: &String| {
        // `sqlite_sequence` has its rows in the order in which the tables got their first one.
        let id = if t == "sqlite_sequence" { "name" } else { key_of(t) };
        let mut all = db.conn().prepare(&format!("SELECT {id}, * FROM {t} ORDER BY 1, 2")).unwrap();
        let columns = all.column_count();
        all.query_map([], |r| Ok(format!("{:?}", (0..columns).map(|i| r.get(i)).collect::<Result<Vec<rusqlite::types::Value>, _>>()?))).unwrap().map(Result::unwrap).collect()
    };
    names.iter().map(|t| (t.clone(), read(t))).collect()
}

impl World {
    /// Merge as a user does, or by reading every table as a whole, each on a copy of the bucket. The report, every row of the target afterwards, and how many
    /// tables weren't read.
    fn merge_everything(&self, policy: MergeConflictPolicy, whole: bool) -> (String, BTreeMap<String, Vec<String>>, usize) {
        let copy = World { bucket: Arc::default(), chunk_pages: self.chunk_pages };
        *copy.bucket.objects.write() = self.bucket.objects.read().clone();
        copy.bucket.etags.store(1 << 32, Ordering::Relaxed);
        let every_table = || [MAIN, BRANCH].iter().flat_map(|side| all_rows(&self.open(side, 32)).into_keys()).collect::<BTreeSet<_>>();
        let opts = LogicalMergeOptions { policy, dirty_tables_hint: whole.then(every_table), ..Default::default() };
        let mut skipped = 0;
        let merged = merge_branch_with_store_opts(copy.store(), BRANCH, MAIN, None, None, &opts, None, None).map(|mut r| {
            skipped = std::mem::take(&mut r.tables_skipped);
            serde_json::to_string(&r).unwrap()
        });
        (merged.unwrap_or_else(|e| format!("refused: {e}")), all_rows(&copy.open(MAIN, 32)), skipped)
    }
}

/// `INT PRIMARY KEY`, `BIGINT PRIMARY KEY` and `INTEGER PRIMARY KEY DESC` aren't the rowid, although they are integers. Many tables that came from another
/// database have one. The target has to be asked for the key, not for the row with this number.
#[test]
fn a_merge_in_the_bucket_finds_rows_whose_key_isnt_the_rowid() {
    for key in ["INT PRIMARY KEY", "BIGINT PRIMARY KEY", "INTEGER PRIMARY KEY DESC", "TEXT PRIMARY KEY", "INTEGER PRIMARY KEY"] {
        for new_on_both in [false, true] {
            let w = World::new(8);
            // Row 1 has the id 90,000, and so on, down to 60,003.
            w.sql(MAIN, &format!("CREATE TABLE t (id {key}, v TEXT); WITH RECURSIVE i(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM i WHERE n < 9999) INSERT INTO t SELECT 90000 - n * 3, 'as seeded, and long enough to need some pages' FROM i"));
            w.compact(MAIN, 32);
            w.sql(MAIN, "UPDATE t SET v = 'before the fork' WHERE id = 90000");
            w.branch(MAIN, BRANCH, None);
            w.sql(BRANCH, "UPDATE t SET v = 'branch' WHERE id = 75000; DELETE FROM t WHERE id = 63000; INSERT INTO t VALUES (100, 'new on the branch')");
            w.sql(MAIN, "UPDATE t SET v = 'main' WHERE id = 81000; INSERT INTO t VALUES (200, 'new on main')");
            if new_on_both {
                w.sql(BRANCH, "INSERT INTO t VALUES (300, 'branch')");
                w.sql(MAIN, "INSERT INTO t VALUES (300, 'main')");
            }
            let (report, rows, _) = w.merge_everything(MergeConflictPolicy::Fail, false);
            let right = w.merge_everything(MergeConflictPolicy::Fail, true);
            assert_eq!((&report, &rows), (&right.0, &right.1), "{key}");
            let there = |id: u32, v: &str| rows["t"].iter().any(|r| r.contains(&format!("Integer({id}), Text(\"{v}\")")) || r.contains(&format!("Text(\"{id}\"), Text(\"{v}\")")));
            let as_seeded = "as seeded, and long enough to need some pages";
            let merged = !new_on_both;
            assert_eq!(report.contains("insert_insert") || report.contains("\"conflicts\":[{"), new_on_both, "{key}: {report}");
            assert_eq!(
                [there(75000, "branch"), there(63000, as_seeded), there(100, "new on the branch"), there(81000, "main"), there(200, "new on main")],
                [merged, !merged, merged, true, true],
                "{key}, new on both sides: {new_on_both}: {report}"
            );
        }
    }
}

/// Each read in the bucket is a request. Rows all over a large table come with fewer if the table is read as a whole. And whoever asks for rows by a key that
/// is a text needs one for its index and one for the row, although rows that were written together lie together.
#[test]
fn many_rows_in_the_bucket_dont_need_a_request_each() {
    for key in ["TEXT PRIMARY KEY", "INTEGER PRIMARY KEY"] {
        let w = World::new(4096);
        let id = if key.starts_with("TEXT") { "hex(randomblob(16))" } else { "n" };
        w.sql(MAIN, &format!("CREATE TABLE t (id {key}, v TEXT); WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 60000) INSERT INTO t SELECT {id}, printf('%0300d', n) FROM i"));
        w.compact(MAIN, 32);
        w.sql(MAIN, "CREATE TABLE beat (id INTEGER PRIMARY KEY)");
        for (place, which) in [("together", "rowid BETWEEN 30001 AND 30200"), ("scattered", "rowid % 300 = 1")] {
            w.branch(MAIN, place, None);
            w.sql(place, &format!("UPDATE t SET v = 'branch' WHERE {which}"));
            w.sql(MAIN, "INSERT INTO beat VALUES (NULL)");
            let asked = |what: &dyn Fn()| {
                let before = w.bucket.asked.load(Ordering::Relaxed);
                what();
                w.bucket.asked.load(Ordering::Relaxed) - before
            };
            let diff = asked(&|| assert_eq!(diff_prefixes_with_store_opts(w.store(), MAIN, place, None, None, true, true, 9999).unwrap().row_diffs.len(), 2));
            let merge = |whole: bool| {
                let every_table = || ["t", "beat"].iter().map(|t| t.to_string()).collect();
                let opts = LogicalMergeOptions { dry_run: true, dirty_tables_hint: whole.then(every_table), ..Default::default() };
                asked(&|| assert_eq!(merge_branch_with_store_opts(w.store(), place, MAIN, None, None, &opts, None, None).unwrap().rows_updated, 200))
            };
            let (merged, everything) = (merge(false), merge(true));
            // One place after the other, or one key after the other, it was 1,808 for `diff`, and 218 and 925 for `merge`.
            let (most_for_diff, most_for_merge) = if place == "together" { (u64::MAX, 120) } else { (800, 700) };
            assert!(diff < most_for_diff && merged < most_for_merge, "{key}, {place}: diff {diff}, merge {merged}, merge that reads everything {everything}");
        }
    }
}

/// The same databases and changes as in `local_merge_state`, in a bucket.
#[test]
fn a_merge_in_the_bucket_misses_nothing_at_random() {
    let seeds = std::env::var("MERGE_SEEDS").unwrap_or("0..8".into());
    let (from, to) = seeds.split_once("..").unwrap();
    let mut narrow_backfills = 0;
    for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
        let mut rng = Rng::new(seed);
        let with_a_backfill = seed % 3 == 0;
        // With small chunks, a backfill is stored as whole chunks, and then the merge reads everything.
        let w = World::new(if with_a_backfill { 4096 } else { [8, 64][rng.below(2)] });
        w.sql(MAIN, &format!("BEGIN; {} COMMIT;", tables(with_a_backfill)));
        w.compact(MAIN, 32);
        w.sql(MAIN, "UPDATE auto_a SET a = 'before the fork' WHERE id = 1");
        w.branch(MAIN, BRANCH, None);
        w.sql(BRANCH, &change(&mut rng, "branch").join("; "));
        w.sql(MAIN, &change(&mut rng, "target").join("; "));
        if with_a_backfill {
            w.sql(BRANCH, &backfill(&mut rng));
        }
        w.check_diff(&format!("seed {seed}"), MAIN, BRANCH);
        let policy = [MergeConflictPolicy::Fail, MergeConflictPolicy::BranchWins, MergeConflictPolicy::TargetWins][rng.below(3)];
        let (merged, right) = (w.merge_everything(policy, false), w.merge_everything(policy, true));
        assert_eq!(merged.0, right.0, "seed {seed}, {policy:?}: the report");
        for (table, rows) in &right.1 {
            assert_eq!(Some(rows), merged.1.get(table), "seed {seed}, {policy:?}: {table}, after {}", merged.0);
        }
        assert_eq!(merged.1.len(), right.1.len(), "seed {seed}, {policy:?}: another table");
        narrow_backfills += u32::from(with_a_backfill && merged.2 > 0);
    }
    assert!(narrow_backfills > 0, "every merge of a backfill has read everything");
}
