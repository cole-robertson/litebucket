//! A page missing from `differing_pages` is a change missing from a merge, so every test here ends
//! in a comparison with a full read: page by page, `diff` report by report, and table by table
//! after a merge.

use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use litebucket_cas::ListedObject;
use litebucket_cas::ObjectData;

use super::*;
use crate::logical::{LogicalMergeOptions, MergeConflictPolicy, diff_connections};
use crate::ops::{
    branch_sqlite_prefix_with_store_ttl, clone_sqlite_prefix_with_store,
    diff_prefixes_with_store_opts, merge_branch_with_store_opts, promote_branch_with_store,
    restore_in_place_with_store,
};

type Objects = BTreeMap<String, (Bytes, String)>;

#[derive(Default)]
struct Bucket {
    objects: RwLock<Objects>,
    seq: AtomicU64,
    down: AtomicU64,
    serial: bool,
}

impl Bucket {
    fn copy(&self) -> Arc<Self> {
        Arc::new(Self {
            objects: RwLock::new(self.objects.read().clone()),
            seq: AtomicU64::new(self.seq.load(Ordering::Relaxed)),
            serial: self.serial,
            ..Default::default()
        })
    }

    fn insert(&self, g: &mut Objects, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"{}\"", self.seq.fetch_add(1, Ordering::Relaxed));
        g.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }

    fn frames(&self, prefix: &str) -> Vec<String> {
        let g = self.objects.read();
        g.keys().filter(|k| k.starts_with(&format!("{prefix}/ltx/"))).cloned().collect()
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let g = self.objects.read();
        let (body, etag) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        self.down.fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let g = self.objects.read();
        let (body, _) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        let to = (end_inclusive as usize + 1).min(body.len());
        let part = body.slice((start as usize).min(to)..to);
        self.down.fetch_add(part.len() as u64, Ordering::Relaxed);
        Ok(part)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.insert(&mut self.objects.write(), key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.objects.write();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.insert(&mut g, key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut g = self.objects.write();
        if g.get(key).is_none_or(|(_, cur)| cur != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        self.insert(&mut g, key, body)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.read();
        Ok(g.iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: self.down.load(Ordering::Relaxed),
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
    fn supports_parallel_io(&self) -> bool {
        !self.serial
    }
}

/// SplitMix64: the same seed always gives the same history.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// One bucket and how its databases are opened.
struct World {
    bucket: Arc<Bucket>,
    chunk_pages: u32,
    key: Option<EncryptionKey>,
    /// What was done so far, for the message when something fails.
    log: Mutex<Vec<String>>,
}

impl World {
    fn new(chunk_pages: u32) -> Self {
        Self { bucket: Arc::default(), chunk_pages, key: None, log: Mutex::default() }
    }

    fn note(&self, what: String) {
        self.log.lock().push(what);
    }

    fn store(&self) -> Arc<dyn BlockingObjectStore> {
        Arc::clone(&self.bucket) as _
    }

    fn open_at(&self, prefix: &str, pin: Option<u64>, retain_txids: u64) -> S3SqliteDb {
        let mut o = S3VfsOptions::new(prefix);
        o.snapshot_chunk_pages = self.chunk_pages;
        o.encryption_key = self.key.clone();
        o.retain_txids = retain_txids;
        o.pin_txid = pin;
        S3SqliteDb::open_with_store(self.store(), o).unwrap()
    }

    fn open(&self, prefix: &str) -> S3SqliteDb {
        self.open_at(prefix, None, 32)
    }

    fn sql(&self, prefix: &str, sql: &str) {
        let db = self.open(prefix);
        self.note(format!("{prefix} at {}: {}", db.current_txid(), &sql[..sql.len().min(90)]));
        if let Err(e) = db.conn().execute_batch(sql) {
            panic!("{e}, chunks of {}:\n{}", self.chunk_pages, self.log.lock().join("\n"));
        }
    }

    fn compact(&self, prefix: &str, retain_txids: u64) {
        self.note(format!("{prefix}: compact, keep {retain_txids}"));
        self.open_at(prefix, None, retain_txids).compact_and_gc().unwrap();
    }

    fn head(&self, prefix: &str) -> u64 {
        self.open(prefix).current_txid()
    }

    fn branch(&self, from: &str, to: &str, pin: Option<u64>) -> crate::ops::CloneReport {
        let (k, k2) = (self.key.clone(), self.key.clone());
        branch_sqlite_prefix_with_store_ttl(self.store(), from, to, pin, false, k, k2, true, None)
            .unwrap()
    }

    /// Whether every chunk the database was built from is still in the bucket.
    fn is_whole(&self, prefix: &str) -> bool {
        let objects = self.bucket.objects.read();
        let Some((manifest, _)) = objects.get(&format!("{prefix}/manifest.json")) else {
            return true; // Never compacted: frames of its own only.
        };
        let manifest: SnapshotManifest = serde_json::from_slice(manifest).unwrap();
        manifest.chunks.iter().all(|c| objects.contains_key(&c.key))
    }

    /// `push --force`: the prefix gets a new history that starts at txid 1 again.
    fn push_force(&self, from: &str, to: &str) {
        let dir = std::env::temp_dir().join(format!("page-diff-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("db.sqlite3");
        let db = self.open(from);
        let pages = (1..=db.commit_pages_count()).flat_map(|pg| db.read_page_raw(pg).unwrap());
        std::fs::write(&file, pages.collect::<Vec<u8>>()).unwrap();
        let key = self.key.clone();
        push_sqlite_file_with_store_chunk_pages(self.store(), to, &file, true, key, self.chunk_pages)
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        invalidate_prefetched_prefix(to);
    }

    fn diff(&self, base: &str, branch: &str) -> crate::ops::DiffReport {
        let (k, k2) = (self.key.clone(), self.key.clone());
        diff_prefixes_with_store_opts(self.store(), base, branch, k, k2, true, true, 100_000)
            .unwrap()
    }

    /// Merge on a copy of the bucket, and return the report and every table of the target.
    fn merge(&self, from: &str, to: &str, base: Option<u64>, full: bool) -> (String, usize, Vec<String>) {
        let mut copy = World::new(self.chunk_pages);
        (copy.bucket, copy.key) = (self.bucket.copy(), self.key.clone());
        let mut opts = LogicalMergeOptions {
            policy: MergeConflictPolicy::BranchWins,
            ..Default::default()
        };
        if full {
            // A hint that names every table, without row ranges, makes the planner read everything.
            let mut names = BTreeSet::new();
            for prefix in [from, to] {
                names.extend(tables(&copy.open(prefix)));
            }
            opts.dirty_tables_hint = Some(names);
        }
        let (k, k2) = (self.key.clone(), self.key.clone());
        let r = merge_branch_with_store_opts(copy.store(), from, to, base, None, &opts, k, k2);
        let (mut report, skipped) = match r {
            Ok(r) => {
                let skipped = r.tables_skipped;
                (serde_json::to_value(r).unwrap(), skipped)
            }
            Err(e) => (serde_json::json!(e.to_string()), 0),
        };
        if let Some(o) = report.as_object_mut() {
            o.remove("tables_skipped");
        }
        let db = copy.open(to);
        let content = tables(&db).iter().map(|t| dump(&db, t)).collect();
        (report.to_string(), skipped, content)
    }

    /// Compare everything `diff` and `merge` do with a full read. `base` is the common ancestor to
    /// merge on, or `None` to let the product find it. Returns the tables skipped by the merge.
    fn check(&self, what: &str, target: &str, branch: &str, base: Option<u64>) -> usize {
        let what = &format!("{what}\n{}\n", self.log.lock().join("\n"));
        self.check_diff(what, target, branch);
        let (full, _, full_tables) = self.merge(branch, target, base, true);
        let (fast, skipped, fast_tables) = self.merge(branch, target, base, false);
        assert_eq!(fast, full, "{what}: merge report");
        assert_eq!(fast_tables, full_tables, "{what}: merged target");
        skipped
    }

    fn check_diff(&self, what: &str, target: &str, branch: &str) {
        let (a, b) = (self.open(target), self.open(branch));
        let truth = really_differing(&a, &b);
        // A suggestion can be right, empty or nonsense. It must never cost a page.
        let mut partial = truth.clone();
        partial.pop_last();
        for suggested in [truth.clone(), BTreeSet::new(), partial, (1..9).collect()] {
            if let Some(found) = differing_pages(&a, &b, || suggested.clone()).unwrap() {
                let missed: Vec<_> = truth.difference(&found.pages).collect();
                assert!(missed.is_empty(), "{what}: pages {missed:?} missed, hint {suggested:?}");
                for (db, loaded) in [&a, &b].into_iter().zip(&found.loaded) {
                    for (pg, page) in loaded {
                        assert_eq!(*page, db.read_page_raw(*pg).unwrap(), "{what}: loaded {pg}");
                    }
                }
            }
        }
        let fast = self.diff(target, branch);
        let full =
            diff_connections(Some(a.conn()), Some(b.conn()), true, true, 100_000, None).unwrap();
        let json = |tables: &_, rows: &_| serde_json::json!([tables, rows]).to_string();
        assert_eq!(
            json(&serde_json::json!(fast.changed_tables), &serde_json::json!(fast.row_diffs)),
            json(&serde_json::json!(full.changed_tables), &serde_json::json!(full.row_diffs)),
            "{what}: diff report"
        );
    }
}

fn tables(db: &S3SqliteDb) -> Vec<String> {
    let sql = "SELECT name FROM sqlite_master WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY 1";
    let mut q = db.conn().prepare(sql).unwrap();
    q.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn dump(db: &S3SqliteDb, table: &str) -> String {
    let mut q = db.conn().prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
    let n = q.column_count();
    let rows = q.query_map([], |r| {
        Ok((0..n).map(|i| format!("{:?}|", r.get_ref(i).unwrap())).collect::<String>())
    });
    let mut rows: Vec<String> = rows.unwrap().map(Result::unwrap).collect();
    rows.sort();
    format!("{table}: {}", rows.join("\n"))
}

fn really_differing(a: &S3SqliteDb, b: &S3SqliteDb) -> BTreeSet<u32> {
    let (na, nb) = (a.commit_pages_count(), b.commit_pages_count());
    let page = |db: &S3SqliteDb, n: u32, pg: u32| (pg <= n).then(|| db.read_page_raw(pg).unwrap());
    (1..=na.max(nb)).filter(|&pg| page(a, na, pg) != page(b, nb, pg)).collect()
}

/// One commit, so that every txid has all tables.
const SEED: &str = "
    BEGIN;
    CREATE TABLE a(id INTEGER PRIMARY KEY, n INT, s TEXT);
    CREATE INDEX a_n ON a(n);
    CREATE TABLE w(k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID;
    CREATE TABLE big(id INTEGER PRIMARY KEY, body BLOB);
    CREATE TABLE q(x, y);
    CREATE TABLE still1(id INTEGER PRIMARY KEY, v TEXT);
    CREATE TABLE still2(id INTEGER PRIMARY KEY, v TEXT);
    WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<400)
        INSERT INTO a SELECT n, n*7%50, hex(zeroblob(60)) FROM i;
    WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<200)
        INSERT INTO w SELECT 'key'||n, hex(zeroblob(40)) FROM i;
    WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<8)
        INSERT INTO big SELECT n, zeroblob(9000) FROM i;
    WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<100)
        INSERT INTO q SELECT n, 'q'||n FROM i;
    WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<200)
        INSERT INTO still1 SELECT n, hex(zeroblob(50)) FROM i;
    INSERT INTO still2 SELECT * FROM still1;
    COMMIT;";

/// `t/main`, pushed as chunks, with a few commits on top that no compaction has folded.
fn seeded(chunk_pages: u32) -> World {
    let w = World::new(chunk_pages);
    w.sql("t/main", SEED);
    w.compact("t/main", 32);
    w.sql("t/main", "UPDATE a SET n=n+1 WHERE id=17");
    w.sql("t/main", "UPDATE w SET v='tail' WHERE k='key9'");
    w
}

/// One random commit, or one random thing that rewrites history objects.
fn step(w: &World, prefix: &str, rng: &mut Rng, n: u64) {
    let (r, id) = (rng.below(1000), rng.below(420) + 1);
    let sql = match rng.below(22) {
        0..=4 => format!("UPDATE a SET n={r}, s='{prefix}{n}' WHERE id={id}"),
        5 => format!("UPDATE w SET v='{prefix}{n}' WHERE k='key{}'", id % 200),
        6 => format!("INSERT OR REPLACE INTO w VALUES('new{r}', '{prefix}{n}')"),
        7 => format!("UPDATE q SET y='{prefix}{n}' WHERE rowid={}", id % 100),
        8 => format!(
            "WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<{})
             INSERT INTO a(n, s) SELECT n, hex(randomblob({})) FROM i",
            rng.below(120) + 1,
            rng.below(300)
        ),
        9 => format!("DELETE FROM a WHERE id BETWEEN {id} AND {}", id + rng.below(150)),
        10 => format!("INSERT OR REPLACE INTO big VALUES({}, randomblob({}))", id % 12, r * 30),
        11 => format!("DELETE FROM big WHERE id={}", id % 12),
        12 => format!("UPDATE a SET s=s||'{n}'"),
        13 => format!(
            "CREATE TABLE IF NOT EXISTS x{0}(id INTEGER PRIMARY KEY, v);
             INSERT INTO x{0}(v) VALUES('{prefix}{n}')",
            r % 3
        ),
        14 => format!("DROP TABLE IF EXISTS x{}", r % 3),
        15 if rng.chance(50) => "DROP INDEX IF EXISTS a_n".into(),
        15 => "CREATE INDEX IF NOT EXISTS a_n ON a(n)".into(),
        16 => "VACUUM".into(),
        17 | 18 => return w.compact(prefix, 32),
        19 => return w.compact(prefix, 1),
        20 => {
            // Frames the retention window dropped can't be restored: that is not under test here.
            // Txid 1 can be the empty database that `PRAGMA auto_vacuum` commits.
            let to = rng.below(w.head(prefix)) + 2;
            let r = restore_in_place_with_store(w.store(), prefix, to, w.key.clone());
            w.note(format!("{prefix}: restore {to}: {:?}", r.map(|r| r.dest_txid)));
            return invalidate_prefetched_prefix(prefix);
        }
        _ => {
            let other = format!("t/side-{}-{n}", prefix.replace('/', "-"));
            w.branch(prefix, &other, None);
            w.sql(&other, &format!("UPDATE a SET s='promoted{n}' WHERE id={id}"));
            let (k, k2) = (w.key.clone(), w.key.clone());
            promote_branch_with_store(w.store(), &other, prefix, None, false, k, k2).unwrap();
            return invalidate_prefetched_prefix(prefix);
        }
    };
    w.sql(prefix, &sql);
}

/// Returns how many tables the merge could skip, to show that the shortcut is really in use.
fn random_history(seed: u64) -> usize {
    let mut rng = Rng(seed);
    let mut w = World::new([4, 8, 16, 128][rng.below(4) as usize]);
    w.bucket = Arc::new(Bucket { serial: rng.chance(30), ..Default::default() });
    if rng.chance(25) {
        w.key = Some(EncryptionKey::from_bytes([7; 32]));
    }
    let vacuum = ["NONE", "FULL", "INCREMENTAL"][rng.below(3) as usize];
    w.sql("t/main", &format!("PRAGMA auto_vacuum={vacuum}; {SEED}"));
    for n in 0..rng.below(6) {
        step(&w, "t/main", &mut rng, n);
    }
    let what = format!("seed {seed}, chunks of {}", w.chunk_pages);
    // A clone keeps no chunk of its source and counts its txids from 1.
    let head = w.head("t/main");
    let cloned = rng.chance(25);
    let fork = w.branch("t/main", "t/branch", cloned.then_some(head)).source_txid;
    w.note(format!("t/branch: forked at {fork}, a full copy: {cloned}"));
    let (on_main, on_branch) = (rng.below(8), rng.below(8));
    for n in 0..on_main {
        step(&w, "t/main", &mut rng, 100 + n);
    }
    for n in 0..on_branch {
        step(&w, "t/branch", &mut rng, 200 + n);
    }
    let skipped = w.check(&what, "t/main", "t/branch", Some(fork));
    if rng.chance(25) {
        w.branch("t/branch", "t/child", None);
        for n in 0..rng.below(5) {
            step(&w, "t/child", &mut rng, 300 + n);
        }
        w.check(&format!("{what} child"), "t/branch", "t/child", None);
        w.check_diff(&format!("{what} grandchild"), "t/main", "t/child");
    }
    if rng.chance(20) {
        w.push_force("t/branch", "t/main");
        for n in 0..rng.below(8) {
            step(&w, "t/main", &mut rng, 400 + n);
        }
        // A forced push deletes chunks that a branch still shares, and then that branch is lost.
        if w.is_whole("t/branch") {
            w.check_diff(&format!("{what} forced push"), "t/main", "t/branch");
        }
    }
    skipped
}

/// `LITEBUCKET_PAGE_DIFF_SEEDS=first..last` runs others.
#[test]
fn random_histories_match_a_full_read() {
    let seeds = std::env::var("LITEBUCKET_PAGE_DIFF_SEEDS").ok();
    let (first, last) = seeds
        .as_deref()
        .and_then(|s| s.split_once(".."))
        .map_or((0, 12), |(a, b)| (a.parse().unwrap(), b.parse().unwrap()));
    let seeds: Vec<u64> = (first..last).collect();
    // Other tests in this process measure time: keep to one core and a few seeds by default.
    let skipped: Vec<usize> = seeds.iter().map(|&seed| random_history(seed)).collect();
    let used = skipped.iter().filter(|&&n| n > 0).count();
    println!("{used} of {} merges skipped tables", seeds.len());
    assert!(used * 3 > seeds.len(), "the shortcut was used in {used} of {} histories", seeds.len());
}

#[test]
fn compaction_on_either_side_keeps_diff_and_merge_small() {
    for (on_main, on_branch) in [(true, false), (false, true), (true, true)] {
        let w = seeded(8);
        w.branch("t/main", "t/branch", None);
        w.sql("t/branch", "UPDATE a SET s='branch' WHERE id=200");
        w.sql("t/main", "UPDATE a SET s='main' WHERE id=100");
        if on_main {
            w.compact("t/main", 32);
        }
        if on_branch {
            w.compact("t/branch", 32);
        }
        let what = format!("compacted main={on_main} branch={on_branch}");
        // Only `a` changed since the fork.
        assert_eq!(w.check(&what, "t/main", "t/branch", None), 5, "{what}");
        let r = w.diff("t/main", "t/branch");
        assert_eq!((r.tables_skipped, r.row_diffs[0].modified), (5, 2), "{what}");
    }
}

#[test]
fn a_clone_whose_txids_start_again_loses_no_change() {
    // `branch --at` makes a full copy at txid 1, while its fork point is the parent's txid 4. Its
    // first commits (2, 3, 4) lie below the fork point, so "frames after the fork" misses them.
    let w = World::new(4096);
    w.sql("t/main", SEED);
    for i in 1..4 {
        w.sql("t/main", &format!("UPDATE q SET y='before' WHERE rowid={i}"));
    }
    let fork = w.branch("t/main", "t/branch", Some(4));
    assert_eq!((fork.source_txid, fork.dest_txid), (4, 1));
    for id in 201..=206 {
        w.sql("t/branch", &format!("UPDATE a SET s='branch' WHERE id={id}"));
    }
    w.sql("t/main", "UPDATE w SET v='main' WHERE k='key3'");
    w.check("restarted txids", "t/main", "t/branch", Some(4));
    let (report, _, _) = w.merge("t/branch", "t/main", Some(4), false);
    assert!(report.contains("\"rows_updated\":6"), "{report}");
}

#[test]
fn histories_that_frames_cannot_describe() {
    let edit = |w: &World| {
        w.sql("t/branch", "UPDATE a SET s='branch' WHERE id=200");
        w.sql("t/main", "UPDATE a SET s='main' WHERE id=100");
    };
    let forked = || {
        let w = seeded(8);
        w.branch("t/main", "t/branch", None);
        edit(&w);
        w
    };

    // The branch collected its own frames.
    let w = forked();
    for i in 0..4 {
        w.sql("t/branch", &format!("UPDATE q SET y='b{i}' WHERE rowid=5"));
    }
    w.compact("t/branch", 1);
    let fork = w.open("t/branch").state.inner.lock().manifest_fork_txid.unwrap();
    assert!(!w.bucket.frames("t/branch").iter().any(|k| k.contains(&format!("{:016x}", fork + 1))));
    assert_eq!(w.check("collected frames", "t/main", "t/branch", None), 4);

    // A rolled-up frame that starts before the fork and ends after it.
    let w = forked();
    for i in 0..70 {
        w.sql("t/branch", &format!("UPDATE q SET y='b{i}' WHERE rowid=5"));
    }
    let db = w.open("t/branch");
    db.state.inner.lock().retain_duration_secs = 86_400;
    db.state.inner.lock().retain_txids = 2;
    assert!(db.compact_and_gc().unwrap().rolled_up_ltx_files > 0);
    let fork = db.state.inner.lock().manifest_fork_txid.unwrap();
    let rolled = w.bucket.frames("t/branch").into_iter().find(|k| k.contains("-l1-")).unwrap();
    let (hdr, _) = fetch_ltx_header_and_index_store(w.bucket.as_ref(), &rolled).unwrap();
    assert!(hdr.min_txid <= fork && fork < hdr.max_txid, "{hdr:?} does not straddle {fork}");
    assert_eq!(w.check("straddling roll-up", "t/main", "t/branch", None), 4);

    // One transaction so large that it is committed as chunks, without a list of pages.
    let w = forked();
    let mut o = S3VfsOptions::new("t/branch");
    o.snapshot_chunk_pages = 8;
    let db = S3SqliteDb::open_with_store(w.store(), o).unwrap();
    db.conn().execute_batch("UPDATE still2 SET v=v||'x'; UPDATE a SET n=n+1").unwrap();
    let head = db.current_txid();
    drop(db);
    let last = format!("t/branch/ltx/{head:016x}.ltx");
    let (hdr, _) = fetch_ltx_header_and_index_store(w.bucket.as_ref(), &last).unwrap();
    assert!(hdr.is_chunk_commit());
    assert_eq!(w.check("huge commit", "t/main", "t/branch", None), 4);

    // Every page moved.
    let w = forked();
    w.sql("t/branch", "DELETE FROM big WHERE id<4; VACUUM");
    w.compact("t/branch", 32);
    w.check("vacuum", "t/main", "t/branch", None);

    // The target went back to an older state, then on.
    let w = forked();
    let before = w.head("t/main") - 1;
    restore_in_place_with_store(w.store(), "t/main", before, None).unwrap();
    invalidate_prefetched_prefix("t/main");
    w.sql("t/main", "UPDATE q SET y='after restore' WHERE rowid=3");
    w.compact("t/main", 32);
    assert_eq!(w.check("restored target", "t/main", "t/branch", None), 4);

    // The target took over another branch.
    let w = forked();
    w.branch("t/main", "t/other", None);
    w.sql("t/other", "UPDATE q SET y='other' WHERE rowid=3");
    promote_branch_with_store(w.store(), "t/other", "t/main", None, false, None, None).unwrap();
    invalidate_prefetched_prefix("t/main");
    assert_eq!(w.check("promoted target", "t/main", "t/branch", None), 4);

    // A branch of a branch, both compacted.
    let w = forked();
    w.branch("t/branch", "t/child", None);
    w.sql("t/child", "UPDATE a SET s='child' WHERE id=300");
    w.sql("t/branch", "UPDATE a SET s='again' WHERE id=250");
    w.compact("t/child", 32);
    assert_eq!(w.check("branch of a branch", "t/branch", "t/child", None), 5);
    w.compact("t/branch", 32);
    println!("into a compacted branch: {}", w.merge("t/child", "t/branch", None, false).0);
    w.check_diff("branch of a branch, both compacted", "t/branch", "t/child");
    w.check_diff("grandchild", "t/main", "t/child");

    // The target was replaced and its new history has grown past the fork point.
    let w = forked();
    w.sql("t/branch", "VACUUM");
    w.compact("t/branch", 32);
    clone_sqlite_prefix_with_store(w.store(), "t/main", "t/elsewhere", None, None, false, None)
        .unwrap();
    w.sql("t/elsewhere", "UPDATE still1 SET v='replaced' WHERE id=77");
    w.push_force("t/elsewhere", "t/main");
    for i in 0..8 {
        w.sql("t/main", &format!("UPDATE q SET y='n{i}' WHERE rowid=9"));
    }
    w.check_diff("forced push past the fork", "t/main", "t/branch");
}

#[test]
fn many_changed_pages_are_loaded_together_or_not_at_all() {
    let w = World::new(256);
    w.sql("t/main", "CREATE TABLE t(id INTEGER PRIMARY KEY, v);
        WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<4000)
        INSERT INTO t SELECT n, randomblob(3600) FROM i;");
    w.compact("t/main", 32);
    w.branch("t/main", "t/branch", None);
    // One page in three, so that every chunk has more suspects than are read one by one. In parts:
    // a commit of more pages than a chunk holds would not list them.
    for part in 0..8 {
        let sql = format!("UPDATE t SET v=zeroblob(3600) WHERE id%3=0 AND id/501={part}");
        w.sql("t/branch", &sql);
    }
    w.compact("t/branch", 32);
    let (a, b) = (w.open("t/main"), w.open("t/branch"));
    let changed = differing_pages(&a, &b, BTreeSet::new).unwrap().unwrap();
    let chunks = a.commit_pages_count().div_ceil(256) as usize;
    let pages = changed.pages.clone();
    assert!(pages.len() > chunks * MAX_SUSPECTS_PER_CHUNK, "{} in {chunks}", pages.len());
    // The comparison had them all in hand: nothing is asked for twice.
    w.bucket.down.store(0, Ordering::Relaxed);
    let all_loaded = preload(&a, &b, changed).unwrap().unwrap();
    assert_eq!(w.bucket.down.load(Ordering::Relaxed), 0);
    let unread = |pages: BTreeSet<u32>| Changed { pages, loaded: Default::default() };
    let fetched = preload(&a, &b, unread(pages.clone())).unwrap().unwrap();
    for got in [&all_loaded, &fetched] {
        for &pg in &pages {
            assert_eq!(got.loaded[0][&pg], a.read_page_raw(pg).unwrap());
            assert_eq!(got.loaded[1][&pg], b.read_page_raw(pg).unwrap());
        }
    }
    // A few go through the cache. Too many to hold are not worth asking for one by one.
    let few = pages.iter().copied().take(64).collect();
    assert!(preload(&a, &b, unread(few)).unwrap().unwrap().loaded[0].is_empty());
    assert!(preload(&a, &b, unread((1..=5000).collect())).unwrap().is_none());
    w.check("many scattered rows", "t/main", "t/branch", None);
}

#[test]
fn a_database_that_is_mostly_different_is_not_compared_to_the_end() {
    let mut w = World::new(256);
    // One worker, so that it stops where it should and not where eight of them happen to be.
    w.bucket = Arc::new(Bucket { serial: true, ..Default::default() });
    let fill = "CREATE TABLE t(id INTEGER PRIMARY KEY, v);
        WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<4000)
        INSERT INTO t SELECT n, randomblob(3600) FROM i;";
    for prefix in ["t/one", "t/two"] {
        w.sql(prefix, fill);
        w.compact(prefix, 32);
    }
    let (a, b) = (w.open("t/one"), w.open("t/two"));
    let pages = u64::from(a.commit_pages_count());
    assert!(pages > 3500, "{pages}");
    w.bucket.down.store(0, Ordering::Relaxed);
    assert!(differing_pages(&a, &b, BTreeSet::new).unwrap().is_none());
    let read = w.bucket.down.load(Ordering::Relaxed) / 4096;
    assert!(read < pages * 5 / 4, "read {read} pages of 2 x {pages}");
}
