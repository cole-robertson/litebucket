use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{
    PushOptions, S3SqliteDb, S3VfsOptions, VfsError, VfsMutantHooks,
    branch_sqlite_prefix_with_store_keys, push_sqlite_file_with_options, shred_prefix_with_store,
};
use parking_lot::Mutex;

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{NodeS3View, SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "fp/main";
const CHUNK_PAGES: u32 = 4;
const ROWS: i64 = 24;

type Rows = Vec<(i64, String)>;
type Action = Box<dyn FnOnce() + Send>;

/// The pushing process's view of the bucket. Just before request `at` something happens: another
/// process acts, or this one dies.
struct Interrupted {
    inner: Arc<NodeS3View>,
    seen: AtomicUsize,
    at: usize,
    /// `None` = die.
    action: Mutex<Option<Action>>,
    dies: bool,
}

impl Interrupted {
    fn step(&self) -> Result<(), S3Error> {
        let n = self.seen.fetch_add(1, Ordering::SeqCst) + 1;
        if n == self.at {
            let act = self.action.lock().take();
            if let Some(act) = act {
                act();
            }
        }
        if self.dies && n >= self.at {
            return Err(S3Error::Status { status: 599, key: "dead".into(), body: String::new() });
        }
        Ok(())
    }
}

impl BlockingObjectStore for Interrupted {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.step()?;
        self.inner.get_object(key)
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.step()?;
        self.inner.get_range(key, start, end_inclusive)
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.step()?;
        self.inner.put_object(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.step()?;
        self.inner.put_if_none_match(key, body)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.step()?;
        self.inner.put_if_match(key, body, etag)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.step()?;
        self.inner.delete_object(key)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.step()?;
        self.inner.list_prefix(prefix)
    }
    fn supports_parallel_io(&self) -> bool {
        false
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.inner.metrics_snapshot()
    }
    fn reset_metrics(&self) {}
}

fn open_db(store: Arc<dyn BlockingObjectStore>, prefix: &str) -> Result<S3SqliteDb, VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.snapshot_chunk_pages = CHUNK_PAGES;
    opts.retain_txids = 1;
    S3SqliteDb::open_with_store(store, opts)
}

fn rows(c: &Connection) -> Result<Rows, String> {
    let check: String =
        c.query_row("PRAGMA integrity_check", [], |r| r.get(0)).map_err(|e| e.to_string())?;
    if check != "ok" {
        return Err(check);
    }
    let mut stmt = c.prepare("SELECT id, v FROM t ORDER BY id").map_err(|e| e.to_string())?;
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .and_then(|it| it.collect())
        .map_err(|e| e.to_string())
}

fn cold_read(s3: &Arc<SimulatedS3>, prefix: &str) -> Result<Rows, String> {
    let db = open_db(s3.oracle_view(), prefix).map_err(|e| format!("open: {e}"))?;
    rows(db.conn())
}

/// What another process does to the database. Compacting collects with the shortest retention.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Other {
    /// Commits to a third of the rows, one by one: a commit larger than a chunk would replace the
    /// chunks by itself instead of leaving frames on top of them.
    Write,
    /// The same, then compacts: the head moves and nearly every old chunk is garbage.
    WriteAndCompact,
    /// The head stays where it is, but chunks that newer frames had replaced go away.
    Compact,
}

impl Other {
    fn act(self, s3: &Arc<SimulatedS3>, tag: &str) {
        let Ok(db) = open_db(s3.oracle_view(), PREFIX) else { return };
        if self != Self::Compact {
            for id in (3..=ROWS).step_by(3) {
                let _ = db.conn().execute("UPDATE t SET v = ?1 || id WHERE id = ?2", (tag, id));
            }
        }
        if self != Self::Write {
            let _ = db.compact_and_gc();
        }
    }

    fn rows(self, base: &Rows, tag: &str) -> Rows {
        let writes = |id: i64| self != Self::Compact && id % 3 == 0;
        base.iter()
            .map(|(id, v)| (*id, if writes(*id) { format!("{tag}{id}") } else { v.clone() }))
            .collect()
    }
}

struct TempFile(PathBuf);
impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn edit(path: &Path, sql: &str) {
    Connection::open_with_flags_and_vfs(path, Default::default(), "unix")
        .and_then(|c| c.execute_batch(sql))
        .expect("local edit");
}

/// World 10: `push --force` over a live database.
///
/// A local file is edited and pushed again and again. At a random request of each push the process
/// dies, or another one commits, compacts with `retain_txids = 1`, or both, on top of random 503s and
/// lost responses. After every step:
/// - the database opens and holds exactly the old rows, the pushed rows, or either with the other
///   writer's rows on top, and a push that reported success is never undone;
/// - every branch still reads what it was forked from.
pub fn run_forced_push_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    mutants: VfsMutantHooks,
    keep_trace: bool,
) -> WorldOutcome {
    let mut rng = SimRng::new(seed);
    let mut trace = TraceLog::new(keep_trace);
    let mut violations = Vec::new();
    let quiet = SimFaultConfig { error_503_per_mille: 0, ambiguous_put_per_mille: 0, ..faults };
    let s3 = SimulatedS3::new(seed, quiet);
    let (mut pushed, mut refused, mut reused) = (0u64, 0u64, 0u64);

    let file = TempFile(std::env::temp_dir().join(format!(
        "litebucket-sim-push-{seed}-{}.sqlite3",
        uuid::Uuid::new_v4().simple()
    )));
    edit(
        &file.0,
        &format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL, pad BLOB NOT NULL);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {ROWS})
             INSERT INTO t SELECT i, 'seed' || i, zeroblob(3000) FROM s;"
        ),
    );
    let local = |path: &Path| {
        Connection::open_with_flags_and_vfs(path, Default::default(), "unix")
            .map_err(|e| e.to_string())
            .and_then(|c| rows(&c))
            .expect("local read")
    };
    let push = |store: Arc<dyn BlockingObjectStore>, force| {
        let opts = PushOptions {
            force,
            chunk_pages: Some(CHUNK_PAGES),
            mutant_hooks: mutants,
            ..Default::default()
        };
        push_sqlite_file_with_options(store, PREFIX, &file.0, opts)
    };
    push(s3.oracle_view(), false).expect("first push");
    let mut expected = local(&file.0);
    let mut branches: Vec<(String, Rows)> = Vec::new();

    for step in 0..steps {
        let roll = rng.next_u64() % 100;
        let tag = format!("s{step}-");
        if roll < 8 && branches.len() < 3 {
            let name = format!("fp/branch{step}");
            let made = branch_sqlite_prefix_with_store_keys(
                s3.oracle_view(), PREFIX, &name, None, false, None, None, true,
            );
            if made.is_ok() {
                trace.record(format!("step {step}: branch"));
                branches.push((name, expected.clone()));
            }
        } else if roll < 14 {
            // While a branch lives, cleanup keeps every later version. So they also have to go.
            for (name, _) in branches.drain(..) {
                if let Err(e) = shred_prefix_with_store(s3.oracle_view(), &name) {
                    violations.push(format!("step {step}: branch {name} cannot be shredded: {e}"));
                }
            }
            trace.record(format!("step {step}: shred branches"));
        } else if roll < 48 {
            // Mostly leaves its commits as frames on top of the chunks of the last push.
            let other = if roll < 20 { Other::WriteAndCompact } else { Other::Write };
            other.act(&s3, &tag);
            expected = other.rows(&expected, &tag);
            trace.record(format!("step {step}: {other:?}"));
        } else {
            let at = rng.gen_range(18) + 1;
            let other = match rng.gen_range(5) {
                0 => None,
                1 => Some(Other::Write),
                2 => Some(Other::WriteAndCompact),
                _ => Some(Other::Compact),
            };
            if other == Some(Other::Compact) && rng.gen_range(2) == 0 {
                // The case pins are for: the bucket has the chunks of the local file, with newer
                // frames on top, and compacting those makes the chunks garbage. Left to chance it
                // hardly ever comes up.
                push(s3.oracle_view(), true).expect("undisturbed push");
                Other::Write.act(&s3, &tag);
                expected = Other::Write.rows(&local(&file.0), &tag);
            }
            let id = rng.next_u64() % ROWS as u64 + 1;
            edit(&file.0, &format!("UPDATE t SET v = 'local{step}' WHERE id = {id}"));
            if roll > 95 {
                edit(&file.0, "VACUUM");
            }
            let new = local(&file.0);
            let store = Arc::new(Interrupted {
                inner: s3.node_view("pusher", true),
                seen: AtomicUsize::new(0),
                at,
                action: Mutex::new(other.map(|other| {
                    let (s3, tag) = (Arc::clone(&s3), tag.clone());
                    Box::new(move || other.act(&s3, &tag)) as Action
                })),
                dies: other.is_none(),
            });
            s3.set_faults(faults);
            let res = push(Arc::clone(&store) as _, true);
            s3.set_faults(quiet);
            let acted = other.filter(|_| store.action.lock().is_none());
            match &res {
                Ok(rep) => {
                    pushed += 1;
                    reused += rep.chunks_reused as u64;
                }
                Err(_) => refused += 1,
            }
            trace.record(format!("step {step}: push at={at} other={other:?} ok={}", res.is_ok()));

            let after = |base: &Rows| acted.map_or_else(|| base.clone(), |o| o.rows(base, &tag));
            let mut allowed = vec![new.clone(), after(&new)];
            if res.is_err() {
                allowed.push(after(&expected));
            }
            match cold_read(&s3, PREFIX) {
                Ok(now) if allowed.contains(&now) => expected = now,
                Ok(now) => {
                    violations.push(format!(
                        "step {step}: push at={at} other={other:?} {}: wrong rows {now:?}",
                        if res.is_ok() { "succeeded" } else { "failed" }
                    ));
                    expected = now;
                }
                Err(e) => {
                    violations.push(format!(
                        "step {step}: database unreadable after a push at={at} other={other:?}: {e}"
                    ));
                    break;
                }
            }
        }
        for (name, want) in &branches {
            match cold_read(&s3, name) {
                Ok(now) if now == *want => {}
                Ok(_) => violations.push(format!("step {step}: branch {name} changed")),
                Err(e) => violations.push(format!("step {step}: branch {name} unreadable: {e}")),
            }
        }
        if !violations.is_empty() {
            break;
        }
    }

    let stats = s3.stats();
    WorldOutcome {
        world: "forced_push".into(),
        seed,
        steps,
        trace_digest: trace.digest_hex(),
        violations,
        trace: trace.lines,
        stats: serde_json::json!({
            "pushes": pushed,
            "refused_pushes": refused,
            "chunks_reused": reused,
            "branches": branches.len(),
            "s3_412s": stats.precondition_failures,
            "injected_503s": stats.injected_503s,
            "injected_ambiguous_puts": stats.injected_ambiguous_puts,
        }),
    }
}
