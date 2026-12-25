//! Brings back tenants that are in S3 but not on this disk (`replicate --tenants-dir`).
//!
//! Three things make this more than a loop of downloads:
//!
//! - **Which file?** A prefix does not say what the app called the database: `acme.sqlite3`,
//!   `Acme.sqlite3` and `acme/main.sqlite3` all replicate to `<root>/acme`. So replication records the
//!   file name in `<root>/acme/local_file.json`. Clones and branches do not copy that object, and
//!   `shred` deletes it with everything else, so it also tells real tenants from other prefixes.
//! - **Which tenants?** S3 cannot tell a tenant whose disk was lost from one whose file was deleted on
//!   purpose. On a new disk all are restored. On a disk that already has tenants, the missing ones are
//!   named and left alone unless [`TenantRestore::Always`] asks for them.
//! - **The app must not get there first.** SQLite creates an empty database for a missing file. Until a
//!   tenant is back, an empty directory holds its file name, and opening it fails. The finished file
//!   takes the directory's place in one step, so the name never shows half a database.
//!
//! What is left to restore is written down before the first download. A restore that is interrupted, or
//! that fails for some tenants, is continued by the next start.

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingObjectStore, S3Error};
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};

use crate::crypto::{EncryptionKey, sanitize_tenant_id};
use crate::vfs::{SnapshotManifest, VfsError, branch_pin_object_key, restore_sqlite_file};
use crate::wal_replicator::{
    ReplicatePoolConfig, VolumeLock, WalReplicator, discover_tenant_dbs,
    prepare_restored_db_for_incremental_sync, wal_pos_path_for,
};

/// Restores running at the same time. Most of a small one is waiting for S3.
const MAX_PARALLEL: usize = 32;
/// Database bytes being restored at the same time. This bounds memory, at up to 3 times this: a restore
/// holds the ranges it has in flight, 8 of 16 MB at most however large the database is, and decodes
/// them. A server that needs all its tenants back may be a small one.
const MEMORY_BUDGET: u64 = 256 * 1024 * 1024;
const MAX_MEMORY: u64 = 128 * 1024 * 1024;
/// Names in one log line.
const MAX_NAMES: usize = 100;

const RECORD: &str = "local_file.json";
const STATE_FILE: &str = ".litebucket-tenants.json";
const LOCK_FILE: &str = ".litebucket-restore.lock";
const DB_SUFFIXES: [&str; 3] = [".sqlite3", ".sqlite", ".db"];
const NESTED_NAMES: [&str; 3] = ["main.sqlite3", "main.sqlite", "production.sqlite3"];
const DAMAGED: &str = ".damaged";
const SQLITE_SIDE_FILES: [&str; 3] = ["-wal", "-shm", "-journal"];

/// What to do about tenants that are in S3 but not on this disk.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TenantRestore {
    /// Restore all of them on a new disk, one without tenant files or replication state. On any other
    /// disk only say which are missing, because they may have been deleted on purpose.
    #[default]
    Auto,
    /// Restore every missing tenant.
    Always,
    /// Restore none, and give up on any that an earlier start could not restore.
    Never,
}

impl std::str::FromStr for TenantRestore {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.trim() {
            "auto" => Ok(Self::Auto),
            "always" => Ok(Self::Always),
            "never" => Ok(Self::Never),
            other => Err(format!("expected auto, always or never, got {other:?}")),
        }
    }
}

/// The tenant that a file below `tenants_dir` belongs to, by the rules of [`discover_tenant_dbs`].
/// `None` if that would not find the file, so a name from S3 can never lead out of the directory.
pub(crate) fn tenant_of(file: &str) -> Option<String> {
    match file.split('/').collect::<Vec<_>>()[..] {
        [name] => {
            let stem = DB_SUFFIXES.iter().find_map(|s| name.strip_suffix(s))?;
            sanitize_tenant_id(stem).ok()
        }
        [dir, name] => {
            let tenant = sanitize_tenant_id(dir).ok()?;
            (NESTED_NAMES.contains(&name) || name == format!("{tenant}.sqlite3")).then_some(tenant)
        }
        _ => None,
    }
}

/// The file name that `layout` (such as `{id}.sqlite3` or `{id}/main.sqlite3`) gives a tenant.
fn file_from_layout(layout: &str, tenant: &str) -> Option<String> {
    let file = layout.replace("{id}", tenant);
    (tenant_of(&file).as_deref() == Some(tenant)).then_some(file)
}

/// `tenant_layout` that leaves out tenants whose file name is not recorded.
const SKIP_UNRECORDED: &str = "skip";

pub(crate) fn check_layout(layout: &str) -> Result<(), VfsError> {
    match file_from_layout(layout, "example-1") {
        Some(_) => Ok(()),
        None if layout == SKIP_UNRECORDED => Ok(()),
        None => Err(local(format!(
            "tenant layout {layout:?} is not one that --tenants-dir finds; use {{id}}.sqlite3, {{id}}.sqlite, {{id}}.db, {{id}}/main.sqlite3, {{id}}/main.sqlite, {{id}}/production.sqlite3 or {{id}}/{{id}}.sqlite3, or skip to leave out tenants without a recorded name"
        ))),
    }
}

fn local(message: String) -> VfsError {
    VfsError::S3(S3Error::Config(message))
}

fn io(what: &str, path: &Path, e: &std::io::Error) -> VfsError {
    local(format!("could not {what} {}: {e}", path.display()))
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

// ---- what S3 records -------------------------------------------------------------------------------

/// `<tenant prefix>/local_file.json`: where the tenant's database is, relative to `tenants_dir`.
#[derive(Serialize, Deserialize)]
struct FileRecord {
    version: u32,
    file: String,
}

fn record_file(store: &dyn BlockingObjectStore, prefix: &str, file: &str) -> Result<(), S3Error> {
    let key = format!("{prefix}/{RECORD}");
    let body = serde_json::to_vec(&FileRecord { version: 1, file: file.to_string() })?;
    match store.put_if_none_match(&key, body.clone()) {
        Err(S3Error::PreconditionFailed(_)) => {
            let current = store.get_object(&key)?;
            if current.body[..] == body[..] {
                return Ok(());
            }
            // The app has moved this tenant to another file.
            store.put_if_match(&key, body, &current.etag).map(|_| ())
        }
        other => other.map(|_| ()),
    }
}

// ---- what this disk records ------------------------------------------------------------------------

#[derive(Default, Clone, Serialize, Deserialize)]
struct LocalState {
    version: u32,
    /// The rest only counts for this bucket and prefix root.
    bucket: String,
    prefix_root: String,
    /// Files whose name is recorded in S3, so that a start does not send it again.
    recorded: BTreeSet<String>,
    /// Tenants that still have to be restored here.
    to_restore: BTreeSet<String>,
}

fn state_path(dir: &Path, config: &ReplicatePoolConfig) -> PathBuf {
    config.replicator.position_dir.as_deref().unwrap_or(dir).join(STATE_FILE)
}

fn root_of(config: &ReplicatePoolConfig) -> &str {
    config.prefix_root.trim_matches('/')
}

fn prefix_of(root: &str, tenant: &str) -> String {
    if root.is_empty() { tenant.to_string() } else { format!("{root}/{tenant}") }
}

impl LocalState {
    fn empty(store: &dyn BlockingObjectStore, config: &ReplicatePoolConfig) -> Self {
        Self {
            version: 1,
            bucket: store.bucket_scope().unwrap_or_default(),
            prefix_root: root_of(config).to_string(),
            ..Default::default()
        }
    }

    fn load(path: &Path, store: &dyn BlockingObjectStore, config: &ReplicatePoolConfig) -> Self {
        let empty = Self::empty(store, config);
        std::fs::read(path)
            .ok()
            .and_then(|b| serde_json::from_slice::<Self>(&b).ok())
            .filter(|s| (&s.bucket, &s.prefix_root) == (&empty.bucket, &empty.prefix_root))
            .unwrap_or(empty)
    }

    fn save(&self, path: &Path) -> Result<(), VfsError> {
        use std::io::Write;
        let tmp = with_suffix(path, &format!(".tmp-{}", uuid::Uuid::new_v4().simple()));
        let write = || -> std::io::Result<()> {
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            let mut f = std::fs::File::create_new(&tmp)?;
            f.write_all(&serde_json::to_vec(self)?)?;
            f.sync_all()?;
            std::fs::rename(&tmp, path)
        };
        write().map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            io("write", path, &e)
        })
    }
}

/// Keeps the file names of replicated tenants recorded in S3.
#[derive(Default)]
pub(crate) struct FileNames {
    recorded: Option<BTreeSet<String>>,
    running: Option<std::thread::JoinHandle<Vec<String>>>,
    failed_at: Option<Instant>,
}

impl FileNames {
    const THREADS: usize = 8;
    const RETRY: Duration = Duration::from_secs(30);

    /// Call after each pass with the prefix and path of every tenant that is in sync, and whether that
    /// was its first upload. Sends what is not recorded yet, on a background thread if `config` allows
    /// those.
    pub(crate) fn update<'a>(
        &mut self,
        store: &Arc<dyn BlockingObjectStore>,
        config: &ReplicatePoolConfig,
        synced: impl Iterator<Item = (&'a str, &'a Path, bool)>,
    ) {
        let Some(dir) = &config.tenants_dir else { return };
        let path = state_path(dir, config);
        let recorded = self
            .recorded
            .get_or_insert_with(|| LocalState::load(&path, store.as_ref(), config).recorded);
        let mut forgotten = false;
        let mut todo: Vec<(String, String)> = Vec::new();
        for (prefix, db, first_upload) in synced {
            let Some(file) = db.strip_prefix(dir).ok().and_then(|f| f.to_str()) else { continue };
            // A tenant that was shredded and created again starts with an empty prefix.
            forgotten |= first_upload && recorded.remove(file);
            if !recorded.contains(file) {
                todo.push((prefix.to_string(), file.to_string()));
            }
        }
        if forgotten {
            self.save(&path, store.as_ref(), config);
        }
        if self.running.as_ref().is_some_and(|t| t.is_finished())
            && let Some(done) = self.running.take()
        {
            self.finish(&path, store.as_ref(), config, done.join().unwrap_or_default());
        }
        if self.running.is_some() || self.failed_at.is_some_and(|t| t.elapsed() < Self::RETRY) {
            return;
        }
        if let Some(recorded) = &self.recorded {
            todo.retain(|(_, file)| !recorded.contains(file));
        }
        if todo.is_empty() {
            return;
        }
        let total = todo.len();
        let store_bg = Arc::clone(store);
        let send = move || {
            let next = AtomicUsize::new(0);
            let sent = Mutex::new(Vec::new());
            std::thread::scope(|s| {
                for _ in 0..todo.len().min(Self::THREADS) {
                    s.spawn(|| {
                        while let Some((prefix, file)) = todo.get(next.fetch_add(1, Ordering::Relaxed)) {
                            match record_file(store_bg.as_ref(), prefix, file) {
                                Ok(()) => sent.lock().push(file.clone()),
                                Err(e) => tracing::warn!(prefix = %prefix, error = %e, "could not record this tenant's file name in S3; will retry"),
                            }
                        }
                    });
                }
            });
            sent.into_inner()
        };
        self.failed_at = Some(Instant::now());
        if config.replicator.async_compact && store.supports_parallel_io() {
            self.running = std::thread::Builder::new()
                .name("litebucket-tenant-names".into())
                .spawn(send)
                .ok();
        } else {
            let sent = send();
            self.finish(&path, store.as_ref(), config, sent);
        }
        tracing::debug!(tenants = total, "recording tenant file names in S3");
    }

    fn finish(
        &mut self,
        path: &Path,
        store: &dyn BlockingObjectStore,
        config: &ReplicatePoolConfig,
        sent: Vec<String>,
    ) {
        if sent.is_empty() {
            return;
        }
        // Whatever was not sent is found again by the next pass.
        self.failed_at = None;
        self.recorded.get_or_insert_default().extend(sent);
        self.save(path, store, config);
    }

    fn save(&self, path: &Path, store: &dyn BlockingObjectStore, config: &ReplicatePoolConfig) {
        if config.replicator.persist_position {
            let mut state = LocalState::load(path, store, config);
            state.recorded = self.recorded.clone().unwrap_or_default();
            if let Err(e) = state.save(path) {
                tracing::warn!(error = %e, "tenant file names are recorded in S3, but the next start will send them again");
            }
        }
    }
}

// ---- deciding --------------------------------------------------------------------------------------

/// How a restore of missing tenants went. Tenants are named by their id.
#[derive(Debug, Clone, Default)]
pub struct TenantRestoreReport {
    /// Tenants with a database in S3, whether it was missing here or not.
    pub found: usize,
    pub restored: Vec<String>,
    /// Missing here and not restored, for a reason that is not an error.
    pub skipped: Vec<(String, String)>,
    /// Missing here although they should have been restored.
    pub failed: Vec<(String, String)>,
    /// Failed tenants whose file name is not held, so an app would create an empty database for them.
    /// Do not start the app if there are any.
    pub not_held: Vec<String>,
}

/// Tenants to restore, with their file names held. Made by
/// [`crate::WalReplicatorPool::plan_tenant_restore`].
#[derive(Default)]
pub struct TenantRestorePlan {
    jobs: Vec<Job>,
    report: TenantRestoreReport,
    /// Other processes on this disk wait until we are done.
    lock: Option<VolumeLock>,
}

struct Job {
    tenant: String,
    file: String,
    /// The file name came from S3, not from `tenant_layout`.
    recorded: bool,
    bytes: u64,
}

enum Found {
    Database { file: Option<String>, recorded: bool, bytes: u64 },
    NotATenant(String),
}

/// Look at one prefix in S3: is it a tenant, what was its file called, how large is it?
fn examine(
    store: &dyn BlockingObjectStore,
    prefix: &str,
    tenant: &str,
    layout: Option<&str>,
) -> Result<Found, VfsError> {
    let get = |name: &str| match store.get_object(&format!("{prefix}/{name}")) {
        Ok(o) => Ok(Some(o.body)),
        Err(S3Error::NotFound(_)) => Ok(None),
        Err(e) => Err(VfsError::S3(e)),
    };
    let recorded = get(RECORD)?.and_then(|b| {
        let file = serde_json::from_slice::<FileRecord>(&b).ok()?.file;
        (tenant_of(&file).as_deref() == Some(tenant)).then_some(file)
    });
    let manifest = get("manifest.json")?;
    let manifest = match &manifest {
        Some(b) => Some(serde_json::from_slice::<SnapshotManifest>(b).map_err(|e| {
            local(format!("{prefix}/manifest.json is damaged: {e}"))
        })?),
        None => None,
    };
    if let Some(m) = &manifest {
        if m.expires_at_ms.is_some() {
            return Ok(Found::NotATenant("a preview with an expiry time".into()));
        }
        // A branch shares chunks with its parent, or has a marker there from when it did. A clone of a
        // branch names the same parent and has neither. Nor has a branch that is a full copy: those two
        // look the same, so they are not guessed.
        if recorded.is_none()
            && let Some(parent) = m.parent_prefixes.first().or(m.fork_parent_prefix.as_ref())
        {
            let marker = branch_pin_object_key(&format!("{}/", parent.trim_matches('/')), &format!("{prefix}/"));
            let is_branch = !m.parent_prefixes.is_empty()
                || match store.get_object(&marker) {
                    Ok(_) => true,
                    Err(S3Error::NotFound(_)) => false,
                    Err(e) => return Err(VfsError::S3(e)),
                };
            if is_branch {
                return Ok(Found::NotATenant(format!("a branch of {parent}")));
            }
        }
    }
    let bytes = match &manifest {
        Some(m) => u64::from(m.commit_pages) * u64::from(m.page_size),
        // Up to 16 MB there is no manifest. All commits together are at least as large as the database.
        None => store.list_prefix(&format!("{prefix}/ltx/"))?.iter().map(|o| o.size).sum(),
    };
    if manifest.is_none() && bytes == 0 {
        return Ok(Found::NotATenant("no database directly below this prefix".into()));
    }
    if recorded.is_none() && layout == Some(SKIP_UNRECORDED) {
        return Ok(Found::NotATenant("S3 does not say what its file is called".into()));
    }
    let is_recorded = recorded.is_some();
    let file = recorded.or_else(|| file_from_layout(layout?, tenant));
    Ok(Found::Database { file, recorded: is_recorded, bytes })
}

/// Run `f` for every item on up to [`MAX_PARALLEL`] threads. Results are in the order of the items.
fn in_parallel<T: Sync, R: Send>(
    store: &dyn BlockingObjectStore,
    items: &[T],
    f: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    let threads = if store.supports_parallel_io() { items.len().min(MAX_PARALLEL) } else { items.len().min(1) };
    let next = AtomicUsize::new(0);
    let done = Mutex::new(Vec::with_capacity(items.len()));
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(item) = items.get(i) else { break };
                    let r = f(item);
                    done.lock().push((i, r));
                }
            });
        }
    });
    let mut done = done.into_inner();
    done.sort_by_key(|(i, _)| *i);
    done.into_iter().map(|(_, r)| r).collect()
}

/// Ids of everything directly below the prefix root that could be a tenant.
fn remote_tenants(
    store: &dyn BlockingObjectStore,
    config: &ReplicatePoolConfig,
) -> Result<Vec<String>, VfsError> {
    let root = root_of(config);
    let below = if root.is_empty() { String::new() } else { format!("{root}/") };
    let children = match store.list_child_prefixes(&below) {
        Ok(c) => c,
        Err(S3Error::Status { status: 404, .. } | S3Error::NotFound(_)) => return Ok(Vec::new()),
        Err(e) => return Err(VfsError::S3(e)),
    };
    let explicit: BTreeSet<&str> = config.dbs.iter().map(|d| d.prefix.trim_matches('/')).collect();
    Ok(children
        .iter()
        .filter(|c| !explicit.contains(c.trim_matches('/')))
        .filter_map(|c| c.strip_prefix(&below)?.strip_suffix('/'))
        .filter(|id| sanitize_tenant_id(id).as_deref() == Ok(*id))
        .map(String::from)
        .collect())
}

/// True if nothing shows that this disk ever had tenants: no database, nothing SQLite left beside one,
/// no bookmark and no state file.
fn is_new_disk(dir: &Path, config: &ReplicatePoolConfig) -> Result<bool, VfsError> {
    if state_path(dir, config).exists()
        || config.dbs.iter().any(|d| wal_pos_path_for(&d.path).exists())
    {
        return Ok(false);
    }
    let is_trace = |name: &str| {
        DB_SUFFIXES.iter().any(|s| name.ends_with(s))
            || SQLITE_SIDE_FILES.iter().any(|s| name.ends_with(s))
            || name.contains("litebucket-pos")
    };
    let mut dirs = vec![(dir.to_path_buf(), true)];
    dirs.extend(config.replicator.position_dir.clone().map(|d| (d, false)));
    while let Some((d, look_below)) = dirs.pop() {
        let entries = match std::fs::read_dir(&d) {
            Ok(e) => e,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(io("read", &d, &e)),
        };
        for entry in entries {
            let entry = entry.map_err(|e| io("read", &d, &e))?;
            let is_dir = entry.file_type().is_ok_and(|t| t.is_dir());
            let name = entry.file_name();
            if !is_dir && is_trace(&name.to_string_lossy()) {
                return Ok(false);
            }
            if is_dir && look_below {
                dirs.push((entry.path(), false));
            }
        }
    }
    Ok(true)
}

fn local_tenants(dir: &Path) -> BTreeMap<String, PathBuf> {
    discover_tenant_dbs(dir).into_iter().collect()
}

fn wait_for_lock(dir: &Path) -> Result<VolumeLock, VfsError> {
    let path = dir.join(LOCK_FILE);
    let mut said = false;
    loop {
        match VolumeLock::try_acquire(&path) {
            Ok(Some(lock)) => return Ok(lock),
            Ok(None) => {
                if !said {
                    tracing::info!(lock = %path.display(), "another process is restoring tenants on this disk; waiting for it");
                    said = true;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(io("lock", &path, &e)),
        }
    }
}

/// Decide which tenants to restore, write that down, and hold their file names.
pub(crate) fn plan(
    store: &Arc<dyn BlockingObjectStore>,
    config: &Arc<ReplicatePoolConfig>,
) -> Result<TenantRestorePlan, VfsError> {
    let Some(dir) = config.tenants_dir.as_deref() else {
        return Ok(TenantRestorePlan::default());
    };
    let state_file = state_path(dir, config);
    let mut state = LocalState::load(&state_file, store.as_ref(), config);
    if config.restore_tenants == TenantRestore::Never || !config.auto_restore {
        if config.restore_tenants == TenantRestore::Never && !state.to_restore.is_empty() {
            give_up(dir, &mut state, &state_file)?;
        }
        return Ok(TenantRestorePlan::default());
    }
    let wanted = |state: &LocalState| -> Result<bool, VfsError> {
        Ok(config.restore_tenants == TenantRestore::Always
            || !state.to_restore.is_empty()
            || is_new_disk(dir, config)?)
    };
    if !wanted(&state)? {
        name_missing(store, config);
        return Ok(TenantRestorePlan::default());
    }
    let remote = match remote_tenants(store.as_ref(), config) {
        Ok(r) => r,
        // The names of what is left from an earlier start are held, so the app can go on without
        // those tenants. On a new disk nobody knows yet what is missing.
        Err(e) if config.restore_tenants == TenantRestore::Auto && !is_new_disk(dir, config)? => {
            tracing::warn!(error = %e, "could not ask S3 for its tenants; only trying the ones that are still to be restored");
            Vec::new()
        }
        Err(e) => return Err(e),
    };
    if remote.is_empty() && state.to_restore.is_empty() {
        return Ok(TenantRestorePlan::default());
    }

    let lock = wait_for_lock(dir)?;
    // Another container on this disk may have restored everything while we waited.
    state = LocalState::load(&state_file, store.as_ref(), config);
    if !wanted(&state)? {
        return Ok(TenantRestorePlan::default());
    }
    remove_dead_copies(dir, &state_file);
    let on_disk = local_tenants(dir);
    let everything =
        config.restore_tenants == TenantRestore::Always || is_new_disk(dir, config)?;
    let mut report = TenantRestoreReport::default();

    // A tenant on the list has a file again. Either we were interrupted right after putting it there,
    // with its bookmark, or somebody else created it while the tenant's data was still in S3 only.
    let mut unexpected = Vec::new();
    for (tenant, path) in &on_disk {
        if state.to_restore.contains(tenant) {
            if !config.replicator.persist_position
                || bookmark_path(store, config, tenant, path).exists()
                // Its name was held, so this is no database of the app: somebody has put a good one there.
                || with_suffix(path, DAMAGED).exists()
            {
                state.to_restore.remove(tenant);
            } else {
                unexpected.push(tenant.clone());
            }
        }
    }
    let missing: Vec<String> = remote
        .iter()
        .chain(&state.to_restore)
        .filter(|t| !on_disk.contains_key(*t))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .cloned()
        .collect();
    let root = root_of(config);
    let layout = config.tenant_layout.as_deref();
    let look = |t: &String| examine(store.as_ref(), &prefix_of(root, t), t, layout);
    let mut looks = in_parallel(store.as_ref(), &missing, look);
    if looks.iter().any(Result::is_err) {
        std::thread::sleep(Duration::from_secs(1));
        for (t, l) in missing.iter().zip(&mut looks).filter(|(_, l)| l.is_err()) {
            *l = look(t);
        }
    }

    report.found = remote.len();
    let mut left_alone = Vec::new();
    let mut jobs = Vec::new();
    let mut nameless = Vec::new();
    for (tenant, look) in missing.into_iter().zip(looks) {
        let ours = everything || state.to_restore.contains(&tenant);
        match look {
            Ok(Found::NotATenant(why)) => {
                report.found -= remote.contains(&tenant) as usize;
                state.to_restore.remove(&tenant);
                report.skipped.push((tenant, why));
            }
            _ if !ours => left_alone.push(tenant),
            Ok(Found::Database { file: Some(file), recorded, bytes }) => {
                jobs.push(Job { tenant, file, recorded, bytes });
            }
            Ok(Found::Database { file: None, .. }) => {
                nameless.push(tenant.clone());
                report.failed.push((tenant, "S3 does not say what its file is called: it was uploaded by an older version, or it is a branch or copy and no tenant at all".into()));
            }
            Err(e) => report.failed.push((tenant, format!("S3 could not be asked about it: {e}"))),
        }
    }
    let already_held: BTreeSet<String> = held_names(dir).into_iter().map(|(t, _)| t).collect();
    report.not_held = report
        .failed
        .iter()
        .map(|(t, _)| t.clone())
        .filter(|t| !already_held.contains(t))
        .collect();
    for tenant in unexpected {
        report.failed.push((tenant, "a new database was created in its place before it was restored; S3 still has the old one. Remove the new file to restore it, or keep the new one with --restore-tenants never".into()));
    }
    if !nameless.is_empty() {
        tracing::error!(
            tenants = nameless.len(),
            names = %names(&nameless),
            "S3 does not say what the files of these tenants are called. Pass --tenant-layout, for example '{{id}}.sqlite3' or '{{id}}/main.sqlite3', to restore them, or `skip` to leave them out"
        );
    }
    say_missing(&left_alone);

    // From here on an interrupted restore is continued, whatever is on the disk by then.
    state.to_restore = jobs.iter().map(|j| &j.tenant).chain(report.failed.iter().map(|f| &f.0)).cloned().collect();
    state.save(&state_file)?;
    let mut held = Vec::new();
    for job in jobs {
        let target = dir.join(&job.file);
        match hold_name(&target) {
            Ok(()) => held.push(job),
            Err(e) => {
                // If a file has just appeared there, the app cannot create an empty one any more.
                if !target.exists() {
                    report.not_held.push(job.tenant.clone());
                }
                report.failed.push((job.tenant, e.to_string()));
            }
        }
    }
    Ok(TenantRestorePlan { jobs: held, report, lock: Some(lock) })
}

fn names(tenants: &[String]) -> String {
    let mut s = tenants.iter().take(MAX_NAMES).cloned().collect::<Vec<_>>().join(", ");
    if tenants.len() > MAX_NAMES {
        s.push_str(&format!(" and {} more", tenants.len() - MAX_NAMES));
    }
    s
}

fn say_missing(missing: &[String]) {
    if !missing.is_empty() {
        tracing::warn!(
            tenants = missing.len(),
            names = %names(missing),
            "these tenants are in S3 but not on this disk. They were NOT restored, because this disk already has tenants and somebody may have deleted these on purpose. Restore them with --restore-tenants always, or delete them for good with `litebucket shred`"
        );
    }
}

/// Log the tenants that a disk with other tenants on it does not have. Nothing waits for this.
fn name_missing(store: &Arc<dyn BlockingObjectStore>, config: &Arc<ReplicatePoolConfig>) {
    let (store_bg, config_bg) = (Arc::clone(store), Arc::clone(config));
    let look = move || {
        let (store, config) = (store_bg.as_ref(), config_bg.as_ref());
        let Some(dir) = config.tenants_dir.as_deref() else { return };
        let remote = match remote_tenants(store, config) {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "could not check S3 for tenants that are missing on this disk");
                return;
            }
        };
        let on_disk = local_tenants(dir);
        let missing: Vec<String> = remote.into_iter().filter(|t| !on_disk.contains_key(t)).collect();
        let looks = in_parallel(store, &missing, |t| {
            examine(store, &prefix_of(root_of(config), t), t, None)
        });
        let missing: Vec<String> = missing
            .into_iter()
            .zip(looks)
            .filter(|(_, l)| !matches!(l, Ok(Found::NotATenant(_))))
            .map(|(t, _)| t)
            .collect();
        say_missing(&missing);
    };
    if config.replicator.async_compact && store.supports_parallel_io() {
        let _ = std::thread::Builder::new().name("litebucket-tenants-missing".into()).spawn(look);
    } else {
        look();
    }
}

/// `--restore-tenants never`: forget what is still to be restored, and let the app have the names.
fn give_up(dir: &Path, state: &mut LocalState, state_file: &Path) -> Result<(), VfsError> {
    let given_up: Vec<String> = std::mem::take(&mut state.to_restore).into_iter().collect();
    tracing::warn!(tenants = given_up.len(), names = %names(&given_up), "giving up on tenants that earlier starts could not restore; their data stays in S3");
    for (tenant, path) in held_names(dir) {
        if given_up.contains(&tenant) {
            // Only removes an empty directory, never a file.
            let _ = std::fs::remove_dir(&path);
        }
    }
    state.save(state_file)
}

/// Empty directories in places where the database of a tenant would be.
fn held_names(dir: &Path) -> Vec<(String, PathBuf)> {
    let below = |d: &Path| -> Vec<PathBuf> {
        let entries = std::fs::read_dir(d).into_iter().flatten().flatten();
        entries.filter(|e| e.file_type().is_ok_and(|t| t.is_dir())).map(|e| e.path()).collect()
    };
    let mut held = Vec::new();
    for top in below(dir) {
        for path in below(&top).into_iter().chain([top]) {
            let file = path.strip_prefix(dir).ok().and_then(|p| p.to_str());
            if let Some(tenant) = file.and_then(tenant_of)
                && is_empty_dir(&path)
            {
                held.push((tenant, path));
            }
        }
    }
    held
}

// ---- restoring -------------------------------------------------------------------------------------

/// Put an empty directory where the database will be: SQLite cannot create a database there, and it is
/// not mistaken for one. Fine if it is there already.
fn hold_name(path: &Path) -> Result<(), VfsError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| io("create", parent, &e))?;
    }
    match std::fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::AlreadyExists && is_empty_dir(path) => Ok(()),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Err(appeared(path)),
        Err(e) => Err(io("hold the name", path, &e)),
    }
}

fn is_empty_dir(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.is_dir())
        && std::fs::read_dir(path).is_ok_and(|mut d| d.next().is_none())
}

fn appeared(path: &Path) -> VfsError {
    local(format!(
        "{} already exists and was left as it is; S3 has another version of this tenant",
        path.display()
    ))
}

/// What a restore that was killed was writing. We hold the lock, so nobody is writing it now.
fn remove_dead_copies(dir: &Path, state_file: &Path) {
    let dirs = [Some(dir), state_file.parent().filter(|d| *d != dir)];
    for entry in dirs.iter().flatten().filter_map(|d| std::fs::read_dir(d).ok()).flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        // Our private name, the one that the download uses until it is complete, and the state file.
        let ours = [".restoring-", ".sqlite3.tmp.", ".litebucket-tenants.json.tmp-"];
        if name.starts_with('.') && ours.iter().any(|o| name.contains(o)) {
            // An empty directory is what held a name before the finished file took its place.
            let _ = std::fs::remove_file(entry.path()).or_else(|_| std::fs::remove_dir(entry.path()));
        }
    }
}

fn bookmark_path(
    store: &Arc<dyn BlockingObjectStore>,
    config: &ReplicatePoolConfig,
    tenant: &str,
    db: &Path,
) -> PathBuf {
    let prefix = prefix_of(root_of(config), tenant);
    WalReplicator::with_config(Arc::clone(store), db, prefix, None, config.replicator.clone())
        .position_file_path()
}

/// Restore what [`plan`] found. One that fails does not stop the others.
pub(crate) fn restore(
    store: &Arc<dyn BlockingObjectStore>,
    config: &Arc<ReplicatePoolConfig>,
    base_key: Option<&EncryptionKey>,
    plan: TenantRestorePlan,
) -> TenantRestoreReport {
    restore_with(store, config, base_key, plan, free_space)
}

fn restore_with(
    store: &Arc<dyn BlockingObjectStore>,
    config: &Arc<ReplicatePoolConfig>,
    base_key: Option<&EncryptionKey>,
    plan: TenantRestorePlan,
    free_space: fn(&Path) -> Option<Space>,
) -> TenantRestoreReport {
    let TenantRestorePlan { jobs, mut report, lock } = plan;
    let (Some(dir), Some(_lock)) = (config.tenants_dir.as_deref(), lock) else {
        return report;
    };
    let started = Instant::now();
    if !jobs.is_empty() {
        tracing::info!(tenants = jobs.len(), found = report.found, "restoring tenants from S3");
    }
    let gate = Gate { dir, free_space, in_use: Mutex::new((0, 0)), freed: Condvar::new() };
    let one = |job: &Job| restore_one(store, config, base_key, dir, job, &gate);
    let mut results = in_parallel(store.as_ref(), &jobs, one);
    let transient = |r: &Result<bool, VfsError>| {
        matches!(r, Err(VfsError::S3(e)) if e.is_retryable())
    };
    if results.iter().any(transient) {
        std::thread::sleep(Duration::from_secs(1));
        for (job, r) in jobs.iter().zip(&mut results).filter(|(_, r)| transient(r)) {
            *r = one(job);
        }
    }
    let mut recorded = BTreeSet::new();
    for (job, r) in jobs.into_iter().zip(results) {
        match r {
            Ok(true) => {
                if job.recorded {
                    recorded.insert(job.file);
                }
                report.restored.push(job.tenant);
            }
            Ok(false) => {
                let _ = std::fs::remove_dir(dir.join(&job.file));
                report.skipped.push((job.tenant, "its data is gone from S3".into()));
            }
            Err(e) => {
                let target = dir.join(&job.file);
                if !target.exists() && hold_name(&target).is_err() {
                    report.not_held.push(job.tenant.clone());
                }
                report.failed.push((job.tenant, e.to_string()));
            }
        }
    }

    #[cfg(unix)]
    let _ = std::fs::File::open(dir).and_then(|d| d.sync_all());
    let state_file = state_path(dir, config);
    let mut state = LocalState::load(&state_file, store.as_ref(), config);
    state.to_restore = report.failed.iter().map(|f| f.0.clone()).collect();
    state.recorded.extend(recorded);
    if let Err(e) = state.save(&state_file) {
        // Only means that the next start looks at them again.
        tracing::warn!(error = %e, "could not update the list of tenants to restore");
    }

    for (tenant, why) in &report.skipped {
        tracing::info!(tenant = %tenant, reason = %why, "not restored");
    }
    for (tenant, why) in &report.failed {
        tracing::error!(tenant = %tenant, error = %why, "tenant could not be restored");
    }
    tracing::info!(
        found = report.found,
        restored = report.restored.len(),
        skipped = report.skipped.len(),
        failed = report.failed.len(),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "tenant restore finished"
    );
    report
}

/// Returns false if S3 has no database for this tenant any more.
fn restore_one(
    store: &Arc<dyn BlockingObjectStore>,
    config: &ReplicatePoolConfig,
    base_key: Option<&EncryptionKey>,
    dir: &Path,
    job: &Job,
    gate: &Gate,
) -> Result<bool, VfsError> {
    let prefix = prefix_of(root_of(config), &job.tenant);
    let key = match base_key {
        // Never fall back to the base key: it would not decrypt anything.
        Some(k) if config.per_tenant_key => Some(
            k.derive_for_tenant(&job.tenant)
                .map_err(|e| VfsError::Ltx(crate::ltx::LtxError::Crypto(e)))?,
        ),
        other => other.cloned(),
    };
    let _share = gate.enter(job.bytes)?;
    let target = dir.join(&job.file);
    // Hidden, and without a database suffix, so that neither we nor the app take it for a tenant.
    let copy = PrivateCopy(dir.join(format!(".{}.restoring-{}", job.tenant, uuid::Uuid::new_v4().simple())));
    let rep = restore_sqlite_file(Arc::clone(store), &prefix, &copy.0, key).map_err(|e| match e {
        // A damaged one is kept, but under our private name, which the next start would clean up.
        VfsError::S3(S3Error::Config(why))
            if std::fs::rename(with_suffix(&copy.0, DAMAGED), with_suffix(&target, DAMAGED)).is_ok() =>
        {
            local(why.replace(&*copy.0.to_string_lossy(), &target.to_string_lossy()))
        }
        e => e,
    })?;
    if rep.txid == 0 && rep.commit_pages == 0 {
        return Ok(false);
    }
    // If somebody put a database there after all, the files beside it are in use. Touch nothing.
    hold_name(&target)?;
    // SQLite would replay what an older file of this name left behind into the restored one. It may
    // hold commits that never reached S3, so it is kept, under a name that SQLite ignores.
    for suffix in SQLITE_SIDE_FILES {
        let left = with_suffix(&target, suffix);
        let aside = with_suffix(&left, &format!(".orphaned-{}", chrono::Utc::now().timestamp_millis()));
        match std::fs::rename(&left, &aside) {
            Ok(()) => tracing::warn!(tenant = %job.tenant, file = %aside.display(), "set aside a file that an earlier database left behind"),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(io("set aside", &left, &e)),
        }
    }
    let bookmark = bookmark_path(store, config, &job.tenant, &target);
    if config.replicator.persist_position {
        prepare_restored_db_for_incremental_sync(&copy.0, &prefix, rep.txid, rep.commit_pages)?;
        // Before the database, so that a restored database always has one: `plan` tells it from one
        // that the app created by that, and the next sync has nothing to upload.
        let from = wal_pos_path_for(&copy.0);
        if let Some(d) = bookmark.parent() {
            let _ = std::fs::create_dir_all(d);
        }
        if std::fs::rename(&from, &bookmark).is_err() {
            std::fs::copy(&from, &bookmark).map_err(|e| io("write", &bookmark, &e))?;
        }
    }
    put_in_place(&copy.0, &target).inspect_err(|_| {
        let _ = std::fs::remove_file(&bookmark);
    })?;
    Ok(true)
}

/// The private copy and what may be beside it. Removed in any case; when the restore worked, the
/// database itself is no longer there.
struct PrivateCopy(PathBuf);

impl Drop for PrivateCopy {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(wal_pos_path_for(&self.0));
        for suffix in SQLITE_SIDE_FILES {
            let _ = std::fs::remove_file(with_suffix(&self.0, suffix));
        }
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Exchange two paths in one step.
#[cfg(target_os = "linux")]
fn exchange(a: &Path, b: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let c = |p: &Path| std::ffi::CString::new(p.as_os_str().as_bytes());
    let (a, b) = (c(a)?, c(b)?);
    // SAFETY: both are valid NUL-terminated paths that outlive the call.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            a.as_ptr(),
            libc::AT_FDCWD,
            b.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if rc == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

#[cfg(not(target_os = "linux"))]
fn exchange(_: &Path, _: &Path) -> std::io::Result<()> {
    Err(ErrorKind::Unsupported.into())
}

/// Give the finished copy its real name, in place of the empty directory that holds it. Never replaces
/// a file: if anything else is there, it stays.
fn put_in_place(copy: &Path, target: &Path) -> Result<(), VfsError> {
    if exchange(copy, target).is_ok() {
        // `copy` is now what was at `target`. This only works on an empty directory.
        if std::fs::remove_dir(copy).is_ok() {
            return Ok(());
        }
        return match exchange(copy, target) {
            Ok(()) => Err(appeared(target)),
            Err(e) => Err(io("put back", target, &e)),
        };
    }
    // No such exchange on this system or filesystem, or the directory is gone. A hard link does not
    // replace anything either; the name is free for a moment in between.
    match std::fs::remove_dir(target) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(_) => return Err(appeared(target)),
    }
    link(copy, target)
}

fn link(copy: &Path, target: &Path) -> Result<(), VfsError> {
    std::fs::hard_link(copy, target).map_err(|e| match e.kind() {
        ErrorKind::AlreadyExists => appeared(target),
        // Not a plain rename instead: that could replace a file.
        _ => io("link the restored copy to", target, &e),
    })
}

#[derive(Clone, Copy)]
struct Space {
    free: u64,
    total: u64,
}

#[cfg(unix)]
#[allow(clippy::unnecessary_cast)]
fn free_space(dir: &Path) -> Option<Space> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c` is a valid NUL-terminated path and `s` is writable.
    (unsafe { libc::statvfs(c.as_ptr(), &mut s) } == 0).then(|| Space {
        free: s.f_bavail as u64 * s.f_frsize as u64,
        total: s.f_blocks as u64 * s.f_frsize as u64,
    })
}

#[cfg(not(unix))]
fn free_space(_: &Path) -> Option<Space> {
    None
}

/// Lets restores in as long as memory and disk space last.
struct Gate<'a> {
    dir: &'a Path,
    free_space: fn(&Path) -> Option<Space>,
    /// Memory and disk bytes of the restores that are running.
    in_use: Mutex<(u64, u64)>,
    freed: Condvar,
}

struct Share<'a>(&'a Gate<'a>, u64, u64);

impl Gate<'_> {
    fn enter(&self, bytes: u64) -> Result<Share<'_>, VfsError> {
        let memory = bytes.min(MAX_MEMORY);
        let mut g = self.in_use.lock();
        loop {
            if g.0 > 0 && g.0 + memory > MEMORY_BUDGET {
                self.freed.wait(&mut g);
                continue;
            }
            // The app needs room too, at least for its WAL files.
            if let Some(Space { free, total }) = (self.free_space)(self.dir)
                && g.1 + bytes + (total / 20).min(1 << 30) > free
            {
                // Those that are running have written some of theirs already, so ask again without them.
                if g.1 > 0 {
                    self.freed.wait(&mut g);
                    continue;
                }
                return Err(local(format!(
                    "not enough disk space: it needs {} MB, and only {} MB of {} are free on the disk of {}",
                    bytes.div_ceil(1 << 20),
                    free >> 20,
                    total >> 20,
                    self.dir.display()
                )));
            }
            *g = (g.0 + memory, g.1 + bytes);
            return Ok(Share(self, memory, bytes));
        }
    }
}

impl Drop for Share<'_> {
    fn drop(&mut self) {
        let mut g = self.0.in_use.lock();
        *g = (g.0 - self.1, g.1 - self.2);
        self.0.freed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::{branch_sqlite_prefix_with_store_ttl, shred_prefix_with_store};
    use crate::vfs::{S3SqliteDb, S3VfsOptions};
    use crate::wal_replicator::{WalReplicatorConfig, WalReplicatorPool};
    use bytes::Bytes;
    use litebucket_cas::{ListedObject, ObjectData, S3MetricsSnapshot};
    use rusqlite::Connection;
    use std::sync::atomic::AtomicBool;

    #[derive(Default)]
    struct TestStore {
        objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
        seq: AtomicUsize,
        down: AtomicBool,
        /// Runs once, before the first request for a key that contains the text is answered.
        #[allow(clippy::type_complexity)]
        on_read: Mutex<Option<(String, Box<dyn FnOnce() + Send>)>>,
    }

    impl TestStore {
        fn check(&self, key: &str) -> Result<(), S3Error> {
            if self.down.load(Ordering::SeqCst) {
                return Err(S3Error::Status { status: 503, key: key.into(), body: "down".into() });
            }
            let hook = self.on_read.lock().take_if(|(text, _)| key.contains(text.as_str()));
            if let Some((_, hook)) = hook {
                hook();
            }
            Ok(())
        }
        fn insert(&self, key: &str, body: Vec<u8>) -> String {
            let etag = format!("\"{}\"", self.seq.fetch_add(1, Ordering::SeqCst));
            self.objects.lock().insert(key.into(), (body, etag.clone()));
            etag
        }
    }

    impl BlockingObjectStore for TestStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.check(key)?;
            let g = self.objects.lock();
            let (b, e) = g.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
            Ok(ObjectData { body: Bytes::copy_from_slice(b), etag: e.clone() })
        }
        fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
            let o = self.get_object(key)?.body;
            let end = (end as usize + 1).min(o.len());
            Ok(o.slice((start as usize).min(end)..end))
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.check(key)?;
            Ok(self.insert(key, body))
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.check(key)?;
            if self.objects.lock().contains_key(key) {
                return Err(S3Error::PreconditionFailed(key.into()));
            }
            Ok(self.insert(key, body))
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            self.check(key)?;
            if self.objects.lock().get(key).is_none_or(|(_, e)| e != etag) {
                return Err(S3Error::PreconditionFailed(key.into()));
            }
            Ok(self.insert(key, body))
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.objects.lock().remove(key);
            Ok(())
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.check(prefix)?;
            let g = self.objects.lock();
            Ok(g.iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
                .collect())
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            S3MetricsSnapshot {
                get_requests: 0,
                range_requests: 0,
                put_requests: 0,
                delete_requests: 0,
                bytes_downloaded: 0,
                bytes_uploaded: 0,
                retries: 0,
                precondition_failures: 0,
            }
        }
        fn reset_metrics(&self) {}
    }

    struct Fixture {
        base: PathBuf,
        store: Arc<TestStore>,
        key: Option<EncryptionKey>,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.base);
        }
    }

    type Rows = Vec<(i64, String)>;

    impl Fixture {
        /// Tenants `t0`.. replicated from the disk `a`.
        fn new(tenants: usize) -> Self {
            Self::with_key(tenants, None)
        }

        fn with_key(tenants: usize, key: Option<EncryptionKey>) -> Self {
            let base = std::env::temp_dir().join(format!("lb-tenants-{}", uuid::Uuid::new_v4()));
            let f = Self { base, store: Arc::default(), key };
            for i in 0..tenants {
                f.write("a", &format!("t{i}.sqlite3"), &format!("t{i}"));
            }
            f.sync("a");
            f
        }

        fn dir(&self, disk: &str) -> PathBuf {
            self.base.join(disk)
        }

        fn write(&self, disk: &str, file: &str, value: &str) {
            let path = self.dir(disk).join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let c = Connection::open(path).unwrap();
            c.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            c.execute("INSERT INTO t (v) VALUES (?1)", [value]).unwrap();
        }

        fn rows(&self, disk: &str, file: &str) -> Rows {
            let path = self.dir(disk).join(file);
            assert!(path.is_file(), "{}", path.display());
            let c = Connection::open(path).unwrap();
            let mut q = c.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
            q.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
        }

        fn config(&self, disk: &str) -> ReplicatePoolConfig {
            ReplicatePoolConfig {
                tenants_dir: Some(self.dir(disk)),
                prefix_root: "app".into(),
                per_tenant_key: self.key.is_some(),
                replicator: WalReplicatorConfig::default(),
                ..Default::default()
            }
        }

        fn pool(&self, disk: &str) -> WalReplicatorPool {
            self.pool_with(self.config(disk))
        }

        fn pool_with(&self, config: ReplicatePoolConfig) -> WalReplicatorPool {
            WalReplicatorPool::new(Arc::clone(&self.store) as _, self.key.clone(), config)
        }

        fn sync(&self, disk: &str) {
            for r in self.pool(disk).sync_pass() {
                r.unwrap();
            }
        }

        fn start(pool: &mut WalReplicatorPool) -> TenantRestoreReport {
            let plan = pool.plan_tenant_restore().unwrap();
            pool.restore_tenants(plan)
        }

        fn files(&self, disk: &str) -> Vec<String> {
            let mut v: Vec<String> = std::fs::read_dir(self.dir(disk))
                .into_iter()
                .flatten()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .filter(|n| !n.contains("litebucket"))
                .collect();
            v.sort();
            v
        }
    }

    #[test]
    fn file_names_map_to_tenants_exactly_as_on_disk() {
        for (file, tenant) in [
            ("acme.sqlite3", Some("acme")),
            ("Acme-1.sqlite", Some("acme-1")),
            ("acme.db", Some("acme")),
            ("acme/main.sqlite3", Some("acme")),
            ("acme/production.sqlite3", Some("acme")),
            ("Acme/acme.sqlite3", Some("acme")),
            ("acme/other.sqlite3", None),
            ("acme.txt", None),
            (".hidden.sqlite3", None),
            ("../acme.sqlite3", None),
            ("../main.sqlite3", None),
            ("/acme.sqlite3", None),
            ("a/b/main.sqlite3", None),
            ("..sqlite3", None),
            ("", None),
        ] {
            assert_eq!(tenant_of(file).as_deref(), tenant, "{file:?}");
        }
        let f = Fixture::new(0);
        for file in ["acme.sqlite3", "Big-Co.sqlite", "x/main.sqlite3", "y/y.sqlite3", "z.db"] {
            f.write("d", file, "v");
        }
        let found = discover_tenant_dbs(&f.dir("d"));
        assert_eq!(found.len(), 5);
        for (tenant, path) in found {
            let file = path.strip_prefix(f.dir("d")).unwrap().to_str().unwrap().to_string();
            assert_eq!(tenant_of(&file), Some(tenant), "{file}");
        }
        assert!(check_layout("{id}/{id}.sqlite3").is_ok());
        for bad in ["{id}", "x.sqlite3", "../{id}.sqlite3", "{id}/{id}/main.sqlite3", "/data/{id}.sqlite3"] {
            assert!(check_layout(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_name_from_s3_cannot_lead_out_of_the_directory() {
        let f = Fixture::new(1);
        let evil = serde_json::to_vec(&FileRecord { version: 1, file: "../../t0.sqlite3".into() }).unwrap();
        f.store.insert("app/t0/local_file.json", evil);
        let report = Fixture::start(&mut f.pool("b"));
        assert_eq!(report.not_held, ["t0"]);
        assert!(report.restored.is_empty());
    }

    #[test]
    fn branches_previews_and_foreign_prefixes_are_not_tenants_and_shredded_ones_stay_gone() {
        let f = Fixture::new(4);
        let store = || Arc::clone(&f.store) as Arc<dyn BlockingObjectStore>;
        // Compacted, so that it has a manifest. Only there can a branch say that it is one.
        S3SqliteDb::open_with_store(store(), S3VfsOptions::new("app/t0")).unwrap().compact_and_gc().unwrap();
        let branch = |to: &str, ttl| {
            branch_sqlite_prefix_with_store_ttl(store(), "app/t0", to, None, false, None, None, true, ttl).unwrap();
        };
        branch("app/a-branch", None);
        branch("app/a-preview", Some(3_600));
        // An existing tenant prefix that was overwritten by a preview still has its file name.
        branch_sqlite_prefix_with_store_ttl(store(), "app/t0", "app/t3", None, true, None, None, true, Some(3_600))
            .unwrap();
        f.store.insert("app/nested/main/ltx/0000000000000001.ltx", vec![1; 100]);
        f.store.insert("app/Not_A_Tenant/ltx/0000000000000001.ltx", vec![1; 100]);
        shred_prefix_with_store(store(), "app/t2").unwrap();

        let report = Fixture::start(&mut f.pool("b"));
        assert_eq!(report.restored, ["t0", "t1"], "{report:?}");
        assert!(report.failed.is_empty(), "{report:?}");
        let skipped: Vec<&str> = report.skipped.iter().map(|s| s.0.as_str()).collect();
        assert_eq!(skipped, ["a-branch", "a-preview", "nested", "t3"]);
        assert_eq!(report.found, 2);
        assert_eq!(f.files("b"), ["t0.sqlite3", "t1.sqlite3"]);

        // A branch of a small tenant has no mark in S3. It could just as well be a tenant that an
        // older version uploaded, so it is not guessed, and not passed over silently either.
        branch_sqlite_prefix_with_store_ttl(store(), "app/t1", "app/unmarked", None, false, None, None, true, None)
            .unwrap();
        let report = Fixture::start(&mut f.pool("c"));
        assert_eq!((report.restored.len(), &report.not_held[..]), (2, &["unmarked".to_string()][..]));
        let mut config = f.config("d");
        config.tenant_layout = Some("skip".into());
        let report = Fixture::start(&mut f.pool_with(config));
        assert_eq!((report.restored.len(), report.failed.len()), (2, 0), "{report:?}");
        assert!(report.skipped.iter().any(|s| s.0 == "unmarked"));
    }

    #[test]
    fn a_database_the_app_creates_during_the_restore_is_never_replaced_nor_uploaded() {
        let f = Fixture::new(2);
        let target = f.dir("b").join("t0.sqlite3");
        // While t0 is being downloaded, something removes the directory and creates a database there.
        let t = target.clone();
        let app: Arc<Mutex<Option<Connection>>> = Arc::default();
        let app_bg = Arc::clone(&app);
        let key = "app/t0/ltx/0000000000000001.ltx".to_string();
        let mut pool = f.pool("b");
        let plan = pool.plan_tenant_restore().unwrap();
        assert!(is_empty_dir(&target));
        *f.store.on_read.lock() = Some((
            key,
            Box::new(move || {
                std::fs::remove_dir(&t).unwrap();
                let c = Connection::open(&t).unwrap();
                c.execute_batch(
                    "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
                     CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t (v) VALUES ('app')",
                )
                .unwrap();
                *app_bg.lock() = Some(c);
            }),
        ));
        let report = pool.restore_tenants(plan);
        // The app is still running, and all it wrote is in its WAL.
        assert!(std::fs::metadata(with_suffix(&target, "-wal")).unwrap().len() > 0);
        assert!(f.files("b").iter().all(|n| !n.contains("orphaned")), "{:?}", f.files("b"));
        drop(app.lock().take());
        assert_eq!(report.restored, ["t1"]);
        assert_eq!(report.failed.len(), 1, "{report:?}");
        assert_eq!(f.rows("b", "t0.sqlite3"), [(1, "app".to_string())]);

        // Not in this process, and not after a restart: S3 has the real one.
        let in_s3 = f.store.objects.lock().keys().filter(|k| k.starts_with("app/t0/ltx/")).count();
        for mut pool in [pool, f.pool("b")] {
            let report = Fixture::start(&mut pool);
            assert!(report.restored.is_empty());
            pool.sync_pass();
            assert!(!pool.is_healthy(0));
            assert_eq!(pool.snapshot().not_restored, ["app/t0"]);
        }
        assert_eq!(f.store.objects.lock().keys().filter(|k| k.starts_with("app/t0/ltx/")).count(), in_s3);
        // Removing the new file restores the old one.
        std::fs::remove_file(&target).unwrap();
        assert_eq!(Fixture::start(&mut f.pool("b")).restored, ["t0"]);
        assert_eq!(f.rows("b", "t0.sqlite3"), f.rows("a", "t0.sqlite3"));
    }

    /// Someone keeps trying to create the file while it is put in place. Whoever wins, nothing is lost.
    #[test]
    fn putting_a_file_in_place_never_loses_the_one_that_got_there_first() {
        let f = Fixture::new(0);
        std::fs::create_dir_all(f.dir("d")).unwrap();
        type Place = fn(&Path, &Path) -> Result<(), VfsError>;
        let without_exchange: Place = |copy, target| {
            let _ = std::fs::remove_dir(target);
            link(copy, target)
        };
        let (mut ours, mut theirs) = (0, 0);
        for round in 0..2_000 {
            let place: Place = if round % 2 == 0 { put_in_place } else { without_exchange };
            let (copy, target) = (f.dir("d").join(".copy"), f.dir("d").join(format!("{round}.sqlite3")));
            std::fs::write(&copy, b"restored").unwrap();
            std::fs::create_dir(&target).unwrap();
            let created = std::thread::scope(|s| {
                let app = s.spawn(|| {
                    // An app that insists: it also removes the empty directory in its way.
                    let _ = std::fs::remove_dir(&target);
                    std::fs::File::create_new(&target)
                        .and_then(|mut f| std::io::Write::write_all(&mut f, b"app"))
                        .is_ok()
                });
                let placed = place(&copy, &target).is_ok();
                let created = app.join().unwrap();
                assert!(placed || created, "round {round}: nobody has it");
                assert!(!(placed && created), "round {round}: one replaced the other");
                created
            });
            let want: &[u8] = if created { b"app" } else { b"restored" };
            assert_eq!(std::fs::read(&target).unwrap(), want, "round {round}");
            if created { theirs += 1 } else { ours += 1 }
            let _ = std::fs::remove_file(&copy);
        }
        assert!(ours > 0, "{ours} {theirs}");
    }

    #[test]
    fn what_an_older_database_left_behind_is_set_aside_not_replayed() {
        let f = Fixture::new(1);
        // The server lost t0.sqlite3 but not its WAL, which has a commit that S3 never got.
        std::fs::create_dir_all(f.dir("b")).unwrap();
        let old = f.dir("a").join("t0.sqlite3");
        let c = Connection::open(&old).unwrap();
        c.execute_batch("PRAGMA wal_autocheckpoint=0; UPDATE t SET v = 'only in the wal'").unwrap();
        std::fs::copy(with_suffix(&old, "-wal"), f.dir("b").join("t0.sqlite3-wal")).unwrap();
        std::fs::write(f.dir("b").join("t0.sqlite3-journal"), b"hot journal").unwrap();
        drop(c);
        // Not a new disk, so it has to be asked for.
        assert!(Fixture::start(&mut f.pool("b")).restored.is_empty());
        let mut config = f.config("b");
        config.restore_tenants = TenantRestore::Always;
        let report = Fixture::start(&mut f.pool_with(config));
        assert_eq!(report.restored, ["t0"], "{report:?}");
        assert_eq!(f.rows("b", "t0.sqlite3"), [(1, "t0".to_string())]);
        let aside = f.files("b").into_iter().filter(|n| n.contains(".orphaned-")).count();
        assert_eq!(aside, 2, "{:?}", f.files("b"));
    }

    #[test]
    fn two_new_hosts_can_restore_at_once_and_only_one_goes_on_writing() {
        let f = Fixture::new(5);
        let pools = std::thread::scope(|s| {
            ["b", "c"]
                .map(|disk| {
                    let f = &f;
                    s.spawn(move || {
                        let mut pool = f.pool(disk);
                        let report = Fixture::start(&mut pool);
                        assert_eq!(report.restored.len(), 5, "{report:?}");
                        pool
                    })
                })
                .map(|t| t.join().unwrap())
        });
        let [mut b, mut c] = pools;
        assert!(b.sync_pass().iter().chain(&c.sync_pass()).all(|r| r.as_ref().unwrap().mode == "noop"));
        f.write("b", "t0.sqlite3", "from b");
        f.write("c", "t0.sqlite3", "from c");
        assert!(b.sync_pass().iter().all(Result::is_ok));
        let fenced = c.sync_pass().into_iter().filter(|r| matches!(r, Err((_, VfsError::Fenced)))).count();
        assert_eq!(fenced, 1);
        // S3 has the commits of the host that wrote first, not a mix.
        Fixture::start(&mut f.pool("d"));
        assert_eq!(f.rows("d", "t0.sqlite3"), f.rows("b", "t0.sqlite3"));
    }

    #[test]
    fn a_full_disk_fails_what_does_not_fit_and_keeps_its_name() {
        let f = Fixture::new(3);
        let store = Arc::clone(&f.store) as Arc<dyn BlockingObjectStore>;
        let config = Arc::new(f.config("b"));
        let plan = plan(&store, &config).unwrap();
        let full = |_: &Path| Some(Space { free: 1 << 20, total: 1 << 30 });
        let report = restore_with(&store, &config, None, plan, full);
        assert_eq!(report.failed.len(), 3, "{report:?}");
        assert!(report.failed[0].1.contains("not enough disk space"), "{report:?}");
        assert!(report.not_held.is_empty(), "the app must not create them either");
        assert_eq!(f.files("b"), ["t0.sqlite3", "t1.sqlite3", "t2.sqlite3"]);
        assert!(f.files("b").iter().all(|n| is_empty_dir(&f.dir("b").join(n))));
        // With space again, the next start restores them.
        assert_eq!(Fixture::start(&mut f.pool("b")).restored.len(), 3);
    }

    #[test]
    fn the_gate_waits_for_running_restores_before_it_calls_the_disk_full() {
        let room_for_one = |_: &Path| Some(Space { free: 150 << 20, total: 1 << 30 });
        let gate = Gate {
            dir: Path::new("/"),
            free_space: room_for_one,
            in_use: Mutex::new((0, 0)),
            freed: Condvar::new(),
        };
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    let _share = gate.enter(80 << 20).expect("one at a time fits");
                    assert_eq!(gate.in_use.lock().1, 80 << 20);
                    std::thread::sleep(Duration::from_millis(2));
                });
            }
        });
        assert!(gate.enter(120 << 20).is_err());
        assert_eq!(*gate.in_use.lock(), (0, 0));
    }

    #[test]
    fn encrypted_tenants_need_their_own_key() {
        let key = EncryptionKey::from_bytes([7; 32]);
        let mut f = Fixture::with_key(2, Some(key.clone()));
        let report = Fixture::start(&mut f.pool("b"));
        assert_eq!(report.restored.len(), 2, "{report:?}");
        assert_eq!(f.rows("b", "t1.sqlite3"), f.rows("a", "t1.sqlite3"));

        f.key = Some(EncryptionKey::from_bytes([8; 32]));
        let report = Fixture::start(&mut f.pool("c"));
        assert_eq!((report.restored.len(), report.failed.len()), (0, 2), "{report:?}");
        assert!(is_empty_dir(&f.dir("c").join("t0.sqlite3")));
    }

    #[test]
    fn s3_that_does_not_answer_stops_a_new_disk_but_not_one_with_tenants() {
        let f = Fixture::new(2);
        f.store.down.store(true, Ordering::SeqCst);
        assert!(f.pool("b").plan_tenant_restore().is_err(), "nobody knows what is missing");
        assert!(f.files("b").is_empty());
        f.pool("a").plan_tenant_restore().unwrap();

        // Something is still to be restored here, and its name is held: the app can go on without it.
        f.store.down.store(false, Ordering::SeqCst);
        let mut pool = f.pool("b");
        drop(pool.plan_tenant_restore().unwrap());
        f.store.down.store(true, Ordering::SeqCst);
        let report = Fixture::start(&mut pool);
        assert_eq!(report.failed.len(), 2, "{report:?}");
        assert!(report.not_held.is_empty(), "{report:?}");
        f.store.down.store(false, Ordering::SeqCst);
        assert_eq!(Fixture::start(&mut f.pool("b")).restored.len(), 2);
    }

    #[test]
    fn restored_tenants_are_not_uploaded_again() {
        let f = Fixture::new(4);
        let mut pool = f.pool("b");
        assert_eq!(Fixture::start(&mut pool).restored.len(), 4);
        // Their file names came from S3, so not even those are sent.
        *f.store.on_read.lock() = Some(("local_file.json".into(), Box::new(|| panic!("sent a file name again"))));
        let modes: Vec<String> = pool.sync_pass().into_iter().map(|r| r.unwrap().mode).collect();
        assert_eq!(modes, ["noop"; 4]);
        let app = Connection::open(f.dir("b").join("t0.sqlite3")).unwrap();
        app.execute("INSERT INTO t (v) VALUES ('more')", []).unwrap();
        assert!(pool.sync_pass().iter().any(|r| r.as_ref().unwrap().mode == "incremental_wal"));
    }

    #[test]
    fn a_tenant_that_was_shredded_and_created_again_is_recorded_again() {
        let f = Fixture::new(1);
        shred_prefix_with_store(Arc::clone(&f.store) as _, "app/t0").unwrap();
        assert!(f.store.objects.lock().is_empty(), "shredding leaves nothing, the file name included");
        std::fs::remove_file(f.dir("a").join("t0.sqlite3")).unwrap();
        let _ = std::fs::remove_file(f.dir("a").join("t0.sqlite3-litebucket-pos.json"));
        f.write("a", "t0.sqlite3", "a new customer");
        f.sync("a");
        assert!(f.store.objects.lock().contains_key("app/t0/local_file.json"));
        assert_eq!(Fixture::start(&mut f.pool("b")).restored, ["t0"]);
    }

    #[test]
    fn a_tenant_that_moves_to_another_file_is_restored_there() {
        let f = Fixture::new(1);
        std::fs::create_dir(f.dir("a").join("t0")).unwrap();
        std::fs::rename(f.dir("a").join("t0.sqlite3"), f.dir("a").join("t0/main.sqlite3")).unwrap();
        f.sync("a");
        Fixture::start(&mut f.pool("b"));
        assert_eq!(f.files("b"), ["t0"]);
        assert_eq!(f.rows("b", "t0/main.sqlite3"), f.rows("a", "t0/main.sqlite3"));
    }

    #[test]
    fn a_new_server_with_an_empty_bucket_is_left_untouched() {
        let f = Fixture::new(0);
        let report = Fixture::start(&mut f.pool("b"));
        assert_eq!(report.found, 0);
        assert!(!f.dir("b").exists());
    }

    /// An older version replicated a tenant that had once been cloned from a branch: no file name, and its
    /// manifest names the branch's parent. Leaving it out would let the app create it empty.
    #[test]
    fn a_clone_of_a_branch_is_not_passed_over_as_a_branch() {
        let f = Fixture::new(1);
        let store = || Arc::clone(&f.store) as Arc<dyn BlockingObjectStore>;
        let compact = |p: &str| S3SqliteDb::open_with_store(store(), S3VfsOptions::new(p)).unwrap().compact_and_gc().unwrap();
        let branch = |from: &str, to: &str| branch_sqlite_prefix_with_store_ttl(store(), from, to, None, false, None, None, true, None).unwrap();
        compact("app/t0");
        assert!(branch("app/t0", "app/shared").virtual_branch);
        let clone = |to: &str| crate::ops::clone_sqlite_prefix_with_store(store(), "app/shared", to, None, None, false, None).unwrap();
        assert!(clone("app/copy").zero_copy);
        let parent = |p: &str| {
            let m: SnapshotManifest = serde_json::from_slice(&f.store.get_object(&format!("{p}/manifest.json")).unwrap().body).unwrap();
            (m.fork_parent_prefix, m.parent_prefixes.len())
        };
        assert_eq!(parent("app/copy"), (Some("app/t0".into()), 0));
        // By now this branch has chunks of its own only.
        assert!(branch("app/t0", "app/detached").virtual_branch);
        let db = S3SqliteDb::open_with_store(store(), S3VfsOptions::new("app/detached")).unwrap();
        db.conn().execute_batch("UPDATE t SET v = 'changed'").unwrap();
        db.compact_and_gc().unwrap();
        drop(db);
        assert_eq!(parent("app/detached"), (Some("app/t0".into()), 0));

        let report = Fixture::start(&mut f.pool("b"));
        assert_eq!((&report.restored[..], &report.not_held[..]), (&["t0".to_string()][..], &["copy".to_string()][..]), "{report:?}");
        let skipped: Vec<&str> = report.skipped.iter().map(|s| s.0.as_str()).collect();
        assert_eq!(skipped, ["detached", "shared"]);
        let mut config = f.config("c");
        config.tenant_layout = Some("{id}.sqlite3".into());
        assert_eq!(Fixture::start(&mut f.pool_with(config)).restored, ["copy", "t0"]);
        assert_eq!(f.rows("c", "copy.sqlite3"), f.rows("a", "t0.sqlite3"));
    }

    /// The way out that the error names has to work for a tenant too.
    #[test]
    fn a_damaged_tenant_is_kept_and_can_be_put_back_by_hand() {
        let f = Fixture::new(2);
        let app = Connection::open(f.dir("a").join("t1.sqlite3")).unwrap();
        app.execute_batch("CREATE TABLE other (v); PRAGMA writable_schema = ON;
            UPDATE sqlite_schema SET rootpage = (SELECT rootpage FROM sqlite_schema WHERE name = 't');").unwrap();
        f.sync("a");
        let store = || Arc::clone(&f.store) as Arc<dyn BlockingObjectStore>;
        let path = f.dir("b").join("t1.sqlite3");
        for start in 1..=3 {
            let report = Fixture::start(&mut f.pool("b"));
            assert_eq!(report.restored.len(), usize::from(start == 1), "{report:?}");
            let [(tenant, why)] = &report.failed[..] else { panic!("{report:?}") };
            assert_eq!(tenant, "t1");
            assert!(why.contains(&format!("litebucket pull --prefix app/t1 --txid 1 -o {}", path.display())), "{why}");
            assert!(!why.contains(".restoring-"), "{why}");
            assert!(report.not_held.is_empty() && path.is_dir());
            assert_eq!(f.files("b"), ["t0.sqlite3", "t1.sqlite3", "t1.sqlite3.damaged"], "start {start}");
        }
        crate::vfs::pull_sqlite_file_with_store_opts(store(), "app/t1", &path, Some(1), None).unwrap();
        let mut pool = f.pool("b");
        let report = Fixture::start(&mut pool);
        assert!(report.failed.is_empty(), "{report:?}");
        for r in pool.sync_pass() {
            r.unwrap();
        }
        // It is replicated again, and the next new server gets the good one.
        drop(pool);
        assert_eq!(Fixture::start(&mut f.pool("c")).restored, ["t0", "t1"]);
        assert_eq!(f.rows("c", "t1.sqlite3"), f.rows("b", "t1.sqlite3"));
    }

    /// Killed right after a finished database has swapped places with the directory that held its name:
    /// then that directory is still there, under our private name.
    #[test]
    fn what_a_killed_restore_left_is_cleaned_up() {
        let f = Fixture::new(2);
        assert_eq!(Fixture::start(&mut f.pool("b")).restored.len(), 2);
        let dir = f.dir("b");
        let config = f.config("b");
        let state_file = state_path(&dir, &config);
        let mut state = LocalState::load(&state_file, f.store.as_ref(), &config);
        state.to_restore = ["t0".to_string(), "t1".to_string()].into();
        state.save(&state_file).unwrap();
        std::fs::create_dir(dir.join(".t1.restoring-1")).unwrap();
        std::fs::write(dir.join(".t0.restoring-2"), "half").unwrap();
        let report = Fixture::start(&mut f.pool("b"));
        assert!(report.failed.is_empty(), "{report:?}");
        assert_eq!(f.files("b"), ["t0.sqlite3", "t1.sqlite3"]);
    }

    /// `pull` replaces the empty directory that holds a name, and nothing else.
    #[test]
    fn pull_never_replaces_a_directory_with_something_in_it() {
        let f = Fixture::new(1);
        let path = f.dir("b").join("t0.sqlite3");
        std::fs::create_dir_all(path.join("sub")).unwrap();
        crate::vfs::pull_sqlite_file_with_store_opts(Arc::clone(&f.store) as _, "app/t0", &path, None, None).unwrap_err();
        assert!(path.join("sub").is_dir());
        std::fs::remove_dir(path.join("sub")).unwrap();
        crate::vfs::pull_sqlite_file_with_store_opts(Arc::clone(&f.store) as _, "app/t0", &path, None, None).unwrap();
        assert_eq!(f.rows("b", "t0.sqlite3"), f.rows("a", "t0.sqlite3"));
    }
}
