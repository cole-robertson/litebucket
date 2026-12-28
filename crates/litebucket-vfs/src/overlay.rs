//! Pinned base + private page delta. Both SQLite handles use the existing VFS lock,
//! journal, spill, stale-pager and xSync paths. Neither owns a writable S3 client.
use super::*;
use crate::disk_cache::{ensure_private_dir, open_private_file};
use crate::{OverlayHeader, OverlayStore, overlay_store_identity, overlay_target_identity};
use litebucket_cas::{ListedObject, ObjectData, S3Metrics};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, Write};

#[path = "overlay/image.rs"]
mod image;
#[path = "overlay/publish.rs"]
pub(crate) mod publish;

#[derive(Default, Clone, Debug)]
pub struct OverlayOptions {
    pub source: String,
    pub txid: Option<u64>,
    pub at: Option<String>,
    pub metadata: BTreeMap<String, String>,
}

fn invalid(reason: impl ToString) -> VfsError {
    VfsError::S3(S3Error::Config(format!("overlay: {}", reason.to_string())))
}

pub(crate) fn key() -> Result<Option<EncryptionKey>, VfsError> {
    let k = EncryptionKey::from_env().map_err(invalid)?;
    if let (Some(k), Some(tenant)) = (&k, env_non_empty("LITEBUCKET_TENANT_KEY_ID")) {
        return Ok(Some(k.derive_for_tenant(&tenant).map_err(invalid)?));
    }
    Ok(k)
}

fn cache_dir() -> Result<PathBuf, VfsError> {
    let dir = env_non_empty("LITEBUCKET_DISK_CACHE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(crate::default_disk_cache_dir)
        .join("overlay");
    ensure_private_dir(&dir).map_err(invalid)?;
    Ok(dir)
}

// 404s must never create a bucket. Close/drain must never refresh a hot-list or lease.
struct ReadOnly(Option<Arc<dyn BlockingObjectStore>>);
impl ReadOnly {
    fn backend(&self) -> Result<&dyn BlockingObjectStore, S3Error> {
        self.0.as_deref().ok_or_else(Self::denied)
    }
    fn denied() -> S3Error {
        S3Error::Config("read-only overlay base".into())
    }
}
impl BlockingObjectStore for ReadOnly {
    fn get_object(&self, k: &str) -> Result<ObjectData, S3Error> {
        self.backend()?.get_object(k)
    }
    fn get_range(&self, k: &str, s: u64, e: u64) -> Result<bytes::Bytes, S3Error> {
        self.backend()?.get_range(k, s, e)
    }
    fn list_prefix(&self, k: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.backend()?.list_prefix(k)
    }
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Err(Self::denied())
    }
    fn put_object(&self, _: &str, _: Vec<u8>) -> Result<String, S3Error> {
        Err(Self::denied())
    }
    fn put_if_none_match(&self, _: &str, _: Vec<u8>) -> Result<String, S3Error> {
        Err(Self::denied())
    }
    fn put_if_match(&self, _: &str, _: Vec<u8>, _: &str) -> Result<String, S3Error> {
        Err(Self::denied())
    }
    fn delete_object(&self, _: &str) -> Result<(), S3Error> {
        Err(Self::denied())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.0
            .as_ref()
            .map_or_else(|| S3Metrics::default().snapshot(), |s| s.metrics_snapshot())
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        self.0.as_ref().is_some_and(|s| s.supports_parallel_io())
    }
    fn bucket_scope(&self) -> Option<String> {
        self.0.as_ref()?.bucket_scope()
    }
}

pub(super) enum LocalLayer {
    Image(image::Image),
    Delta {
        store: Box<OverlayStore>,
        base: Arc<Mutex<DbInner>>,
    },
}

impl LocalLayer {
    pub(super) fn read(&mut self, pgno: u32) -> Result<Vec<u8>, VfsError> {
        if pgno == 0 {
            return Err(invalid("page zero"));
        }
        match self {
            Self::Image(i) => i.read(pgno),
            Self::Delta { store, .. } if pgno > store.db_size_pages() => Ok(vec![0; 4096]),
            Self::Delta { store, base } => match store.read_page(pgno).map_err(invalid)? {
                Some(page) => Ok(page),
                None => {
                    let mut b = base.lock();
                    if pgno > b.commit_pages {
                        return Ok(vec![0; DEFAULT_PAGE_SIZE]);
                    }
                    b.read_page_for(pgno, false)
                }
            },
        }
    }
}

impl DbInner {
    fn overlay_store(&self) -> &OverlayStore {
        match self.local.as_ref() {
            Some(LocalLayer::Delta { store, .. }) => store,
            _ => unreachable!("overlay handle invariant"),
        }
    }
    pub(super) fn commit_local(&mut self, cc: Option<u32>) -> Result<(), VfsError> {
        let count = self.effective_pages_for(true);
        let result = match self.local.as_mut().unwrap() {
            LocalLayer::Delta { store, .. } => store
                .commit_dirty(count, &mut self.dirty_pages)
                .map_err(invalid),
            LocalLayer::Image(image) => image.publish(count, &mut self.dirty_pages),
        };
        self.dirty_pages.clear();
        self.pending_truncate_pages = None;
        if let Err(e) = result {
            self.failed_sync_in_txn = true;
            self.fenced = true;
            set_last_vfs_error(e.to_string());
            return Err(e);
        }
        self.commit_pages = count;
        self.last_committed_change_counter = cc.or(self.last_committed_change_counter);
        self.commits += 1;
        self.writer_base_commits = Some(self.commits);
        self.sync_fast_read();
        Ok(())
    }
}

fn connection(inner: Arc<Mutex<DbInner>>, ro: bool) -> Result<Connection, VfsError> {
    ensure_vfs_registered();
    let name = format!("lbo-{}", uuid::Uuid::new_v4());
    registry()
        .write()
        .insert(name.clone(), S3DbState::from_inner(inner));
    let flags = if ro {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    } else {
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
    };
    let result = Connection::open_with_flags_and_vfs(&name, flags, VFS_NAME);
    registry().write().remove(&name);
    let conn = result?;
    conn.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON")?;
    Ok(conn)
}

pub struct OverlaySession {
    conn: Connection,
    base_conn: Connection,
    state: S3DbState,
    base: Arc<Mutex<DbInner>>,
    url: String,
}

fn local_state(prefix: &str, key: Option<EncryptionKey>) -> Result<DbInner, VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.hotlist = false;
    opts.encryption_key = key;
    DbInner::configured(Arc::new(ReadOnly(None)), &opts)
}

fn prefix_of(source: &str) -> Result<&str, VfsError> {
    if let Some(p) = source.strip_prefix("litebucket://") {
        if crate::parse_litebucket_url(source)
            .is_none_or(|(prefix, args)| prefix != p || !args.is_empty())
        {
            return Err(invalid(
                "expected a canonical litebucket://prefix without parameters",
            ));
        }
        Ok(p)
    } else {
        Ok("local")
    }
}

fn timestamp(at: &str) -> Result<i64, VfsError> {
    crate::parse_pitr_timestamp(at, Utc::now().timestamp_millis()).map_err(invalid)
}
fn remote_base(
    opts: &mut OverlayOptions,
    backend: Option<Arc<dyn BlockingObjectStore>>,
    k: Option<EncryptionKey>,
    existing: Option<&OverlayHeader>,
) -> Result<(DbInner, String, u64), VfsError> {
    let prefix = prefix_of(&opts.source)?;
    let backend = match backend {
        Some(s) => s,
        None => Arc::new(BlockingS3Client::new(S3Config::from_env()?)?),
    };
    let identity = overlay_store_identity(backend.as_ref())?;
    if let Some(h) = existing
        && h.metadata.get("target_identity") != Some(&identity)
    {
        return Err(invalid("wrong source bucket or endpoint"));
    }
    opts.metadata
        .insert("target_identity".into(), identity.clone());
    let ro: Arc<dyn BlockingObjectStore> = Arc::new(ReadOnly(Some(backend)));
    let pin = match &opts.at {
        Some(at) => Some(
            crate::resolve_txid_at_timestamp_with_store(ro.clone(), prefix, timestamp(at)?)?
                .ok_or_else(|| invalid("no retained transaction at timestamp"))?
                .txid,
        ),
        None => opts.txid,
    };
    let mut config = S3VfsOptions::new(prefix);
    config.pin_txid = Some(pin.unwrap_or(u64::MAX));
    config.hotlist = false;
    config.encryption_key = k;
    let mut b = DbInner::configured(ro, &config)?;
    b.load_initial_index()?;
    if b.current_txid == 0
        || pin.is_some_and(|t| t != b.current_txid)
        || b.page_size != 4096
        || b.commit_pages == 0
    {
        return Err(invalid("exact 4 KiB base unavailable at requested txid"));
    }
    b.pin_txid = Some(b.current_txid);
    let bytes = env_parse::<usize>("LITEBUCKET_DISK_CACHE_MB")
        .unwrap_or(512)
        .saturating_mul(1024 * 1024);
    if bytes > 0 {
        b.disk_cache = Some(Arc::new(Mutex::new(
            DiskPageCache::for_overlays(&cache_dir()?, b.encryption_key.is_some(), bytes)
                .map_err(invalid)?,
        )));
        b.seed_l2_and_collect_skip_pages();
    }
    let checksum = b.pinned_checksum()?;
    let stamp = hex::encode(Sha256::digest(format!(
        "{identity}\0{prefix}\0{}\0{}\0{checksum}",
        b.current_txid, b.commit_pages
    )));
    Ok((b, stamp, checksum))
}

enum Request {
    Create(OverlayOptions),
    Open(Box<OverlayStore>),
}

struct Mounted {
    state: S3DbState,
    base: Arc<Mutex<DbInner>>,
    url: String,
}

impl Mounted {
    fn new(
        path: &Path,
        request: Request,
        backend: Option<Arc<dyn BlockingObjectStore>>,
        k: Option<EncryptionKey>,
    ) -> Result<Self, VfsError> {
        let (existing, create) = match request {
            Request::Create(opts) => (None, Some(opts)),
            Request::Open(store) => (Some(store), None),
        };
        let mut opts = create.unwrap_or_else(|| {
            let h = existing.as_ref().unwrap().header();
            OverlayOptions {
                source: h.source.clone(),
                txid: Some(h.base_txid),
                metadata: h.metadata.clone(),
                at: None,
            }
        });
        if opts.at.is_some() && opts.txid.is_some() {
            return Err(invalid("choose --at or --txid"));
        }
        if let Some(at) = &opts.at {
            opts.metadata.insert("repro_at".into(), at.clone());
        }
        let old = existing.as_deref().map(OverlayStore::header);
        let (b, base_identity, base_db_checksum) = if opts.source.starts_with("litebucket://") {
            remote_base(&mut opts, backend, k.clone(), old)?
        } else {
            image::local_base(&mut opts, k.clone(), old)?
        };
        let h = OverlayHeader {
            source: opts.source,
            base_txid: b.current_txid,
            base_identity,
            base_db_checksum,
            page_size: 4096,
            db_size_pages: b.commit_pages,
            metadata: opts.metadata,
        };
        let url = OverlaySession::url_for(path, &h)?;
        let store = if let Some(store) = existing {
            let old = store.header();
            if old.base_identity != h.base_identity
                || old.base_db_checksum != h.base_db_checksum
                || old.db_size_pages != h.db_size_pages
                || old.page_size != 4096
                || old.base_txid != h.base_txid
            {
                return Err(invalid("pinned base mismatch"));
            }
            *store
        } else {
            OverlayStore::create(path, h.clone(), k.clone()).map_err(invalid)?
        };
        let base = Arc::new(Mutex::new(b));
        let mut w = local_state(prefix_of(&h.source)?, k)?;
        w.current_txid = h.base_txid;
        w.commit_pages = store.db_size_pages();
        w.local = Some(LocalLayer::Delta {
            store: Box::new(store),
            base: base.clone(),
        });
        let state = S3DbState::from_inner(Arc::new(Mutex::new(w)));
        Ok(Self { state, base, url })
    }

    fn connect(self) -> Result<OverlaySession, VfsError> {
        Ok(OverlaySession {
            conn: connection(self.state.inner.clone(), false)?,
            base_conn: connection(self.base.clone(), true)?,
            state: self.state,
            base: self.base,
            url: self.url,
        })
    }
}

impl OverlaySession {
    pub fn create(path: impl AsRef<Path>, opts: OverlayOptions) -> Result<Self, VfsError> {
        Mounted::new(path.as_ref(), Request::Create(opts), None, key()?)?.connect()
    }
    pub fn open(path: impl AsRef<Path>) -> Result<Self, VfsError> {
        Self::open_locked(path.as_ref(), None, key()?)
    }
    pub fn create_with_store(
        path: impl AsRef<Path>,
        opts: OverlayOptions,
        backend: Arc<dyn BlockingObjectStore>,
        key: Option<EncryptionKey>,
    ) -> Result<Self, VfsError> {
        Mounted::new(path.as_ref(), Request::Create(opts), Some(backend), key)?.connect()
    }
    pub fn open_with_store(
        path: impl AsRef<Path>,
        backend: Arc<dyn BlockingObjectStore>,
        key: Option<EncryptionKey>,
    ) -> Result<Self, VfsError> {
        Self::open_locked(path.as_ref(), Some(backend), key)
    }
    fn open_locked(
        path: &Path,
        backend: Option<Arc<dyn BlockingObjectStore>>,
        key: Option<EncryptionKey>,
    ) -> Result<Self, VfsError> {
        let store = OverlayStore::open(path, key.clone()).map_err(invalid)?;
        Mounted::new(path, Request::Open(Box::new(store)), backend, key)?.connect()
    }
    pub fn store(path: impl AsRef<Path>) -> Result<OverlayStore, VfsError> {
        OverlayStore::open(path, key()?).map_err(invalid)
    }
    pub fn url_for(path: &Path, h: &OverlayHeader) -> Result<String, VfsError> {
        let p = std::path::absolute(path).map_err(invalid)?;
        let raw = p.to_str().ok_or_else(|| invalid("non-UTF8 path"))?;
        if raw.contains(['&', '?', '#', ';', '%', '\\'])
            || raw.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(invalid("unsafe overlay URL path"));
        }
        Ok(format!(
            "litebucket://{}?overlay={raw}",
            prefix_of(&h.source)?
        ))
    }
    pub fn url(&self) -> String {
        self.url.clone()
    }
    pub fn conn(&self) -> &Connection {
        &self.conn
    }
    pub fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }
    pub fn base_conn(&self) -> &Connection {
        &self.base_conn
    }
    pub fn header(&self) -> OverlayHeader {
        self.state.inner.lock().overlay_store().header().clone()
    }
    pub fn dirty_pages(&self) -> BTreeSet<u32> {
        self.state.inner.lock().overlay_store().modified_pages()
    }
    pub fn db_size_pages(&self) -> u32 {
        self.state.inner.lock().commit_pages
    }
    pub fn stats(&self) -> VfsStats {
        let w = self.state.inner.lock();
        let mut stats = stats_from_inner(&self.base.lock());
        stats.commits = w.commits;
        stats.overlay_pages = w.overlay_store().dirty_pages().len();
        stats.dirty_spill_events = w.dirty_pages.spill_events();
        stats
    }
    pub fn read_page(&self, pgno: u32, base: bool) -> Result<Vec<u8>, VfsError> {
        let mut db = if base {
            self.base.lock()
        } else {
            self.state.inner.lock()
        };
        if pgno == 0 || pgno > db.commit_pages {
            return Err(invalid("page out of range"));
        }
        db.read_page_for(pgno, false)
    }
    pub fn materialize(&self, path: &Path) -> Result<(), VfsError> {
        if !self.conn.is_autocommit() {
            return Err(invalid("open transaction"));
        }
        let tmp = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
        let mut file = open_private_file(&tmp, false, true).map_err(invalid)?;
        let result = (|| {
            for pg in 1..=self.db_size_pages() {
                file.write_all(&self.read_page(pg, false)?)
                    .map_err(invalid)?;
            }
            file.sync_all().map_err(invalid)?;
            fs::hard_link(&tmp, path).map_err(invalid)?;
            sync_dir(path)
        })();
        let _ = fs::remove_file(tmp);
        result
    }
}

fn sync_dir(path: &Path) -> Result<(), VfsError> {
    #[cfg(unix)]
    File::open(
        std::path::absolute(path)
            .map_err(invalid)?
            .parent()
            .ok_or_else(|| invalid("no parent"))?,
    )
    .and_then(|f| f.sync_all())
    .map_err(invalid)?;
    Ok(())
}
impl OverlaySession {
    pub fn open_url(url: &str) -> Result<Self, VfsError> {
        let (prefix, pairs) =
            crate::parse_litebucket_url(url).ok_or_else(|| invalid("invalid LiteBucket URL"))?;
        let mut params = HashMap::new();
        for (name, value) in pairs {
            if params.insert(name, value).is_some() {
                return Err(invalid("duplicate URL parameter"));
            }
        }
        from_params(&prefix, &params, key()?)?.connect()
    }
}
type CreateOverlay = fn(&Path, &OverlayOptions) -> Result<(), String>;

/// Set by a library that is loaded into an app: creates an overlay on a local file in another
/// process. Opening and closing the app's database in the app's own would drop the app's locks.
pub static CREATE_ELSEWHERE: OnceLock<CreateOverlay> = OnceLock::new();

fn from_params(
    prefix: &str,
    p: &HashMap<String, String>,
    key: Option<EncryptionKey>,
) -> Result<Mounted, VfsError> {
    let path = Path::new(
        p.get("overlay")
            .ok_or_else(|| invalid("missing overlay path"))?,
    );
    if !path.is_absolute()
        || p.contains_key("bucket")
        || p.contains_key("endpoint")
        || p.contains_key("tenant_key_id")
    {
        return Err(invalid(
            "absolute overlay path and environment-only storage credentials required",
        ));
    }
    if p.keys().any(|key| {
        key.to_ascii_lowercase().starts_with("overlay")
            && !matches!(key.as_str(), "overlay" | "overlay_create")
    }) || ["nolock", "immutable"]
        .iter()
        .any(|key| p.get(*key).is_some_and(|v| is_truthy_flag(v)))
    {
        return Err(invalid("unsupported overlay URI option"));
    }
    let txid = p
        .get("txid")
        .or_else(|| p.get("pin_txid"))
        .map(|s| s.parse::<u64>())
        .transpose()
        .map_err(invalid)?;
    let at = p.get("at").cloned();
    if p.contains_key("txid") && p.contains_key("pin_txid") || txid.is_some() && at.is_some() {
        return Err(invalid("ambiguous base pin"));
    }
    let mut base = p.get("base").cloned();
    if p.get("overlay_create").is_some_and(|v| is_truthy_flag(v))
        && !path.try_exists().map_err(invalid)?
    {
        let source = match p.get("base") {
            Some(file) if prefix == "local" && Path::new(file).is_absolute() => file.clone(),
            Some(_) => return Err(invalid("expected local?base=/absolute/path")),
            None => format!("litebucket://{prefix}"),
        };
        let options = OverlayOptions {
            source,
            txid,
            at: at.clone(),
            ..Default::default()
        };
        let (Some(file), Some(create)) = (&mut base, CREATE_ELSEWHERE.get()) else {
            return Mounted::new(path, Request::Create(options), None, key);
        };
        create(path, &options).map_err(invalid)?;
        // As the overlay names it.
        *file = fs::canonicalize(&*file).map_err(invalid)?.display().to_string();
    }
    let store = OverlayStore::open(path, key.clone()).map_err(invalid)?;
    let h = store.header();
    if prefix_of(&h.source)? != prefix
        || txid.is_some_and(|t| t != h.base_txid)
        || at
            .as_ref()
            .is_some_and(|a| h.metadata.get("repro_at") != Some(a))
        || base.is_some_and(|v| v != h.source)
    {
        return Err(invalid("URI does not match pinned base"));
    }
    Mounted::new(path, Request::Open(Box::new(store)), None, key)
}

/// An overlay is its file, whatever else the address says about it.
pub(super) fn which_file(path: &str, p: &HashMap<String, String>) -> Result<String, VfsError> {
    let prefix = resolve_dynamic_prefix_from(path.trim_start_matches("litebucket://"), p, |_| None)?;
    let file = Path::new(p.get("overlay").ok_or_else(|| invalid("missing overlay path"))?);
    // The file may not be there yet, but its folder is.
    let folder = file.parent().and_then(|folder| folder.canonicalize().ok());
    let file = folder.zip(file.file_name()).map_or(file.into(), |(folder, name)| folder.join(name));
    Ok(format!("{prefix}\0{}", file.display()))
}

pub(super) fn uri_state(path: &str, p: &HashMap<String, String>) -> Result<S3DbState, VfsError> {
    let prefix =
        resolve_dynamic_prefix_from(path.trim_start_matches("litebucket://"), p, |_| None)?;
    let file = p
        .get("overlay")
        .ok_or_else(|| invalid("missing overlay path"))?;
    type Handles = HashMap<String, Weak<Mutex<DbInner>>>;
    static POOL: PerProcess<Mutex<Handles>> = PerProcess::new();
    let key = key()?;
    let scope = key.as_ref().map(EncryptionKey::overlay_cache_scope);
    let mut pool = POOL.get_or_init(Default::default).lock();
    pool.retain(|_, v| v.strong_count() > 0);
    let id = format!(
        "{prefix}\0{file}\0{scope:?}\0{:?}",
        p.iter().collect::<BTreeMap<_, _>>()
    );
    if let Some(db) = pool.get(&id).and_then(Weak::upgrade) {
        return Ok(S3DbState::from_inner(db));
    }
    let session = from_params(&prefix, p, key)?;
    pool.insert(id, Arc::downgrade(&session.state.inner));
    Ok(session.state)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_wal_and_uri() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("live.db");
        let live = open_local_sqlite(&path).unwrap();
        live.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(id INTEGER PRIMARY KEY, n TEXT); INSERT INTO t VALUES(1,'old')").unwrap();
        let delta = dir.join("trial.lbo");
        let session = OverlaySession::create(
            &delta,
            OverlayOptions {
                source: path.display().to_string(),
                ..Default::default()
            },
        )
        .unwrap();
        let value = |conn: &Connection| {
            conn.query_row("SELECT n FROM t", [], |r| r.get::<_, String>(0))
                .unwrap()
        };
        assert_eq!(value(session.base_conn()), "old");
        live.execute_batch("UPDATE t SET n='live'").unwrap();
        session
            .conn()
            .execute_batch("UPDATE t SET n='trial'; BEGIN; UPDATE t SET n='x'; ROLLBACK")
            .unwrap();
        assert_eq!(value(session.conn()), "trial");
        assert_eq!(value(session.base_conn()), "old");
        drop(session);
        let uri = format!("file:local?vfs=litebucket&overlay={}", delta.display());
        let a = Connection::open(&uri).unwrap();
        let b = Connection::open(&uri).unwrap();
        assert_eq!(value(&a), "trial");
        b.execute_batch("UPDATE t SET n='again'").unwrap();
        assert_eq!(value(&a), "again");
        assert_eq!(value(&live), "live");
        drop((a, b));
        let s = OverlaySession::open(&delta).unwrap();
        s.materialize(&dir.join("out.db")).unwrap();
        assert_eq!(
            value(&open_local_sqlite_ro(&dir.join("out.db")).unwrap()),
            "again"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn create_by_uri_reuses_one_local_image_and_rejects_ambiguous_settings() {
        ensure_vfs_registered();
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("source.db");
        open_local_sqlite(&path).unwrap().execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO t VALUES(1, 'base')"
        ).unwrap();
        let make = |n| {
            format!(
                "file:local?vfs=litebucket&overlay={}/{}.lbo&base={}&overlay_create=1",
                dir.display(),
                n,
                path.display()
            )
        };
        let a = Connection::open(make(1)).unwrap();
        assert!(a.execute_batch("PRAGMA synchronous=OFF").is_err());
        assert!(a.execute_batch("PRAGMA journal_mode=OFF").is_err());
        a.execute_batch("UPDATE t SET value='first'").unwrap();
        let b = Connection::open(make(2)).unwrap();
        let query = |c: &Connection| {
            c.query_row("SELECT value FROM t", [], |row| row.get::<_, String>(0))
                .unwrap()
        };
        assert_eq!(query(&b), "base");
        b.execute_batch("UPDATE t SET value='second'").unwrap();
        assert_eq!(query(&a), "first");
        drop((a, b));
        let id = |n| {
            OverlaySession::store(dir.join(format!("{n}.lbo")))
                .unwrap()
                .header()
                .base_identity
                .clone()
        };
        assert_eq!(id(1), id(2));
        assert_eq!(query(&Connection::open(make(2)).unwrap()), "second");
        // Nor a WAL, which would only be in memory.
        let c = Connection::open(make(2)).unwrap();
        c.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; UPDATE t SET value='third'").unwrap();
        drop(c);
        assert_eq!(query(&Connection::open(make(2)).unwrap()), "third");
        assert_eq!(query(&open_local_sqlite_ro(&path).unwrap()), "base");
        for suffix in [
            "&overlay=/bad",
            "&txid=123&at=-1m",
            "&immutable=1",
            "&endpoint=other",
        ] {
            assert!(Connection::open(format!("{}{suffix}", make(1))).is_err());
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn encrypted_shared_cache_verifies_slots_across_independent_handles() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let open = || DiskPageCache::for_overlays(&dir, true, 4096).unwrap();
        let (mut a, mut b) = (open(), open());
        let key = EncryptionKey::generate_random();
        let other = EncryptionKey::generate_random();
        let page = vec![0x55; 4096];
        a.insert_with_key("bucket:chunk", 123, &page, Some(&key));
        assert_eq!(
            b.get_with_key("bucket:chunk", 123, Some(&key)),
            Some(page.clone())
        );
        assert_eq!(b.get_with_key("bucket:chunk", 123, Some(&other)), None);
        // Force an eviction in a one-slot ring and a torn replacement.
        b.insert_with_key("other:chunk", 123, &page, Some(&other));
        assert_eq!(a.get_with_key("bucket:chunk", 123, Some(&key)), None);
        let file = fs::read_dir(&dir).unwrap().next().unwrap().unwrap().path();
        assert!(
            !fs::read(&file)
                .unwrap()
                .windows(32)
                .any(|w| w == &page[..32])
        );
        fs::OpenOptions::new()
            .write(true)
            .open(file)
            .unwrap()
            .set_len(128)
            .unwrap();
        assert_eq!(a.get_with_key("other:chunk", 123, Some(&other)), None);
        drop((a, b));
        fs::remove_dir_all(dir).unwrap();
    }
}
