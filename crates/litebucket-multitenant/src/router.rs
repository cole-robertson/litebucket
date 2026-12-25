use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use rusqlite::Connection;
use litebucket_cas::{BlockingS3Client, S3Config, S3Error};
use serde::Serialize;
use litebucket_vfs::{EncryptionKey, S3SqliteDb, S3VfsOptions, VfsError, sanitize_tenant_id};
use tracing::debug;

#[derive(Debug, Clone, Serialize)]
pub struct RouterStats {
    pub node_id: String,
    pub open_tenants: usize,
    pub max_open_tenants: usize,
    pub tenant_evictions: u64,
    pub total_writes: u64,
    pub total_reads: u64,
    pub total_412_retries_recovered: u64,
}

struct PoolInner {
    handles: HashMap<String, (Arc<Mutex<S3SqliteDb>>, u64)>,
    lru: VecDeque<(String, u64)>,
    tick: u64,
    evictions: u64,
}

/// Multi-tenant SQLite-on-S3 router with bounded LRU handle caching and automatic
/// optimistic `If-None-Match` (`412`) catch-up & retry across stateless ephemeral nodes.
pub struct TenantDbRouter {
    node_id: String,
    s3_cfg: S3Config,
    root_prefix: String,
    max_open_tenants: usize,
    cache_pages_per_tenant: usize,
    pool: Mutex<PoolInner>,
    total_writes: AtomicU64,
    total_reads: AtomicU64,
    retries_recovered: AtomicU64,
}

impl TenantDbRouter {
    pub fn new(
        node_id: impl Into<String>,
        s3_cfg: S3Config,
        root_prefix: impl Into<String>,
        max_open_tenants: usize,
        cache_pages_per_tenant: usize,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            s3_cfg,
            root_prefix: root_prefix.into(),
            max_open_tenants: max_open_tenants.max(2),
            cache_pages_per_tenant: cache_pages_per_tenant.max(32),
            pool: Mutex::new(PoolInner {
                handles: HashMap::new(),
                lru: VecDeque::new(),
                tick: 0,
                evictions: 0,
            }),
            total_writes: AtomicU64::new(0),
            total_reads: AtomicU64::new(0),
            retries_recovered: AtomicU64::new(0),
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn stats(&self) -> RouterStats {
        let g = self.pool.lock();
        RouterStats {
            node_id: self.node_id.clone(),
            open_tenants: g.handles.len(),
            max_open_tenants: self.max_open_tenants,
            tenant_evictions: g.evictions,
            total_writes: self.total_writes.load(Ordering::Relaxed),
            total_reads: self.total_reads.load(Ordering::Relaxed),
            total_412_retries_recovered: self.retries_recovered.load(Ordering::Relaxed),
        }
    }

    fn tenant_prefix(&self, tenant: &str) -> String {
        format!("{}/tenants/{}", self.root_prefix.trim_end_matches('/'), tenant)
    }

    /// The tenant's handle, and whether this call opened it: then it has read the bucket just now and
    /// needs no catch-up.
    fn get_or_open(&self, tenant: &str) -> Result<(Arc<Mutex<S3SqliteDb>>, bool), VfsError> {
        let clean = sanitize_tenant_id(tenant).map_err(|e| VfsError::S3(S3Error::Config(e)))?;
        let tenant = clean.as_str();
        {
            let mut g = self.pool.lock();
            if g.handles.contains_key(tenant) {
                g.tick += 1;
                let t = g.tick;
                let h = {
                    let (handle, stamp) = g.handles.get_mut(tenant).unwrap();
                    *stamp = t;
                    Arc::clone(handle)
                };
                g.lru.push_back((tenant.to_string(), t));
                return Ok((h, false));
            }
        }

        // Open outside pool lock so opening tenant A never blocks tenant B!
        // (Opening creates the bucket if it doesn't exist.)
        let s3 = BlockingS3Client::new(self.s3_cfg.clone())?;
        let mut opts = S3VfsOptions::new(self.tenant_prefix(tenant));
        opts.cache_pages = self.cache_pages_per_tenant;
        opts.encryption_key =
            EncryptionKey::from_env().map_err(|e| VfsError::S3(S3Error::Config(e)))?;
        opts.tenant_key_id = Some(clean.clone());
        let db = S3SqliteDb::open_with_client(s3, opts)?;
        let handle = Arc::new(Mutex::new(db));

        let mut g = self.pool.lock();
        // Check if another concurrent request opened it while we were connecting
        if g.handles.contains_key(tenant) {
            g.tick += 1;
            let t = g.tick;
            let h = {
                let (existing, stamp) = g.handles.get_mut(tenant).unwrap();
                *stamp = t;
                Arc::clone(existing)
            };
            g.lru.push_back((tenant.to_string(), t));
            return Ok((h, false));
        }
        g.tick += 1;
        let t = g.tick;
        g.handles.insert(tenant.to_string(), (Arc::clone(&handle), t));
        g.lru.push_back((tenant.to_string(), t));

        while g.handles.len() > self.max_open_tenants {
            if let Some((cand, cand_stamp)) = g.lru.pop_front() {
                if let Some((_, cur_stamp)) = g.handles.get(&cand)
                    && *cur_stamp == cand_stamp
                {
                    g.handles.remove(&cand);
                    g.evictions += 1;
                    debug!(tenant = %cand, "evicted idle tenant DB handle from ephemeral LRU");
                }
            } else {
                break;
            }
        }
        Ok((handle, true))
    }

    /// Execute a read against a tenant's DB (catching up from S3 so cross-node writes are immediately visible).
    pub async fn read<T, F>(self: &Arc<Self>, tenant: String, f: F) -> Result<(T, u64), VfsError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, rusqlite::Error> + Send + 'static,
    {
        let router = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let (handle, just_opened) = router.get_or_open(&tenant)?;
            let mut db = handle.lock();
            if !just_opened {
                db.catch_up()?;
            }
            ensure_schema(&mut db)?;
            let out = f(db.conn())?;
            let txid = db.current_txid();
            router.total_reads.fetch_add(1, Ordering::Relaxed);
            Ok((out, txid))
        })
        .await
        .expect("blocking task panicked")
    }

    /// Execute an atomic write against a tenant's DB with automatic `412 Precondition Failed`
    /// catch-up & retry (safe for concurrent Web Nodes + independent Flex Workers on the same tenant!).
    pub async fn write<T, F>(self: &Arc<Self>, tenant: String, f: F) -> Result<(T, u64, u64), VfsError>
    where
        T: Send + 'static,
        F: FnMut(&Connection) -> Result<T, rusqlite::Error> + Send + 'static,
    {
        let router = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let (handle, just_opened) = router.get_or_open(&tenant)?;
            let mut db = handle.lock();
            let fenced_before = db.stats().fenced_events;
            if !just_opened {
                db.catch_up()?;
            }
            ensure_schema(&mut db)?;
            let out = db.write_with_retry(24, f)?;
            let fenced_after = db.stats().fenced_events;
            let retries = fenced_after.saturating_sub(fenced_before);
            if retries > 0 {
                router
                    .retries_recovered
                    .fetch_add(retries, Ordering::Relaxed);
            }
            router.total_writes.fetch_add(1, Ordering::Relaxed);
            Ok((out, db.current_txid(), retries))
        })
        .await
        .expect("blocking task panicked")
    }
}

fn ensure_schema(db: &mut S3SqliteDb) -> Result<(), VfsError> {
    let has_table: i64 = db.conn().query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='items'",
        [],
        |r| r.get(0),
    )?;
    if has_table > 0 {
        return Ok(());
    }
    db.write_with_retry(16, |c| {
        c.execute_batch(
            "CREATE TABLE IF NOT EXISTS items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                key TEXT NOT NULL UNIQUE,
                written_by TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_uid TEXT NOT NULL UNIQUE,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                processed_by TEXT,
                processed_at TEXT
            );",
        )?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::{Query, State};
    use axum::http::{HeaderMap, Method, StatusCode, Uri};
    use axum::response::{IntoResponse, Response};
    use std::collections::BTreeMap;

    /// Just enough S3 for one bucket. Remembers every request.
    #[derive(Default)]
    struct Bucket {
        exists: bool,
        objects: BTreeMap<String, (Bytes, String)>,
        log: Vec<String>,
    }

    async fn serve(
        State(bucket): State<Arc<Mutex<Bucket>>>,
        method: Method,
        uri: Uri,
        Query(query): Query<HashMap<String, String>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let mut b = bucket.lock();
        let key = uri.path().trim_start_matches("/bucket").trim_start_matches('/').to_string();
        let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        if key.is_empty() {
            let after = query.get("start-after");
            b.log.push(match query.get("prefix") {
                Some(_) => format!("LIST{}", if after.is_some() { " after" } else { "" }),
                None => format!("{method} bucket"),
            });
            if method == Method::PUT {
                b.exists = true;
            }
            if !b.exists {
                return (StatusCode::NOT_FOUND, "<Error><Code>NoSuchBucket</Code></Error>").into_response();
            }
            let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
            for (k, (v, etag)) in &b.objects {
                if k.starts_with(query.get("prefix").map_or("", |p| p)) && after.is_none_or(|a| k > a) {
                    xml += &format!(
                        "<Contents><Key>{k}</Key><Size>{}</Size><ETag>{etag}</ETag></Contents>",
                        v.len()
                    );
                }
            }
            return (xml + "</ListBucketResult>").into_response();
        }
        b.log.push(format!("{method} {}", key.rsplit('/').next().unwrap()));
        let found = b.objects.get(&key).cloned();
        if method == Method::PUT {
            let taken = header("if-none-match").is_some() && found.is_some();
            if taken || header("if-match").is_some_and(|m| found.as_ref().is_none_or(|(_, e)| e != m)) {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            let etag = format!("\"{}\"", b.log.len());
            b.objects.insert(key, (body, etag.clone()));
            return ([("etag", etag)], "").into_response();
        }
        let Some((data, etag)) = found else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let Some((from, to)) = header("range").and_then(|r| r.strip_prefix("bytes=")?.split_once('-')) else {
            return ([("etag", etag)], data).into_response();
        };
        let (from, to) = (from.parse::<usize>().unwrap(), to.parse::<usize>().unwrap().min(data.len() - 1));
        let range = format!("bytes {from}-{to}/{}", data.len());
        (StatusCode::PARTIAL_CONTENT, [("content-range", range)], data.slice(from..=to)).into_response()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cold_tenant_costs_one_open_and_a_warm_one_still_catches_up() {
        let bucket = Arc::new(Mutex::new(Bucket::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().fallback(serve).with_state(Arc::clone(&bucket));
        tokio::spawn(async move { axum::serve(listener, app).await });
        let node = |id: &str| {
            let mut cfg = S3Config::local_dev();
            cfg.endpoint = endpoint.clone();
            cfg.bucket = "bucket".into();
            Arc::new(TenantDbRouter::new(id, cfg, "app", 8, 64))
        };
        let insert = |key: &'static str| {
            move |c: &Connection| {
                c.execute("INSERT INTO items (key, written_by, created_at) VALUES (?1, 'a', 'now')", [key])
            }
        };
        let count = |c: &Connection| c.query_row("SELECT COUNT(*) FROM items", [], |r| r.get::<_, i64>(0));
        let asked = || std::mem::take(&mut bucket.lock().log);

        // The bucket doesn't exist yet: opening still creates it.
        let a = node("a");
        a.write("t1".into(), insert("one")).await.unwrap();
        assert!(asked().iter().any(|r| r == "PUT bucket"));

        // A cold tenant on another node: the manifest, one listing, the two frames. Nothing else.
        let b = node("b");
        assert_eq!(b.read("t1".into(), count).await.unwrap().0, 1);
        let mut cold = asked();
        cold.sort();
        assert_eq!(cold, ["GET 0000000000000001.ltx", "GET 0000000000000002.ltx", "GET manifest.json", "LIST"]);

        // Open already: it has to look for what other nodes wrote since.
        a.write("t1".into(), insert("two")).await.unwrap();
        asked();
        assert_eq!(b.read("t1".into(), count).await.unwrap().0, 2);
        assert!(asked().contains(&"LIST after".to_string()));

        // A cold write: the open, the look at `ltx/` that comes with the write lock, the commit.
        let c = node("c");
        let (_, txid, retries) = c.write("t1".into(), insert("three")).await.unwrap();
        assert_eq!((txid, retries), (4, 0));
        let mut cold = asked();
        cold.retain(|r| !r.starts_with("GET"));
        cold.sort();
        assert_eq!(cold, ["LIST", "LIST after", "PUT 0000000000000004.ltx"]);
        assert_eq!(b.read("t1".into(), count).await.unwrap().0, 3);
    }
}
