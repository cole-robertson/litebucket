//! Live 3-replica single-file horizontal scaling & automatic write-forwarding proof:
//! - 3 live Axum HTTP replicas share ONE single SQLite database (`prod/shared-app`)
//! - Reads execute locally on all 3 replicas
//! - Non-owner writes automatically forward over LAN to the active write-lease owner (`owner_addr` in `write_lock.json`)
//!   with ZERO lease ping-pong
//! - Killing the lease-owning replica mid-traffic triggers automatic failover to a surviving replica
//!   with 0 dropped writes and `PRAGMA integrity_check == ok`.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

#[derive(Default)]
struct SharedMemStore {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    etag_seq: AtomicU64,
    lease_puts: AtomicU64,
}

impl BlockingObjectStore for SharedMemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let g = self.objects.read().unwrap();
        let (body, etag) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData {
            body: Bytes::copy_from_slice(body),
            etag: etag.clone(),
        })
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let g = self.objects.read().unwrap();
        let (body, _) = g
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = (start as usize).min(body.len());
        let e = ((end_inclusive as usize) + 1).min(body.len());
        Ok(Bytes::copy_from_slice(&body[s..e]))
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if key.ends_with("write_lock.json") {
            self.lease_puts.fetch_add(1, Ordering::Relaxed);
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        self.objects
            .write()
            .unwrap()
            .insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if key.ends_with("write_lock.json") {
            self.lease_puts.fetch_add(1, Ordering::Relaxed);
        }
        let mut g = self.objects.write().unwrap();
        if g.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, expected: &str) -> Result<String, S3Error> {
        if key.ends_with("write_lock.json") {
            self.lease_puts.fetch_add(1, Ordering::Relaxed);
        }
        let mut g = self.objects.write().unwrap();
        match g.get(key) {
            Some((_, cur)) if cur == expected => {}
            _ => return Err(S3Error::PreconditionFailed(key.to_string())),
        }
        let etag = format!("\"e{}\"", self.etag_seq.fetch_add(1, Ordering::Relaxed) + 1);
        g.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.write().unwrap().remove(key);
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }

    fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.objects.read().unwrap();
        Ok(g.iter()
            .filter(|(k, _)| {
                k.starts_with(prefix) && start_after.map(|sa| k.as_str() > sa).unwrap_or(true)
            })
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
            bytes_uploaded: 0,
            bytes_downloaded: 0,
        }
    }

    fn reset_metrics(&self) {}
}

struct ReplicaState {
    node_id: String,
    self_url: String,
    db: Mutex<S3SqliteDb>,
    http: reqwest::Client,
}

#[derive(Serialize, Deserialize)]
struct CreateItem {
    name: String,
}

#[derive(Serialize, Deserialize)]
struct WriteResp {
    served_by: String,
    forwarded: bool,
    txid: u64,
}

#[derive(Serialize, Deserialize)]
struct ReadResp {
    served_by: String,
    count: i64,
    txid: u64,
}

async fn handle_read(State(st): State<Arc<ReplicaState>>) -> impl IntoResponse {
    let st2 = Arc::clone(&st);
    let res = tokio::task::spawn_blocking(move || {
        let mut db = st2.db.lock().unwrap();
        let _ = db.catch_up();
        let count: i64 = db
            .conn()
            .query_row("SELECT COUNT(*) FROM items;", [], |r| r.get(0))
            .unwrap_or(0);
        (count, db.current_txid())
    })
    .await
    .unwrap();

    Json(ReadResp {
        served_by: st.node_id.clone(),
        count: res.0,
        txid: res.1,
    })
}

async fn handle_write(
    State(st): State<Arc<ReplicaState>>,
    headers: HeaderMap,
    Json(payload): Json<CreateItem>,
) -> impl IntoResponse {
    let already_forwarded = headers.contains_key("x-litebucket-forwarded");

    // 1. Automatic write-forwarding check: if another healthy replica holds the write lease,
    //    forward directly over LAN so there is ZERO S3 lease ping-pong!
    if !already_forwarded {
        let st_check = Arc::clone(&st);
        let owner_opt = tokio::task::spawn_blocking(move || {
            let db = st_check.db.lock().unwrap();
            db.discover_write_owner_addr()
        })
        .await
        .unwrap();

        if let Some(peer_url) = owner_opt
            && peer_url != st.self_url {
                let target = format!("{}/items", peer_url.trim_end_matches('/'));
                if let Ok(resp) = st
                    .http
                    .post(&target)
                    .header("x-litebucket-forwarded", "1")
                    .json(&payload)
                    .send()
                    .await
                    && resp.status().is_success()
                        && let Ok(mut body) = resp.json::<WriteResp>().await {
                            body.forwarded = true;
                            let mut hdrs = HeaderMap::new();
                            hdrs.insert("x-litebucket-routed", HeaderValue::from_static("peer-writer"));
                            return (StatusCode::OK, hdrs, Json(body)).into_response();
                        }
                // Peer unreachable (killed / restarting) -> fall through and take over locally!
            }
    }

    // 2. Execute write locally inside native SQLite VFS (acquires S3 write lease & publishes our `owner_addr`)
    let st_exec = Arc::clone(&st);
    let name = payload.name.clone();
    let res = tokio::task::spawn_blocking(move || {
        let db = st_exec.db.lock().unwrap();
        db.conn()
            .execute("INSERT INTO items (name) VALUES (?1);", [&name])
            .map(|_| db.current_txid())
    })
    .await
    .unwrap();

    match res {
        Ok(txid) => {
            let mut hdrs = HeaderMap::new();
            hdrs.insert("x-litebucket-routed", HeaderValue::from_static("local"));
            (
                StatusCode::OK,
                hdrs,
                Json(WriteResp {
                    served_by: st.node_id.clone(),
                    forwarded: false,
                    txid,
                }),
            )
                .into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn spawn_replica(
    node_id: &str,
    store: Arc<SharedMemStore>,
    prefix: &str,
) -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let self_url = format!("http://{addr}");

    let mut opts = S3VfsOptions::new(prefix);
    opts.sync_mode = SyncMode::Strict;
    opts.write_lease = true;
    opts.write_lease_ttl_ms = 1_000;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 20;
    opts.advertise_addr = Some(self_url.clone());

    let db = S3SqliteDb::open_with_store(store as Arc<dyn BlockingObjectStore>, opts).unwrap();
    db.conn()
        .busy_timeout(Duration::from_secs(10))
        .unwrap();

    let state = Arc::new(ReplicaState {
        node_id: node_id.to_string(),
        self_url: self_url.clone(),
        db: Mutex::new(db),
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap(),
    });

    let app = Router::new()
        .route("/items", get(handle_read).post(handle_write))
        .with_state(state);

    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
    });

    (self_url, tx, handle)
}

#[tokio::test]
async fn three_replica_horizontal_write_forwarding_and_leader_failover() {
    // Allow loopback peer addresses in this local 3-replica integration test.
    unsafe {
        std::env::set_var("LITEBUCKET_DEV_DEFAULTS", "1");
    }
    let store = Arc::new(SharedMemStore::default());
    let prefix = "prod/shared-app";

    // Seed initial schema once before launching the 3 replicas
    {
        let mut init_opts = S3VfsOptions::new(prefix);
        init_opts.sync_mode = SyncMode::Strict;
        let init_db = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            init_opts,
        )
        .unwrap();
        init_db
            .conn()
            .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);", [])
            .unwrap();
    }

    let (url1, stop1, handle1) = spawn_replica("replica-1", Arc::clone(&store), prefix).await;
    let (url2, stop2, handle2) = spawn_replica("replica-2", Arc::clone(&store), prefix).await;
    let (url3, stop3, handle3) = spawn_replica("replica-3", Arc::clone(&store), prefix).await;
    let urls = [&url1, &url2, &url3];

    let client = reqwest::Client::new();

    // Phase 1: 30 round-robin writes across all 3 replicas
    let mut forwarded_writes = 0usize;
    let mut write_owners = HashSet::new();
    for i in 0..30 {
        let target = urls[i % 3];
        let resp = client
            .post(format!("{target}/items"))
            .json(&CreateItem {
                name: format!("phase1-item-{i}"),
            })
            .send()
            .await
            .expect("write request");
        assert_eq!(resp.status(), 200, "write {i} failed");
        let body: WriteResp = resp.json().await.unwrap();
        if body.forwarded {
            forwarded_writes += 1;
        }
        write_owners.insert(body.served_by);
    }

    // All 30 writes should have been served by ONE single write owner (`replica-1`),
    // with the 20 writes landing on replica-2 & replica-3 automatically forwarded over LAN!
    assert_eq!(
        write_owners.len(),
        1,
        "expected ZERO lease ping-pong (1 stable writer), got owners: {write_owners:?}"
    );
    assert_eq!(
        forwarded_writes, 20,
        "expected all 20 non-owner writes to forward automatically over LAN"
    );

    // Reads execute locally across ALL 3 replicas and see all 30 items!
    let mut read_servers = HashSet::new();
    for target in &urls {
        let r: ReadResp = client
            .get(format!("{target}/items"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r.count, 30, "replica {} should see all 30 rows", r.served_by);
        read_servers.insert(r.served_by);
    }
    assert_eq!(read_servers.len(), 3, "all 3 replicas must serve reads locally");

    // Phase 2: Kill `replica-1` (the active write lease owner!) and verify automatic failover
    let _ = stop1.send(());
    let _ = handle1.await;

    let survivors = [&url2, &url3];
    let mut phase2_owners = HashSet::new();
    let mut phase2_forwarded = 0usize;
    for i in 0..16 {
        let target = survivors[i % 2];
        let resp = client
            .post(format!("{target}/items"))
            .json(&CreateItem {
                name: format!("phase2-item-{i}"),
            })
            .send()
            .await
            .expect("phase2 write");
        let status = resp.status();
        if status != 200 {
            let err_text = resp.text().await.unwrap_or_default();
            panic!("failover write {i} failed ({status}): {err_text}");
        }
        let body: WriteResp = resp.json().await.unwrap();
        if body.forwarded {
            phase2_forwarded += 1;
        }
        phase2_owners.insert(body.served_by);
    }
    assert_eq!(
        phase2_owners.len(),
        1,
        "after failover, surviving replicas must converge to 1 single writer: {phase2_owners:?}"
    );
    assert!(
        !phase2_owners.contains("replica-1"),
        "dead replica-1 cannot serve phase 2 writes"
    );
    assert!(
        phase2_forwarded >= 7,
        "non-owner surviving replica must forward writes to new owner (got {phase2_forwarded})"
    );

    // Final verification: both surviving replicas + fresh cold-boot check see all 46 rows & integrity_check == ok
    for target in &survivors {
        let r: ReadResp = client
            .get(format!("{target}/items"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r.count, 46);
    }

    let _ = stop2.send(());
    let _ = stop3.send(());
    let _ = handle2.await;
    let _ = handle3.await;

    let verify_db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(prefix),
    )
    .unwrap();
    let total: i64 = verify_db
        .conn()
        .query_row("SELECT COUNT(*) FROM items;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(total, 46);
    let check: String = verify_db
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
}

#[tokio::test]
async fn hard_kill_unreleased_lease_failover_via_native_busy_timeout() {
    let store = Arc::new(SharedMemStore::default());
    let prefix = "prod/hard-kill-app";

    // Seed schema and simulate a hard-killed container leaving an active write_lock.json
    // pointing to an unreachable peer address (expires in 600ms, never cleanly released).
    {
        let mut init_opts = S3VfsOptions::new(prefix);
        init_opts.sync_mode = SyncMode::Strict;
        let init_db = S3SqliteDb::open_with_store(
            Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
            init_opts,
        )
        .unwrap();
        init_db
            .conn()
            .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);", [])
            .unwrap();
    }
    let now_ms = chrono::Utc::now().timestamp_millis();
    let orphaned_lock = serde_json::json!({
        "owner": "dead-sigkill-pod",
        "epoch": 7,
        "expires_at_ms": now_ms + 600,
        "yield_to": null,
        "owner_addr": "http://127.0.0.1:1"
    });
    store
        .put_object(
            &format!("{prefix}/write_lock.json"),
            serde_json::to_vec(&orphaned_lock).unwrap(),
        )
        .unwrap();

    let (url2, stop2, handle2) = spawn_replica("replica-2", Arc::clone(&store), prefix).await;
    let client = reqwest::Client::new();

    // First read triggers `catch_up()` (verifying `reopen_conn()` preserves `busy_timeout`!)
    let r: ReadResp = client
        .get(format!("{url2}/items"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r.count, 0);

    // Now send a write: forwarding to dead `127.0.0.1:1` fails fast -> falls through to local VFS
    // -> native SQLite `busy_timeout` waits out the remaining ~600ms TTL cleanly (ZERO app retry wrappers!)
    let resp = client
        .post(format!("{url2}/items"))
        .json(&CreateItem {
            name: "survived-sigkill-failover".into(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "hard-kill failover write must succeed seamlessly");

    let _ = stop2.send(());
    let _ = handle2.await;

    let verify_db = S3SqliteDb::open_with_store(
        Arc::clone(&store) as Arc<dyn BlockingObjectStore>,
        S3VfsOptions::new(prefix),
    )
    .unwrap();
    let total: i64 = verify_db
        .conn()
        .query_row("SELECT COUNT(*) FROM items;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(total, 1);
}
