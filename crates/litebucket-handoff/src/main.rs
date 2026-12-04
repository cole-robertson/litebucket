use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router, middleware};
use chrono::Utc;
use litebucket_cas::S3Config;
use serde::{Deserialize, Serialize};
use litebucket_handoff::{HandoffConfig, HandoffController, NodeRole, handoff_middleware};
use tracing::info;

#[derive(Deserialize)]
struct CreateItem {
    key: String,
}

#[derive(Serialize)]
struct ItemRow {
    id: i64,
    key: String,
    written_by: String,
    created_at: String,
}

#[derive(Deserialize)]
struct CreateJob {
    payload: String,
}

#[derive(Serialize)]
struct JobRow {
    id: i64,
    payload: String,
    status: String,
    processed_by: Option<String>,
}

async fn up(State(ctrl): State<Arc<HandoffController>>) -> (StatusCode, Json<serde_json::Value>) {
    match ctrl.role() {
        NodeRole::Primary { .. } | NodeRole::Standby { .. } | NodeRole::Promoting => {
            (StatusCode::OK, Json(ctrl.stats()))
        }
        _ => (StatusCode::SERVICE_UNAVAILABLE, Json(ctrl.stats())),
    }
}

async fn status(State(ctrl): State<Arc<HandoffController>>) -> Json<serde_json::Value> {
    Json(ctrl.stats())
}

async fn list_items(
    State(ctrl): State<Arc<HandoffController>>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let pool = ctrl
        .read_pool()
        .await
        .ok_or((StatusCode::SERVICE_UNAVAILABLE, "db not ready".into()))?;
    let rows: Vec<(i64, String, String, String)> =
        sqlx::query_as("SELECT id, key, written_by, created_at FROM items ORDER BY id ASC")
            .fetch_all(&pool)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let items: Vec<ItemRow> = rows
        .into_iter()
        .map(|(id, key, written_by, created_at)| ItemRow {
            id,
            key,
            written_by,
            created_at,
        })
        .collect();
    let count = items.len();
    Ok(Json(serde_json::json!({ "count": count, "items": items })))
}

async fn create_item(
    State(ctrl): State<Arc<HandoffController>>,
    Json(body): Json<CreateItem>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, String)> {
    let (pool, _guard) = ctrl
        .begin_write()
        .await
        .ok_or((StatusCode::SERVICE_UNAVAILABLE, "not primary".into()))?;
    let now = Utc::now().to_rfc3339();
    let res = sqlx::query("INSERT INTO items (key, written_by, created_at) VALUES (?, ?, ?)")
        .bind(&body.key)
        .bind(ctrl.node_id())
        .bind(&now)
        .execute(&pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "id": res.last_insert_rowid(),
            "key": body.key,
            "written_by": ctrl.node_id(),
        })),
    ))
}

async fn create_job(
    State(ctrl): State<Arc<HandoffController>>,
    Json(body): Json<CreateJob>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, String)> {
    let (pool, _guard) = ctrl
        .begin_write()
        .await
        .ok_or((StatusCode::SERVICE_UNAVAILABLE, "not primary".into()))?;
    let res = sqlx::query("INSERT INTO jobs (payload, status) VALUES (?, 'pending')")
        .bind(&body.payload)
        .execute(&pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({ "id": res.last_insert_rowid(), "payload": body.payload })),
    ))
}

async fn list_jobs(
    State(ctrl): State<Arc<HandoffController>>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let pool = ctrl
        .read_pool()
        .await
        .ok_or((StatusCode::SERVICE_UNAVAILABLE, "db not ready".into()))?;
    let rows: Vec<(i64, String, String, Option<String>)> =
        sqlx::query_as("SELECT id, payload, status, processed_by FROM jobs ORDER BY id ASC")
            .fetch_all(&pool)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let jobs: Vec<JobRow> = rows
        .into_iter()
        .map(|(id, payload, status, processed_by)| JobRow {
            id,
            payload,
            status,
            processed_by,
        })
        .collect();
    Ok(Json(serde_json::json!({ "count": jobs.len(), "jobs": jobs })))
}

async fn integrity(
    State(ctrl): State<Arc<HandoffController>>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let pool = ctrl
        .read_pool()
        .await
        .ok_or((StatusCode::SERVICE_UNAVAILABLE, "db not ready".into()))?;
    let (check,): (String,) = sqlx::query_as("PRAGMA integrity_check;")
        .fetch_one(&pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let (journal,): (String,) = sqlx::query_as("PRAGMA journal_mode;")
        .fetch_one(&pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(serde_json::json!({
        "integrity_check": check,
        "journal_mode": journal,
    })))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,sqlx=warn".into()),
        )
        .init();

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8080);
    let node_id = std::env::var("NODE_ID")
        .unwrap_or_else(|_| format!("node-{}", &uuid::Uuid::new_v4().to_string()[..8]));
    let work_dir = PathBuf::from(
        std::env::var("WORK_DIR").unwrap_or_else(|_| format!("/tmp/tier1-{node_id}")),
    );
    let litestream_bin = PathBuf::from(
        std::env::var("LITESTREAM_BIN").unwrap_or_else(|_| "litestream".to_string()),
    );
    let replica_prefix =
        std::env::var("REPLICA_PREFIX").unwrap_or_else(|_| "tier1/db".to_string());
    let lease_key =
        std::env::var("LEASE_KEY").unwrap_or_else(|_| "tier1/lease.json".to_string());
    let lease_ttl_ms: i64 = std::env::var("LEASE_TTL_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3000);

    let cfg = HandoffConfig {
        node_id: node_id.clone(),
        work_dir,
        litestream_bin,
        s3: S3Config::from_env()?,
        replica_prefix,
        lease_key,
        lease_ttl_ms,
        renew_interval_ms: (lease_ttl_ms as u64 / 4).max(150),
        poll_interval_ms: 100,
        write_hold_timeout_ms: 15_000,
        sync_interval: std::env::var("SYNC_INTERVAL").unwrap_or_else(|_| "200ms".into()),
    };

    let ctrl = HandoffController::start(cfg).await?;

    let app = Router::new()
        .route("/up", get(up))
        .route("/status", get(status))
        .route("/integrity", get(integrity))
        .route("/items", get(list_items).post(create_item))
        .route("/jobs", get(list_jobs).post(create_job))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&ctrl),
            handoff_middleware,
        ))
        .with_state(Arc::clone(&ctrl));

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(%addr, %node_id, "tier1-server listening");

    let ctrl_shutdown = Arc::clone(&ctrl);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            info!(node = %ctrl_shutdown.node_id(), "shutdown signal received; starting graceful drain");
            ctrl_shutdown.graceful_drain().await;
        })
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        let mut sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        sig.recv().await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
