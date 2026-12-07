use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use litebucket_cas::{S3Client, S3Config};
use serde::{Deserialize, Serialize};
use litebucket_multitenant::TenantDbRouter;
use tracing::info;

struct AppState {
    router: Arc<TenantDbRouter>,
    s3: S3Client,
    root_prefix: String,
}

#[derive(Deserialize)]
struct CreateItem {
    key: String,
}

#[derive(Deserialize)]
struct CreateJob {
    payload: String,
}

#[derive(Serialize)]
struct QueueNotice {
    tenant: String,
    job_uid: String,
    payload: String,
    enqueued_by: String,
}

async fn up(State(st): State<Arc<AppState>>) -> Json<serde_json::Value> {
    Json(serde_json::json!({ "ok": true, "node_id": st.router.node_id() }))
}

async fn stats(State(st): State<Arc<AppState>>) -> Json<serde_json::Value> {
    Json(serde_json::to_value(st.router.stats()).unwrap())
}

async fn list_items(
    State(st): State<Arc<AppState>>,
    Path(tenant): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let (items, txid) = st
        .router
        .read(tenant.clone(), |c| {
            let mut stmt = c.prepare(
                "SELECT id, key, written_by, created_at FROM items ORDER BY id ASC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(serde_json::json!({
                    "id": r.get::<_, i64>(0)?,
                    "key": r.get::<_, String>(1)?,
                    "written_by": r.get::<_, String>(2)?,
                    "created_at": r.get::<_, String>(3)?,
                }))
            })?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok(out)
        })
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok(Json(serde_json::json!({
        "tenant": tenant,
        "node_id": st.router.node_id(),
        "txid": txid,
        "count": items.len(),
        "items": items,
    })))
}

async fn create_item(
    State(st): State<Arc<AppState>>,
    Path(tenant): Path<String>,
    Json(body): Json<CreateItem>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, String)> {
    let node_id = st.router.node_id().to_string();
    let key = body.key.clone();
    let now = Utc::now().to_rfc3339();
    let (row_id, txid, retries) = st
        .router
        .write(tenant.clone(), move |c| {
            c.execute(
                "INSERT OR IGNORE INTO items (key, written_by, created_at) VALUES (?1, ?2, ?3)",
                (&key, &node_id, &now),
            )?;
            let id: i64 = c.query_row("SELECT id FROM items WHERE key = ?1", [&key], |r| r.get(0))?;
            Ok(id)
        })
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "tenant": tenant,
            "id": row_id,
            "key": body.key,
            "written_by": st.router.node_id(),
            "txid": txid,
            "retries_412": retries,
        })),
    ))
}

async fn enqueue_job(
    State(st): State<Arc<AppState>>,
    Path(raw_tenant): Path<String>,
    Json(body): Json<CreateJob>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, String)> {
    let tenant = litebucket_vfs::sanitize_tenant_id(&raw_tenant)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid tenant id: {e}")))?;
    let job_uid = format!("job-{}", &uuid::Uuid::new_v4().to_string()[..12]);
    let job_uid_c = job_uid.clone();
    let payload_c = body.payload.clone();
    let (_, txid, retries) = st
        .router
        .write(tenant.clone(), move |c| {
            c.execute(
                "INSERT OR IGNORE INTO jobs (job_uid, payload, status) VALUES (?1, ?2, 'pending')",
                (&job_uid_c, &payload_c),
            )?;
            Ok(())
        })
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    // Drop lightweight dispatch notice in S3 so independent Flex Workers discover the tenant job
    // without polling every tenant DB!
    let notice = QueueNotice {
        tenant: tenant.clone(),
        job_uid: job_uid.clone(),
        payload: body.payload.clone(),
        enqueued_by: st.router.node_id().to_string(),
    };
    let notice_key = format!(
        "{}/queue/{}/{}.json",
        st.root_prefix.trim_end_matches('/'),
        tenant,
        job_uid
    );
    st.s3
        .put_if_none_match(&notice_key, serde_json::to_vec(&notice).unwrap())
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "tenant": tenant,
            "job_uid": job_uid,
            "txid": txid,
            "retries_412": retries,
        })),
    ))
}

async fn tenant_integrity(
    State(st): State<Arc<AppState>>,
    Path(tenant): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let ((check, item_count, jobs_total, jobs_done), txid) = st
        .router
        .read(tenant.clone(), |c| {
            let check: String = c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
            let items: i64 = c.query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))?;
            let jobs_total: i64 = c.query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))?;
            let jobs_done: i64 =
                c.query_row("SELECT COUNT(*) FROM jobs WHERE status = 'done'", [], |r| {
                    r.get(0)
                })?;
            Ok((check, items, jobs_total, jobs_done))
        })
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    Ok(Json(serde_json::json!({
        "tenant": tenant,
        "integrity_check": check,
        "items": item_count,
        "jobs_total": jobs_total,
        "jobs_done": jobs_done,
        "txid": txid,
    })))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,tier2_vfs=warn".into()),
        )
        .init();

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8090);
    let node_id = std::env::var("NODE_ID")
        .unwrap_or_else(|_| format!("web-{}", &uuid::Uuid::new_v4().to_string()[..8]));
    let root_prefix = std::env::var("ROOT_PREFIX").unwrap_or_else(|_| "tier3".into());
    let max_open: usize = std::env::var("MAX_OPEN_TENANTS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);

    let s3_cfg = S3Config::from_env()?;
    let s3 = S3Client::new(s3_cfg.clone())?;
    s3.ensure_bucket().await?;

    let router = Arc::new(TenantDbRouter::new(
        &node_id,
        s3_cfg,
        &root_prefix,
        max_open,
        256,
    ));
    let state = Arc::new(AppState {
        router,
        s3,
        root_prefix,
    });

    let app = Router::new()
        .route("/up", get(up))
        .route("/stats", get(stats))
        .route("/tenants/{tenant}/items", get(list_items).post(create_item))
        .route("/tenants/{tenant}/jobs", post(enqueue_job))
        .route("/tenants/{tenant}/integrity", get(tenant_integrity))
        .with_state(state);

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(%addr, %node_id, max_open, "tier3-web stateless multi-tenant node listening");
    axum::serve(listener, app).await?;
    Ok(())
}
