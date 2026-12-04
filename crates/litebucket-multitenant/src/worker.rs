use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use litebucket_cas::{S3Client, S3Config};
use serde::Deserialize;
use litebucket_multitenant::TenantDbRouter;
use tracing::{info, warn};

#[derive(Deserialize)]
struct QueueNotice {
    tenant: String,
    job_uid: String,
    payload: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,tier2_vfs=warn".into()),
        )
        .init();

    let node_id = std::env::var("NODE_ID")
        .unwrap_or_else(|_| format!("flex-worker-{}", &uuid::Uuid::new_v4().to_string()[..8]));
    let root_prefix = std::env::var("ROOT_PREFIX").unwrap_or_else(|_| "tier3".into());
    let poll_ms: u64 = std::env::var("POLL_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);

    let s3_cfg = S3Config::from_env()?;
    let s3 = S3Client::new(s3_cfg.clone())?;
    s3.ensure_bucket().await?;

    let router = Arc::new(TenantDbRouter::new(&node_id, s3_cfg, &root_prefix, 8, 128));
    let queue_prefix = format!("{}/queue/", root_prefix.trim_end_matches('/'));
    info!(%node_id, %queue_prefix, "tier3-worker (independent Flex Worker cluster) started");

    loop {
        match s3.list_prefix(&queue_prefix).await {
            Ok(objs) => {
                for obj in objs {
                    let data = match s3.get_object(&obj.key).await {
                        Ok(d) => d,
                        Err(_) => continue,
                    };
                    let notice: QueueNotice = match serde_json::from_slice(&data.body) {
                        Ok(n) => n,
                        Err(_) => continue,
                    };
                    let worker_id = node_id.clone();
                    let job_uid = notice.job_uid.clone();
                    let payload = notice.payload.clone();
                    let now = Utc::now().to_rfc3339();
                    match router
                        .write(notice.tenant.clone(), move |c| {
                            let changed = c.execute(
                                "UPDATE jobs SET status = 'done', processed_by = ?1, processed_at = ?2 WHERE job_uid = ?3 AND status = 'pending'",
                                (&worker_id, &now, &job_uid),
                            )?;
                            if changed > 0 {
                                c.execute(
                                    "INSERT OR IGNORE INTO items (key, written_by, created_at) VALUES (?1, ?2, ?3)",
                                    (format!("job-result:{job_uid}:{payload}"), &worker_id, &now),
                                )?;
                            }
                            Ok(changed)
                        })
                        .await
                    {
                        Ok((changed, txid, retries)) => {
                            let _ = s3.delete_object(&obj.key).await;
                            info!(
                                tenant = %notice.tenant,
                                job = %notice.job_uid,
                                changed,
                                txid,
                                retries_412 = retries,
                                "flex worker processed tenant job"
                            );
                        }
                        Err(e) => {
                            warn!(tenant = %notice.tenant, job = %notice.job_uid, error = %e, "worker write error");
                        }
                    }
                }
            }
            Err(e) => warn!(error = %e, "queue list failed"),
        }
        tokio::time::sleep(Duration::from_millis(poll_ms)).await;
    }
}
