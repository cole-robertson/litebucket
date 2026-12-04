use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::controller::{HandoffController, NodeRole};

fn is_write_method(m: &Method) -> bool {
    matches!(m, &Method::POST | &Method::PUT | &Method::PATCH | &Method::DELETE)
}

/// Reusable Axum/Laravel-Rust middleware that makes rolling deploys on ephemeral filesystems
/// appear zero-downtime to clients:
/// - `GET /up` always passes immediately once Standby or Primary (preventing Cloud deploy deadlocks).
/// - Read requests in Standby serve immediately from the hot-tailed local replica.
/// - Write requests hitting Standby trigger `yield_requested_by` on the S3 lease and asynchronously
///   hold the request in Tokio until promotion completes, then forward transparently to the handler.
/// - Write requests hitting a Draining container return `503 Service Unavailable` + `Retry-After: 1`.
pub async fn handoff_middleware(
    State(ctrl): State<Arc<HandoffController>>,
    req: Request,
    next: Next,
) -> Response {
    if req.uri().path() == "/up" || req.uri().path() == "/status" {
        return next.run(req).await;
    }

    let role = ctrl.role();
    let is_write = is_write_method(req.method());
    let mut waited_ms: Option<u64> = None;

    if is_write {
        match role {
            NodeRole::Primary { .. } => {}
            NodeRole::Standby { .. } | NodeRole::Promoting | NodeRole::Booting => {
                // Ask old primary to drain cleanly (handles LB flip before SIGTERM)
                let c = Arc::clone(&ctrl);
                tokio::spawn(async move {
                    c.signal_primary_yield().await;
                });
                match ctrl.wait_for_primary(ctrl.write_hold_timeout()).await {
                    Ok(ms) => waited_ms = Some(ms),
                    Err(reason) => {
                        let mut resp = (
                            StatusCode::SERVICE_UNAVAILABLE,
                            format!("write unavailable during handoff: {reason}"),
                        )
                            .into_response();
                        resp.headers_mut()
                            .insert("retry-after", HeaderValue::from_static("1"));
                        return resp;
                    }
                }
            }
            NodeRole::Draining | NodeRole::Stopped => {
                let mut resp = (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "node is draining; retry on new primary",
                )
                    .into_response();
                resp.headers_mut()
                    .insert("retry-after", HeaderValue::from_static("1"));
                return resp;
            }
        }
    }

    let final_role = match ctrl.role() {
        NodeRole::Primary { .. } => "primary",
        NodeRole::Standby { .. } => "standby",
        NodeRole::Promoting => "promoting",
        NodeRole::Draining => "draining",
        NodeRole::Booting => "booting",
        NodeRole::Stopped => "stopped",
    };

    let mut resp = next.run(req).await;
    resp.headers_mut()
        .insert("x-sqlite-role", HeaderValue::from_static(final_role));
    if let Ok(v) = HeaderValue::from_str(ctrl.node_id()) {
        resp.headers_mut().insert("x-sqlite-node", v);
    }
    if let Some(ms) = waited_ms {
        if let Ok(v) = HeaderValue::from_str(&ms.to_string()) {
            resp.headers_mut().insert("x-sqlite-handoff-wait-ms", v);
        }
    }
    resp
}
