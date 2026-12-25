//! Embedded interactive "Database Time Machine & Branching Playground" HTTP server
//! (`litebucket playground [--listen 127.0.0.1:8080] [--prefix playground/main] [--memory]`).
//!
//! Serves the exact same Playground UI as `litebucket.dev/playground/`, switched to `'live'` mode
//! so every SQL query, 1-PUT CoW fork, Time Machine scrub, row-level diff, 3-way SQL merge,
//! fast-forward promote, compaction, and 1-PUT KEK rotation executes against the real
//! `litebucket-vfs` Rust engine with live S3/R2 wire telemetry.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chrono::Utc;
use litebucket_cas::{
    BlockingObjectStore, BlockingS3Client, ListedObject, ObjectData, S3Config, S3Error,
    S3MetricsSnapshot,
};
use litebucket_vfs::{
    EncryptionKey, LogicalMergeOptions, MergeConflictPolicy, MergeGranularity, S3SqliteDb,
    S3VfsOptions, SnapshotManifest, SyncMode, branch_sqlite_prefix_with_store_ttl,
    diff_prefixes_with_store_opts, merge_branch_with_store_opts, promote_branch_with_store,
    rekey_envelope_with_store, set_branch_ttl_with_store, shred_prefix_with_store,
};
use serde::{Deserialize, Serialize};

const PLAYGROUND_HTML_RAW: &str = include_str!("../assets/playground.html");

fn live_playground_html() -> String {
    PLAYGROUND_HTML_RAW
        .replace(
            "<!-- LITEBUCKET_LIVE_BOOTSTRAP -->",
            "<script>window.LITEBUCKET_PLAYGROUND_MODE = 'live';</script>",
        )
        .replace("<script src=\"./sql-wasm.js\"></script>", "")
}

#[derive(Debug, Clone, Serialize)]
struct WireEvent {
    id: u64,
    ts: String,
    method: String,
    key: String,
    bytes: u64,
    note: String,
}

#[derive(Debug, Default)]
struct WireTelemetry {
    next_id: u64,
    s3_requests: u64,
    s3_puts: u64,
    s3_gets: u64,
    s3_copies: u64,
    s3_deletes: u64,
    bytes_transferred: u64,
    full_copy_bytes_saved: u64,
    events: VecDeque<WireEvent>,
}

impl WireTelemetry {
    fn record(&mut self, method: &str, key: &str, bytes: u64, note: impl Into<String>) {
        self.next_id += 1;
        self.s3_requests += 1;
        match method {
            "PUT" => self.s3_puts += 1,
            "GET" => self.s3_gets += 1,
            "COPY" => self.s3_copies += 1,
            "DELETE" => self.s3_deletes += 1,
            _ => {}
        }
        self.bytes_transferred = self.bytes_transferred.saturating_add(bytes);
        self.events.push_front(WireEvent {
            id: self.next_id,
            ts: Utc::now().format("%H:%M:%S").to_string(),
            method: method.to_string(),
            key: key.to_string(),
            bytes,
            note: note.into(),
        });
        while self.events.len() > 60 {
            self.events.pop_back();
        }
    }
}

/// In-memory CAS-capable S3 store for `litebucket playground --memory` (zero credentials required).
#[derive(Default)]
struct PlaygroundMemStore {
    inner: Mutex<PlaygroundMemInner>,
}

#[derive(Default)]
struct PlaygroundMemInner {
    objects: BTreeMap<String, (Vec<u8>, String)>,
    next_etag: u64,
}

impl PlaygroundMemInner {
    fn gen_etag(&mut self) -> String {
        self.next_etag += 1;
        format!("\"mem-{}\"", self.next_etag)
    }
}

impl BlockingObjectStore for PlaygroundMemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let g = self.inner.lock().unwrap();
        let (body, etag) = g
            .objects
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData {
            body: Bytes::from(body.clone()),
            etag: etag.clone(),
        })
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let g = self.inner.lock().unwrap();
        let (body, _) = g
            .objects
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = start as usize;
        if s >= body.len() {
            return Ok(Bytes::new());
        }
        let e = (end_inclusive as usize + 1).min(body.len());
        Ok(Bytes::from(body[s..e].to_vec()))
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        let etag = g.gen_etag();
        g.objects.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        if g.objects.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = g.gen_etag();
        g.objects.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        match g.objects.get(key) {
            Some((_, cur)) if cur == etag => {
                let next = g.gen_etag();
                g.objects.insert(key.to_string(), (body, next.clone()));
                Ok(next)
            }
            _ => Err(S3Error::PreconditionFailed(key.to_string())),
        }
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let mut g = self.inner.lock().unwrap();
        g.objects.remove(key);
        Ok(())
    }

    fn copy_object(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        let data = g
            .objects
            .get(src_key)
            .ok_or_else(|| S3Error::NotFound(src_key.to_string()))?
            .0
            .clone();
        let etag = g.gen_etag();
        g.objects.insert(dst_key.to_string(), (data, etag.clone()));
        Ok(etag)
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.inner.lock().unwrap();
        Ok(g.objects
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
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
}

/// Transparent wrapper recording every S3/R2 call into live Playground wire telemetry.
struct TelemetryStore {
    inner: Arc<dyn BlockingObjectStore>,
    telemetry: Arc<Mutex<WireTelemetry>>,
}

impl BlockingObjectStore for TelemetryStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        self.inner.ensure_bucket()
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let res = self.inner.get_object(key);
        if let Ok(ref obj) = res {
            self.telemetry
                .lock()
                .unwrap()
                .record("GET", key, obj.body.len() as u64, "GET object");
        }
        res
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let res = self.inner.get_range(key, start, end_inclusive);
        if let Ok(ref b) = res {
            self.telemetry.lock().unwrap().record(
                "GET",
                key,
                b.len() as u64,
                format!("Range: bytes={start}-{end_inclusive}"),
            );
        }
        res
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let len = body.len() as u64;
        let res = self.inner.put_object(key, body);
        if res.is_ok() {
            self.telemetry
                .lock()
                .unwrap()
                .record("PUT", key, len, "PUT object");
        }
        res
    }

    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let len = body.len() as u64;
        let res = self.inner.put_if_none_match(key, body);
        if res.is_ok() {
            self.telemetry
                .lock()
                .unwrap()
                .record("PUT", key, len, "If-None-Match: * (CAS fenced)");
        }
        res
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let len = body.len() as u64;
        let res = self.inner.put_if_match(key, body, etag);
        if res.is_ok() {
            self.telemetry
                .lock()
                .unwrap()
                .record("PUT", key, len, "If-Match CAS update");
        }
        res
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let res = self.inner.delete_object(key);
        if res.is_ok() {
            self.telemetry
                .lock()
                .unwrap()
                .record("DELETE", key, 0, "DELETE object");
        }
        res
    }

    fn copy_object(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        let res = self.inner.copy_object(src_key, dst_key);
        if res.is_ok() {
            self.telemetry.lock().unwrap().record(
                "COPY",
                dst_key,
                0,
                format!("Server-side CopyObject from {src_key} (0 download)"),
            );
        }
        res
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.inner.list_prefix(prefix)
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.inner.metrics_snapshot()
    }

    fn reset_metrics(&self) {
        self.inner.reset_metrics();
    }
}

#[derive(Debug, Clone)]
struct CommitNote {
    txid: u64,
    timestamp_ms: i64,
    label: String,
    sql: String,
}

#[derive(Debug, Clone)]
struct BranchMeta {
    name: String,
    prefix: String,
    parent_name: Option<String>,
    fork_txid: Option<u64>,
    virtual_cow: bool,
    ttl_seconds: Option<u64>,
    kek_version: u32,
    key: Option<EncryptionKey>,
    commits: Vec<CommitNote>,
}

#[derive(Debug, Clone, Serialize)]
struct SdkCmd {
    cli: String,
    node: String,
    python: String,
}

struct PlaygroundCore {
    store: Arc<dyn BlockingObjectStore>,
    telemetry: Arc<Mutex<WireTelemetry>>,
    base_namespace: String,
    preset_id: String,
    branches: BTreeMap<String, BranchMeta>,
    last_command: Option<SdkCmd>,
}

fn preset_seed_sql(preset_id: &str) -> (&'static str, &'static str) {
    match preset_id {
        "ledger" => (
            "ledger",
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL, balance_cents INTEGER NOT NULL, currency TEXT NOT NULL);
             CREATE TABLE ledger_entries (id INTEGER PRIMARY KEY, account_id INTEGER NOT NULL, delta_cents INTEGER NOT NULL, memo TEXT NOT NULL);
             INSERT INTO accounts VALUES (1, 'Operating Treasury', 2500000, 'USD'), (2, 'Escrow Reserve', 840000, 'USD'), (3, 'Vendor Payouts', 125000, 'USD');
             INSERT INTO ledger_entries VALUES (101, 1, 2500000, 'Opening deposit'), (102, 2, 840000, 'Customer escrow hold');",
        ),
        "commerce" => (
            "commerce",
            "CREATE TABLE products (sku TEXT PRIMARY KEY, name TEXT NOT NULL, price_cents INTEGER NOT NULL, stock INTEGER NOT NULL);
             INSERT INTO products VALUES ('LB-PRO', 'LiteBucket Edge Kit', 4900, 120), ('LB-R2', 'R2 Storage Pack', 1900, 500), ('LB-KEY', 'Hardware KEK Module', 9900, 32);",
        ),
        _ => (
            "agents",
            "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT NOT NULL, owner TEXT, status TEXT NOT NULL, priority TEXT NOT NULL);
             CREATE TABLE agent_memory (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_by TEXT NOT NULL);
             INSERT INTO tasks VALUES (1, 'Draft Q4 pricing memo', 'unassigned', 'open', 'high'), (2, 'Audit R2 lifecycle rules', 'unassigned', 'open', 'medium'), (3, 'Remove deprecated webhook', 'unassigned', 'open', 'low');
             INSERT INTO agent_memory VALUES ('goal', 'Ship v0.7 zero-sidecar release', 'coordinator'), ('budget_usd', '15.00', 'coordinator');",
        ),
    }
}

fn sql_value_to_json(v: rusqlite::types::Value) -> serde_json::Value {
    use base64::Engine as _;
    match v {
        rusqlite::types::Value::Null => serde_json::Value::Null,
        rusqlite::types::Value::Integer(i) => serde_json::json!(i),
        rusqlite::types::Value::Real(f) => serde_json::json!(f),
        rusqlite::types::Value::Text(s) => serde_json::Value::String(s),
        rusqlite::types::Value::Blob(b) => serde_json::json!({
            "$blob_b64": base64::engine::general_purpose::STANDARD.encode(b)
        }),
    }
}

fn kek_for_version(v: u32) -> EncryptionKey {
    let mut raw = [0u8; 32];
    raw[..4].copy_from_slice(&v.to_le_bytes());
    raw[4..].fill(0xA5);
    EncryptionKey::from_bytes(raw)
}

impl PlaygroundCore {
    fn new(store: Arc<dyn BlockingObjectStore>, telemetry: Arc<Mutex<WireTelemetry>>, base_namespace: String) -> Result<Self, String> {
        let mut core = Self {
            store,
            telemetry,
            base_namespace,
            preset_id: "agents".into(),
            branches: BTreeMap::new(),
            last_command: None,
        };
        core.reset_preset("agents")?;
        Ok(core)
    }

    fn reset_preset(&mut self, preset_id: &str) -> Result<serde_json::Value, String> {
        // Shred previous branches (children first, then main)
        let old_names: Vec<String> = self
            .branches
            .keys()
            .filter(|n| n.as_str() != "main")
            .cloned()
            .collect();
        for name in old_names {
            if let Some(b) = self.branches.remove(&name) {
                let _ = shred_prefix_with_store(Arc::clone(&self.store), &b.prefix);
            }
        }
        if let Some(main_b) = self.branches.remove("main") {
            let _ = shred_prefix_with_store(Arc::clone(&self.store), &main_b.prefix);
        }
        *self.telemetry.lock().unwrap() = WireTelemetry::default();

        let (canonical_id, seed_sql) = preset_seed_sql(preset_id);
        self.preset_id = canonical_id.to_string();
        let main_prefix = format!("{}/{canonical_id}/main", self.base_namespace.trim_matches('/'));
        // Clean any leftovers on real S3 prefix
        let _ = shred_prefix_with_store(Arc::clone(&self.store), &main_prefix);

        let key = kek_for_version(1);
        let mut opts = S3VfsOptions::new(&main_prefix);
        opts.sync_mode = SyncMode::Strict;
        opts.snapshot_chunk_pages = 4;
        opts.disk_cache_bytes = 0;
        opts.encryption_key = Some(key.clone());
        opts.envelope_encryption = true;
        let db = S3SqliteDb::open_with_store(Arc::clone(&self.store), opts).map_err(|e| e.to_string())?;
        db.conn().execute_batch(seed_sql).map_err(|e| e.to_string())?;
        db.compact_and_gc().map_err(|e| e.to_string())?;
        let head_txid = db.stats().current_txid;
        drop(db);

        self.branches.insert(
            "main".into(),
            BranchMeta {
                name: "main".into(),
                prefix: main_prefix.clone(),
                parent_name: None,
                fork_txid: None,
                virtual_cow: false,
                ttl_seconds: None,
                kek_version: 1,
                key: Some(key),
                commits: vec![CommitNote {
                    txid: head_txid,
                    timestamp_ms: Utc::now().timestamp_millis(),
                    label: format!("Seed {canonical_id} schema & rows"),
                    sql: seed_sql.lines().next().unwrap_or("").trim().to_string(),
                }],
            },
        );
        self.last_command = Some(SdkCmd {
            cli: format!("litebucket sql --prefix {main_prefix} --rw \"<seed schema>\""),
            node: format!("const db = openDatabase('{main_prefix}', {{ sync: 'strict', envelope: true }});"),
            python: format!("conn = litebucket.connect(\"{main_prefix}\", sync=\"strict\", envelope=True)"),
        });
        self.build_state("main", None)
    }

    fn build_state(&self, active_branch: &str, pin_txid: Option<u64>) -> Result<serde_json::Value, String> {
        let active_name = if self.branches.contains_key(active_branch) {
            active_branch
        } else {
            "main"
        };
        let active = self.branches.get(active_name).ok_or("main branch missing")?;
        let head_txid = active.commits.last().map(|c| c.txid).unwrap_or(1);
        let eff_pin = pin_txid.unwrap_or(head_txid);

        let mut opts = S3VfsOptions::new(&active.prefix);
        opts.encryption_key = active.key.clone();
        opts.pin_txid = Some(eff_pin);
        opts.disk_cache_bytes = 0;
        let db = S3SqliteDb::open_with_store(Arc::clone(&self.store), opts).map_err(|e| e.to_string())?;

        let mut tables_json = Vec::new();
        let tbl_list: Vec<(String, String)> = {
            let mut stmt = db
                .conn()
                .prepare("SELECT name, COALESCE(sql, '') FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(|e| e.to_string())?;
            rows.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?
        };

        for (name, ddl) in tbl_list {
            let q = format!("\"{}\"", name.replace('"', "\"\""));
            let mut cols = Vec::new();
            let pk_cols: Vec<String> = {
                let mut info = db.conn().prepare(&format!("PRAGMA table_info({q})")).map_err(|e| e.to_string())?;
                let meta: Vec<(String, i64)> = info
                    .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(5)?)))
                    .map_err(|e| e.to_string())?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| e.to_string())?;
                let mut pks = Vec::new();
                for (c, pk) in meta {
                    cols.push(c.clone());
                    if pk > 0 {
                        pks.push((pk, c));
                    }
                }
                pks.sort_by_key(|(pk, _)| *pk);
                pks.into_iter().map(|(_, c)| c).collect()
            };
            let select_cols = cols
                .iter()
                .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let mut row_stmt = db
                .conn()
                .prepare(&format!("SELECT {select_cols} FROM {q} LIMIT 200"))
                .map_err(|e| e.to_string())?;
            let mut qrows = row_stmt.query([]).map_err(|e| e.to_string())?;
            let mut rows_out = Vec::new();
            while let Some(r) = qrows.next().map_err(|e| e.to_string())? {
                let mut obj = serde_json::Map::new();
                for (i, c) in cols.iter().enumerate() {
                    let val = r.get::<_, rusqlite::types::Value>(i).map_err(|e| e.to_string())?;
                    obj.insert(c.clone(), sql_value_to_json(val));
                }
                rows_out.push(serde_json::Value::Object(obj));
            }
            tables_json.push(serde_json::json!({
                "name": name,
                "ddl": ddl,
                "columns": cols,
                "pkColumns": pk_cols,
                "rows": rows_out,
            }));
        }
        drop(db);

        // Compute total stored bytes across namespace
        let stored_bytes: u64 = self
            .store
            .list_prefix(&format!("{}/{}/", self.base_namespace.trim_matches('/'), self.preset_id))
            .map(|objs| objs.iter().map(|o| o.size).sum())
            .unwrap_or(0);

        let mut branches_json = Vec::new();
        // Order main first, then children alphabetically
        let mut ordered: Vec<&BranchMeta> = Vec::new();
        if let Some(m) = self.branches.get("main") {
            ordered.push(m);
        }
        for (k, v) in &self.branches {
            if k != "main" {
                ordered.push(v);
            }
        }
        for b in ordered {
            let m_opt: Option<SnapshotManifest> = self
                .store
                .get_object(&format!("{}/manifest.json", b.prefix.trim_end_matches('/')))
                .ok()
                .and_then(|o| serde_json::from_slice(&o.body).ok());
            let b_head = b.commits.last().map(|c| c.txid).unwrap_or(1);
            branches_json.push(serde_json::json!({
                "name": b.name,
                "prefix": b.prefix,
                "parentName": b.parent_name,
                "forkTxid": b.fork_txid,
                "headTxid": b_head,
                "virtualCow": b.virtual_cow,
                "ttlSeconds": b.ttl_seconds,
                "expiresAtMs": m_opt.as_ref().and_then(|m| m.expires_at_ms),
                "kekVersion": b.kek_version,
                "tailLtxCount": 0,
                "sharedChunks": m_opt.as_ref().map(|m| m.chunks.len()).unwrap_or(0),
                "ownChunks": m_opt.as_ref().map(|m| m.chunks.iter().filter(|c| c.key.starts_with(&b.prefix)).count()).unwrap_or(0),
                "history": b.commits.iter().map(|c| serde_json::json!({
                    "txid": c.txid,
                    "timestampMs": c.timestamp_ms,
                    "label": c.label,
                    "sql": c.sql,
                })).collect::<Vec<_>>(),
            }));
        }

        let tel = self.telemetry.lock().unwrap();
        Ok(serde_json::json!({
            "mode": "live",
            "presetId": self.preset_id,
            "activeBranch": active_name,
            "pinTxid": eff_pin,
            "isTimeTraveling": eff_pin != head_txid,
            "tables": tables_json,
            "branches": branches_json,
            "stats": {
                "s3Requests": tel.s3_requests,
                "s3Puts": tel.s3_puts,
                "s3Gets": tel.s3_gets,
                "s3Copies": tel.s3_copies,
                "s3Deletes": tel.s3_deletes,
                "bytesTransferred": tel.bytes_transferred,
                "storedBytes": stored_bytes,
                "fullCopyBytesSaved": tel.full_copy_bytes_saved,
            },
            "wireLog": tel.events.iter().take(40).cloned().collect::<Vec<_>>(),
            "lastCommand": self.last_command,
        }))
    }

    fn exec_sql(&mut self, branch_name: &str, sql: &str) -> Result<serde_json::Value, String> {
        let b = self.branches.get(branch_name).ok_or("branch not found")?.clone();
        let mut opts = S3VfsOptions::new(&b.prefix);
        opts.sync_mode = SyncMode::Strict;
        opts.snapshot_chunk_pages = 4;
        opts.disk_cache_bytes = 0;
        opts.encryption_key = b.key.clone();
        let db = S3SqliteDb::open_with_store(Arc::clone(&self.store), opts).map_err(|e| e.to_string())?;
        let before_txid = db.stats().current_txid;

        let trimmed = sql.trim();
        let is_single_select = trimmed.to_ascii_uppercase().starts_with("SELECT")
            || trimmed.to_ascii_uppercase().starts_with("PRAGMA");
        let query_result = if is_single_select && !trimmed.trim_end_matches(';').contains(';') {
            let mut stmt = db.conn().prepare(trimmed).map_err(|e| e.to_string())?;
            let cols: Vec<String> = stmt.column_names().map(|s| s.to_string()).collect();
            let mut rows_out = Vec::new();
            let mut qrows = stmt.query([]).map_err(|e| e.to_string())?;
            while let Some(r) = qrows.next().map_err(|e| e.to_string())? {
                let mut row = Vec::with_capacity(cols.len());
                for i in 0..cols.len() {
                    row.push(sql_value_to_json(
                        r.get::<_, rusqlite::types::Value>(i).map_err(|e| e.to_string())?,
                    ));
                }
                rows_out.push(row);
            }
            Some(serde_json::json!({ "columns": cols, "rows": rows_out }))
        } else {
            db.conn().execute_batch(trimmed).map_err(|e| e.to_string())?;
            None
        };
        let after_txid = db.stats().current_txid;
        drop(db);

        if after_txid > before_txid {
            let label = trimmed.lines().next().unwrap_or("SQL commit").trim().chars().take(68).collect::<String>();
            if let Some(bm) = self.branches.get_mut(branch_name) {
                bm.commits.push(CommitNote {
                    txid: after_txid,
                    timestamp_ms: Utc::now().timestamp_millis(),
                    label: label.clone(),
                    sql: trimmed.to_string(),
                });
            }
            self.last_command = Some(SdkCmd {
                cli: format!("litebucket sql --prefix {} --rw \"{}\"", b.prefix, label.replace('"', "\\\"")),
                node: format!("const db = openDatabase('{}', {{ sync: 'strict' }});\ndb.exec({});", b.prefix, serde_json::to_string(trimmed).unwrap()),
                python: format!("conn = litebucket.connect(\"{}\", sync=\"strict\")\nconn.executescript({})", b.prefix, serde_json::to_string(trimmed).unwrap()),
            });
        }
        let state = self.build_state(branch_name, None)?;
        Ok(serde_json::json!({ "ok": true, "queryResult": query_result, "state": state }))
    }

    fn fork_branch(
        &mut self,
        from_name: &str,
        new_name_raw: &str,
        ttl_seconds: Option<u64>,
        pin_txid: Option<u64>,
    ) -> Result<serde_json::Value, String> {
        let clean: String = new_name_raw
            .trim()
            .to_ascii_lowercase()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
            .collect();
        if clean.is_empty() || clean == "main" {
            return Err("invalid branch name".into());
        }
        if self.branches.contains_key(&clean) {
            return Err(format!("branch '{clean}' already exists"));
        }
        let src = self.branches.get(from_name).ok_or("source branch not found")?.clone();
        let dst_prefix = format!(
            "{}/{}/branches/{clean}",
            self.base_namespace.trim_matches('/'),
            self.preset_id
        );
        let ttl = ttl_seconds.filter(|&s| s > 0);
        let rep = branch_sqlite_prefix_with_store_ttl(
            Arc::clone(&self.store),
            &src.prefix,
            &dst_prefix,
            pin_txid,
            true,
            src.key.clone(),
            src.key.clone(),
            true,
            ttl,
        )
        .map_err(|e| e.to_string())?;

        self.telemetry.lock().unwrap().full_copy_bytes_saved +=
            (rep.commit_pages as u64).saturating_mul(4096);
        self.branches.insert(
            clean.clone(),
            BranchMeta {
                name: clean.clone(),
                prefix: dst_prefix.clone(),
                parent_name: Some(src.name.clone()),
                fork_txid: Some(rep.source_txid),
                virtual_cow: rep.virtual_branch,
                ttl_seconds: ttl,
                kek_version: src.kek_version,
                key: src.key.clone(),
                commits: vec![CommitNote {
                    txid: rep.dest_txid,
                    timestamp_ms: Utc::now().timestamp_millis(),
                    label: format!("Forked from {}@txid {} (1-PUT CoW)", src.name, rep.source_txid),
                    sql: format!("-- litebucket branch --from {} --to {}", src.prefix, dst_prefix),
                }],
            },
        );
        let ttl_flag = ttl.map(|s| format!(" --ttl {s}s")).unwrap_or_default();
        self.last_command = Some(SdkCmd {
            cli: format!("litebucket branch --from {} --to {}{}", src.prefix, dst_prefix, ttl_flag),
            node: format!("const {{ prefix }} = agent.fork('{clean}', {{ ttlSeconds: {} }});", ttl.map(|s| s.to_string()).unwrap_or_else(|| "null".into())),
            python: format!("cp = store.save_checkpoint(\"{clean}\", ttl_seconds={})", ttl.map(|s| s.to_string()).unwrap_or_else(|| "None".into())),
        });
        self.build_state(&clean, None)
    }

    fn set_ttl(&mut self, branch_name: &str, ttl_seconds: Option<u64>) -> Result<serde_json::Value, String> {
        let b = self.branches.get_mut(branch_name).ok_or("branch not found")?;
        let ttl = ttl_seconds.filter(|&s| s > 0);
        set_branch_ttl_with_store(Arc::clone(&self.store), &b.prefix, ttl)
            .map_err(|e| e.to_string())?;
        b.ttl_seconds = ttl;
        let pfx = b.prefix.clone();
        self.last_command = Some(SdkCmd {
            cli: format!(
                "litebucket ttl --prefix {pfx} {}",
                ttl.map(|s| format!("--ttl {s}s")).unwrap_or_else(|| "--clear".into())
            ),
            node: format!("agent.setTtl('{pfx}', {});", ttl.map(|s| s.to_string()).unwrap_or_else(|| "null".into())),
            python: format!("store.set_ttl(\"{pfx}\", {})", ttl.map(|s| s.to_string()).unwrap_or_else(|| "None".into())),
        });
        self.build_state(branch_name, None)
    }

    fn compact(&mut self, branch_name: &str) -> Result<serde_json::Value, String> {
        let b = self.branches.get(branch_name).ok_or("branch not found")?.clone();
        let mut opts = S3VfsOptions::new(&b.prefix);
        opts.sync_mode = SyncMode::Strict;
        opts.snapshot_chunk_pages = 4;
        opts.disk_cache_bytes = 0;
        opts.encryption_key = b.key.clone();
        let db = S3SqliteDb::open_with_store(Arc::clone(&self.store), opts).map_err(|e| e.to_string())?;
        db.compact_and_gc().map_err(|e| e.to_string())?;
        drop(db);
        self.last_command = Some(SdkCmd {
            cli: format!("litebucket compact --prefix {}", b.prefix),
            node: "// automatic background compaction (or S3SqliteDb::compact_and_gc())".into(),
            python: "# automatic background compaction on tail LTX threshold".into(),
        });
        self.build_state(branch_name, None)
    }

    fn rekey(&mut self, branch_name: &str) -> Result<serde_json::Value, String> {
        let b = self.branches.get_mut(branch_name).ok_or("branch not found")?;
        let cur_key = b.key.clone().unwrap_or_else(|| kek_for_version(b.kek_version));
        let next_ver = b.kek_version + 1;
        let next_key = kek_for_version(next_ver);
        rekey_envelope_with_store(
            Arc::clone(&self.store),
            &b.prefix,
            cur_key,
            next_key.clone(),
            Some(format!("kek-v{next_ver}")),
        )
        .map_err(|e| e.to_string())?;
        b.kek_version = next_ver;
        b.key = Some(next_key);
        let pfx = b.prefix.clone();
        self.last_command = Some(SdkCmd {
            cli: format!("litebucket rekey --prefix {pfx} --envelope --kek-id kek-v{next_ver}"),
            node: format!("// 1-PUT O(1) KEK rotation -> kek-v{next_ver} (0 chunks rewritten)"),
            python: format!("# 1-PUT O(1) KEK rotation -> kek-v{next_ver} (0 chunks rewritten)"),
        });
        self.build_state(branch_name, None)
    }

    fn shred(&mut self, branch_name: &str) -> Result<serde_json::Value, String> {
        if branch_name == "main" {
            return Err("cannot shred main in playground".into());
        }
        let b = self.branches.get(branch_name).ok_or("branch not found")?.clone();
        shred_prefix_with_store(Arc::clone(&self.store), &b.prefix).map_err(|e| e.to_string())?;
        self.branches.remove(branch_name);
        self.last_command = Some(SdkCmd {
            cli: format!("litebucket shred --prefix {} --yes", b.prefix),
            node: format!("shredPrefix('{}');", b.prefix),
            python: format!("litebucket.shred_prefix(\"{}\")", b.prefix),
        });
        self.build_state("main", None)
    }

    fn diff(&self, base_name: &str, branch_name: &str) -> Result<serde_json::Value, String> {
        let base = self.branches.get(base_name).ok_or("base branch not found")?;
        let br = self.branches.get(branch_name).ok_or("branch not found")?;
        let rep = diff_prefixes_with_store_opts(
            Arc::clone(&self.store),
            &base.prefix,
            &br.prefix,
            base.key.clone(),
            br.key.clone(),
            true,
            true,
            200,
        )
        .map_err(|e| e.to_string())?;
        let mut val = serde_json::to_value(&rep).map_err(|e| e.to_string())?;
        let can_ff = rep.fork_txid == Some(rep.base_txid);
        if let Some(m) = val.as_object_mut() {
            m.insert("can_fast_forward".into(), serde_json::Value::Bool(can_ff));
        }
        Ok(val)
    }

    fn promote(&mut self, branch_name: &str, target_name: &str) -> Result<serde_json::Value, String> {
        let br = self.branches.get(branch_name).ok_or("branch not found")?.clone();
        let tgt = self.branches.get(target_name).ok_or("target branch not found")?.clone();
        let exp = br.fork_txid.filter(|_| br.parent_name.as_deref() == Some(target_name));
        let rep = promote_branch_with_store(
            Arc::clone(&self.store),
            &br.prefix,
            &tgt.prefix,
            exp,
            false,
            br.key.clone(),
            tgt.key.clone(),
        )
        .map_err(|e| e.to_string())?;
        if let Some(tm) = self.branches.get_mut(target_name) {
            tm.commits.push(CommitNote {
                txid: rep.new_target_txid,
                timestamp_ms: Utc::now().timestamp_millis(),
                label: format!("Fast-forward CAS promote from {branch_name}"),
                sql: format!("-- litebucket promote --from {} --to {}", br.prefix, tgt.prefix),
            });
        }
        self.last_command = Some(SdkCmd {
            cli: format!(
                "litebucket promote --from {} --to {} --expect-txid {}",
                br.prefix, tgt.prefix, rep.previous_target_txid
            ),
            node: format!(
                "agent.promote('{}', {{ expectParentTxid: {} }});",
                br.prefix, rep.previous_target_txid
            ),
            python: format!(
                "store.promote(\"{}\", expect_parent_txid={})",
                br.prefix, rep.previous_target_txid
            ),
        });
        let state = self.build_state(target_name, None)?;
        Ok(serde_json::json!({
            "mode": "fast_forward",
            "applied": true,
            "previous_target_txid": rep.previous_target_txid,
            "new_target_txid": rep.new_target_txid,
            "state": state,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn merge(
        &mut self,
        branch_name: &str,
        target_name: &str,
        on_conflict: &str,
        granularity_raw: &str,
        conflict_overrides_raw: BTreeMap<String, String>,
        validate_sql: Vec<String>,
        dry_run: bool,
    ) -> Result<serde_json::Value, String> {
        let br = self.branches.get(branch_name).ok_or("branch not found")?.clone();
        let tgt = self.branches.get(target_name).ok_or("target branch not found")?.clone();
        let policy = MergeConflictPolicy::parse(on_conflict).map_err(|e| e.to_string())?;
        let granularity = MergeGranularity::parse(granularity_raw).map_err(|e| e.to_string())?;
        let mut conflict_overrides = BTreeMap::new();
        for (k, v) in conflict_overrides_raw {
            conflict_overrides.insert(
                k,
                MergeConflictPolicy::parse(&v).map_err(|e| e.to_string())?,
            );
        }
        let opts = LogicalMergeOptions {
            policy,
            granularity,
            dry_run,
            conflict_overrides,
            validate_sql: validate_sql.clone(),
            dirty_tables_hint: None,
            dirty_row_scopes_hint: None,
            check_all_foreign_keys: false,
        };
        let rep = merge_branch_with_store_opts(
            Arc::clone(&self.store),
            &br.prefix,
            &tgt.prefix,
            None,
            None,
            &opts,
            br.key.clone(),
            tgt.key.clone(),
        )
        .map_err(|e| e.to_string())?;
        if rep.applied && !dry_run && rep.new_target_txid > rep.previous_target_txid
            && let Some(tm) = self.branches.get_mut(target_name)
        {
            tm.commits.push(CommitNote {
                txid: rep.new_target_txid,
                timestamp_ms: Utc::now().timestamp_millis(),
                label: format!("3-way SQL merge ({granularity_raw}) from {branch_name} ({})", rep.mode),
                sql: format!(
                    "-- litebucket merge --from {} --to {} --granularity {granularity_raw} --on-conflict {on_conflict}",
                    br.prefix, tgt.prefix
                ),
            });
        }
        let val_flag = if validate_sql.is_empty() {
            String::new()
        } else {
            format!(" --validate-sql \"{}\"", validate_sql[0])
        };
        self.last_command = Some(SdkCmd {
            cli: format!(
                "litebucket merge --from {} --to {} --granularity {granularity_raw} --on-conflict {on_conflict}{val_flag}",
                br.prefix, tgt.prefix
            ),
            node: format!(
                "agent.merge('{}', {{ granularity: '{granularity_raw}', onConflict: '{on_conflict}' }});",
                br.prefix
            ),
            python: format!(
                "store.merge(\"{}\", granularity=\"{granularity_raw}\", on_conflict=\"{on_conflict}\")",
                br.prefix
            ),
        });
        let state = self.build_state(target_name, None)?;
        let mut v = serde_json::to_value(&rep).map_err(|e| e.to_string())?;
        if let Some(m) = v.as_object_mut() {
            m.insert("state".into(), state);
        }
        Ok(v)
    }
}

type SharedCore = Arc<Mutex<PlaygroundCore>>;

#[derive(Deserialize)]
struct StateQuery {
    branch: Option<String>,
    txid: Option<u64>,
}

#[derive(Deserialize)]
struct PresetReq {
    #[serde(rename = "presetId")]
    preset_id: String,
}

#[derive(Deserialize)]
struct SqlReq {
    branch: String,
    sql: String,
}

#[derive(Deserialize)]
struct BranchReq {
    from: String,
    name: String,
    #[serde(rename = "ttlSeconds")]
    ttl_seconds: Option<u64>,
    #[serde(rename = "pinTxid")]
    pin_txid: Option<u64>,
}

#[derive(Deserialize)]
struct TtlReq {
    branch: String,
    #[serde(rename = "ttlSeconds")]
    ttl_seconds: Option<u64>,
}

#[derive(Deserialize)]
struct BranchOnlyReq {
    branch: String,
}

#[derive(Deserialize)]
struct DiffReq {
    base: String,
    branch: String,
}

#[derive(Deserialize)]
struct PromoteReq {
    branch: String,
    target: Option<String>,
}

#[derive(Deserialize)]
struct MergeReq {
    branch: String,
    target: Option<String>,
    #[serde(rename = "onConflict")]
    on_conflict: Option<String>,
    granularity: Option<String>,
    #[serde(rename = "conflictOverrides", default)]
    conflict_overrides: BTreeMap<String, String>,
    #[serde(rename = "validateSql", default)]
    validate_sql: Vec<String>,
    #[serde(rename = "dryRun")]
    dry_run: Option<bool>,
}

fn json_result(res: Result<serde_json::Value, String>) -> impl IntoResponse {
    match res {
        Ok(v) => (StatusCode::OK, Json(v)),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "ok": false, "error": e })),
        ),
    }
}

async fn run_core<F>(core: SharedCore, f: F) -> impl IntoResponse
where
    F: FnOnce(&mut PlaygroundCore) -> Result<serde_json::Value, String> + Send + 'static,
{
    let res = tokio::task::spawn_blocking(move || {
        let mut g = core.lock().map_err(|_| "playground lock poisoned".to_string())?;
        f(&mut g)
    })
    .await
    .map_err(|e| e.to_string())
    .and_then(|r| r);
    json_result(res)
}

pub fn build_router(
    store: Arc<dyn BlockingObjectStore>,
    base_namespace: String,
) -> Result<Router, String> {
    let telemetry = Arc::new(Mutex::new(WireTelemetry::default()));
    let wrapped: Arc<dyn BlockingObjectStore> = Arc::new(TelemetryStore {
        inner: store,
        telemetry: Arc::clone(&telemetry),
    });
    let core = Arc::new(Mutex::new(PlaygroundCore::new(
        wrapped,
        telemetry,
        base_namespace,
    )?));
    let html_page = Arc::new(live_playground_html());

    Ok(Router::new()
        .route(
            "/",
            get({
                let h = Arc::clone(&html_page);
                move || async move { Html((*h).clone()) }
            }),
        )
        .route(
            "/api/state",
            get(|State(core): State<SharedCore>, Query(q): Query<StateQuery>| async move {
                let br = q.branch.unwrap_or_else(|| "main".into());
                run_core(core, move |c| c.build_state(&br, q.txid)).await
            }),
        )
        .route(
            "/api/preset",
            post(|State(core): State<SharedCore>, Json(req): Json<PresetReq>| async move {
                run_core(core, move |c| c.reset_preset(&req.preset_id)).await
            }),
        )
        .route(
            "/api/sql",
            post(|State(core): State<SharedCore>, Json(req): Json<SqlReq>| async move {
                run_core(core, move |c| c.exec_sql(&req.branch, &req.sql)).await
            }),
        )
        .route(
            "/api/branch",
            post(|State(core): State<SharedCore>, Json(req): Json<BranchReq>| async move {
                run_core(core, move |c| {
                    c.fork_branch(&req.from, &req.name, req.ttl_seconds, req.pin_txid)
                })
                .await
            }),
        )
        .route(
            "/api/ttl",
            post(|State(core): State<SharedCore>, Json(req): Json<TtlReq>| async move {
                run_core(core, move |c| c.set_ttl(&req.branch, req.ttl_seconds)).await
            }),
        )
        .route(
            "/api/compact",
            post(|State(core): State<SharedCore>, Json(req): Json<BranchOnlyReq>| async move {
                run_core(core, move |c| c.compact(&req.branch)).await
            }),
        )
        .route(
            "/api/rekey",
            post(|State(core): State<SharedCore>, Json(req): Json<BranchOnlyReq>| async move {
                run_core(core, move |c| c.rekey(&req.branch)).await
            }),
        )
        .route(
            "/api/shred",
            post(|State(core): State<SharedCore>, Json(req): Json<BranchOnlyReq>| async move {
                run_core(core, move |c| c.shred(&req.branch)).await
            }),
        )
        .route(
            "/api/diff",
            post(|State(core): State<SharedCore>, Json(req): Json<DiffReq>| async move {
                run_core(core, move |c| c.diff(&req.base, &req.branch)).await
            }),
        )
        .route(
            "/api/promote",
            post(|State(core): State<SharedCore>, Json(req): Json<PromoteReq>| async move {
                let tgt = req.target.unwrap_or_else(|| "main".into());
                run_core(core, move |c| c.promote(&req.branch, &tgt)).await
            }),
        )
        .route(
            "/api/merge",
            post(|State(core): State<SharedCore>, Json(req): Json<MergeReq>| async move {
                let tgt = req.target.unwrap_or_else(|| "main".into());
                let policy = req.on_conflict.unwrap_or_else(|| "fail".into());
                let gran = req.granularity.unwrap_or_else(|| "column".into());
                let dry = req.dry_run.unwrap_or(false);
                run_core(core, move |c| {
                    c.merge(
                        &req.branch,
                        &tgt,
                        &policy,
                        &gran,
                        req.conflict_overrides,
                        req.validate_sql,
                        dry,
                    )
                })
                .await
            }),
        )
        .with_state(core))
}

pub async fn cmd_playground(
    args: &[String],
) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let mut listen = "127.0.0.1:8080".to_string();
    let mut prefix = "playground".to_string();
    let mut memory = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--listen" if i + 1 < args.len() => {
                listen = args[i + 1].clone();
                i += 2;
            }
            "--prefix" if i + 1 < args.len() => {
                prefix = args[i + 1].clone();
                i += 2;
            }
            "--memory" => {
                memory = true;
                i += 1;
            }
            _ => i += 1,
        }
    }

    let store: Arc<dyn BlockingObjectStore> = if memory {
        Arc::new(PlaygroundMemStore::default())
    } else {
        match S3Config::from_env() {
            Ok(cfg) => Arc::new(BlockingS3Client::new(cfg)?),
            Err(_) => {
                eprintln!(
                    "litebucket playground: no S3/R2 env vars found; starting with in-memory CAS object store (--memory)"
                );
                Arc::new(PlaygroundMemStore::default())
            }
        }
    };

    let router = tokio::task::spawn_blocking(move || build_router(store, prefix))
        .await?
        .map_err(|e| format!("failed to initialize playground: {e}"))?;

    let listener = tokio::net::TcpListener::bind(&listen).await?;
    let bound = listener.local_addr()?;
    println!("LiteBucket Interactive Playground running at http://{bound}/");
    println!("Press Ctrl-C to stop.");
    axum::serve(listener, router).await?;
    Ok(0)
}
