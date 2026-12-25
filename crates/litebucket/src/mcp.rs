//! First-class, least-privilege SQLite State-Management MCP Server (RFC §8, §16, §17).
//!
//! - Runs over stdio JSON-RPC 2.0 (`litebucket mcp --stdio --root <dir> --profile <...>`)
//!   AND is embeddable in-process via [`McpServer::handle_message`].
//! - **Server-side security enforcement (never prompt-based!):**
//!   - Canonicalized `--root` confinement + optional `--allow-db` tenant allowlist (blocks `..`,
//!     symlinks escaping `--root`, arbitrary filesystem paths, and cross-tenant access).
//!   - 4 strict capability profiles: `observer` (default, read-only), `sandbox` (isolated branch
//!     writes + changeset capture + validation + selective recovery staging), `operator`
//!     (authorized immutable changeset apply + validated merge + revert), and `admin` (restore +
//!     branch deletion).
//!   - Real SQLite C Authorizer (`install_sqlite_authorizer`) + progress-handler CPU/time budget
//!     (`install_query_budget`) + bounded row limits on every `query` and `execute` connection.
//!   - Metadata-only audit trail recorded in the local catalog `audit_log` on every call.

#[path = "mcp_overlays.rs"]
mod overlays;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{
    LocalBranchRepo, LogicalMergeOptions, MergeConflictPolicy, MergeGranularity,
    RecoverSelectiveRequest, SqliteSandboxMode, SqliteTableAccessPolicy, install_query_budget,
    install_sqlite_authorizer_with_policy, list_user_tables_meta,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Least-privilege capability profile enforced server-side on every MCP tool & resource call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum McpProfile {
    Observer = 0,
    Sandbox = 1,
    Operator = 2,
    Admin = 3,
}

impl McpProfile {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "observer" | "read" | "readonly" | "ro" => Ok(Self::Observer),
            "sandbox" | "branch" => Ok(Self::Sandbox),
            "operator" | "apply" => Ok(Self::Operator),
            "admin" | "administrator" => Ok(Self::Admin),
            other => Err(format!(
                "unknown MCP profile '{other}' (expected observer|sandbox|operator|admin)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Observer => "observer",
            Self::Sandbox => "sandbox",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }
}

/// Fine-grained server-side authorization policy enforced independently of tool descriptions (P1-05).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct McpPolicyConfig {
    /// Optional explicit allowlist of MCP tool names (e.g. `["inspect", "query", "verify"]`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_operations: Option<BTreeSet<String>>,
    /// Explicit denylist of MCP tool names (takes precedence over `allowed_operations`).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub denied_operations: BTreeSet<String>,
    /// Optional explicit allowlist of branch names accessible via MCP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_branches: Option<BTreeSet<String>>,
    /// Explicit denylist of branch names (takes precedence over `allowed_branches`).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub denied_branches: BTreeSet<String>,
    /// Kernel-level SQLite table allow/deny lists enforced inside `sqlite3_set_authorizer`.
    #[serde(default)]
    pub table_policy: SqliteTableAccessPolicy,
    /// When set, `apply_changeset`, `merge`, and `revert` MUST supply a matching `approval_token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_approval_token_for_apply: Option<String>,
    /// When set, `restore` MUST supply a matching `approval_token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_approval_token_for_restore: Option<String>,
}

#[derive(Debug, Clone)]
pub struct McpServerConfig {
    pub root_dir: PathBuf,
    pub profile: McpProfile,
    pub actor: String,
    pub allowed_dbs: Option<BTreeSet<String>>,
    pub max_rows: usize,
    pub query_timeout_ms: u64,
    pub policy: McpPolicyConfig,
}

impl McpServerConfig {
    pub fn new(root_dir: PathBuf, profile: McpProfile) -> Self {
        Self {
            root_dir,
            profile,
            actor: format!("mcp:{}", profile.as_str()),
            allowed_dbs: None,
            max_rows: 200,
            query_timeout_ms: 2_000,
            policy: McpPolicyConfig::default(),
        }
    }
}

pub struct McpServer {
    cfg: McpServerConfig,
    canonical_root: PathBuf,
}

impl McpServer {
    pub fn new(cfg: McpServerConfig) -> Result<Self, String> {
        let canonical_root = fs::canonicalize(&cfg.root_dir).map_err(|e| {
            format!(
                "MCP root '{}' cannot be canonicalized: {e}",
                cfg.root_dir.display()
            )
        })?;
        if !canonical_root.is_dir() {
            return Err(format!(
                "MCP root '{}' is not a directory",
                canonical_root.display()
            ));
        }
        Ok(Self {
            cfg,
            canonical_root,
        })
    }

    /// Run newline-delimited JSON-RPC 2.0 MCP loop on `stdin`/`stdout`.
    pub fn run_stdio(&self) -> Result<(), String> {
        let stdin = std::io::stdin();
        let stdout = std::io::stdout();
        let mut out = stdout.lock();
        for line in stdin.lock().lines() {
            let line = line.map_err(|e| format!("MCP stdin read error: {e}"))?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let req: Value = match serde_json::from_str(trimmed) {
                Ok(v) => v,
                Err(e) => {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": Value::Null,
                        "error": { "code": -32700, "message": format!("Parse error: {e}") }
                    });
                    writeln!(out, "{resp}").map_err(|e| e.to_string())?;
                    out.flush().map_err(|e| e.to_string())?;
                    continue;
                }
            };
            if let Some(resp) = self.handle_message(&req) {
                writeln!(out, "{resp}").map_err(|e| e.to_string())?;
                out.flush().map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }

    /// Handle a single JSON-RPC 2.0 MCP message (returns `None` for notifications without `id`).
    pub fn handle_message(&self, req: &Value) -> Option<Value> {
        let id = req.get("id").cloned();
        let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        // Notifications have no `id` and expect no JSON-RPC response.
        if id.is_none() && method.starts_with("notifications/") {
            return None;
        }
        let id_val = id.unwrap_or(Value::Null);

        let result: Result<Value, (i64, String)> = match method {
            "initialize" => Ok(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {},
                    "resources": {},
                    "prompts": {}
                },
                "serverInfo": {
                    "name": "litebucket-mcp",
                    "version": env!("CARGO_PKG_VERSION"),
                    "profile": self.cfg.profile.as_str()
                }
            })),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({ "tools": self.tools_manifest() })),
            "tools/call" => self.handle_tool_call(&params),
            "resources/list" => Ok(json!({ "resources": self.resources_manifest() })),
            "resources/read" => self.handle_resource_read(&params),
            "prompts/list" => Ok(json!({ "prompts": prompts_manifest() })),
            "prompts/get" => self.handle_prompt_get(&params),
            other => Err((-32601, format!("Method not found: {other}"))),
        };

        Some(match result {
            Ok(v) => json!({ "jsonrpc": "2.0", "id": id_val, "result": v }),
            Err((code, message)) => json!({
                "jsonrpc": "2.0",
                "id": id_val,
                "error": { "code": code, "message": message }
            }),
        })
    }

    fn discover_databases(&self) -> Vec<(String, PathBuf)> {
        let mut out = Vec::new();
        let Ok(entries) = fs::read_dir(&self.canonical_root) else {
            return out;
        };
        for ent in entries.flatten() {
            let p = ent.path();
            if !p.is_file() {
                continue;
            }
            let Some(name) = p.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            if !(name.ends_with(".sqlite3") || name.ends_with(".sqlite") || name.ends_with(".db")) {
                continue;
            }
            let db_id = name
                .trim_end_matches(".sqlite3")
                .trim_end_matches(".sqlite")
                .trim_end_matches(".db")
                .to_string();
            if let Some(ref allow) = self.cfg.allowed_dbs
                && !allow.contains(&db_id)
                && !allow.contains(name)
            {
                continue;
            }
            if let Ok(canon) = fs::canonicalize(&p)
                && canon.starts_with(&self.canonical_root)
            {
                out.push((db_id, canon));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn resolve_db(&self, db_id: &str) -> Result<(String, PathBuf), String> {
        let clean = db_id.trim();
        if clean.is_empty()
            || clean.contains('/')
            || clean.contains('\\')
            || clean.contains("..")
            || clean.contains('\0')
            || clean.starts_with('.')
        {
            return Err(format!(
                "invalid database identifier '{db_id}': path traversal or path separators denied"
            ));
        }
        let dbs = self.discover_databases();
        for (id, path) in dbs {
            let fname = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if id == clean || fname == clean {
                return Ok((id, path));
            }
        }
        Err(format!(
            "database '{db_id}' is not registered or not authorized in this MCP scope"
        ))
    }

    fn open_or_init_repo(&self, db_path: &Path, allow_auto_init: bool) -> Result<LocalBranchRepo, String> {
        match LocalBranchRepo::open(db_path) {
            Ok(r) => Ok(r),
            Err(_) if allow_auto_init => LocalBranchRepo::init(db_path)
                .map(|(r, _)| r)
                .map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        }
    }

    fn require_profile(&self, min_profile: McpProfile, tool: &str) -> Result<(), String> {
        if self.cfg.profile < min_profile {
            return Err(format!(
                "permission denied: tool '{tool}' requires profile '{}' (current profile is '{}')",
                min_profile.as_str(),
                self.cfg.profile.as_str()
            ));
        }
        if self.cfg.policy.denied_operations.contains(tool) {
            return Err(format!(
                "permission denied by policy: operation '{tool}' is explicitly denied"
            ));
        }
        if let Some(ref allow) = self.cfg.policy.allowed_operations
            && !allow.contains(tool)
        {
            return Err(format!(
                "permission denied by policy: operation '{tool}' is not in allowed_operations"
            ));
        }
        Ok(())
    }

    fn require_branch_allowed(&self, branch: &str, tool: &str) -> Result<(), String> {
        if self.cfg.policy.denied_branches.contains(branch) {
            return Err(format!(
                "permission denied by policy: branch '{branch}' is denied for '{tool}'"
            ));
        }
        if let Some(ref allow) = self.cfg.policy.allowed_branches
            && !allow.contains(branch)
        {
            return Err(format!(
                "permission denied by policy: branch '{branch}' is not in allowed_branches for '{tool}'"
            ));
        }
        Ok(())
    }

    fn require_approval_token(
        &self,
        expected: Option<&str>,
        provided: Option<&str>,
        tool: &str,
    ) -> Result<(), String> {
        let Some(exp) = expected else {
            return Ok(());
        };
        let ok = provided.is_some_and(|p| constant_time_eq(p.as_bytes(), exp.as_bytes()));
        if !ok {
            return Err(format!(
                "permission denied by policy: tool '{tool}' requires valid 'approval_token'"
            ));
        }
        Ok(())
    }

    fn handle_tool_call(&self, params: &Value) -> Result<Value, (i64, String)> {
        let tool = params
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| (-32602, "missing tool 'name'".to_string()))?;
        let args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));

        let outcome = self.dispatch_tool(tool, &args);
        match outcome {
            Ok(payload) => Ok(json!({
                "content": [{
                    "type": "text",
                    "text": serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string())
                }],
                "structuredContent": payload,
                "isError": false
            })),
            Err(err_msg) => Ok(json!({
                "content": [{
                    "type": "text",
                    "text": err_msg
                }],
                "isError": true
            })),
        }
    }

    fn dispatch_tool(&self, tool: &str, args: &Value) -> Result<Value, String> {
        let req_str = |k: &str| -> Result<String, String> {
            args.get(k)
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .ok_or_else(|| format!("missing required string argument '{k}'"))
        };
        let opt_str = |k: &str| -> Option<String> {
            args.get(k).and_then(|v| v.as_str()).map(str::to_string)
        };

        let db_id = req_str("database")?;
        let (resolved_id, db_path) = self.resolve_db(&db_id)?;

        // Capability profile enforcement BEFORE opening/mutating state!
        let required = match tool {
            "inspect" | "query" | "history" | "branch_list" | "diff" | "verify" | "audit_log" => {
                McpProfile::Observer
            }
            "checkpoint" | "branch" | "execute" | "create_changeset" | "validate"
            | "recover_selective" => McpProfile::Sandbox,
            "apply_changeset" | "merge" | "revert" => McpProfile::Operator,
            "restore" | "delete_branch" => McpProfile::Admin,
            other if overlays::profile(other).is_some() => overlays::profile(other).unwrap(),
            other => return Err(format!("unknown MCP tool '{other}'")),
        };
        if let Err(denied) = self.require_profile(required, tool) {
            if let Ok(repo) = LocalBranchRepo::open(&db_path) {
                repo.record_audit(
                    &self.cfg.actor,
                    self.cfg.profile.as_str(),
                    tool,
                    &resolved_id,
                    None,
                    None,
                    "denied",
                    Some(&denied),
                );
            }
            return Err(denied);
        }

        if overlays::profile(tool).is_some() {
            let outcome = self.overlay_tool(tool, &db_path, args);
            if let Ok(repo) = LocalBranchRepo::open(&db_path) {
                repo.record_audit(
                    &self.cfg.actor,
                    self.cfg.profile.as_str(),
                    tool,
                    &resolved_id,
                    None,
                    args.get("sha256").and_then(Value::as_str),
                    if outcome.is_ok() { "allowed" } else { "denied" },
                    None,
                );
            }
            return outcome;
        }
        let allow_auto_init = self.cfg.profile >= McpProfile::Sandbox;
        match tool {
            "inspect" => {
                let conn = Connection::open_with_flags(
                    &db_path,
                    litebucket_vfs::rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .map_err(|e| e.to_string())?;
                let tables = list_user_tables_meta(&conn).map_err(|e| e.to_string())?;
                let table_names: Vec<String> = tables
                    .keys()
                    .filter(|t| self.cfg.policy.table_policy.permits_table(t))
                    .cloned()
                    .collect();
                let size_bytes = fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
                let repo_info = if let Ok(repo) = LocalBranchRepo::open(&db_path) {
                    let branches = repo.list_branches().unwrap_or_default();
                    let revs = repo.log(None, 5).unwrap_or_default();
                    repo.record_audit(
                        &self.cfg.actor,
                        self.cfg.profile.as_str(),
                        "inspect",
                        &resolved_id,
                        None,
                        None,
                        "allowed",
                        None,
                    );
                    json!({
                        "initialized": true,
                        "branch_count": branches.len(),
                        "branches": branches.iter().map(|b| &b.name).collect::<Vec<_>>(),
                        "recent_revisions": revs.iter().map(|r| &r.rev_id).collect::<Vec<_>>()
                    })
                } else {
                    json!({ "initialized": false })
                };
                Ok(json!({
                    "database": resolved_id,
                    "size_bytes": size_bytes,
                    "tables": table_names,
                    "state_repo": repo_info,
                    "profile": self.cfg.profile.as_str()
                }))
            }

            "query" => {
                let sql = req_str("sql")?;
                let target = opt_str("target").unwrap_or_else(|| "main".into());
                if !target.starts_with("rev-") {
                    self.require_branch_allowed(&target, "query")?;
                }
                let max_rows = args
                    .get("max_rows")
                    .and_then(|v| v.as_u64())
                    .map(|n| (n as usize).min(1000))
                    .unwrap_or(self.cfg.max_rows);
                if let Ok(repo) = LocalBranchRepo::open(&db_path) {
                    let res = repo
                        .query_readonly_with_policy(
                            &target,
                            &sql,
                            max_rows,
                            self.cfg.query_timeout_ms,
                            &self.cfg.policy.table_policy,
                        )
                        .map_err(|e| {
                            repo.record_audit(
                                &self.cfg.actor,
                                self.cfg.profile.as_str(),
                                "query",
                                &format!("{resolved_id}:{target}"),
                                None,
                                None,
                                "denied",
                                Some(&e.to_string()),
                            );
                            e.to_string()
                        })?;
                    repo.record_audit(
                        &self.cfg.actor,
                        self.cfg.profile.as_str(),
                        "query",
                        &format!("{resolved_id}:{target}"),
                        None,
                        None,
                        "allowed",
                        Some(&format!("rows={}", res.rows.len())),
                    );
                    serde_json::to_value(res).map_err(|e| e.to_string())
                } else {
                    if target != "main" {
                        return Err(format!(
                            "database '{resolved_id}' has no branch/revision '{target}' (not initialized)"
                        ));
                    }
                    let mut conn = Connection::open_with_flags(
                        &db_path,
                        litebucket_vfs::rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    )
                    .map_err(|e| e.to_string())?;
                    install_sqlite_authorizer_with_policy(
                        &mut conn,
                        SqliteSandboxMode::ReadOnly,
                        &self.cfg.policy.table_policy,
                    )
                    .map_err(|e| e.to_string())?;
                    let timed_out = install_query_budget(
                        &mut conn,
                        Duration::from_millis(self.cfg.query_timeout_ms),
                    );
                    let mut stmt = conn
                        .prepare(&sql)
                        .map_err(|e| format!("read-only query rejected: {e}"))?;
                    let columns: Vec<String> = stmt
                        .column_names()
                        .map(str::to_string)
                        .collect();
                    let mut qrows = stmt.query([]).map_err(|e| e.to_string())?;
                    let mut rows = Vec::new();
                    let mut truncated = false;
                    loop {
                        match qrows.next() {
                            Ok(Some(r)) => {
                                if rows.len() >= max_rows {
                                    truncated = true;
                                    break;
                                }
                                let mut vals = Vec::with_capacity(columns.len());
                                for i in 0..columns.len() {
                                    let v: litebucket_vfs::rusqlite::types::Value =
                                        r.get(i).map_err(|e| e.to_string())?;
                                    vals.push(val_to_json(v));
                                }
                                rows.push(vals);
                            }
                            Ok(None) => break,
                            Err(e) => {
                                if timed_out.load(Ordering::Relaxed) {
                                    return Err(format!(
                                        "query exceeded {} ms budget",
                                        self.cfg.query_timeout_ms
                                    ));
                                }
                                return Err(e.to_string());
                            }
                        }
                    }
                    Ok(json!({ "columns": columns, "rows": rows, "truncated": truncated }))
                }
            }

            "history" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let branch = opt_str("branch");
                let limit = args
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| (n as usize).min(200))
                    .unwrap_or(50);
                let revs = repo
                    .log(branch.as_deref(), limit)
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(revs).map_err(|e| e.to_string())
            }

            "branch_list" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let branches = repo.list_branches().map_err(|e| e.to_string())?;
                serde_json::to_value(branches).map_err(|e| e.to_string())
            }

            "checkpoint" => {
                let repo = self.open_or_init_repo(&db_path, allow_auto_init)?;
                let branch = opt_str("branch").unwrap_or_else(|| "main".into());
                let label = opt_str("label");
                let rev = repo
                    .checkpoint(&branch, label.as_deref())
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(rev).map_err(|e| e.to_string())
            }

            "branch" => {
                let repo = self.open_or_init_repo(&db_path, allow_auto_init)?;
                let name = req_str("name")?;
                let from = opt_str("from").unwrap_or_else(|| "main".into());
                let from_rev = opt_str("from_rev_id");
                let ttl_secs = args.get("ttl_secs").and_then(|v| v.as_u64());
                let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
                let info = repo
                    .branch(&from, &name, from_rev.as_deref(), ttl_secs, force)
                    .map_err(|e| e.to_string())?;
                repo.record_audit(
                    &self.cfg.actor,
                    self.cfg.profile.as_str(),
                    "branch",
                    &format!("{resolved_id}:{name}"),
                    info.fork_rev_id.as_deref(),
                    None,
                    "allowed",
                    None,
                );
                serde_json::to_value(info).map_err(|e| e.to_string())
            }

            "execute" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let branch = req_str("branch")?;
                if branch.trim() == "main" {
                    repo.record_audit(
                        &self.cfg.actor,
                        self.cfg.profile.as_str(),
                        "execute",
                        &format!("{resolved_id}:main"),
                        None,
                        None,
                        "denied",
                        Some("direct SQL writes on 'main' forbidden; use an isolated branch + changeset"),
                    );
                    return Err(
                        "permission denied: MCP 'execute' cannot mutate 'main' directly; create an isolated branch, execute there, and apply an immutable changeset"
                            .into(),
                    );
                }
                self.require_branch_allowed(&branch, "execute")?;
                let sql = req_str("sql")?;
                let mut conn = repo
                    .open_branch_conn(&branch)
                    .map_err(|e| e.to_string())?;
                conn.execute_batch("PRAGMA foreign_keys = ON;")
                    .map_err(|e| e.to_string())?;
                install_sqlite_authorizer_with_policy(
                    &mut conn,
                    SqliteSandboxMode::IsolatedBranchWrite,
                    &self.cfg.policy.table_policy,
                )
                .map_err(|e| e.to_string())?;
                let timed_out = install_query_budget(
                    &mut conn,
                    Duration::from_millis(self.cfg.query_timeout_ms),
                );
                if let Err(e) = conn.execute_batch(&sql) {
                    if timed_out.load(Ordering::Relaxed) {
                        return Err(format!(
                            "branch SQL execution exceeded {} ms budget",
                            self.cfg.query_timeout_ms
                        ));
                    }
                    return Err(format!("branch SQL rejected: {e}"));
                }
                repo.record_audit(
                    &self.cfg.actor,
                    self.cfg.profile.as_str(),
                    "execute",
                    &format!("{resolved_id}:{branch}"),
                    None,
                    None,
                    "allowed",
                    None,
                );
                Ok(json!({ "ok": true, "database": resolved_id, "branch": branch }))
            }

            "diff" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let branch = req_str("branch")?;
                let base = opt_str("base").unwrap_or_else(|| "main".into());
                let from_fork = args
                    .get("from_fork")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let include_rows = args
                    .get("include_rows")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let max_rows = args
                    .get("max_rows")
                    .and_then(|v| v.as_u64())
                    .map(|n| (n as usize).min(500))
                    .unwrap_or(100);
                let rep = repo
                    .diff(&base, &branch, from_fork, include_rows, max_rows)
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(rep).map_err(|e| e.to_string())
            }

            "create_changeset" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let branch = req_str("branch")?;
                let target = opt_str("target").unwrap_or_else(|| "main".into());
                let base_rev = opt_str("base_rev_id");
                let cs = repo
                    .create_changeset(&branch, &target, base_rev.as_deref())
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(cs).map_err(|e| e.to_string())
            }

            "validate" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let cs_id = req_str("changeset_id")?;
                let opts = parse_merge_opts_from_json(args)?;
                let rep = repo
                    .validate_changeset(&cs_id, &opts)
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(rep).map_err(|e| e.to_string())
            }

            "apply_changeset" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let cs_id = req_str("changeset_id")?;
                if let Err(denied) = self.require_approval_token(
                    self.cfg.policy.require_approval_token_for_apply.as_deref(),
                    opt_str("approval_token").as_deref(),
                    "apply_changeset",
                ) {
                    repo.record_audit(
                        &self.cfg.actor,
                        self.cfg.profile.as_str(),
                        "apply_changeset",
                        &resolved_id,
                        None,
                        Some(&cs_id),
                        "denied",
                        Some(&denied),
                    );
                    return Err(denied);
                }
                let opts = parse_merge_opts_from_json(args)?;
                let rep = repo
                    .apply_changeset(&cs_id, &opts)
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(rep).map_err(|e| e.to_string())
            }

            "merge" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let branch = req_str("branch")?;
                let target = opt_str("target").unwrap_or_else(|| "main".into());
                self.require_branch_allowed(&branch, "merge")?;
                self.require_branch_allowed(&target, "merge")?;
                if let Err(denied) = self.require_approval_token(
                    self.cfg.policy.require_approval_token_for_apply.as_deref(),
                    opt_str("approval_token").as_deref(),
                    "merge",
                ) {
                    repo.record_audit(
                        &self.cfg.actor,
                        self.cfg.profile.as_str(),
                        "merge",
                        &format!("{resolved_id}:{target}"),
                        None,
                        None,
                        "denied",
                        Some(&denied),
                    );
                    return Err(denied);
                }
                let base_rev = opt_str("base_rev_id");
                let opts = parse_merge_opts_from_json(args)?;
                let rep = repo
                    .merge(&branch, &target, base_rev.as_deref(), &opts)
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(rep).map_err(|e| e.to_string())
            }

            "verify" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let target = opt_str("target").unwrap_or_else(|| "main".into());
                let rep = repo.verify(&target).map_err(|e| e.to_string())?;
                serde_json::to_value(rep).map_err(|e| e.to_string())
            }

            "recover_selective" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let from_rev_id = req_str("from_rev_id")?;
                let target_branch = opt_str("target").unwrap_or_else(|| "main".into());
                let tables: Vec<String> = args
                    .get("tables")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                let include_modified = args
                    .get("include_modified")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let include_fk_dependencies = args
                    .get("include_fk_dependencies")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let validate_sql: Vec<String> = args
                    .get("validate_sql")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                let req = RecoverSelectiveRequest {
                    from_rev_id,
                    target_branch,
                    repair_branch_name: opt_str("repair_branch_name"),
                    tables,
                    row_pks: BTreeMap::new(),
                    include_modified,
                    include_fk_dependencies,
                    validate_sql,
                    ttl_secs: args.get("ttl_secs").and_then(|v| v.as_u64()),
                    actor: Some(self.cfg.actor.clone()),
                };
                let rep = repo.recover_selective(&req).map_err(|e| e.to_string())?;
                serde_json::to_value(rep).map_err(|e| e.to_string())
            }

            "revert" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let from_rev_id = req_str("from_rev_id")?;
                let to_rev_id = req_str("to_rev_id")?;
                let target = opt_str("target").unwrap_or_else(|| "main".into());
                self.require_branch_allowed(&target, "revert")?;
                if let Err(denied) = self.require_approval_token(
                    self.cfg.policy.require_approval_token_for_apply.as_deref(),
                    opt_str("approval_token").as_deref(),
                    "revert",
                ) {
                    repo.record_audit(
                        &self.cfg.actor,
                        self.cfg.profile.as_str(),
                        "revert",
                        &format!("{resolved_id}:{target}"),
                        Some(&from_rev_id),
                        None,
                        "denied",
                        Some(&denied),
                    );
                    return Err(denied);
                }
                let opts = parse_merge_opts_from_json(args)?;
                let rep = repo
                    .revert_revisions(&from_rev_id, &to_rev_id, &target, &opts)
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(rep).map_err(|e| e.to_string())
            }

            "restore" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let rev_id = req_str("rev_id")?;
                let target = opt_str("target").unwrap_or_else(|| "main".into());
                self.require_branch_allowed(&target, "restore")?;
                if let Err(denied) = self.require_approval_token(
                    self.cfg.policy.require_approval_token_for_restore.as_deref(),
                    opt_str("approval_token").as_deref(),
                    "restore",
                ) {
                    repo.record_audit(
                        &self.cfg.actor,
                        self.cfg.profile.as_str(),
                        "restore",
                        &format!("{resolved_id}:{target}"),
                        Some(&rev_id),
                        None,
                        "denied",
                        Some(&denied),
                    );
                    return Err(denied);
                }
                let rev = repo
                    .restore_revision(&rev_id, &target)
                    .map_err(|e| e.to_string())?;
                serde_json::to_value(rev).map_err(|e| e.to_string())
            }

            "delete_branch" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let branch = req_str("branch")?;
                repo.shred_branch(&branch).map_err(|e| e.to_string())?;
                repo.record_audit(
                    &self.cfg.actor,
                    self.cfg.profile.as_str(),
                    "delete_branch",
                    &format!("{resolved_id}:{branch}"),
                    None,
                    None,
                    "allowed",
                    None,
                );
                Ok(json!({ "deleted": true, "database": resolved_id, "branch": branch }))
            }

            "audit_log" => {
                let repo = self.open_or_init_repo(&db_path, false)?;
                let limit = args
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| (n as usize).min(500))
                    .unwrap_or(50);
                let entries = repo.list_audit_log(limit).map_err(|e| e.to_string())?;
                serde_json::to_value(entries).map_err(|e| e.to_string())
            }

            other => Err(format!("unknown MCP tool '{other}'")),
        }
    }

    fn resources_manifest(&self) -> Vec<Value> {
        let mut out = vec![json!({
            "uri": "litebucket://databases",
            "name": "Registered Databases",
            "mimeType": "application/json"
        })];
        for (db_id, _) in self.discover_databases() {
            for (suffix, label) in [
                ("schema", "Schema"),
                ("history", "Revision History"),
                ("branches", "Active Branches"),
                ("changesets", "Immutable Changesets"),
                ("audit", "Audit Log"),
            ] {
                out.push(json!({
                    "uri": format!("litebucket://databases/{db_id}/{suffix}"),
                    "name": format!("{db_id} {label}"),
                    "mimeType": "application/json"
                }));
            }
        }
        out
    }

    fn handle_resource_read(&self, params: &Value) -> Result<Value, (i64, String)> {
        let uri = params
            .get("uri")
            .and_then(|v| v.as_str())
            .ok_or_else(|| (-32602, "missing 'uri'".to_string()))?;

        let payload: Value = if uri == "litebucket://databases" {
            let dbs: Vec<String> = self
                .discover_databases()
                .into_iter()
                .map(|(id, _)| id)
                .collect();
            json!({ "databases": dbs, "profile": self.cfg.profile.as_str() })
        } else if let Some(rest) = uri.strip_prefix("litebucket://databases/") {
            let parts: Vec<&str> = rest.split('/').collect();
            if parts.len() != 2 {
                return Err((-32602, format!("unsupported resource URI: {uri}")));
            }
            let (_, db_path) = self
                .resolve_db(parts[0])
                .map_err(|e| (-32001, e))?;
            match parts[1] {
                "schema" => {
                    let conn = Connection::open_with_flags(
                        &db_path,
                        litebucket_vfs::rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    )
                    .map_err(|e| (-32000, e.to_string()))?;
                    let meta = list_user_tables_meta(&conn).map_err(|e| (-32000, e.to_string()))?;
                    let schema: BTreeMap<String, String> = meta
                        .into_iter()
                        .filter(|(k, _)| self.cfg.policy.table_policy.permits_table(k))
                        .map(|(k, (ddl, _))| (k, ddl))
                        .collect();
                    json!({ "database": parts[0], "tables": schema })
                }
                "history" => {
                    let repo = self
                        .open_or_init_repo(&db_path, false)
                        .map_err(|e| (-32000, e))?;
                    let revs = repo.log(None, 50).map_err(|e| (-32000, e.to_string()))?;
                    serde_json::to_value(revs).map_err(|e| (-32000, e.to_string()))?
                }
                "branches" => {
                    let repo = self
                        .open_or_init_repo(&db_path, false)
                        .map_err(|e| (-32000, e))?;
                    let brs = repo
                        .list_branches()
                        .map_err(|e| (-32000, e.to_string()))?;
                    serde_json::to_value(brs).map_err(|e| (-32000, e.to_string()))?
                }
                "changesets" => {
                    let repo = self
                        .open_or_init_repo(&db_path, false)
                        .map_err(|e| (-32000, e))?;
                    let cs = repo
                        .list_changesets(None)
                        .map_err(|e| (-32000, e.to_string()))?;
                    serde_json::to_value(cs).map_err(|e| (-32000, e.to_string()))?
                }
                "audit" => {
                    let repo = self
                        .open_or_init_repo(&db_path, false)
                        .map_err(|e| (-32000, e))?;
                    let entries = repo
                        .list_audit_log(100)
                        .map_err(|e| (-32000, e.to_string()))?;
                    serde_json::to_value(entries).map_err(|e| (-32000, e.to_string()))?
                }
                _ => return Err((-32602, format!("unknown database resource: {uri}"))),
            }
        } else {
            return Err((-32602, format!("unknown resource URI: {uri}")));
        };

        Ok(json!({
            "contents": [{
                "uri": uri,
                "mimeType": "application/json",
                "text": serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string())
            }]
        }))
    }

    fn handle_prompt_get(&self, params: &Value) -> Result<Value, (i64, String)> {
        let name = params
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| (-32602, "missing prompt 'name'".to_string()))?;
        let text = match name {
            "investigate_discrepancy" => {
                "1. Call `history` to locate the revision before the anomaly. 2. Run read-only `query` against both `main` and the historical `rev_id` to isolate changed rows. 3. Never mutate `main` directly; if a fix is needed, `branch` from `main`, apply the fix via `execute`, `create_changeset`, and `validate` before handing the immutable `changeset_id` to an operator."
            }
            "selective_recovery" => {
                "1. Call `verify` on the pre-incident `from_rev_id`. 2. Call `recover_selective` with `tables` and `include_fk_dependencies: true` to build an isolated repair branch and immutable repair changeset without disturbing subsequent legitimate transactions. 3. Review the diff and wait for explicit operator authorization to run `apply_changeset`."
            }
            "reconcile_branch" => {
                "1. Call `diff` with `include_rows: true` to inspect exact row/column edits. 2. Call `create_changeset` to freeze an immutable SHA-256 snapshot. 3. Call `validate` with business `validate_sql` invariants. 4. Apply via `apply_changeset` (Operator profile required)."
            }
            other => return Err((-32602, format!("unknown prompt '{other}'"))),
        };
        Ok(json!({
            "description": format!("LiteBucket workflow guide: {name}"),
            "messages": [{
                "role": "user",
                "content": { "type": "text", "text": text }
            }]
        }))
    }

    fn tools_manifest(&self) -> Vec<Value> {
        let mut tools = vec![
            tool_def("inspect", "Inspect database metadata, tables, branches, and recent revisions (Observer).", json!({"type":"object","properties":{"database":{"type":"string"}},"required":["database"]})),
            tool_def("query", "Run strictly read-only, authorizer-enforced SQL against main, a branch, or a historical rev_id (Observer).", json!({"type":"object","properties":{"database":{"type":"string"},"target":{"type":"string"},"sql":{"type":"string"},"max_rows":{"type":"integer"}},"required":["database","sql"]})),
            tool_def("history", "List retained immutable revisions (Observer).", json!({"type":"object","properties":{"database":{"type":"string"},"branch":{"type":"string"},"limit":{"type":"integer"}},"required":["database"]})),
            tool_def("branch_list", "List active branches (Observer).", json!({"type":"object","properties":{"database":{"type":"string"}},"required":["database"]})),
            tool_def("diff", "Compare two branches or a branch vs its fork ancestor (Observer).", json!({"type":"object","properties":{"database":{"type":"string"},"branch":{"type":"string"},"base":{"type":"string"},"include_rows":{"type":"boolean"}},"required":["database","branch"]})),
            tool_def("verify", "Verify SQLite integrity, foreign keys, SHA-256 digest, and RPO (Observer).", json!({"type":"object","properties":{"database":{"type":"string"},"target":{"type":"string"}},"required":["database"]})),
            tool_def("audit_log", "Read metadata-only governance audit log (Observer).", json!({"type":"object","properties":{"database":{"type":"string"},"limit":{"type":"integer"}},"required":["database"]})),
        ];
        if self.cfg.profile >= McpProfile::Sandbox {
            tools.extend([
                tool_def("checkpoint", "Capture a durable immutable checkpoint revision (Sandbox).", json!({"type":"object","properties":{"database":{"type":"string"},"branch":{"type":"string"},"label":{"type":"string"}},"required":["database"]})),
                tool_def("branch", "Create an isolated writable branch from main or a historical rev_id (Sandbox).", json!({"type":"object","properties":{"database":{"type":"string"},"name":{"type":"string"},"from":{"type":"string"},"from_rev_id":{"type":"string"},"ttl_secs":{"type":"integer"}},"required":["database","name"]})),
                tool_def("execute", "Execute authorizer-sandboxed SQL on an isolated non-main branch (Sandbox).", json!({"type":"object","properties":{"database":{"type":"string"},"branch":{"type":"string"},"sql":{"type":"string"}},"required":["database","branch","sql"]})),
                tool_def("create_changeset", "Freeze an immutable content-addressed changeset from a branch (Sandbox).", json!({"type":"object","properties":{"database":{"type":"string"},"branch":{"type":"string"},"target":{"type":"string"}},"required":["database","branch"]})),
                tool_def("validate", "Validate a changeset (digest, conflicts, FKs, SQL invariants) on an isolated copy (Sandbox).", json!({"type":"object","properties":{"database":{"type":"string"},"changeset_id":{"type":"string"},"validate_sql":{"type":"array","items":{"type":"string"}}},"required":["database","changeset_id"]})),
                tool_def("recover_selective", "Stage selective surgical historical recovery into an isolated repair branch + changeset (Sandbox).", json!({"type":"object","properties":{"database":{"type":"string"},"from_rev_id":{"type":"string"},"target":{"type":"string"},"tables":{"type":"array","items":{"type":"string"}},"include_fk_dependencies":{"type":"boolean"}},"required":["database","from_rev_id"]})),
            ]);
        }
        if self.cfg.profile >= McpProfile::Operator {
            tools.extend([
                tool_def("apply_changeset", "Atomically apply an exact immutable reviewed changeset to target (Operator).", json!({"type":"object","properties":{"database":{"type":"string"},"changeset_id":{"type":"string"},"policy":{"type":"string"},"granularity":{"type":"string"},"validate_sql":{"type":"array","items":{"type":"string"}},"dry_run":{"type":"boolean"},"check_all_foreign_keys":{"type":"boolean","description":"Also refuse when a table the merge writes to already held a foreign key violation. Reads those tables in full."}},"required":["database","changeset_id"]})),
                tool_def("merge", "Run 3-way column-level SQL merge from branch to target (Operator).", json!({"type":"object","properties":{"database":{"type":"string"},"branch":{"type":"string"},"target":{"type":"string"},"policy":{"type":"string"},"granularity":{"type":"string"},"validate_sql":{"type":"array","items":{"type":"string"}},"dry_run":{"type":"boolean"},"check_all_foreign_keys":{"type":"boolean","description":"Also refuse when a table the merge writes to already held a foreign key violation. Reads those tables in full."}},"required":["database","branch"]})),
                tool_def("revert", "Selectively invert changes between two revisions and apply against target (Operator).", json!({"type":"object","properties":{"database":{"type":"string"},"from_rev_id":{"type":"string"},"to_rev_id":{"type":"string"},"target":{"type":"string"}},"required":["database","from_rev_id","to_rev_id"]})),
            ]);
        }
        if self.cfg.profile >= McpProfile::Admin {
            tools.extend([
                tool_def("restore", "Explicitly restore target branch to a verified historical revision after taking a pre-restore checkpoint (Admin).", json!({"type":"object","properties":{"database":{"type":"string"},"rev_id":{"type":"string"},"target":{"type":"string"},"approval_token":{"type":"string"}},"required":["database","rev_id"]})),
                tool_def("delete_branch", "Delete an isolated non-main branch (Admin).", json!({"type":"object","properties":{"database":{"type":"string"},"branch":{"type":"string"}},"required":["database","branch"]})),
            ]);
        }
        tools.extend(overlays::manifest(self.cfg.profile));
        tools.retain(|t| {
            let Some(name) = t.get("name").and_then(|v| v.as_str()) else {
                return false;
            };
            if self.cfg.policy.denied_operations.contains(name) {
                return false;
            }
            if let Some(ref allow) = self.cfg.policy.allowed_operations {
                return allow.contains(name);
            }
            true
        });
        tools
    }
}

fn tool_def(name: &str, description: &str, input_schema: Value) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": input_schema
    })
}

fn prompts_manifest() -> Vec<Value> {
    vec![
        json!({"name": "investigate_discrepancy", "description": "Investigate a data discrepancy safely using read-only historical queries."}),
        json!({"name": "selective_recovery", "description": "Surgically recover deleted records + FK dependencies without rolling back unrelated live writes."}),
        json!({"name": "reconcile_branch", "description": "Diff, freeze an immutable changeset, validate invariants, and apply safely."}),
    ]
}

fn parse_merge_opts_from_json(args: &Value) -> Result<LogicalMergeOptions, String> {
    let policy = match args
        .get("policy")
        .and_then(|v| v.as_str())
        .unwrap_or("fail")
        .to_ascii_lowercase()
        .as_str()
    {
        "fail" => MergeConflictPolicy::Fail,
        "branch-wins" | "branch_wins" | "theirs" => MergeConflictPolicy::BranchWins,
        "target-wins" | "target_wins" | "ours" => MergeConflictPolicy::TargetWins,
        other => return Err(format!("invalid conflict policy '{other}'")),
    };
    let granularity = match args
        .get("granularity")
        .and_then(|v| v.as_str())
        .unwrap_or("column")
        .to_ascii_lowercase()
        .as_str()
    {
        "column" | "col" => MergeGranularity::Column,
        "row" => MergeGranularity::Row,
        other => return Err(format!("invalid granularity '{other}'")),
    };
    let validate_sql: Vec<String> = args
        .get("validate_sql")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let dry_run = args
        .get("dry_run")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    Ok(LogicalMergeOptions {
        policy,
        granularity,
        conflict_overrides: BTreeMap::new(),
        validate_sql,
        dry_run,
        dirty_tables_hint: None,
        dirty_row_scopes_hint: None,
        check_all_foreign_keys: args
            .get("check_all_foreign_keys")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
    })
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn val_to_json(v: litebucket_vfs::rusqlite::types::Value) -> Value {
    match v {
        litebucket_vfs::rusqlite::types::Value::Null => Value::Null,
        litebucket_vfs::rusqlite::types::Value::Integer(i) => json!(i),
        litebucket_vfs::rusqlite::types::Value::Real(f) => json!(f),
        litebucket_vfs::rusqlite::types::Value::Text(s) => json!(s),
        litebucket_vfs::rusqlite::types::Value::Blob(b) => {
            use base64::Engine as _;
            json!({ "$blob_b64": base64::engine::general_purpose::STANDARD.encode(b) })
        }
    }
}
