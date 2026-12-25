//! All paths come from the resolved local catalog. There is deliberately no
//! subprocess, S3 target, SQL file or caller-provided filesystem path capability.
use super::*;
use McpProfile::{Observer, Operator, Sandbox};
use litebucket_vfs::{
    OverlayChangeset, OverlayOptions, OverlaySession, apply_overlay_changeset, diff_overlay,
    freeze_overlay, validate_local_branch_name,
};

const TOOLS: &[(&str, McpProfile, &str, &[&str])] = &[
    (
        "overlay_create",
        Sandbox,
        "Pin a local database in an isolated overlay.",
        &[],
    ),
    (
        "overlay_status",
        Observer,
        "Inspect the pin, dirty count and save states.",
        &[],
    ),
    (
        "overlay_checkpoint",
        Sandbox,
        "Save the current overlay state.",
        &["checkpoint"],
    ),
    (
        "overlay_rewind",
        Sandbox,
        "Restore a named overlay checkpoint.",
        &["checkpoint"],
    ),
    (
        "overlay_fork",
        Sandbox,
        "Fork a sibling overlay, optionally at a checkpoint.",
        &["destination"],
    ),
    (
        "overlay_diff",
        Observer,
        "Compare committed changes with the pinned database.",
        &[],
    ),
    (
        "speculate",
        Sandbox,
        "Run one sandboxed SQL mutation and freeze a bound review.",
        &["sql"],
    ),
    (
        "overlay_changeset_inspect",
        Observer,
        "Verify and inspect a frozen review by SHA-256.",
        &["sha256"],
    ),
    (
        "overlay_changeset_apply",
        Operator,
        "Apply a reviewed artifact to its original database.",
        &["sha256"],
    ),
];

pub(super) fn profile(name: &str) -> Option<McpProfile> {
    TOOLS.iter().find(|t| t.0 == name).map(|t| t.1)
}
pub(super) fn manifest(current: McpProfile) -> Vec<Value> {
    let mut tools = Vec::new();
    for &(name, profile, description, fields) in TOOLS {
        if profile > current {
            continue;
        }
        let mut required = vec!["database", "overlay"];
        required.extend_from_slice(fields);
        let mut properties = json!({});
        for key in &required {
            properties[*key] = json!({"type": "string"});
        }
        match name {
            "overlay_fork" => properties["checkpoint"] = json!({"type": "string"}),
            "speculate" => {
                properties["validate_sql"] = json!({"type": "array", "items": {"type": "string"}});
            }
            "overlay_changeset_apply" => properties["approval_token"] = json!({"type": "string"}),
            _ => {}
        }
        tools.push(tool_def(
            name,
            description,
            json!({
                "type": "object",
                "properties": properties,
                "required": required,
                "additionalProperties": false,
            }),
        ));
    }
    tools
}
fn err(e: impl ToString) -> String {
    e.to_string()
}

impl McpServer {
    pub(super) fn overlay_tool(
        &self,
        tool: &str,
        db: &Path,
        args: &Value,
    ) -> Result<Value, String> {
        let required = |k: &str| args[k].as_str().ok_or_else(|| format!("missing {k}"));
        let name = |k: &str| -> Result<String, String> {
            let name = validate_local_branch_name(required(k)?).map_err(err)?;
            if name == "main" {
                return Err("main is reserved".into());
            }
            self.require_branch_allowed(&name, tool)?;
            Ok(name)
        };
        let overlay = name("overlay")?;
        self.require_branch_allowed("main", tool)?;
        let policy = &self.cfg.policy;
        // Row reviews, schema text and invariant results can disclose columns on
        // unrelated tables. Refuse the capability under restricted table policies.
        if tool != "overlay_status"
            && (policy.table_policy.allowed_tables.is_some()
                || !policy.table_policy.denied_tables.is_empty())
        {
            return Err("overlay workflow requires unrestricted table access".into());
        }
        if tool == "overlay_changeset_apply" {
            self.require_approval_token(
                policy.require_approval_token_for_apply.as_deref(),
                args["approval_token"].as_str(),
                tool,
            )?;
        }
        let dir = LocalBranchRepo::catalog_dir_for(db).map_err(err)?;
        for path in [dir.parent().unwrap(), dir.as_path()] {
            if path.try_exists().map_err(err)? && fs::canonicalize(path).map_err(err)? != path {
                return Err("unsafe catalog path".into());
            }
        }
        let repo = self.open_or_init_repo(db, tool == "overlay_create")?;
        let dir = repo.catalog_dir();
        let path = dir.join(format!("overlay-{overlay}.lbo"));
        let artifact = |sha: &str| dir.join(format!("overlay-{overlay}-{sha}.lbcs"));
        let source = db.to_str().ok_or("non UTF-8 database")?;
        if tool == "overlay_create" {
            OverlaySession::create(
                &path,
                OverlayOptions {
                    source: source.to_owned(),
                    ..Default::default()
                },
            )
            .map_err(err)?;
        }
        if tool.starts_with("overlay_changeset_") {
            let sha = required("sha256")?;
            if sha.len() != 64 || !sha.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err("invalid digest".into());
            }
            let file = artifact(sha);
            if fs::canonicalize(&file).map_err(err)? != file {
                return Err("unsafe review file".into());
            }
            let review: OverlayChangeset =
                serde_json::from_slice(&fs::read(file).map_err(err)?).map_err(err)?;
            if review.base_source != source || review.sha256 != sha || !review.verify_digest() {
                return Err("wrong source or review digest".into());
            }
            return if tool == "overlay_changeset_inspect" {
                Ok(json!(review))
            } else {
                Ok(json!(
                    apply_overlay_changeset(source, &review).map_err(err)?
                ))
            };
        }
        let mut store = OverlaySession::store(&path).map_err(err)?;
        if store.header().source != source {
            return Err("overlay scope mismatch".into());
        }
        match tool {
            "overlay_create" | "overlay_status" => {}
            "overlay_checkpoint" => store.checkpoint(required("checkpoint")?).map_err(err)?,
            "overlay_rewind" => store.rewind(required("checkpoint")?).map_err(err)?,
            "overlay_fork" => {
                let dest = name("destination")?;
                store
                    .fork(
                        dir.join(format!("overlay-{dest}.lbo")),
                        args["checkpoint"].as_str(),
                    )
                    .map_err(err)?;
                return Ok(json!({"overlay":dest}));
            }
            "overlay_diff" | "speculate" => {
                drop(store);
                let mut session = OverlaySession::open(&path).map_err(err)?;
                if session.header().source != source {
                    return Err("overlay scope mismatch".into());
                }
                if tool == "overlay_diff" {
                    return Ok(json!(diff_overlay(&session).map_err(err)?));
                }
                let validators: Vec<String> = serde_json::from_value(
                    args.get("validate_sql")
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                )
                .map_err(err)?;
                let conn = session.conn_mut();
                install_sqlite_authorizer_with_policy(
                    conn,
                    SqliteSandboxMode::IsolatedBranchWrite,
                    &policy.table_policy,
                )
                .map_err(err)?;
                install_query_budget(conn, Duration::from_millis(self.cfg.query_timeout_ms));
                conn.execute(required("sql")?, []).map_err(err)?;
                if !conn.is_autocommit() {
                    return Err("uncommitted speculative SQL".into());
                }
                let review = freeze_overlay(&session, &validators).map_err(err)?;
                let mut temp = tempfile::NamedTempFile::new_in(dir).map_err(err)?;
                serde_json::to_writer(&mut temp, &review).map_err(err)?;
                temp.as_file().sync_all().map_err(err)?;
                temp.persist_noclobber(artifact(&review.sha256))
                    .map_err(err)?;
                return Ok(json!(review));
            }
            _ => return Err("unknown overlay operation".into()),
        }
        Ok(
            json!({"overlay":overlay,"base_txid":store.header().base_txid,"dirty_pages":store.dirty_pages().len(),"checkpoints":store.checkpoints()}),
        )
    }
}
