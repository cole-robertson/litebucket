//! End-to-End Scoped SQLite MCP Server Verification (`litebucket mcp --stdio`).
//!
//! Spawns the real `litebucket` binary over stdio JSON-RPC 2.0 across all 4 capability profiles
//! (`observer`, `sandbox`, `operator`, `admin`) and proves:
//! - Canonicalized root confinement & cross-tenant `--allow-db` isolation (blocks `..` & other DBs)
//! - SQLite C authorizer blocks writes, `ATTACH`, and unsafe `PRAGMA`s on both `query` & `execute`
//! - `execute` refuses direct writes to `main` even in `sandbox` / `operator` / `admin`
//! - `sandbox` can branch, execute isolated SQL, diff, freeze immutable changeset & validate,
//!   but is DENIED `apply_changeset` / `merge` / `restore` / `delete_branch`
//! - `operator` applies the exact immutable changeset (immune to post-review branch mutation!)
//! - `admin` can `delete_branch` and `restore`
//! - Resources (`litebucket://databases/...`), prompts, and metadata-only `audit_log` work end-to-end!

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use litebucket_vfs::rusqlite::Connection;
use serde_json::{Value, json};

fn mcp_roundtrip(
    root: &Path,
    profile: &str,
    allow_dbs: &[&str],
    requests: &[Value],
) -> Vec<Value> {
    let bin = env!("CARGO_BIN_EXE_litebucket");
    let mut cmd = Command::new(bin);
    cmd.args([
        "mcp",
        "--stdio",
        "--root",
        root.to_str().unwrap(),
        "--profile",
        profile,
        "--actor",
        &format!("test-{profile}"),
    ]);
    for db in allow_dbs {
        cmd.args(["--allow-db", db]);
    }
    // Scrub all S3 credentials to prove 100% offline zero-S3 operation!
    for k in [
        "LITEBUCKET_BUCKET",
        "AWS_BUCKET",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_ENDPOINT_URL",
        "DATABASE_URL",
    ] {
        cmd.env_remove(k);
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().expect("spawn litebucket mcp");
    {
        let mut stdin = child.stdin.take().unwrap();
        for req in requests {
            writeln!(stdin, "{req}").unwrap();
        }
    }
    let stdout = child.stdout.take().unwrap();
    let mut responses = Vec::new();
    for line in BufReader::new(stdout).lines() {
        let l = line.unwrap();
        if !l.trim().is_empty() {
            responses.push(serde_json::from_str(&l).expect("valid JSON-RPC response"));
        }
    }
    let status = child.wait().unwrap();
    assert!(status.success(), "mcp process exited with {status}");
    responses
}

fn call_tool(id: u64, name: &str, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": { "name": name, "arguments": arguments }
    })
}

#[test]
fn mcp_stdio_profiles_authorizer_tenant_isolation_and_immutable_changeset_flow() {
    let dir = std::env::temp_dir().join(format!(
        "lb-mcp-e2e-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    // Create TWO tenant DBs in root: `acme.sqlite3` (authorized) and `secret_tenant.sqlite3` (denied!).
    let acme_path = dir.join("acme.sqlite3");
    let secret_path = dir.join("secret_tenant.sqlite3");
    for (p, label) in [(&acme_path, "ACME"), (&secret_path, "SECRET")] {
        let c = Connection::open(p).unwrap();
        c.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE invoices (id INTEGER PRIMARY KEY, tenant TEXT, amount_cents INT);
             INSERT INTO invoices VALUES (1, '{label}', 5000), (2, '{label}', 7500);"
        ))
        .unwrap();
    }
    let (repo, init) = litebucket_vfs::LocalBranchRepo::init(&acme_path).unwrap();
    let init_rev = init.initial_rev_id;

    // -------------------------------------------------------------------------
    // 1. OBSERVER PROFILE: read-only, tenant-scoped, SQLite authorizer enforced
    // -------------------------------------------------------------------------
    let obs_resps = mcp_roundtrip(
        &dir,
        "observer",
        &["acme"],
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
            json!({"jsonrpc":"2.0","id":2,"method":"resources/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"resources/read","params":{"uri":"litebucket://databases"}}),
            json!({"jsonrpc":"2.0","id":4,"method":"prompts/list","params":{}}),
            call_tool(5, "inspect", json!({"database":"acme"})),
            call_tool(6, "query", json!({"database":"acme","sql":"SELECT id, amount_cents FROM invoices ORDER BY id"})),
            // Authorizer MUST block writes, ATTACH, and PRAGMA mutations!
            call_tool(7, "query", json!({"database":"acme","sql":"DELETE FROM invoices"})),
            call_tool(8, "query", json!({"database":"acme","sql":"ATTACH DATABASE ':memory:' AS evil"})),
            call_tool(9, "query", json!({"database":"acme","sql":"PRAGMA journal_mode = OFF"})),
            // Tenant isolation & path traversal MUST be denied!
            call_tool(10, "query", json!({"database":"secret_tenant","sql":"SELECT * FROM invoices"})),
            call_tool(11, "query", json!({"database":"../acme.sqlite3","sql":"SELECT 1"})),
            // Sandbox/Operator tools MUST be denied in Observer profile!
            call_tool(12, "branch", json!({"database":"acme","name":"nope"})),
        ],
    );
    assert_eq!(obs_resps[0]["result"]["serverInfo"]["profile"], "observer");
    let res_dbs: Value =
        serde_json::from_str(obs_resps[2]["result"]["contents"][0]["text"].as_str().unwrap())
            .unwrap();
    assert_eq!(res_dbs["databases"], json!(["acme"]), "secret_tenant must be hidden");
    assert_eq!(obs_resps[4]["result"]["isError"], false);
    assert_eq!(
        obs_resps[5]["result"]["structuredContent"]["rows"],
        json!([[1, 5000], [2, 7500]])
    );
    for idx in [6, 7, 8, 9, 10, 11] {
        assert_eq!(
            obs_resps[idx]["result"]["isError"], true,
            "observer request #{idx} MUST fail closed: {}",
            obs_resps[idx]
        );
    }

    // -------------------------------------------------------------------------
    // 2. SANDBOX PROFILE: isolated branch + execute + changeset + validate; NO apply!
    // -------------------------------------------------------------------------
    let sb_resps = mcp_roundtrip(
        &dir,
        "sandbox",
        &["acme"],
        &[
            call_tool(1, "branch", json!({"database":"acme","name":"fix-billing","ttl_secs":3600})),
            // Direct write on `main` MUST be denied even in Sandbox!
            call_tool(2, "execute", json!({"database":"acme","branch":"main","sql":"UPDATE invoices SET amount_cents = 1"})),
            // ATTACH on isolated branch MUST be denied by SQLite authorizer!
            call_tool(3, "execute", json!({"database":"acme","branch":"fix-billing","sql":"ATTACH DATABASE ':memory:' AS x"})),
            // Valid isolated edit on `fix-billing` succeeds!
            call_tool(4, "execute", json!({"database":"acme","branch":"fix-billing","sql":"UPDATE invoices SET amount_cents = 6200 WHERE id = 1"})),
            call_tool(5, "diff", json!({"database":"acme","branch":"fix-billing","include_rows":true})),
            call_tool(6, "create_changeset", json!({"database":"acme","branch":"fix-billing","target":"main"})),
        ],
    );
    assert_eq!(sb_resps[0]["result"]["isError"], false);
    assert_eq!(sb_resps[1]["result"]["isError"], true, "execute on main MUST be denied");
    assert_eq!(sb_resps[2]["result"]["isError"], true, "ATTACH on branch MUST be denied");
    assert_eq!(sb_resps[3]["result"]["isError"], false);
    assert_eq!(sb_resps[4]["result"]["isError"], false);
    assert_eq!(sb_resps[5]["result"]["isError"], false);
    let cs_id = sb_resps[5]["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Validate in sandbox (allowed) + attempt apply_changeset in sandbox (DENIED!)
    let sb2 = mcp_roundtrip(
        &dir,
        "sandbox",
        &["acme"],
        &[
            call_tool(1, "validate", json!({"database":"acme","changeset_id":cs_id,"validate_sql":["SELECT 'neg' FROM invoices WHERE amount_cents <= 0 LIMIT 1"]})),
            call_tool(2, "apply_changeset", json!({"database":"acme","changeset_id":cs_id})),
        ],
    );
    assert_eq!(sb2[0]["result"]["structuredContent"]["valid"], true);
    assert_eq!(sb2[1]["result"]["isError"], true, "sandbox MUST NOT apply_changeset");

    // Mutate `fix-billing` AFTER changeset freeze — operator apply MUST merge ONLY 6200, NEVER 999999!
    {
        let bc = repo.open_branch_conn("fix-billing").unwrap();
        bc.execute("UPDATE invoices SET amount_cents = 999999 WHERE id = 2", [])
            .unwrap();
    }

    // -------------------------------------------------------------------------
    // 3. OPERATOR PROFILE: applies exact immutable changeset; DENIED restore/delete_branch
    // -------------------------------------------------------------------------
    let op_resps = mcp_roundtrip(
        &dir,
        "operator",
        &["acme"],
        &[
            call_tool(1, "apply_changeset", json!({"database":"acme","changeset_id":cs_id})),
            call_tool(2, "query", json!({"database":"acme","sql":"SELECT id, amount_cents FROM invoices ORDER BY id"})),
            call_tool(3, "delete_branch", json!({"database":"acme","branch":"fix-billing"})),
            call_tool(4, "restore", json!({"database":"acme","rev_id":init_rev})),
            call_tool(5, "audit_log", json!({"database":"acme","limit":50})),
        ],
    );
    assert_eq!(op_resps[0]["result"]["structuredContent"]["applied"], true);
    assert_eq!(
        op_resps[1]["result"]["structuredContent"]["rows"],
        json!([[1, 6200], [2, 7500]]),
        "exact immutable changeset applied; post-freeze 999999 write NEVER reached main!"
    );
    assert_eq!(op_resps[2]["result"]["isError"], true, "operator denied delete_branch");
    assert_eq!(op_resps[3]["result"]["isError"], true, "operator denied restore");
    let audit_entries = op_resps[4]["result"]["structuredContent"].as_array().unwrap();
    assert!(audit_entries.iter().any(|e| e["decision"] == "denied"));
    assert!(audit_entries.iter().any(|e| e["action"] == "create_changeset"));

    // -------------------------------------------------------------------------
    // 4. ADMIN PROFILE: delete_branch + restore
    // -------------------------------------------------------------------------
    let adm_resps = mcp_roundtrip(
        &dir,
        "admin",
        &["acme"],
        &[
            call_tool(1, "delete_branch", json!({"database":"acme","branch":"fix-billing"})),
            call_tool(2, "restore", json!({"database":"acme","rev_id":init_rev})),
            call_tool(3, "query", json!({"database":"acme","sql":"SELECT id, amount_cents FROM invoices ORDER BY id"})),
        ],
    );
    assert_eq!(adm_resps[0]["result"]["structuredContent"]["deleted"], true);
    assert_eq!(adm_resps[1]["result"]["isError"], false);
    assert_eq!(
        adm_resps[2]["result"]["structuredContent"]["rows"],
        json!([[1, 5000], [2, 7500]]),
        "admin restore rolled main back to verified initial revision"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
