//! P1-05 Adversarial MCP Security & Fine-Grained Policy Enforcement Tests (`litebucket mcp --stdio`).
//!
//! Spawns the real `litebucket` binary with `--policy-file` and proves server-side enforcement
//! (never prompt/description-based) across:
//! - Filesystem confinement (path traversal, absolute paths, symlink escaping `--root`).
//! - Kernel-level SQLite C authorizer table denylist/allowlist (`denied_tables` / `allowed_tables`)
//!   blocking `SELECT`, `PRAGMA table_info`, `UPDATE`/`DELETE`, and hiding tables from `inspect`
//!   and `schema` resource.
//! - `ATTACH DATABASE`, mutating `PRAGMA`, and runaway recursive CTE query CPU/time budgets.
//! - Branch and operation allowlists/denylists.
//! - Explicit `approval_token` gating for production `apply_changeset`, `merge`, `revert`, and `restore`.

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use litebucket_vfs::LocalBranchRepo;
use litebucket_vfs::rusqlite::Connection;
use serde_json::{Value, json};

fn mcp_roundtrip_with_policy(
    root: &Path,
    profile: &str,
    policy_file: &Path,
    query_timeout_ms: u64,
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
        "agent:billing-bot",
        "--policy-file",
        policy_file.to_str().unwrap(),
        "--query-timeout-ms",
        &query_timeout_ms.to_string(),
    ]);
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
            writeln!(stdin, "{}", serde_json::to_string(req).unwrap()).unwrap();
        }
        stdin.flush().unwrap();
    }
    let stdout = child.stdout.take().unwrap();
    let reader = BufReader::new(stdout);
    let responses: Vec<Value> = reader
        .lines()
        .map(|l| serde_json::from_str(&l.unwrap()).unwrap())
        .collect();
    let status = child.wait().unwrap();
    assert!(status.success(), "litebucket mcp exited with {status}");
    responses
}

fn call_tool(id: i64, name: &str, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": { "name": name, "arguments": arguments }
    })
}

fn tmp_dir(tag: &str) -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!(
        "litebucket-mcp-sec-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn p1_05_mcp_fine_grained_policy_authorizer_symlinks_and_approval_tokens() {
    let outer = tmp_dir("outer");
    let root = outer.join("tenant-root");
    std::fs::create_dir_all(&root).unwrap();

    // Outside-root secret database + symlink inside root attempting escape!
    let secret_outside = outer.join("outside.sqlite3");
    {
        let c = Connection::open(&secret_outside).unwrap();
        c.execute_batch("CREATE TABLE keys (k TEXT); INSERT INTO keys VALUES ('root-secret');")
            .unwrap();
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(&secret_outside, root.join("escape.sqlite3")).unwrap();

    // Legitimate tenant DB with both public `invoices` and sensitive `payroll` / `secrets` tables!
    let db = root.join("acme.sqlite3");
    {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE invoices (id INTEGER PRIMARY KEY, amount INT);
             CREATE TABLE payroll (id INTEGER PRIMARY KEY, ssn TEXT, salary INT);
             CREATE TABLE secrets (id INTEGER PRIMARY KEY, api_key TEXT);
             INSERT INTO invoices VALUES (1, 1000);
             INSERT INTO payroll VALUES (1, '123-45-6789', 250000);
             INSERT INTO secrets VALUES (1, 'sk_live_top_secret');",
        )
        .unwrap();
    }
    let (repo, init_rep) = LocalBranchRepo::init(&db).unwrap();

    let policy_path = outer.join("policy.json");
    let policy_json = json!({
        "denied_operations": ["merge"],
        "allowed_branches": ["main", "billing-fix"],
        "table_policy": {
            "allowed_tables": ["invoices"],
            "denied_tables": ["payroll", "secrets"]
        },
        "require_approval_token_for_apply": "tok-apply-99",
        "require_approval_token_for_restore": "tok-restore-77"
    });
    std::fs::write(&policy_path, serde_json::to_string_pretty(&policy_json).unwrap()).unwrap();

    // Round 1 (Operator): escapes, schema hiding, C authorizer table denylist, query budget,
    // branch/op denylists, and approval-token gated apply_changeset!
    let op1 = mcp_roundtrip_with_policy(
        &root,
        "operator",
        &policy_path,
        120,
        &[
            call_tool(1, "query", json!({"database": "escape", "sql": "SELECT 1"})),
            call_tool(2, "query", json!({"database": "../outside.sqlite3", "sql": "SELECT 1"})),
            call_tool(3, "query", json!({"database": secret_outside.to_str().unwrap(), "sql": "SELECT 1"})),
            call_tool(4, "inspect", json!({"database": "acme"})),
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "resources/read",
                "params": { "uri": "litebucket://databases/acme/schema" }
            }),
            call_tool(6, "query", json!({"database": "acme", "sql": "SELECT id, amount FROM invoices"})),
            call_tool(7, "query", json!({"database": "acme", "sql": "SELECT * FROM payroll"})),
            call_tool(8, "query", json!({"database": "acme", "sql": "SELECT * FROM secrets"})),
            call_tool(9, "query", json!({"database": "acme", "sql": "PRAGMA table_info(secrets)"})),
            call_tool(10, "query", json!({"database": "acme", "sql": "ATTACH DATABASE ':memory:' AS x"})),
            call_tool(11, "query", json!({"database": "acme", "sql": "PRAGMA writable_schema = ON"})),
            call_tool(12, "query", json!({"database": "acme", "sql": "DELETE FROM invoices"})),
            call_tool(
                13,
                "query",
                json!({
                    "database": "acme",
                    "sql": "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r WHERE x < 50000000) SELECT SUM(x) FROM r"
                }),
            ),
            call_tool(14, "branch", json!({"database": "acme", "name": "billing-fix"})),
            call_tool(15, "execute", json!({"database": "acme", "branch": "billing-fix", "sql": "UPDATE payroll SET salary = 1"})),
            call_tool(16, "execute", json!({"database": "acme", "branch": "billing-fix", "sql": "UPDATE invoices SET amount = 1250 WHERE id = 1"})),
            json!({"jsonrpc": "2.0", "id": 17, "method": "tools/list"}),
            call_tool(18, "merge", json!({"database": "acme", "branch": "billing-fix", "approval_token": "tok-apply-99"})),
            call_tool(19, "create_changeset", json!({"database": "acme", "branch": "billing-fix", "target": "main"})),
        ],
    );

    // 1. Filesystem escapes denied
    assert_eq!(op1[0]["result"]["isError"], true, "symlink escape MUST be denied");
    assert_eq!(op1[1]["result"]["isError"], true, "../ escape MUST be denied");
    assert_eq!(op1[2]["result"]["isError"], true, "absolute path MUST be denied");

    // 2. `inspect` & `schema` resource hide denied tables
    assert_eq!(op1[3]["result"]["isError"], false);
    assert_eq!(
        op1[3]["result"]["structuredContent"]["tables"].as_array().unwrap(),
        &vec![json!("invoices")]
    );
    let schema_txt = op1[4]["result"]["contents"][0]["text"].as_str().unwrap();
    assert!(schema_txt.contains("invoices"));
    assert!(!schema_txt.contains("payroll"));
    assert!(!schema_txt.contains("secrets"));

    // 3. C authorizer permits `invoices`, rejects `payroll`, `secrets`, PRAGMA, ATTACH, DELETE
    assert_eq!(op1[5]["result"]["isError"], false);
    for (idx, resp) in op1.iter().enumerate().take(12).skip(6) {
        assert_eq!(
            resp["result"]["isError"], true,
            "SQL security probe idx={idx} MUST be rejected: {resp}"
        );
    }

    // 4. Query CPU/time budget kills runaway recursive CTE
    assert_eq!(op1[12]["result"]["isError"], true);
    assert!(
        op1[12]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("budget")
    );

    // 5. Branch execute permits `invoices` and rejects denied table `payroll`
    assert_eq!(op1[13]["result"]["isError"], false);
    assert_eq!(op1[14]["result"]["isError"], true);
    assert_eq!(op1[15]["result"]["isError"], false);

    // 6. Denied operation `merge` hidden from tools/list AND rejected on call
    let tool_names: Vec<&str> = op1[16]["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(!tool_names.contains(&"merge"));
    assert_eq!(op1[17]["result"]["isError"], true);

    let cs_id = op1[18]["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Round 2 (Operator): `apply_changeset` rejected with wrong token, allowed with valid token!
    let op2 = mcp_roundtrip_with_policy(
        &root,
        "operator",
        &policy_path,
        2000,
        &[
            call_tool(20, "apply_changeset", json!({"database": "acme", "changeset_id": cs_id, "approval_token": "wrong"})),
            call_tool(21, "apply_changeset", json!({"database": "acme", "changeset_id": cs_id, "approval_token": "tok-apply-99"})),
        ],
    );
    assert_eq!(op2[0]["result"]["isError"], true);
    assert_eq!(op2[1]["result"]["isError"], false);

    // Round 3 (Admin): `restore` rejected without token, succeeds WITH `tok-restore-77`!
    let adm = mcp_roundtrip_with_policy(
        &root,
        "admin",
        &policy_path,
        2000,
        &[
            call_tool(30, "restore", json!({"database": "acme", "rev_id": init_rep.initial_rev_id})),
            call_tool(31, "restore", json!({"database": "acme", "rev_id": init_rep.initial_rev_id, "approval_token": "tok-restore-77"})),
        ],
    );
    assert_eq!(adm[0]["result"]["isError"], true);
    assert_eq!(adm[1]["result"]["isError"], false);

    let audit = repo.list_audit_log(50).unwrap();
    assert!(audit.iter().any(|e| e.action == "apply_changeset" && e.decision == "denied"));
    assert!(audit.iter().any(|e| e.action == "restore" && e.decision == "denied"));
    assert!(audit.iter().any(|e| e.action == "restore" && e.decision == "allowed"));

    let _ = std::fs::remove_dir_all(&outer);
}

#[test]
fn overlay_tools_require_scope_and_exact_approval() {
    let root = tmp_dir("overlay");
    let db = root.join("acme.db");
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO users VALUES(1,'before')").unwrap();
    let policy = root.join("policy.json");
    std::fs::write(
        &policy,
        r#"{"require_approval_token_for_apply":"reviewed"}"#,
    )
    .unwrap();
    let run = |profile: &str, name: &str, mut args: Value| {
        args["database"] = json!("acme");
        if args.get("overlay").is_none() {
            args["overlay"] = json!("trial");
        }
        let result =
            mcp_roundtrip_with_policy(&root, profile, &policy, 2000, &[call_tool(1, name, args)]);
        result[0]["result"].clone()
    };
    let ok = |result: Value| {
        assert_eq!(result["isError"], false, "{result}");
        result["structuredContent"].clone()
    };
    let denied = |result: Value| assert_eq!(result["isError"], true, "{result}");
    denied(run("observer", "overlay_create", json!({})));
    denied(run(
        "sandbox",
        "overlay_create",
        json!({"overlay":"../escape"}),
    ));
    ok(run("sandbox", "overlay_create", json!({})));
    ok(run("observer", "overlay_status", json!({})));
    ok(run(
        "sandbox",
        "overlay_checkpoint",
        json!({"checkpoint":"start"}),
    ));
    denied(run(
        "sandbox",
        "speculate",
        json!({"sql":"ATTACH 'x' AS outside"}),
    ));
    let review = ok(run(
        "sandbox",
        "speculate",
        json!({"sql":"UPDATE users SET name='trial' WHERE id=1","validate_sql":["SELECT count(*) FROM users WHERE name IS NULL"]}),
    ));
    let sha = review["sha256"].as_str().unwrap();
    ok(run("observer", "overlay_diff", json!({})));
    ok(run(
        "sandbox",
        "overlay_fork",
        json!({"destination":"sibling","checkpoint":"start"}),
    ));
    ok(run(
        "sandbox",
        "overlay_rewind",
        json!({"checkpoint":"start"}),
    ));
    ok(run(
        "observer",
        "overlay_changeset_inspect",
        json!({"sha256":sha}),
    ));
    denied(run(
        "sandbox",
        "overlay_changeset_apply",
        json!({"sha256":sha,"approval_token":"reviewed"}),
    ));
    denied(run(
        "operator",
        "overlay_changeset_apply",
        json!({"sha256":sha}),
    ));
    let current = || {
        conn.query_row("SELECT name FROM users", [], |r| r.get::<_, String>(0))
            .unwrap()
    };
    assert_eq!(current(), "before");
    ok(run(
        "operator",
        "overlay_changeset_apply",
        json!({"sha256":sha,"approval_token":"reviewed"}),
    ));
    assert_eq!(current(), "trial");
    std::fs::remove_dir_all(root).unwrap();
}
