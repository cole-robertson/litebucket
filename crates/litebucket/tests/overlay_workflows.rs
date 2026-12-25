//! Real child processes running through the CLI and stock SQLite URI registration.
use std::fs;
use std::process::{Command, Output};

use litebucket_vfs::{LocalBranchRepo, record_deferred_side_effect_with_key, register_uri_vfs};
use rusqlite::Connection;
use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_litebucket");

struct Fixture(tempfile::TempDir);

impl Fixture {
    fn new() -> Self {
        let dir = Self(tempfile::tempdir().unwrap());
        dir.db()
            .execute_batch(
                "PRAGMA journal_mode=WAL;
             CREATE TABLE people(id INTEGER PRIMARY KEY, email TEXT, credit INT);
             CREATE INDEX by_email ON people(email);
             INSERT INTO people VALUES (1, 'old', 20);",
            )
            .unwrap();
        dir
    }

    fn db(&self) -> Connection {
        Connection::open(self.0.path().join("live.sqlite3")).unwrap()
    }

    fn invoke(&self, args: &[&str]) -> Output {
        Command::new(BIN)
            .current_dir(self.0.path())
            .env_remove("DATABASE_URL")
            .env_remove("LITEBUCKET_SPECULATIVE")
            .env_remove("LITEBUCKET_ENCRYPTION_KEY")
            .env_remove("LITEBUCKET_BUCKET")
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env("TOKIO_WORKER_THREADS", "2")
            .env("LITEBUCKET_DISK_CACHE_DIR", self.0.path().join("cache"))
            .env("LB_FIXTURE_APPLICATION", "1")
            .args(args)
            .output()
            .unwrap()
    }

    fn json(&self, args: &[&str]) -> Value {
        let result = self.invoke(args);
        assert!(
            result.status.success(),
            "{args:?}\n{}",
            String::from_utf8_lossy(&result.stderr)
        );
        serde_json::from_slice(&result.stdout).unwrap()
    }
    fn fails(&self, args: &[&str]) {
        let result = self.invoke(args);
        assert!(!result.status.success(), "unexpected success {args:?}");
    }
    fn file(&self, name: &str) -> String {
        fs::read_to_string(self.0.path().join(name)).unwrap()
    }
}

// This test is also an application executable for the parent test. It receives only the
// standard adapter URL. The separate connection models an independent production client.
#[test]
fn application() {
    if std::env::var_os("LB_FIXTURE_APPLICATION").is_none() {
        return;
    }
    assert_eq!(std::env::var("LITEBUCKET_SPECULATIVE").unwrap(), "1");
    let repo = LocalBranchRepo::open("live.sqlite3").unwrap();
    let err = repo
        .dispatch_outbox("main", |_| panic!("unexpected dispatch"))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("disabled during speculative execution")
    );
    register_uri_vfs();
    let url = std::env::var("DATABASE_URL").unwrap();
    let uri = url
        .replacen("litebucket://", "file:", 1)
        .replacen('?', "?vfs=litebucket&", 1);
    let mut app = Connection::open(uri).unwrap();
    let tx = app.transaction().unwrap();
    tx.execute("UPDATE people SET email='new' WHERE id=1", [])
        .unwrap();
    record_deferred_side_effect_with_key(&tx, "", "email", r#"{"to":"new"}"#, "welcome-1").unwrap();
    Connection::open("live.sqlite3")
        .unwrap()
        .execute_batch(
            "UPDATE people SET credit=40 WHERE id=1;
         INSERT INTO people VALUES (2,'other',50);",
        )
        .unwrap();
    assert_eq!(
        tx.query_row("SELECT sum(credit) FROM people", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        20
    );
    tx.commit().unwrap();
}

#[test]
fn moving_target_changeset_and_effects() {
    let f = Fixture::new();
    LocalBranchRepo::init(f.0.path().join("live.sqlite3")).unwrap();
    let application = std::env::current_exe().unwrap();
    let review = f.json(&[
        "speculate",
        "--from",
        "live.sqlite3",
        "--validate-sql",
        "SELECT 'negative' FROM people WHERE credit<0",
        "--changeset-out",
        "proposal.lbcs",
        "--report-md",
        "blast.md",
        "--report-html",
        "blast.html",
        "--",
        application.to_str().unwrap(),
        "--exact",
        "application",
    ]);
    assert_eq!(review["apply_ready"], true, "{review}");
    assert_eq!(review["outbox"][0]["kind"], "email");
    assert_eq!(review["validations"][0]["passed"], true);
    assert!(review["overlay"]["dirty_pages"].as_u64().unwrap() > 0);
    assert!(f.file("blast.md").contains("Blast Radius Report"));
    assert!(f.file("blast.html").contains("welcome-1"));
    let db = f.db();
    assert_eq!(
        db.query_row("SELECT email FROM people WHERE id=1", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        "old"
    );
    assert!(db.prepare("SELECT * FROM _litebucket_outbox").is_err());
    let mut frozen = f.json(&["speculate", "inspect", "proposal.lbcs"]);
    assert_eq!(frozen["sha256"], review["sha256"]);
    frozen["validations"] = serde_json::json!([]);
    fs::write(f.0.path().join("tampered.lbcs"), frozen.to_string()).unwrap();
    f.fails(&[
        "speculate",
        "apply",
        "tampered.lbcs",
        "--to",
        "live.sqlite3",
    ]);
    let apply = [
        "speculate",
        "apply",
        "proposal.lbcs",
        "--to",
        "live.sqlite3",
    ];
    let applied = f.json(&apply);
    assert_eq!(applied["outbox_released"], 1);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM people WHERE (email='new' AND credit=40) OR email='other'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(db.query_row("SELECT count(*) FROM _litebucket_outbox WHERE idempotency_key='welcome-1' AND status='pending'",[],|r|r.get::<_,i64>(0)).unwrap(),1);
    f.fails(&apply);
}

#[test]
fn apply_fails_closed_on_conflict_invariant_and_child_failure() {
    let f = Fixture::new();
    let db = f.db();
    let check = "SELECT 'combined cap' FROM people WHERE credit>30 AND email='new'";
    let update = "UPDATE people SET email='new'";
    f.json(&[
        "speculate",
        "--from",
        "live.sqlite3",
        "--changeset-out",
        "proposal.lbcs",
        "--validate-sql",
        check,
        "--",
        BIN,
        "sql",
        "--rw",
        update,
    ]);
    let apply = [
        "speculate",
        "apply",
        "proposal.lbcs",
        "--to",
        "live.sqlite3",
    ];
    db.execute("UPDATE people SET credit=40", []).unwrap();
    f.fails(&apply);
    assert_eq!(
        db.query_row("SELECT email FROM people", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "old"
    );
    db.execute("UPDATE people SET credit=10,email='conflict'", [])
        .unwrap();
    f.fails(&apply);
    f.fails(&[
        "speculate",
        "--from",
        "live.sqlite3",
        "--apply-if-clean",
        "--validate-sql",
        "SELECT 1",
        "--",
        BIN,
        "sql",
        "--rw",
        update,
    ]);
    f.fails(&[
        "speculate",
        "--from",
        "live.sqlite3",
        "--apply-if-clean",
        "--",
        BIN,
        "sql",
        "--rw",
        "UPDATE people SET email='partial'; SELECT * FROM missing",
    ]);
    assert_eq!(
        db.query_row("SELECT email FROM people", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "conflict"
    );
    f.json(&[
        "speculate",
        "--from",
        "live.sqlite3",
        "--apply-if-clean",
        "--validate-sql",
        check,
        "--",
        BIN,
        "sql",
        "--rw",
        update,
    ]);
    assert_eq!(
        db.query_row("SELECT email FROM people", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "new"
    );
}

#[test]
fn impact_reviews_plans_rows_ddl_html_and_failure_gate() {
    let f = Fixture::new();
    let migrate = "DROP INDEX by_email; CREATE TABLE events (id INTEGER PRIMARY KEY); UPDATE people SET email='</pre><script>boom</script>'";
    let query = "SELECT credit FROM people WHERE email=?1";
    let review = f.json(&[
        "impact",
        "--from",
        "live.sqlite3",
        "--explain-sql",
        query,
        "--validate-sql",
        "SELECT 0",
        "--report-md",
        "impact.md",
        "--report-html",
        "impact.html",
        "--",
        BIN,
        "sql",
        "--rw",
        migrate,
    ]);
    assert_eq!(
        review["query_plans"][0]["possible_regression"], true,
        "{review}"
    );
    assert_eq!(review["diff"]["schema"].as_array().unwrap().len(), 2);
    assert_eq!(review["diff"]["logical"]["row_diffs"][0]["modified"], 1);
    for path in ["impact.md", "impact.html"] {
        let body = f.file(path);
        assert!(body.contains("PR Data Impact"));
        assert!(body.contains("by_email"));
        assert!(body.contains("&lt;script&gt;"));
        assert!(!body.contains("<script>"));
    }
    f.fails(&[
        "impact",
        "--from",
        "live.sqlite3",
        "--validate-sql",
        "SELECT 'failed'",
        "--format",
        "json",
        "--out",
        "failed.json",
        "--",
        BIN,
        "sql",
        "--rw",
        migrate,
    ]);
    let review: Value = serde_json::from_str(&f.file("failed.json")).unwrap();
    assert_eq!(review["validations_passed"], false);
    assert!(f.db().prepare("SELECT * FROM events").is_err());
}

#[test]
fn repro_at_revision_and_stack_save_states() {
    let f = Fixture::new();
    let (repo, info) = LocalBranchRepo::init(f.0.path().join("live.sqlite3")).unwrap();
    let t1 = repo
        .get_revision(&info.initial_rev_id)
        .unwrap()
        .created_at_ms
        .to_string();
    f.db().execute("UPDATE people SET credit=-10", []).unwrap();
    let repro = f.json(&[
        "repro",
        "--from",
        "live.sqlite3",
        "--at",
        &t1,
        "--sha",
        "cafebabe",
        "--out",
        "bug.lbo",
        "--",
        BIN,
        "sql",
        "--rw",
        "UPDATE people SET credit=credit+1",
    ]);
    assert_eq!(repro["base"]["metadata"]["git_sha"], "cafebabe");
    let row = &repro["diff"]["logical"]["row_diffs"][0]["changes"][0];
    assert_eq!(row["before"]["credit"], 20);
    assert_eq!(row["after"]["credit"], 21);
    let url = repro["overlay"]["database_url"].as_str().unwrap();
    f.fails(&["sql", url, "UPDATE people SET credit=0"]);
    f.json(&["overlay", "checkpoint", "bug.lbo", "--name", "one"]);
    f.json(&["sql", url, "--rw", "UPDATE people SET credit=88"]);
    f.json(&[
        "overlay",
        "fork",
        "bug.lbo",
        "--checkpoint",
        "one",
        "--out",
        "sibling.lbo",
    ]);
    f.json(&["overlay", "rewind", "bug.lbo", "--name", "one"]);
    f.json(&["overlay", "gc", "bug.lbo"]);
    assert_eq!(
        f.json(&["sql", url, "SELECT credit FROM people"])["rows"][0]["credit"],
        21
    );
    f.json(&["overlay", "reset", "bug.lbo"]);
    assert_eq!(
        f.json(&["sql", url, "SELECT credit FROM people"])["rows"][0]["credit"],
        20
    );
    f.json(&["overlay", "verify", "sibling.lbo"]);
    f.json(&["materialize", "sibling.lbo", "--out", "standalone.sqlite3"]);
    assert_eq!(
        f.json(&["sql", "standalone.sqlite3", "SELECT credit FROM people"])["rows"][0]["credit"],
        21
    );
    assert_eq!(
        f.json(&["sql", "live.sqlite3", "SELECT credit FROM people"])["rows"][0]["credit"],
        -10
    );
}
