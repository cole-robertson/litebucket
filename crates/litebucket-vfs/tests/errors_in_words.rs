//! An error says what's wrong. Only if it comes from the bucket does it say so.

use litebucket_cas::S3Error;
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{LocalBranchRepo, LogicalMergeOptions, VfsError};

#[test]
fn an_error_of_a_local_database_names_no_bucket() {
    let dir = std::env::temp_dir().join(format!("in-words-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let missing = LocalBranchRepo::open(dir.join("typo.sqlite3")).err().unwrap().to_string();
    Connection::open(&db).unwrap().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a')").unwrap();
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = repo.branch("main", "work", None, None, false).unwrap().path;
    let twice = repo.branch("main", "work", None, None, false).unwrap_err().to_string();
    let nowhere = repo.branch("nothing", "b", None, None, false).unwrap_err().to_string();
    Connection::open(work).unwrap().execute_batch("UPDATE t SET v = 'b'").unwrap();
    let change = repo.create_changeset("work", "main", None).unwrap();
    assert!(repo.apply_changeset(&change.id, &LogicalMergeOptions::default()).unwrap().applied);
    let live = repo.close_changeset(&change.id).unwrap_err().to_string();
    let unknown = repo.apply_changeset("cs-unknown", &LogicalMergeOptions::default()).unwrap_err().to_string();
    for (said, what) in [(&missing, "typo.sqlite3"), (&twice, "local branch 'work' already exists"), (&nowhere, "'nothing'"), (&live, &change.id), (&unknown, "'cs-unknown'")] {
        assert!(said.contains(what), "{said}");
        assert!(!["s3 error", "config error", "precondition failed", "412", "on key"].iter().any(|words| said.contains(words)), "{said}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_answer_of_the_bucket_still_names_it() {
    let object = "my app/production/manifest.json";
    for (e, said) in [
        (S3Error::PreconditionFailed(object.into()), format!("s3 error: precondition failed (412) on key {object}")),
        (S3Error::NotFound(object.into()), format!("s3 error: not found: {object}")),
        (S3Error::NotFound("app/ltx/0000.ltx".into()), "s3 error: not found: app/ltx/0000.ltx".into()),
        (S3Error::NotFound("commits after txid 5".into()), "s3 error: not found: commits after txid 5".into()),
        (S3Error::TooSlow("a PUT".into()), "s3 error: too slow: a PUT".into()),
        (S3Error::Status { status: 403, key: object.into(), body: "AccessDenied".into() }, format!("s3 error: s3 status 403 on {object}: AccessDenied")),
        (S3Error::Config("missing S3 credentials: set LITEBUCKET_ACCESS_KEY_ID".into()), "missing S3 credentials: set LITEBUCKET_ACCESS_KEY_ID".into()),
    ] {
        assert_eq!(VfsError::S3(e).to_string(), said);
    }
}
