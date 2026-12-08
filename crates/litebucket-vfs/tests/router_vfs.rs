//! Proves that `register_router_default_vfs()` routes:
//! - plain local SQLite paths (and `:memory:`) directly to the native OS VFS (`"unix"` / `"win32"`),
//!   preserving full WAL mode and real on-disk files with zero S3 calls;
//! - LiteBucket matrix URIs (`...;prefix=...`) opened via `rusqlite::Connection::open_with_flags`
//!   (without `SQLITE_OPEN_URI` or explicit `zVfs`, matching `laravel-rust 0.3`) directly to the
//!   LiteBucket VFS!

use std::time::Duration;

use litebucket_vfs::rusqlite::{Connection, OpenFlags};
use litebucket_vfs::{last_vfs_error, register_router_default_vfs};

#[test]
fn router_default_vfs_preserves_local_wal_and_routes_matrix_uris_to_litebucket() {
    register_router_default_vfs();

    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let tmp_dir = std::env::temp_dir().join(format!("litebucket-router-{run_id}"));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    struct CleanupDir(std::path::PathBuf);
    impl Drop for CleanupDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = CleanupDir(tmp_dir.clone());

    // 1. Plain local SQLite file via default VFS (no explicit vfs name): must hit native OS VFS + WAL!
    let local_path = tmp_dir.join("local.sqlite3");
    {
        let conn = Connection::open_with_flags(
            &local_path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .expect("local SQLite file must open via native OS VFS");
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode.to_ascii_lowercase(), "wal");
        conn.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO items VALUES (1, 'local-ok');",
        )
        .unwrap();
    }
    assert!(local_path.exists(), "local DB must actually exist on disk");
    {
        let conn = Connection::open(&local_path).unwrap();
        let name: String = conn
            .query_row("SELECT name FROM items WHERE id = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(name, "local-ok");
    }

    // 2. In-memory DB continues to work cleanly.
    {
        let mem = Connection::open_in_memory().unwrap();
        let n: i64 = mem.query_row("SELECT 42", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 42);
    }

    // 3. Matrix URI opened via plain `Connection::open_with_flags` (exact `laravel-rust 0.3` path):
    //    must route into LiteBucket VFS (never creating a bogus local file on disk!).
    let lb_filename = tmp_dir
        .join("central/main;prefix=central/main;sync=strict")
        .to_string_lossy()
        .into_owned();
    let res = Connection::open_with_flags(
        &lb_filename,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    );
    // Without S3 credentials in this unit test, LiteBucket VFS fails closed with SQLITE_CANTOPEN
    // and records its diagnostic in `last_vfs_error()`, AND creates zero local files!
    assert!(
        res.is_err(),
        "LiteBucket matrix URI must route to LiteBucket VFS (not silently create a local file)"
    );
    assert!(
        !std::path::Path::new(&lb_filename).exists(),
        "router must never create a local file for a `;prefix=` LiteBucket URI"
    );
    let diag = last_vfs_error().unwrap_or_default();
    assert!(
        !diag.is_empty(),
        "LiteBucket VFS must have handled the open and populated last_vfs_error(), got empty"
    );
}
