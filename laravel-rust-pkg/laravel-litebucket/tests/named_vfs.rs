//! LiteBucket is only the VFS that an address names. Local files next to it stay ordinary SQLite files,
//! and an address for the bucket never opens a local file.

use laravel::config::database::ConnectionConfig;
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

fn folder(name: &str) -> std::path::PathBuf {
    let folder = std::env::temp_dir().join(format!("litebucket-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

fn app(folder: &std::path::Path, address: String) -> laravel::Application {
    let local = format!("sqlite://{}?mode=rwc", folder.join("local.sqlite").display());
    laravel::Application::configure()
        .with_config(move |config, _| {
            config.database.default = "local".to_owned();
            config.database.add_connection("local", ConnectionConfig::new(local));
            config.database.add_connection("other", ConnectionConfig::new(address));
        })
        .with_litebucket()
        .create()
}

#[tokio::test]
async fn a_local_file_beside_litebucket_is_an_ordinary_file() {
    let folder = folder("local");
    let other = folder.join("other.sqlite");
    let app = app(&folder, format!("sqlite://{}?mode=rwc", other.display()));
    app.boot().await.unwrap();
    app.scope(async || {
        for name in ["local", "other"] {
            let connection = laravel::db::connection(name).unwrap();
            laravel::db::query!(connection, "CREATE TABLE kept (id INTEGER)").statement().await.unwrap();
        }
    })
    .await;
    for file in ["local.sqlite", "other.sqlite"] {
        let start = std::fs::read(folder.join(file)).unwrap();
        assert!(start.starts_with(b"SQLite format 3\0"), "{file}");
    }
    std::fs::remove_dir_all(folder).unwrap();
}

#[tokio::test]
async fn a_bucket_address_without_the_vfs_stops_the_start() {
    let folder = folder("missing");
    let database = folder.join("main");
    let address = format!("sqlite://{};prefix=prod/main?mode=rwc", database.display());
    let error = app(&folder, address).boot().await.unwrap_err().to_string();
    assert!(error.contains("vfs=litebucket"), "{error}");
    let files: Vec<_> = std::fs::read_dir(&folder).unwrap().map(|f| f.unwrap().file_name()).collect();
    assert!(!files.iter().any(|f| f.to_string_lossy().contains("prefix")), "{files:?}");
    std::fs::remove_dir_all(folder).unwrap();
}

/// The check at the start sees only configured addresses. These two are caught when they are opened.
#[tokio::test]
async fn a_tenant_address_built_in_code_is_refused_when_opened() {
    let folder = folder("tenant");
    let tenant = async |name: &str| {
        let template = format!("sqlite://{}/{name}?mode=rwc", folder.display());
        let local = format!("sqlite://{}?mode=rwc", folder.join("central.sqlite").display());
        let app = laravel::Application::configure()
            .with_config(move |config, _| {
                config.database.default = "central".to_owned();
                config.database.add_connection("central", ConnectionConfig::new(local));
            })
            .with_litebucket()
            .with_tenancy_using(move |t| {
                t.database(template).auto_create(true).allow_public_tenants();
            })
            .create();
        app.boot().await.unwrap();
        app.scope(async || {
            laravel_tenanted::using_tenant("acme", async {
                let connection = laravel_tenanted::connection().await?;
                laravel::db::query!(connection, "CREATE TABLE kept (id INTEGER)").statement().await?;
                laravel::Result::Ok(())
            })
            .await
        })
        .await
    };
    // The same code with an ordinary file works, so only the address makes the difference.
    tenant("{tenant}.sqlite").await.unwrap();
    assert!(folder.join("acme.sqlite").exists());

    let error = tenant("{tenant};prefix=tenants/{tenant}/main").await.unwrap_err();
    assert!(format!("{error:?}").contains("unable to open database file"), "{error:?}");
    no_local_copy(&folder);
    std::fs::remove_dir_all(folder).unwrap();
}

#[tokio::test]
async fn a_bucket_address_opened_with_rusqlite_is_refused() {
    use litebucket_vfs::rusqlite::Connection;

    let folder = folder("rusqlite");
    let local = folder.join("local.sqlite");
    app(&folder, format!("sqlite://{}?mode=rwc", local.display())).boot().await.unwrap();

    let database = folder.join("main;prefix=prod/main");
    let opened = Connection::open(&database).and_then(|c| c.execute_batch("CREATE TABLE lost (id INTEGER)"));
    assert!(opened.is_err(), "it must not open");
    let reason = litebucket_vfs::last_vfs_error().unwrap_or_default();
    assert!(reason.contains("vfs=litebucket"), "{reason}");
    no_local_copy(&folder);

    // An ordinary file still opens, temp files included.
    let plain = Connection::open(folder.join("plain.sqlite")).unwrap();
    plain.execute_batch("CREATE TABLE kept (id INTEGER); CREATE TEMP TABLE t (id INTEGER); VACUUM").unwrap();
    std::fs::remove_dir_all(folder).unwrap();
}

/// No file, at any depth, was made for the bucket address. The tenancy crate makes a tenant's folder before
/// it opens the database, so an empty folder is fine.
fn no_local_copy(folder: &std::path::Path) {
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            no_local_copy(&path);
        } else {
            assert!(!path.to_string_lossy().contains(";prefix="), "{}", path.display());
        }
    }
}
