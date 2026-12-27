//! LiteBucket is only the VFS that an address names. Local files next to it stay ordinary SQLite files,
//! and an address for the bucket never opens a local file.

use laravel::config::database::ConnectionConfig;
use laravel_litebucket::prelude::*;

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
