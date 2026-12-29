//! Nobody who adds a connection to the replicator thinks of the number in `open_files.rs`. So this counts.
#![cfg(target_os = "linux")]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use common::Bucket;
use litebucket_vfs::open_files::PER_DATABASE;
use litebucket_vfs::wal_replicator::{ReplicatePoolConfig, WalReplicatorConfig, WalReplicatorPool};
use rusqlite::Connection;

type Files = BTreeMap<String, Vec<String>>;

/// The open files of each database in this folder. `(read)`: one can't write to it.
fn open_in(dir: &Path) -> Files {
    let mut found = Files::new();
    for fd in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        let Ok(file) = std::fs::read_link(fd.path()) else { continue };
        let Ok(name) = file.strip_prefix(dir) else { continue };
        let info = std::fs::read_to_string(Path::new("/proc/self/fdinfo").join(fd.file_name())).unwrap_or_default();
        let flags = info.lines().find_map(|line| u32::from_str_radix(line.strip_prefix("flags:")?.trim(), 8).ok());
        let name = name.to_string_lossy().into_owned();
        let database = name.split(".sqlite3").next().unwrap().to_string();
        found.entry(database).or_default().push(name + if flags.is_some_and(|flags| flags & 3 == 0) { " (read)" } else { "" });
    }
    found.values_mut().for_each(|files| files.sort());
    found
}

fn keep_the_most(most: &mut Vec<String>, files: Files) {
    for (database, mut files) in files {
        // The app is in this process, too, and its connection has these two. (The `-shm` is there once for all.)
        for its_own in [format!("{database}.sqlite3"), format!("{database}.sqlite3-wal")] {
            files.iter().position(|file| *file == its_own).map(|at| files.remove(at));
        }
        if files.len() > most.len() {
            *most = files;
        }
    }
}

#[test]
fn a_database_costs_as_many_files_as_we_say() {
    for (passive_shadow, page_size) in [(false, 4096), (false, 512), (false, 65_536), (true, 4096)] {
        let dir = std::env::temp_dir().join(format!("lb-files-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        // They stay open: SQLite would keep the file of one that is closed, and we would count it.
        let apps = ["t0", "t1", "t2"].map(|name| {
            let app = Connection::open(dir.join(name).with_extension("sqlite3")).unwrap();
            app.execute_batch(&format!("PRAGMA page_size = {page_size}; PRAGMA journal_mode = WAL; CREATE TABLE t (v)")).unwrap();
            app.busy_timeout(std::time::Duration::ZERO).unwrap();
            app
        });
        let replicator = WalReplicatorConfig {
            passive_shadow,
            checkpoint_threshold_pages: 40,
            compact_every_txids: 4,
            ..WalReplicatorConfig::production()
        };
        let config = ReplicatePoolConfig { tenants_dir: Some(dir.clone()), replicator, ..Default::default() };
        let mut pool = WalReplicatorPool::new(Bucket::new(), None, config);
        let (mut between, ended) = (Vec::new(), AtomicBool::new(false));
        let during = std::thread::scope(|scope| {
            let looks = scope.spawn(|| {
                let mut during = Vec::new();
                while !ended.load(Relaxed) {
                    keep_the_most(&mut during, open_in(&dir));
                }
                during
            });
            for round in 0..12 {
                for app in &apps {
                    if round == 6 || round == 10 {
                        // The app's own checkpoint. After it, the WAL starts over.
                        let _ = app.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
                    }
                    // Enough for a checkpoint of ours in some rounds.
                    let bytes = if round % 4 == 0 { 60 * page_size } else { 1 };
                    app.execute("INSERT INTO t VALUES (randomblob(?1))", [bytes]).unwrap();
                }
                assert!(pool.sync_pass().iter().all(|result| result.is_ok()));
                keep_the_most(&mut between, open_in(&dir));
            }
            ended.store(true, Relaxed);
            looks.join().unwrap()
        });
        let what = format!("passive {passive_shadow}, pages of {page_size}: {between:?} between two passes, {during:?} during one");
        eprintln!("{what}, {} checkpoints of ours", pool.snapshot().total_checkpoints);
        // The few that are being uploaded can need more for a moment. Those are in the reserve.
        assert!(between.len() as u64 <= PER_DATABASE, "{what}");
        assert!(passive_shadow || between.len() as u64 == PER_DATABASE, "it can be lowered: {what}");
        drop((pool, apps));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
