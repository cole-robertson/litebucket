//! Once the app has ended, an upload that hangs makes way for the last one. With many databases, all of them have to at once.
//!
//! A process of its own, because so many databases need more files than other tests can spare.
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, S3Config};
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::wal_replicator::{HAD_NO_TURN, MakesWay, ReplicateDbTarget, ReplicatePoolConfig, WalReplicatorConfig, WalReplicatorPool, WalSyncReport};
use litebucket_vfs::VfsError;

#[path = "support/small_s3.rs"]
mod small_s3;
#[path = "support/way.rs"]
mod way;
use way::{OPEN, SILENT, Way, takes};

const ROW: &str = "CREATE TABLE IF NOT EXISTS rows (n INTEGER); INSERT INTO rows VALUES (1)";

type Uploaded = Result<WalSyncReport, (String, VfsError)>;

struct Lab {
    objects: small_s3::Objects,
    way: Way,
    dir: PathBuf,
    apps: Vec<Connection>,
    pool: WalReplicatorPool,
}

impl Lab {
    fn new(databases: usize, replicator: WalReplicatorConfig) -> Self {
        let ((objects, bucket), dir) = (small_s3::start(), std::env::temp_dir().join(format!("lb-many-{}", uuid::Uuid::new_v4())));
        let way = Way::to(&bucket.iter().find(|(name, _)| *name == "AWS_ENDPOINT_URL").unwrap().1);
        std::fs::create_dir(&dir).unwrap();
        let config = S3Config {
            endpoint: way.url.clone(),
            bucket: "bucket".into(),
            region: "us-east-1".into(),
            access_key: "k".into(),
            secret_key: "s".into(),
            session_token: None,
            force_path_style: true,
            connect_timeout_ms: 5_000,
            request_timeout_ms: 30_000,
            max_retries: 3,
        };
        let dbs: Vec<_> = (0..databases).map(|n| ReplicateDbTarget { path: dir.join(format!("{n}.sqlite3")), prefix: format!("shop/{n}"), tenant_key_id: None }).collect();
        let apps: Vec<_> = dbs.iter().map(|db| Connection::open(&db.path).unwrap()).collect();
        apps.iter().for_each(|app| app.execute_batch(&format!("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; {ROW}")).unwrap());
        let config = (Arc::new(BlockingS3Client::new(config).unwrap()), ReplicatePoolConfig { dbs, replicator, ..Default::default() });
        let pool = WalReplicatorPool::try_new(config.0, None, config.1).unwrap();
        Self { objects, way, dir, apps, pool }
    }

    fn uploads(&self) -> usize {
        self.objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count()
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// `now` asks after so many milliseconds that the pass makes way for the last one, and nobody waits any longer then.
fn asked_after(lab: &mut Lab, now: u64) -> (Vec<Uploaded>, Duration) {
    let (makes_way, began) = (MakesWay::default(), Instant::now());
    let results = std::thread::scope(|s| {
        s.spawn(|| {
            std::thread::sleep(Duration::from_millis(now));
            makes_way.now(Duration::ZERO);
        });
        lab.pool.sync_pass_that(Some(&makes_way))
    });
    (results, began.elapsed())
}

/// Several databases share a thread. If each of them could wait for its own silence, there would be no time left for the last pass.
#[test]
fn many_databases_make_way_at_once_and_the_last_pass_takes_all_of_them() {
    let mut lab = Lab::new(20, WalReplicatorConfig::production());
    assert!(lab.pool.sync_pass().iter().all(Result::is_ok));
    assert_eq!(lab.uploads(), 20);
    lab.apps.iter().for_each(|app| app.execute_batch(ROW).unwrap());
    lab.way.becomes(SILENT);
    let (results, took) = asked_after(&mut lab, 500);
    assert!(took < Duration::from_secs(3), "{took:?}");
    // Seven threads for three each, and the last one has two.
    let had_no_turn = results.iter().filter(|result| result.as_ref().is_err_and(|(_, why)| why.to_string().contains(HAD_NO_TURN))).count();
    assert_eq!((results.len(), results.iter().filter(|result| result.is_err()).count(), had_no_turn), (20, 20, 13), "{results:?}");
    lab.way.becomes(OPEN);
    let results = lab.pool.sync_pass();
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(lab.uploads(), 40);
}

/// Each piece takes a second, and four go up at once. If they made way, a large database would begin anew.
#[test]
fn a_database_that_goes_up_in_pieces_never_makes_way() {
    let mut lab = Lab::new(1, WalReplicatorConfig { snapshot_chunk_pages: 4, ..WalReplicatorConfig::production() });
    lab.apps[0].execute_batch("CREATE TABLE more (x); INSERT INTO more VALUES (randomblob(200000))").unwrap();
    lab.way.becomes(takes(1));
    let (results, took) = asked_after(&mut lab, 500);
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    let pieces = lab.objects.lock().unwrap().keys().filter(|key| key.contains("/snapshots/")).count();
    assert!(took > Duration::from_secs(2) && pieces > 4, "it went up in one piece: {took:?}, {pieces}");
}
