pub mod cache;
pub mod crypto;
pub mod dirty_buf;
pub mod disk_cache;
pub mod group_commit;
pub mod ltx;
pub mod ops;
pub mod page_index;
pub mod vfs;
pub mod wal_replicator;

pub use rusqlite;
pub use crypto::{EncryptionKey, sanitize_tenant_id};
pub use dirty_buf::DEFAULT_DIRTY_SPILL_PAGES;
pub use disk_cache::DiskPageCache;
pub use group_commit::{GroupCommitConfig, GroupCommitMetrics, GroupCommitPool};
pub use ops::{
    CdcCommitEvent, CloneReport, InspectReport, LtxFrameInfo, RekeyReport, ShredReport,
    clone_sqlite_prefix, clone_sqlite_prefix_with_store, format_prometheus_metrics, format_ts_iso,
    inspect_prefix_with_store, list_ltx_history, list_ltx_history_with_store, parse_pitr_timestamp,
    poll_cdc_events_with_store, read_redact_sql, rekey_prefix_with_store,
    resolve_txid_at_timestamp, resolve_txid_at_timestamp_with_store, restore_in_place_with_store,
    shred_prefix_with_store,
};
pub use page_index::{DEFAULT_SNAPSHOT_CHUNK_PAGES, SnapshotChunk};
pub use vfs::{
    CompactGcReport, DefaultVfsDefaults, PullReport, PushReport, S3SqliteDb, S3VfsOptions,
    SnapshotManifest, SyncMode, VFS_NAME, VfsError, VfsMutantHooks, VfsStats,
    all_open_dbs_prometheus_metrics, all_open_dbs_stats, alloc_raw_vfs, begin_shutdown_drain,
    catch_up_prefix, catch_up_to_txid, current_write_owner_addr, current_write_owner_addr_or_probe,
    current_write_owner_addr_or_probe_with_store, default_vfs_defaults, effective_txid_for_prefix,
    flush_all_open_dbs, flush_prefix, flush_staged_dbs, flush_staged_prefix_or_all,
    invalidate_cached_write_owner, invalidate_prefetched_prefix, is_draining, last_vfs_error,
    pull_sqlite_file, pull_sqlite_file_with_store, pull_sqlite_file_with_store_opts,
    push_sqlite_file, push_sqlite_file_with_store, push_sqlite_file_with_store_opts,
    register_default_vfs, register_default_vfs_with_defaults, register_uri_vfs,
    register_uri_vfs_with_defaults, s3_prefix_exists_and_prefetch, set_draining,
    try_flush_all_open_dbs, validate_http_origin_no_ssrf, validate_peer_url,
};
pub use wal_replicator::{
    ReplicateDbTarget, ReplicatePoolConfig, ReplicatePoolSnapshot, VolumeLock, WalReplicator,
    WalReplicatorConfig, WalReplicatorPool, WalSyncReport, discover_tenant_dbs,
};

/// Explicit storage mode for LiteBucket (`LITEBUCKET_MODE=off|disk|cloud`, default `off`).
///
/// LiteBucket never guesses between local disk and ephemeral cloud from environment heuristics:
/// - [`StorageMode::Off`] (default): plain local SQLite (safe for local dev, tests, and apps with
///   unrelated `AWS_BUCKET` upload credentials).
/// - [`StorageMode::Disk`]: local persistent SQLite file on disk with incremental WAL replication
///   to S3/R2.
/// - [`StorageMode::Cloud`]: in-process SQLite VFS backed directly by S3/R2 with lazy 4 KB Range
///   GETs and L2 cache (for ephemeral or horizontally scaled containers).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageMode {
    /// Disabled (default): plain local SQLite — never touches S3/R2 implicitly.
    #[default]
    Off,
    /// Local persistent SQLite file on disk with incremental WAL replication to S3/R2.
    Disk,
    /// Ephemeral/multi-pod Cloud VFS backed directly by S3/R2 with lazy 4 KB Range GETs & L2 cache.
    Cloud,
}

impl StorageMode {
    /// Parse `"off"`, `"disk"`, or `"cloud"` (case-insensitive; unknown/empty defaults to [`StorageMode::Off`]).
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disk" | "local" | "replicate" => Self::Disk,
            "cloud" | "vfs" | "ephemeral" => Self::Cloud,
            _ => Self::Off,
        }
    }

    /// Read `LITEBUCKET_MODE` from environment (defaults to [`StorageMode::Off`]).
    pub fn from_env() -> Self {
        std::env::var("LITEBUCKET_MODE")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| Self::parse(&s))
            .unwrap_or(Self::Off)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Disk => "disk",
            Self::Cloud => "cloud",
        }
    }
}

#[cfg(test)]
mod storage_mode_tests {
    use super::*;

    #[test]
    fn parses_storage_modes_cleanly() {
        assert_eq!(StorageMode::default(), StorageMode::Off);
        assert_eq!(StorageMode::parse("disk"), StorageMode::Disk);
        assert_eq!(StorageMode::parse("cloud"), StorageMode::Cloud);
        assert_eq!(StorageMode::parse("VFS"), StorageMode::Cloud);
        assert_eq!(StorageMode::parse("off"), StorageMode::Off);
        assert_eq!(StorageMode::parse("false"), StorageMode::Off);
        assert_eq!(StorageMode::parse("unknown"), StorageMode::Off);
    }
}
