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

/// Unified storage mode for LiteBucket: automatically picks local persistent disk + background
/// WAL streaming on single-server / VPS deployments, and S3 VFS + ephemeral L2 cache on ephemeral
/// or multi-pod cloud platforms (or `Off` to disable S3 completely even when credentials exist).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageMode {
    /// Detect automatically from the runtime environment (`Cloud` on ephemeral/multi-pod clouds,
    /// `Disk` on persistent single-server hosts; inactive when no bucket credentials are set).
    #[default]
    Auto,
    /// Local persistent SQLite file on disk with background incremental WAL replication to S3/R2.
    Disk,
    /// Ephemeral/multi-pod cloud VFS backed directly by S3/R2 with lazy 4 KB Range GETs & L2 cache.
    Cloud,
    /// Disable LiteBucket completely (plain local SQLite even when S3 credentials are present).
    Off,
}

/// Environment variables that indicate an ephemeral or horizontally scaled container platform
/// where local disk is NOT shared/persistent across instances.
const EPHEMERAL_CLOUD_ENV_MARKERS: &[&str] = &[
    "LARAVEL_CLOUD",
    "FLY_APP_NAME",
    "K_SERVICE",
    "RENDER",
    "RAILWAY_ENVIRONMENT",
    "ECS_CONTAINER_METADATA_URI",
    "ECS_CONTAINER_METADATA_URI_V4",
    "KUBERNETES_SERVICE_HOST",
    "NOMAD_ALLOC_ID",
    "VERCEL",
];

/// Return the first detected ephemeral cloud platform env marker (if any).
pub fn detect_ephemeral_cloud() -> Option<&'static str> {
    EPHEMERAL_CLOUD_ENV_MARKERS
        .iter()
        .copied()
        .find(|name| {
            std::env::var(name)
                .ok()
                .map(|v| !v.trim().is_empty())
                .unwrap_or(false)
        })
}

impl StorageMode {
    /// Parse `"auto"`, `"disk"`, `"cloud"`, or `"off"` (case-insensitive; defaults to [`StorageMode::Auto`]).
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disk" | "local" | "replicate" => Self::Disk,
            "cloud" | "vfs" | "ephemeral" => Self::Cloud,
            "off" | "0" | "false" | "disabled" | "none" => Self::Off,
            _ => Self::Auto,
        }
    }

    /// Read `LITEBUCKET_MODE` from environment (defaults to [`StorageMode::Auto`]).
    pub fn from_env() -> Self {
        std::env::var("LITEBUCKET_MODE")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| Self::parse(&s))
            .unwrap_or(Self::Auto)
    }

    /// Resolve `Auto` to a concrete [`StorageMode::Disk`] or [`StorageMode::Cloud`] (`Off` stays `Off`).
    pub fn resolve(self) -> Self {
        match self {
            Self::Disk => Self::Disk,
            Self::Cloud => Self::Cloud,
            Self::Off => Self::Off,
            Self::Auto => {
                if detect_ephemeral_cloud().is_some() {
                    Self::Cloud
                } else {
                    Self::Disk
                }
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Disk => "disk",
            Self::Cloud => "cloud",
            Self::Off => "off",
        }
    }
}

#[cfg(test)]
mod storage_mode_tests {
    use super::*;

    #[test]
    fn parses_storage_modes_cleanly() {
        assert_eq!(StorageMode::parse("auto"), StorageMode::Auto);
        assert_eq!(StorageMode::parse("disk"), StorageMode::Disk);
        assert_eq!(StorageMode::parse("cloud"), StorageMode::Cloud);
        assert_eq!(StorageMode::parse("VFS"), StorageMode::Cloud);
        assert_eq!(StorageMode::parse("off"), StorageMode::Off);
        assert_eq!(StorageMode::parse("false"), StorageMode::Off);
        assert_eq!(StorageMode::parse("unknown"), StorageMode::Auto);
        assert_eq!(StorageMode::Disk.resolve(), StorageMode::Disk);
        assert_eq!(StorageMode::Cloud.resolve(), StorageMode::Cloud);
        assert_eq!(StorageMode::Off.resolve(), StorageMode::Off);
    }
}
