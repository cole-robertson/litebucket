pub mod cache;
pub mod crypto;
pub mod dirty_buf;
pub mod disk_cache;
mod files;
pub mod group_commit;
pub mod litestream;
pub mod local_branch;
mod local_snapshot;
pub mod logical;
pub mod ltx;
#[doc(hidden)]
pub mod open_files;
pub mod ops;
pub mod overlay_logic;
pub mod overlay_store;
pub mod page_index;
mod restore_base;
pub mod runner;
pub mod vfs;
pub mod wal_replicator;
mod wip_copy;

pub use cache::{DEFAULT_SHARED_RAM_CACHE_BYTES, SharedRamCache, set_global_ram_cache_mb};
pub use crypto::{EncryptionKey, WrappedDek, sanitize_tenant_id};
pub use dirty_buf::DEFAULT_DIRTY_SPILL_PAGES;
pub use disk_cache::{DiskPageCache, default_disk_cache_dir, sweep_orphaned_caches};
pub use group_commit::{GroupCommitConfig, GroupCommitMetrics, GroupCommitPool};
pub use local_branch::{
    BranchRepository, ChangesetValidationReport, DataPullRequest, LocalAuditEntry, LocalBranchInfo,
    LocalBranchRepo, LocalChangesetRecord, LocalDiffReport, LocalGcReport, LocalMergeReport,
    LocalPruneReport, LocalRepoInitReport, LocalRestoreReport, LocalRevisionInfo, LocalVerifyReport,
    MergeBarrierHooks, OutboxDispatchOptions, OutboxDispatchReport, OutboxEffect,
    ReadOnlyQueryResult, RecoverSelectiveReport, RecoverSelectiveRequest, RestoreBarrierHooks,
    RestoreOptions, SnapshotStrategy, capture_consistent_snapshot, record_deferred_side_effect,
    record_deferred_side_effect_with_key, set_fail_durable_sync_for_test, stream_sha256_file,
    validate_local_branch_name,
};
pub use logical::{
    ChangesetApplyMode, ChangesetApprovalBinding, ChangesetRowUpdate, ChangesetTableOps,
    DirtyScopeHint, LogicalChangeset, LogicalDiffResult, LogicalMergeOptions, LogicalMergePlan,
    MergeConflict, MergeConflictPolicy, MergeGranularity, PageDiffStats, PageMerkleIndex,
    PageMerkleStats, RowChange, SqliteSandboxMode, SqliteTableAccessPolicy, TableDiffEntry,
    TableRowDiff, TableRowScope, apply_merge_plan_atomic, apply_merge_plan_body_and_validate,
    build_logical_changeset, compute_dirty_scope_from_modified_pages,
    compute_dirty_tables_from_modified_pages, diff_connections, diff_connections_scoped,
    diff_sqlite_file_pages, diff_sqlite_file_pages_with_stats, install_query_budget,
    install_sqlite_authorizer, install_sqlite_authorizer_with_policy, invert_logical_changeset,
    list_user_tables_meta, make_conflict_key, merge_dirty_scopes, merge_rowid_ranges,
    plan_changeset_against_target, plan_three_way_merge, read_sqlite_file_header_stamp,
    read_table_summary_from_conn, verify_foreign_keys_in_tx,
};
pub use ops::{
    BranchGcReport, BranchTtlReport, CdcCommitEvent, CloneReport, DiffReport, EnvelopeRekeyReport,
    InspectReport, LtxFrameInfo, MergeReport, PromoteReport, RekeyReport, RepairReport,
    ShredReport, branch_sqlite_prefix_with_store_keys, branch_sqlite_prefix_with_store_ttl,
    clone_sqlite_prefix, clone_sqlite_prefix_with_store, clone_sqlite_prefix_with_store_keys,
    diff_prefixes_with_store, diff_prefixes_with_store_opts, format_prometheus_metrics,
    format_ts_iso, gc_expired_branches_with_store, inspect_prefix_with_store, list_ltx_history,
    list_ltx_history_with_store, merge_branch_with_store, merge_branch_with_store_opts,
    parse_pitr_timestamp, parse_ttl_duration_secs, poll_cdc_events_with_store,
    promote_branch_with_store, read_redact_sql, rekey_envelope_with_store, rekey_prefix_with_store,
    rekey_prefix_with_store_hooks, repair_prefix_with_store, repair_prefix_with_store_opts,
    resolve_txid_at_timestamp, resolve_txid_at_timestamp_with_store, restore_in_place_with_store,
    set_branch_ttl_with_store, shred_prefix_with_store,
};
pub use litestream::{
    DecodedSuperflyLtx, LitestreamFileRef, LitestreamImportReport, SuperflyHeader,
    calc_litestream_restore_plan, decode_superfly_ltx, import_litestream_dir_with_store,
    import_litestream_s3_with_store,
};
pub use ltx::{
    BOOT_PACK_MAX_COMPRESSED_BYTES, BOOT_PACK_MAX_PAGES, compute_db_checksum, decode_boot_pack,
    encode_boot_pack, page_checksum,
};
pub use overlay_logic::*;
pub use overlay_store::{OverlayHeader, OverlayPageStore, OverlayStore};
pub use page_index::{DEFAULT_SNAPSHOT_CHUNK_PAGES, SnapshotChunk};
pub use runner::SpeculativeRunner;
pub use rusqlite;
pub use vfs::overlay::{CREATE_ELSEWHERE, OverlayOptions, OverlaySession};
pub use vfs::{
    CompactGcReport, DEFAULT_HOTLIST_MAX_PAGES, DeepVerifyReport, DefaultVfsDefaults,
    MAX_HOT_PAGE_RANGES, MAX_HOT_PAGES_TOTAL, OpenDbsStats, PullReport, PushIntegrityCheck, PushOptions,
    PushReport, RANGE_LATENCY_BUCKET_BOUNDS_MS, RangeLatencyStats, S3SqliteDb, S3VfsOptions,
    SnapshotManifest, SyncMode, VFS_NAME, VfsError, VfsMutantHooks, VfsStats, WarmupMode,
    all_open_dbs_prometheus_metrics, all_open_dbs_stats, all_open_dbs_stats_within, alloc_raw_vfs, begin_shutdown_drain,
    bookmark_prefix_hash, catch_up_prefix, catch_up_to_bookmark, catch_up_to_txid,
    current_write_owner_addr, current_write_owner_addr_or_probe,
    current_write_owner_addr_or_probe_with_store, decode_bookmark, default_vfs_defaults,
    effective_txid_for_prefix, encode_bookmark, flush_all_open_dbs, flush_error_message, flush_prefix,
    flush_prefix_since, flush_staged_dbs, flush_staged_prefix_or_all, invalidate_cached_write_owner,
    invalidate_prefetched_prefix, is_draining, last_vfs_error, lost_commits_for_prefix,
    notify_remote_commit, number_of_lost_commits,
    pull_sqlite_file, pull_sqlite_file_with_store, pull_sqlite_file_with_store_opts,
    pull_sqlite_file_for_replication, restore_sqlite_file,
    push_sqlite_file, push_sqlite_file_with_options, push_sqlite_file_with_store,
    push_sqlite_file_with_store_opts, register_default_vfs, register_default_vfs_with_defaults,
    register_router_default_vfs, register_router_default_vfs_with_defaults, register_uri_vfs,
    register_uri_vfs_with_defaults, resolve_and_validate_peer_url, s3_prefix_exists_and_prefetch,
    set_commit_push_hook, set_draining, set_host_sqlite, try_flush_all_open_dbs, validate_http_origin_no_ssrf,
    validate_peer_url, verify_prefix_streaming_with_store,
};
pub use wal_replicator::{
    ReplicateDbTarget, ReplicatePoolConfig, ReplicatePoolSnapshot, ReplicatePoolStatus, VolumeLock, WalReplicator,
    WalReplicatorConfig, WalReplicatorMutantHooks, WalReplicatorPool, WalSyncReport,
    discover_tenant_dbs, prepare_restored_db_for_incremental_sync, real_path,
    simulate_a_file_clock_that_stands_still, wal_pos_path_for,
};

/// Parse a standard `litebucket://<prefix>[?key=val&...]` connection URL into its cleaned S3
/// prefix and optional query parameters.
///
/// Returns `None` if `url` does not start with `litebucket://` or if the prefix is empty or
/// contains path traversal segments (`..`).
pub fn parse_litebucket_url(url: &str) -> Option<(String, Vec<(String, String)>)> {
    let trimmed = url.trim();
    let rest = trimmed.strip_prefix("litebucket://")?;
    let (raw_prefix, raw_query) = match rest.split_once('?') {
        Some((p, q)) => (p, Some(q.split('#').next().unwrap_or(q))),
        None => (rest, None),
    };
    let prefix = raw_prefix.trim_matches('/');
    if prefix.is_empty()
        || prefix.contains('\0')
        || prefix.contains('\\')
        || prefix.contains('#')
        || prefix.contains(';')
        || prefix.contains('?')
        || prefix.contains('&')
        || prefix.contains('%')
        || prefix.chars().any(|c| c.is_control())
        || prefix.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return None;
    }
    let mut params = Vec::new();
    if let Some(q) = raw_query {
        for pair in q.split('&') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let (k, v) = match pair.split_once('=') {
                Some((k, v)) => (k.trim(), v.trim()),
                None => (pair, "1"),
            };
            if !k.is_empty() {
                params.push((k.to_string(), v.to_string()));
            }
        }
    }
    Some((prefix.to_string(), params))
}

#[cfg(test)]
mod litebucket_url_tests {
    use super::*;

    #[test]
    fn parses_litebucket_urls_and_rejects_traversal() {
        assert_eq!(parse_litebucket_url("sqlite://storage/dev.sqlite3"), None);
        assert_eq!(parse_litebucket_url("litebucket://"), None);
        assert_eq!(parse_litebucket_url("litebucket://../etc/passwd"), None);
        assert_eq!(parse_litebucket_url("litebucket://prod/../other"), None);

        let (pfx, params) = parse_litebucket_url("litebucket://prod/main").unwrap();
        assert_eq!(pfx, "prod/main");
        assert!(params.is_empty());

        let (pfx, params) =
            parse_litebucket_url("litebucket:///prod/main/?sync=strict&disk_cache_mb=128").unwrap();
        assert_eq!(pfx, "prod/main");
        assert_eq!(
            params,
            vec![
                ("sync".to_string(), "strict".to_string()),
                ("disk_cache_mb".to_string(), "128".to_string()),
            ]
        );

        // Reject forbidden delimiter characters `#;?&%` in prefix
        assert_eq!(parse_litebucket_url("litebucket://prod/main#frag"), None);
        assert_eq!(parse_litebucket_url("litebucket://prod/main;sync=batched"), None);
        assert_eq!(parse_litebucket_url("litebucket://prod/main&x=1"), None);
        assert_eq!(parse_litebucket_url("litebucket://prod/main%2Fother"), None);

        // Strip trailing #fragment from query string so last param value stays clean
        let (pfx, params) =
            parse_litebucket_url("litebucket://prod/main?sync=strict#section").unwrap();
        assert_eq!(pfx, "prod/main");
        assert_eq!(params, vec![("sync".to_string(), "strict".to_string())]);
    }
}
