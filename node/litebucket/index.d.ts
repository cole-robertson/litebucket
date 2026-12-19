import type { DatabaseSync } from 'node:sqlite';

export const VFS_NAME: 'litebucket';

export interface DatabaseUriOptions {
  sync?: 'strict' | 'batched';
  ramCacheMb?: number;
  diskCacheMb?: number;
  warmup?: 'auto' | 'full' | 'hotlist' | 'off';
  hotlist?: boolean;
  readOnly?: boolean;
  pinTxid?: number;
  tenantKeyId?: string;
  bucket?: string;
  writeLease?: boolean;
  pollIntervalMs?: number;
  batchIntervalMs?: number;
  batchMaxDirtyPages?: number;
  [key: string]: string | number | boolean | undefined;
}

export interface BranchOptions {
  copy?: boolean;
  force?: boolean;
  ttlSeconds?: number;
}

export interface GcBranchesOptions {
  dryRun?: boolean;
}

export interface PullOptions {
  pinTxid?: number | null;
  seedWal?: boolean;
}

export interface ReplicateDbTarget {
  path: string;
  prefix: string;
  tenant_key_id?: string | null;
}

export interface ReplicateConfig {
  dbs?: ReplicateDbTarget[];
  tenants_dir?: string | null;
  prefix_root?: string;
  per_tenant_key?: boolean;
  auto_restore?: boolean;
  interval_ms?: number;
  max_workers?: number;
  lock_file?: string | null;
  checkpoint_threshold_pages?: number;
  compact_every_txids?: number;
  retain_txids?: number;
  retain_duration_secs?: number;
  allow_destructive_shrink?: boolean;
}

export interface ReplicatorHandle {
  readonly handleId: number;
  status(): Record<string, unknown> | null;
  stop(): Record<string, unknown> | null;
}

export function libraryPath(explicitPath?: string): string;
export function load(explicitPath?: string): string;
export function databaseUri(prefix: string, options?: DatabaseUriOptions): string;
export function parseDatabaseUrl(url?: string | null): string | null;
export function openDatabase(prefixOrUrl: string, options?: DatabaseUriOptions): DatabaseSync;
export function effectiveTxid(prefix?: string | null): number;
export function catchUpToTxid(
  prefix: string | null,
  minTxid: number,
  maxWaitMs?: number
): number;
export function catchUpPrefix(prefix?: string | null): number;
export function flushStaged(prefix?: string | null): number;
export function writeOwnerAddr(prefix?: string | null): string | null;
export function writeOwnerAddrOrProbe(prefix: string): string | null;
export function invalidateCachedOwner(prefix: string): void;
export function notifyRemoteCommit(prefix: string, minTxid: number): boolean;
export function prefixExists(prefix: string): boolean;
export function shredPrefix(prefix: string): Record<string, unknown>;
export function branch(
  fromPrefix: string,
  toPrefix: string,
  options?: BranchOptions
): Record<string, unknown>;
export function gcBranches(
  parentPrefix?: string | null,
  options?: GcBranchesOptions
): Record<string, unknown>;
export function diffPrefixes(
  basePrefix: string,
  branchPrefix: string,
  options?: { includeTables?: boolean; includeRows?: boolean; maxRowsPerTable?: number }
): Record<string, unknown>;
export function mergeBranch(
  branchPrefix: string,
  targetPrefix: string,
  options?: {
    baseTxid?: number | null;
    onConflict?: 'fail' | 'branch-wins' | 'target-wins';
    dryRun?: boolean;
  }
): Record<string, unknown>;
export function promoteBranch(
  branchPrefix: string,
  targetPrefix: string,
  options?: { expectTargetTxid?: number | null; force?: boolean }
): Record<string, unknown>;
export function setBranchTtl(
  prefix: string,
  ttlSeconds?: number | null
): Record<string, unknown>;
export function prometheusMetrics(): string;
export function doctor(): Record<string, unknown>;
export function lastError(): string | null;
export function pullToFile(
  prefix: string,
  outputPath: string,
  options?: PullOptions
): Record<string, unknown>;
export function startReplicator(config: ReplicateConfig): ReplicatorHandle;
