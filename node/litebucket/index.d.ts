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
  overlay?: string;
  overlayCreate?: boolean;
  base?: string;
  at?: string;
  txid?: number;
  tenantKeyId?: string;
  bucket?: string;
  writeLease?: boolean;
  /** How old the data a read sees may be, in ms. Default 0: every read asks S3 for new commits. */
  refreshMs?: number;
  /** Batched mode: how long a commit may wait in memory before it is uploaded, in ms. Default 100. */
  flushMs?: number;
  /** Batched mode: upload at once when this many changed 4 KB pages wait. Default 64. */
  flushMaxPages?: number;
  /** @deprecated use refreshMs */
  pollIntervalMs?: number;
  /** @deprecated use flushMs */
  batchIntervalMs?: number;
  /** @deprecated use flushMaxPages */
  batchMaxDirtyPages?: number;
  [key: string]: string | number | boolean | undefined;
}

export class OverlaySession {
  readonly path: string;
  readonly url: string;
  constructor(file: string);
  static create(file: string, source: string, options?: { at?: string; txid?: number }): OverlaySession;
  connect(): DatabaseSync;
  checkpoint(name: string): void;
  rewind(name: string): void;
  reset(): void;
  diff(): Record<string, unknown>;
  fork(file: string, checkpoint?: string): OverlaySession;
}

export class SpeculativeRunner {
  constructor(session: OverlaySession);
  run(command: string, ...args: string[]): void;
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
export interface LogicalMergeOptions {
  baseTxid?: number | null;
  expectBranchTxid?: number | null;
  baseRevId?: string | null;
  granularity?: 'column' | 'row';
  onConflict?: 'fail' | 'branch-wins' | 'target-wins';
  conflictOverrides?: Record<string, 'fail' | 'branch-wins' | 'target-wins'> | null;
  validateSql?: string[] | null;
  dryRun?: boolean;
}

export function mergeBranch(
  branchPrefix: string,
  targetPrefix: string,
  options?: LogicalMergeOptions
): Record<string, unknown>;
export function localOp(request: Record<string, unknown>): any;
export class LocalBranchRepo {
  readonly dbPath: string;
  constructor(dbPath: string);
  static init(dbPath: string): { repo: LocalBranchRepo; report: Record<string, unknown> };
  init(): Record<string, unknown>;
  checkpoint(branchName?: string, options?: { label?: string | null }): Record<string, unknown>;
  branch(
    newName: string,
    options?: { from?: string; fromRevId?: string | null; ttlSeconds?: number | null; force?: boolean }
  ): Record<string, unknown>;
  branches(): Record<string, unknown>[];
  branchPath(branchName?: string): string;
  open(branchName?: string, sqliteOptions?: Record<string, unknown>): DatabaseSync;
  log(options?: { branch?: string | null; limit?: number }): Record<string, unknown>[];
  diff(
    branchName: string,
    options?: { from?: string; includeTables?: boolean; includeRows?: boolean; maxRowsPerTable?: number }
  ): Record<string, unknown>;
  merge(
    branchName: string,
    options?: LogicalMergeOptions & { to?: string }
  ): Record<string, unknown>;
  setTtl(branchName: string, ttlSeconds?: number | null): Record<string, unknown>;
  shred(branchName: string): Record<string, unknown>;
  gcBranches(options?: { nowMs?: number | null; dryRun?: boolean }): Record<string, unknown>;
  createPr(
    branchName: string,
    options?: { to?: string; title?: string; author?: string }
  ): Record<string, unknown>;
  listPrs(options?: { status?: string | null }): Record<string, unknown>[];
  mergePr(
    prId: string,
    options?: LogicalMergeOptions & { shredAfter?: boolean }
  ): Record<string, unknown>;
  createChangeset(
    branchName: string,
    options?: { to?: string; baseRevId?: string | null }
  ): Record<string, unknown>;
  listChangesets(options?: { status?: string | null }): Record<string, unknown>[];
  getChangeset(changesetId: string): Record<string, unknown>;
  validateChangeset(
    changesetId: string,
    options?: LogicalMergeOptions
  ): Record<string, unknown>;
  invertChangeset(changesetId: string): Record<string, unknown>;
  applyChangeset(
    changesetId: string,
    options?: LogicalMergeOptions
  ): Record<string, unknown>;
  verify(target?: string): Record<string, unknown>;
  queryReadonly(
    sql: string,
    options?: { target?: string; maxRows?: number; timeoutMs?: number }
  ): Record<string, unknown>;
  recoverSelective(options: {
    fromRevId: string;
    target?: string;
    repairBranchName?: string | null;
    tables?: string[];
    includeModified?: boolean;
    includeFkDependencies?: boolean;
    validateSql?: string[];
    ttlSecs?: number | null;
    actor?: string;
  }): Record<string, unknown>;
  revertRevisions(
    fromRevId: string,
    toRevId: string,
    options?: LogicalMergeOptions & { target?: string }
  ): Record<string, unknown>;
  restoreRevision(revId: string, options?: { target?: string }): Record<string, unknown>;
  auditLog(options?: { limit?: number }): Record<string, unknown>[];
}
export const BranchRepository: typeof LocalBranchRepo;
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
