import type { DatabaseSync } from 'node:sqlite';

export const VFS_NAME: 'litebucket';

export interface DatabaseUriOptions {
  /**
   * With `batched`, a commit says OK from memory and is uploaded a moment later. If the process dies
   * during a fault of the bucket, commits that said OK can be lost: with the write lease, up to about 10 seconds of them, and
   * without it, everything since the fault began. If you can't accept that, use `strict`. With the write lease,
   * while another process writes to the same database, too, each commit is uploaded before it says OK.
   */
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
  pollIntervalMs?: number;
  batchIntervalMs?: number;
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
  /**
   * After how many pages a checkpoint runs, so that the `-wal` file is used again from the start (1000 by default). `0`:
   * never, so it grows. With a smaller number, already with 100, an app that doesn't wait for locks gets more "database
   * is locked" errors. `node:sqlite` doesn't wait by default.
   */
  checkpoint_pages?: number;
  /** @deprecated Has no effect. Use `checkpoint_pages`. */
  checkpoint_threshold_pages?: number;
  /** After how many uploads the bucket is compacted and cleaned up (64 by default). `0`: never, so it grows. */
  compact_every?: number;
  /** @deprecated Has no effect. Use `compact_every`. */
  compact_every_txids?: number;
  retain_txids?: number;
  /**
   * How many hours back a restore reaches (168 by default, or `LITEBUCKET_RETAIN_HOURS`). `0`: only `retain_txids`
   * counts.
   */
  retain_hours?: number;
  /** @deprecated Has no effect. Use `retain_hours`, in hours. */
  retain_duration_secs?: number;
  /**
   * Opens `/ready`, `/healthz` and `/metrics` there, for example `127.0.0.1:9100`. Off by default. `/metrics` has the names of all databases:
   * with `LITEBUCKET_METRICS_TOKEN`, it needs `Authorization: Bearer <token>`.
   */
  metrics_addr?: string;
  /** `/ready` says 503 if the last good pass was longer ago (60 by default). `0`: however long ago. */
  max_lag_secs?: number;
  once?: boolean;
  /**
   * Lets a database replace its backup in the bucket although it is much smaller. It counts for ALL databases and
   * tenants until the app ends, also for a new, empty one. So set it for one start only.
   */
  replace_larger_backup?: boolean;
  /** @deprecated Has no effect. `replace_larger_backup` lets a much smaller database replace its backup in the bucket. */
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
/**
 * Delete the database at `prefix` from the bucket, and its branches below that name. If other databases lie below it,
 * nothing is deleted, and the error names them. With `withDatabasesBelow`, they go as well. Close it in every process
 * first: an app that still has it open can write all of the old rows into the bucket again, without a message. Old versions
 * that the bucket keeps, and copies, stay.
 */
export function shredPrefix(prefix: string, options?: { withDatabasesBelow?: boolean }): Record<string, unknown>;
export class CheckpointMovedError extends Error {
  readonly older: string;
  readonly deleted: number | null;
}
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
  /** For one that isn't meant to go live any more. Throws if it's live, or could be. */
  closeChangeset(changesetId: string): Record<string, unknown>;
  /** `noCopy` leaves out the copy of the whole database after the change. `new_target_rev_id` is `null` then. */
  applyChangeset(
    changesetId: string,
    options?: LogicalMergeOptions & { noCopy?: boolean }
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
    /** `again`: also take back rows that somebody has set to the change once more since it was taken back. Without it, `mode` is `set_again` then. */
    options?: LogicalMergeOptions & { target?: string; again?: boolean }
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
