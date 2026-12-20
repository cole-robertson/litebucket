import type { DatabaseSync } from 'node:sqlite';
import type { DatabaseUriOptions, LocalBranchRepo, LogicalMergeOptions } from './index.js';

export type DrizzleProxyMethod = 'run' | 'all' | 'values' | 'get';

export type DrizzleSqliteProxyCallback = (
  sql: string,
  params?: unknown[],
  method?: DrizzleProxyMethod
) => Promise<{ rows: unknown[] | undefined }>;

export function createDrizzleProxy(db: DatabaseSync): DrizzleSqliteProxyCallback;

export interface BetterSqlite3Compat {
  readonly raw: DatabaseSync;
  exec(sql: string): this;
  prepare(sql: string): {
    run(...params: unknown[]): unknown;
    get(...params: unknown[]): Record<string, unknown> | undefined;
    all(...params: unknown[]): Record<string, unknown>[];
    iterate(...params: unknown[]): IterableIterator<Record<string, unknown>>;
  };
  pragma(sql: string, options?: { simple?: boolean }): unknown;
  transaction<F extends (...args: any[]) => any>(fn: F): F;
  close(): void;
}

export function wrapBetterSqlite3(db: DatabaseSync): BetterSqlite3Compat;

export interface AgentStateBrancherOptions {
  defaultTtlSeconds?: number;
  openOptions?: DatabaseUriOptions;
}

export class AgentStateBrancher {
  readonly basePrefix: string;
  readonly defaultTtlSeconds: number;
  constructor(basePrefix: string, options?: AgentStateBrancherOptions);
  fork(
    label?: string | null,
    options?: { ttlSeconds?: number; force?: boolean }
  ): { prefix: string; report: Record<string, unknown> };
  openBranch(branchPrefix: string, options?: DatabaseUriOptions): DatabaseSync;
  withSandbox<T>(
    label: string | null,
    fn: (db: DatabaseSync, branchPrefix: string) => T | Promise<T>,
    options?: { ttlSeconds?: number; keepOnSuccess?: boolean }
  ): Promise<{ result: T; branchPrefix: string | null }>;
  reapExpired(options?: { dryRun?: boolean }): Record<string, unknown>;
  diff(
    branchPrefix: string,
    options?: { includeTables?: boolean; includeRows?: boolean; maxRowsPerTable?: number }
  ): Record<string, unknown>;
  promote(
    branchPrefix: string,
    options?: { expectParentTxid?: number | null; force?: boolean; shredAfter?: boolean }
  ): Record<string, unknown>;
  merge(
    branchPrefix: string,
    options?: LogicalMergeOptions & { shredAfter?: boolean }
  ): Record<string, unknown>;
  setTtl(branchPrefix: string, ttlSeconds?: number | null): Record<string, unknown>;
}

export function withBranch<T>(branchName: string, fn: () => T): T;
export function currentBranch(): string;
export function openScopedDatabase(
  repoOrDbPath: LocalBranchRepo | string,
  sqliteOptions?: Record<string, unknown>
): DatabaseSync;
export function deferSideEffect(
  db: DatabaseSync,
  kind: string,
  payload?: Record<string, unknown> | string
): string;
