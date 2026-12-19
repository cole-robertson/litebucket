import crypto from 'node:crypto';
import {
  openDatabase,
  branch,
  gcBranches,
  shredPrefix,
  diffPrefixes,
  promoteBranch,
  mergeBranch,
  setBranchTtl,
} from './index.mjs';

/**
 * Create an async remote callback compatible with `drizzle-orm/sqlite-proxy`:
 *
 * ```js
 * import { drizzle } from 'drizzle-orm/sqlite-proxy';
 * import { openDatabase } from 'litebucket';
 * import { createDrizzleProxy } from 'litebucket/adapters';
 *
 * const sqlite = openDatabase('myapp/primary', { sync: 'strict' });
 * const db = drizzle(createDrizzleProxy(sqlite));
 * ```
 *
 * Zero runtime dependency on `drizzle-orm` — works with any Drizzle schema or standalone SQL.
 */
export function createDrizzleProxy(db) {
  return async function drizzleLiteBucketProxy(sql, params = [], method = 'all') {
    const stmt = db.prepare(sql);
    const args = Array.isArray(params) ? params : [];

    if (method === 'run') {
      stmt.run(...args);
      return { rows: [] };
    }
    if (method === 'get') {
      const row = stmt.get(...args);
      if (!row) return { rows: undefined };
      return { rows: Object.values(row) };
    }
    // `all` and `values` both return array-of-arrays (`unknown[][]`) per drizzle sqlite-proxy spec
    const rows = stmt.all(...args);
    return {
      rows: rows.map((r) => (r && typeof r === 'object' ? Object.values(r) : [r])),
    };
  };
}

/**
 * Wrap a Node `DatabaseSync` opened on LiteBucket with a `better-sqlite3`-compatible ergonomic
 * API (`pragma()`, `transaction(fn)` with nested savepoints, `prepare().get/all/run`, `exec()`).
 */
export function wrapBetterSqlite3(db) {
  let txDepth = 0;

  return {
    raw: db,
    exec(sql) {
      db.exec(sql);
      return this;
    },
    prepare(sql) {
      const stmt = db.prepare(sql);
      return {
        run: (...params) => stmt.run(...params),
        get: (...params) => stmt.get(...params),
        all: (...params) => stmt.all(...params),
        iterate: (...params) => stmt.iterate(...params),
      };
    },
    pragma(sql, { simple = false } = {}) {
      const cleaned = String(sql).trim();
      const stmt = db.prepare(`PRAGMA ${cleaned}`);
      const rows = stmt.all();
      if (simple) {
        if (!rows.length) return undefined;
        const first = rows[0];
        const vals = Object.values(first);
        return vals.length ? vals[0] : undefined;
      }
      return rows;
    },
    transaction(fn) {
      return function runTransaction(...args) {
        const sp = `lb_sp_${txDepth}`;
        const isRoot = txDepth === 0;
        db.exec(isRoot ? 'BEGIN IMMEDIATE' : `SAVEPOINT ${sp}`);
        txDepth += 1;
        try {
          const result = fn(...args);
          txDepth -= 1;
          db.exec(isRoot ? 'COMMIT' : `RELEASE SAVEPOINT ${sp}`);
          return result;
        } catch (err) {
          txDepth -= 1;
          try {
            db.exec(isRoot ? 'ROLLBACK' : `ROLLBACK TO SAVEPOINT ${sp}; RELEASE SAVEPOINT ${sp}`);
          } catch {
            // ignore rollback error if connection closed
          }
          throw err;
        }
      };
    },
    close() {
      db.close();
    },
  };
}

/**
 * 1-PUT virtual Copy-on-Write SQLite state brancher for AI agents & ephemeral tool sandboxes.
 *
 * Fork an entire agent/app SQLite database in 1 S3 PUT (0 chunk copies), run speculative tool
 * calls against the isolated branch, discard automatically on failure, and expire abandoned
 * branches cleanly via `--ttl` + `gcBranches()`.
 */
export class AgentStateBrancher {
  constructor(basePrefix, { defaultTtlSeconds = 3600, openOptions = {} } = {}) {
    this.basePrefix = String(basePrefix).replace(/^\/+|\/+$/g, '');
    this.defaultTtlSeconds = defaultTtlSeconds;
    this.openOptions = { sync: 'strict', diskCacheMb: 0, ...openOptions };
  }

  fork(label = null, { ttlSeconds = this.defaultTtlSeconds, force = true } = {}) {
    const cleanLabel = (label || crypto.randomUUID().slice(0, 8))
      .replace(/[^a-zA-Z0-9_-]/g, '-')
      .slice(0, 48);
    const branchPrefix = `${this.basePrefix}/sandboxes/${cleanLabel}`;
    const report = branch(this.basePrefix, branchPrefix, {
      copy: false,
      force,
      ttlSeconds,
    });
    return { prefix: branchPrefix, report };
  }

  openBranch(branchPrefix, options = {}) {
    return openDatabase(branchPrefix, { ...this.openOptions, ...options });
  }

  /**
   * Run an isolated speculative agent/tool step on a 1-PUT CoW branch.
   * Automatically shreds the branch on thrown errors (or when `keepOnSuccess` is false).
   */
  async withSandbox(label, fn, { ttlSeconds = this.defaultTtlSeconds, keepOnSuccess = false } = {}) {
    const { prefix } = this.fork(label, { ttlSeconds });
    const db = this.openBranch(prefix);
    try {
      const result = await fn(db, prefix);
      db.close();
      if (!keepOnSuccess) {
        shredPrefix(prefix);
      }
      return { result, branchPrefix: keepOnSuccess ? prefix : null };
    } catch (err) {
      try {
        db.close();
      } catch {
        // ignore
      }
      try {
        shredPrefix(prefix);
      } catch {
        // best-effort cleanup; TTL reaper will also catch it
      }
      throw err;
    }
  }

  reapExpired({ dryRun = false } = {}) {
    return gcBranches(this.basePrefix, { dryRun });
  }

  diff(branchPrefix, { includeTables = true, includeRows = false, maxRowsPerTable = 200 } = {}) {
    return diffPrefixes(this.basePrefix, branchPrefix, {
      includeTables,
      includeRows,
      maxRowsPerTable,
    });
  }

  promote(branchPrefix, { expectParentTxid = null, force = false, shredAfter = true } = {}) {
    const rep = promoteBranch(branchPrefix, this.basePrefix, {
      expectTargetTxid: expectParentTxid,
      force,
    });
    if (shredAfter) {
      try {
        shredPrefix(branchPrefix);
      } catch {
        // best-effort cleanup after atomic promote
      }
    }
    return rep;
  }

  merge(
    branchPrefix,
    { baseTxid = null, onConflict = 'fail', dryRun = false, shredAfter = false } = {}
  ) {
    const rep = mergeBranch(branchPrefix, this.basePrefix, {
      baseTxid,
      onConflict,
      dryRun,
    });
    if (shredAfter && rep.applied && !dryRun) {
      try {
        shredPrefix(branchPrefix);
      } catch {
        // best-effort cleanup after clean 3-way merge
      }
    }
    return rep;
  }

  setTtl(branchPrefix, ttlSeconds = null) {
    return setBranchTtl(branchPrefix, ttlSeconds);
  }
}
