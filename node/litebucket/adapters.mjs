import crypto from 'node:crypto';
import { AsyncLocalStorage } from 'node:async_hooks';
import {
  openDatabase,
  checkName,
  branch,
  gcBranches,
  refusalOf,
  sayOnce,
  shredPrefix,
  target,
  validText,
  diffPrefixes,
  promoteBranch,
  mergeBranch,
  setBranchTtl,
  LocalBranchRepo,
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
          db.exec(isRoot ? 'COMMIT' : `RELEASE SAVEPOINT ${sp}`);
          return result;
        } catch (err) {
          try {
            db.exec(isRoot ? 'ROLLBACK' : `ROLLBACK TO SAVEPOINT ${sp}; RELEASE SAVEPOINT ${sp}`);
          } catch {
            // ignore rollback error if connection closed
          }
          throw err;
        } finally {
          txDepth -= 1;
        }
      };
    },
    close() {
      db.close();
    },
  };
}

/** After a promotion or a merge. The rows are saved by then, so nothing may throw any more, but a branch that stays isn't silent. */
function deleteTheBranch(prefix) {
  try {
    shredPrefix(prefix);
  } catch (error) {
    sayOnce(`left ${refusalOf(error) ?? error.name}`, `a branch is still there after it was promoted or merged: ${error.message}. Each reason is only said once.`);
  }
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
    // Only the places below it are put into an address. The base itself can be `backups/app.db`, whatever the variables say, and a space at
    // its end has always been a part of it here.
    this.basePrefix = checkName(basePrefix, { address: true, base: true });
    this.defaultTtlSeconds = defaultTtlSeconds;
    this.openOptions = { sync: 'strict', diskCacheMb: 0, ...openOptions };
  }

  fork(label = null, { ttlSeconds = this.defaultTtlSeconds, force = true } = {}) {
    const given = label instanceof String ? String(label) : label || crypto.randomUUID().slice(0, 8);
    if (given !== given.trim()) sayOnce('label with a space', "a label begins or ends with a space or a line break. That's a part of the label now.");
    if (/\.id-[0-9a-f]{32}$/.test(given)) {
      sayOnce('label like a place', "a label looks like the last part of a sandbox's name, and is taken as a new label. For that sandbox, give the whole name to openBranch.");
    }
    const name = given.replace(/[^a-zA-Z0-9_-]/gu, '-');
    // A label that fits is the name of its place. Every other one gets the name that Python gave it up to v0.8.1, and a hash behind it.
    // It's the same in Python, and has to stay so.
    let [start, end] = [0, name.length];
    while (name[start] === '-') start++;
    while (end > start && name[end - 1] === '-') end--;
    const place = name === given && name.length <= 48 ? name : `${name.slice(start, Math.min(end, start + 48))}.id-${crypto.createHash('sha256').update(validText(given)).digest('hex').slice(0, 32)}`;
    const branchPrefix = `${this.basePrefix}/sandboxes/${place}`;
    if (place !== given) target(branchPrefix, `${this.basePrefix}/sandboxes/${name.slice(0, 48)}`); // up to v0.8.1, it was there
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
      deleteTheBranch(branchPrefix);
    }
    return rep;
  }

  merge(
    branchPrefix,
    {
      baseTxid = null,
      expectBranchTxid = null,
      onConflict = 'fail',
      granularity = 'column',
      conflictOverrides = null,
      validateSql = null,
      dryRun = false,
      shredAfter = false,
    } = {}
  ) {
    const rep = mergeBranch(branchPrefix, this.basePrefix, {
      baseTxid,
      expectBranchTxid,
      onConflict,
      granularity,
      conflictOverrides,
      validateSql,
      dryRun,
    });
    if (shredAfter && rep.applied && !dryRun) {
      deleteTheBranch(branchPrefix);
    }
    return rep;
  }

  setTtl(branchPrefix, ttlSeconds = null) {
    return setBranchTtl(branchPrefix, ttlSeconds);
  }
}

const branchStorage = new AsyncLocalStorage();

/**
 * AsyncLocalStorage-backed branch execution scope for web servers & AI agent tools.
 * Every nested `currentBranch()` or `openScopedDatabase(repo)` call resolves to the active branch
 * without threading branch names through application code.
 */
export function withBranch(branchName, fn) {
  const clean = String(branchName || 'main').trim() || 'main';
  return branchStorage.run(clean, fn);
}

/**
 * Return the active branch name in the current async execution context (defaults to `'main'`).
 */
export function currentBranch() {
  return branchStorage.getStore() || 'main';
}

/**
 * Open a `node:sqlite` connection to whichever branch is active in `withBranch(...)` on a
 * `LocalBranchRepo` (defaulting to `'main'`).
 */
export function openScopedDatabase(repoOrDbPath, sqliteOptions = {}) {
  const repo =
    repoOrDbPath instanceof LocalBranchRepo ? repoOrDbPath : new LocalBranchRepo(repoOrDbPath);
  return repo.open(currentBranch(), sqliteOptions);
}

/**
 * Record an external side effect (email, webhook, Stripe charge, Slack post) inside the branch's
 * transactional `_litebucket_outbox` table so speculative branches never fire real-world effects
 * until promoted/merged to `main`!
 */
export function deferSideEffect(db, kind, payload = {}) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS _litebucket_outbox (
      id TEXT PRIMARY KEY,
      kind TEXT NOT NULL,
      payload_json TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending',
      created_at_ms INTEGER NOT NULL
    )
  `);
  const id = `fx-${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
  const payloadJson = typeof payload === 'string' ? payload : JSON.stringify(payload);
  db.prepare(
    `INSERT INTO _litebucket_outbox (id, kind, payload_json, status, created_at_ms)
     VALUES (?, ?, ?, 'pending', ?)`
  ).run(id, String(kind), payloadJson, Date.now());
  return id;
}
