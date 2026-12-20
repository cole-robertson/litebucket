/* LiteBucket Interactive Database Time Machine & Branching Playground
 * Dual-mode engine:
 *   1. Static WASM mode (litebucket.dev/playground/): real SQLite via sql.js + faithful LiteBucket
 *      S3/R2 LTX/CAS/CoW/envelope telemetry.
 *   2. Live Rust Engine mode (litebucket playground): routes every action to real `litebucket-vfs`
 *      HTTP endpoints (/api/*) with live S3/R2 telemetry.
 */
(function (root) {
  'use strict';

  const PRESETS = {
    agents: {
      id: 'agents',
      name: 'AI Agent Swarm',
      subtitle: 'Parallel agents fork 1-PUT CoW sandboxes, edit rows, diff, and 3-way merge',
      prefix: 'agents/main',
      seedSql: `CREATE TABLE tasks (
  id INTEGER PRIMARY KEY,
  title TEXT NOT NULL,
  owner TEXT,
  status TEXT NOT NULL,
  priority TEXT NOT NULL
);
CREATE TABLE agent_memory (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL,
  updated_by TEXT NOT NULL
);
INSERT INTO tasks VALUES
  (1, 'Draft Q4 pricing memo', 'unassigned', 'open', 'high'),
  (2, 'Audit R2 lifecycle rules', 'unassigned', 'open', 'medium'),
  (3, 'Remove deprecated webhook', 'unassigned', 'open', 'low');
INSERT INTO agent_memory VALUES
  ('goal', 'Ship v0.7 zero-sidecar release', 'coordinator'),
  ('budget_usd', '15.00', 'coordinator');`,
      quickActions: [
        {
          id: 'fork-a',
          label: '⚡ Fork Agent A (--ttl 1h)',
          kind: 'fork',
          branchName: 'agent-a',
          ttlSeconds: 3600,
        },
        {
          id: 'fork-b',
          label: '⚡ Fork Agent B (--ttl 1h)',
          kind: 'fork',
          branchName: 'agent-b',
          ttlSeconds: 3600,
        },
        {
          id: 'agent-a-work',
          label: '🤖 Agent A: Complete Task #1 & Add #4',
          kind: 'sql',
          targetBranch: 'agent-a',
          sql: `UPDATE tasks SET owner = 'agent-a', status = 'done' WHERE id = 1;\nINSERT INTO tasks VALUES (4, 'Publish interactive playground', 'agent-a', 'in_progress', 'high');`,
        },
        {
          id: 'agent-b-work',
          label: '🤖 Agent B: Review Task #2 & Add Audit Table',
          kind: 'sql',
          targetBranch: 'agent-b',
          sql: `UPDATE tasks SET owner = 'agent-b', status = 'review' WHERE id = 2;\nDELETE FROM tasks WHERE id = 3;\nCREATE TABLE tool_audit (id INTEGER PRIMARY KEY, agent TEXT, action TEXT);\nINSERT INTO tool_audit VALUES (1, 'agent-b', 'verified R2 rules');`,
        },
        {
          id: 'column-merge-demo',
          label: '✨ Disjoint Column Edit on Row #1 (Main priority + Agent B status)',
          kind: 'sql',
          targetBranch: 'main',
          sql: `UPDATE tasks SET priority = 'urgent' WHERE id = 1;`,
        },
        {
          id: 'conflict-b',
          label: '💥 Trigger Same-Column Conflict on Task #1',
          kind: 'sql',
          targetBranch: 'agent-b',
          warn: true,
          sql: `UPDATE tasks SET owner = 'agent-b', status = 'blocked_needs_human' WHERE id = 1;`,
        },
      ],
    },
    ledger: {
      id: 'ledger',
      name: 'Multi-Tenant Ledger',
      subtitle: 'Speculative ledger migrations, PITR time-travel scrub, and 1-PUT KEK rotation',
      prefix: 'tenants/acme',
      seedSql: `CREATE TABLE accounts (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL,
  balance_cents INTEGER NOT NULL,
  currency TEXT NOT NULL
);
CREATE TABLE ledger_entries (
  id INTEGER PRIMARY KEY,
  account_id INTEGER NOT NULL,
  delta_cents INTEGER NOT NULL,
  memo TEXT NOT NULL
);
INSERT INTO accounts VALUES
  (1, 'Operating Treasury', 2500000, 'USD'),
  (2, 'Escrow Reserve', 840000, 'USD'),
  (3, 'Vendor Payouts', 125000, 'USD');
INSERT INTO ledger_entries VALUES
  (101, 1, 2500000, 'Opening deposit'),
  (102, 2, 840000, 'Customer escrow hold');`,
      quickActions: [
        {
          id: 'fork-mig',
          label: '⚡ Fork Migration Sandbox (--ttl 24h)',
          kind: 'fork',
          branchName: 'dry-run-payout',
          ttlSeconds: 86400,
        },
        {
          id: 'run-payout',
          label: '💸 Simulate Batch Payout',
          kind: 'sql',
          targetBranch: 'dry-run-payout',
          sql: `UPDATE accounts SET balance_cents = balance_cents - 50000 WHERE id = 1;\nUPDATE accounts SET balance_cents = balance_cents + 50000 WHERE id = 3;\nINSERT INTO ledger_entries VALUES (103, 3, 50000, 'Invoice #4092 payout');`,
        },
        {
          id: 'bad-drop',
          label: '💥 Simulate Accidental Overdraft on Main',
          kind: 'sql',
          targetBranch: 'main',
          warn: true,
          sql: `UPDATE accounts SET balance_cents = 0 WHERE id = 2;`,
        },
      ],
    },
    commerce: {
      id: 'commerce',
      name: 'E-Commerce Catalog',
      subtitle: 'Preview pricing experiments on a 0-copy branch and inspect row-level deltas',
      prefix: 'store/prod',
      seedSql: `CREATE TABLE products (
  sku TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  price_cents INTEGER NOT NULL,
  stock INTEGER NOT NULL
);
INSERT INTO products VALUES
  ('LB-PRO', 'LiteBucket Edge Kit', 4900, 120),
  ('LB-R2', 'R2 Storage Pack', 1900, 500),
  ('LB-KEY', 'Hardware KEK Module', 9900, 32);`,
      quickActions: [
        {
          id: 'fork-promo',
          label: '⚡ Fork Black Friday Branch',
          kind: 'fork',
          branchName: 'bf-pricing',
          ttlSeconds: 43200,
        },
        {
          id: 'apply-discount',
          label: '🏷️ Apply 20% Promo Pricing',
          kind: 'sql',
          targetBranch: 'bf-pricing',
          sql: `UPDATE products SET price_cents = CAST(price_cents * 0.8 AS INTEGER);\nINSERT INTO products VALUES ('LB-BUNDLE', 'Launch Bundle', 11900, 75);`,
        },
        {
          id: 'live-order',
          label: '🛒 Live Main Order Decrement',
          kind: 'sql',
          targetBranch: 'main',
          sql: `UPDATE products SET stock = stock - 5 WHERE sku = 'LB-KEY';`,
        },
      ],
    },
  };

  function escHtml(s) {
    return String(s)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function formatBytes(n) {
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
    return `${(n / (1024 * 1024)).toFixed(2)} MB`;
  }

  function formatR2Cost(bytes) {
    const gb = bytes / (1024 * 1024 * 1024);
    const usd = gb * 0.015;
    if (usd === 0) return '$0.00/mo';
    if (usd < 0.0001) return `$${usd.toFixed(7)}/mo`;
    return `$${usd.toFixed(4)}/mo`;
  }

  function quoteIdent(name) {
    return `"${String(name).replace(/"/g, '""')}"`;
  }

  function valKey(v) {
    if (v === null || v === undefined) return 'N:';
    if (v instanceof Uint8Array) return 'B:' + Array.from(v).join(',');
    if (typeof v === 'object' && v.$blob_b64) return 'B64:' + v.$blob_b64;
    return `${typeof v}:${String(v)}`;
  }

  function normalizeSqlVal(v) {
    if (v === null || v === undefined) return null;
    if (v instanceof Uint8Array) {
      let bin = '';
      for (let i = 0; i < v.length; i++) bin += String.fromCharCode(v[i]);
      return { $blob_b64: typeof btoa === 'function' ? btoa(bin) : Buffer.from(v).toString('base64') };
    }
    return v;
  }

  function toBindVal(v) {
    if (v === null || v === undefined) return null;
    if (typeof v === 'object' && typeof v.$blob_b64 === 'string') {
      if (typeof atob === 'function') {
        const bin = atob(v.$blob_b64);
        const arr = new Uint8Array(bin.length);
        for (let i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
        return arr;
      }
      return Uint8Array.from(Buffer.from(v.$blob_b64, 'base64'));
    }
    return v;
  }

  function displayVal(v) {
    if (v === null || v === undefined) return '<span class="pg-null">NULL</span>';
    if (typeof v === 'object' && v.$blob_b64) {
      return `<code>BLOB(${v.$blob_b64.slice(0, 10)}…)</code>`;
    }
    return escHtml(String(v));
  }

  function rowsEqual(a, b, cols) {
    if (!a || !b) return false;
    for (const c of cols) {
      if (valKey(a[c]) !== valKey(b[c])) return false;
    }
    return true;
  }

  // ---------- Pure In-Browser SQLite WASM + LiteBucket Engine ----------
  class LiteBucketWasmEngine {
    constructor(SQL) {
      this.SQL = SQL;
      this.resetPreset('agents');
    }

    resetPreset(presetId) {
      const preset = PRESETS[presetId] || PRESETS.agents;
      this.presetId = preset.id;
      this.baseRoot = preset.prefix;
      this.branches = new Map();
      this.wireLog = [];
      this.stats = {
        s3Requests: 0,
        s3Puts: 0,
        s3Gets: 0,
        s3Copies: 0,
        s3Deletes: 0,
        bytesTransferred: 0,
        storedBytes: 0,
        fullCopyBytesSaved: 0,
      };
      this.lastCommand = null;

      // Seed main branch with initial schema + data + initial compacted snapshot chunk
      const db = new this.SQL.Database();
      db.run(preset.seedSql);
      const bytes = db.export();
      db.close();

      const now = Date.now();
      const baseChunkKey = `${this.baseRoot}/snapshots/c00000000-0000000000000001.ltx`;
      const chunkBytes = Math.max(4096, Math.round(bytes.length * 0.42)); // realistic LZ4 chunk size

      this.branches.set('main', {
        name: 'main',
        prefix: this.baseRoot,
        parentName: null,
        forkTxid: null,
        virtualCow: false,
        ttlSeconds: null,
        expiresAtMs: null,
        kekVersion: 1,
        envelopeEncrypted: true,
        sharedChunkKeys: [baseChunkKey],
        ownChunkKeys: [baseChunkKey],
        tailLtxCount: 0,
        history: [
          {
            txid: 1,
            timestampMs: now,
            label: `Seed ${preset.name} schema & rows`,
            sql: preset.seedSql.split('\n')[0] + ' …',
            bytes,
            ltxBytes: chunkBytes,
          },
        ],
      });

      this._logWire('PUT', baseChunkKey, chunkBytes, 'Initial LZ4+AES-GCM snapshot chunk (txid 1)');
      this._logWire('PUT', `${this.baseRoot}/manifest.json`, 640, 'If-None-Match: * · envelope DEK wrapped (kek-v1)');
      this.stats.storedBytes += chunkBytes + 640;
      this._setCmd(
        `litebucket sql --prefix ${this.baseRoot} --rw "<seed schema>"`,
        `const db = openDatabase('${this.baseRoot}', { sync: 'strict', envelope: true });`,
        `conn = litebucket.connect("${this.baseRoot}", sync="strict", envelope=True)`
      );
      return this.getState('main');
    }

    _logWire(method, key, bytes, note) {
      this.stats.s3Requests += 1;
      if (method === 'PUT') this.stats.s3Puts += 1;
      else if (method === 'GET') this.stats.s3Gets += 1;
      else if (method === 'COPY') this.stats.s3Copies += 1;
      else if (method === 'DELETE') this.stats.s3Deletes += 1;
      this.stats.bytesTransferred += bytes;
      this.wireLog.unshift({
        id: this.stats.s3Requests,
        ts: new Date().toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' }),
        method,
        key,
        bytes,
        note,
      });
      if (this.wireLog.length > 60) this.wireLog.length = 60;
    }

    _setCmd(cli, node, python) {
      this.lastCommand = { cli, node, python };
    }

    _branch(name) {
      const b = this.branches.get(name);
      if (!b) throw new Error(`Branch "${name}" does not exist`);
      return b;
    }

    _openAt(branchName, txid = null) {
      const b = this._branch(branchName);
      const entry = txid
        ? b.history.find((h) => h.txid === Number(txid)) || b.history[b.history.length - 1]
        : b.history[b.history.length - 1];
      return { db: new this.SQL.Database(entry.bytes), entry, branch: b };
    }

    _snapshotTables(db) {
      const tables = {};
      const tRes = db.exec(
        "SELECT name, COALESCE(sql, '') FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
      );
      const names = tRes.length ? tRes[0].values : [];
      for (const [name, ddl] of names) {
        const q = quoteIdent(name);
        const info = db.exec(`PRAGMA table_info(${q})`);
        const cols = [];
        const pkPairs = [];
        if (info.length) {
          for (const r of info[0].values) {
            cols.push(r[1]);
            if (r[5] > 0) pkPairs.push([r[5], r[1]]);
          }
        }
        pkPairs.sort((a, b) => a[0] - b[0]);
        const usesRowid = pkPairs.length === 0;
        const pkCols = usesRowid ? ['_rowid_'] : pkPairs.map((p) => p[1]);
        const selectCols = cols.map(quoteIdent).join(', ');
        const qSql = usesRowid ? `SELECT _rowid_, ${selectCols} FROM ${q}` : `SELECT ${selectCols} FROM ${q}`;
        const rowRes = db.exec(qSql);
        const rowsMap = new Map();
        const rowsList = [];
        if (rowRes.length) {
          for (const rawRow of rowRes[0].values) {
            const obj = {};
            let pkObj = {};
            if (usesRowid) {
              const rid = normalizeSqlVal(rawRow[0]);
              pkObj = { _rowid_: rid };
              for (let i = 0; i < cols.length; i++) obj[cols[i]] = normalizeSqlVal(rawRow[i + 1]);
            } else {
              for (let i = 0; i < cols.length; i++) obj[cols[i]] = normalizeSqlVal(rawRow[i]);
              for (const pc of pkCols) pkObj[pc] = obj[pc];
            }
            const k = pkCols.map((c) => valKey(pkObj[c])).join('|');
            rowsMap.set(k, { pk: pkObj, row: obj });
            rowsList.push(obj);
          }
        }
        tables[name] = { name, ddl, columns: cols, pkColumns: pkCols, usesRowid, rowsMap, rowsList };
      }
      return tables;
    }

    getState(activeBranch = 'main', pinTxid = null) {
      if (!this.branches.has(activeBranch)) activeBranch = 'main';
      const { db, entry, branch } = this._openAt(activeBranch, pinTxid);
      const snaps = this._snapshotTables(db);
      db.close();

      if (pinTxid && pinTxid !== branch.history[branch.history.length - 1].txid) {
        this._logWire(
          'GET',
          `${branch.prefix}/ltx/${String(entry.txid).padStart(16, '0')}.ltx`,
          Math.min(4096, entry.ltxBytes),
          `Range: bytes=0-4095 · PITR read-only scrub (--txid ${entry.txid})`
        );
      }

      const tables = Object.values(snaps).map((t) => ({
        name: t.name,
        ddl: t.ddl,
        columns: t.columns,
        pkColumns: t.pkColumns,
        rows: t.rowsList,
      }));

      const branches = Array.from(this.branches.values()).map((b) => {
        const head = b.history[b.history.length - 1];
        return {
          name: b.name,
          prefix: b.prefix,
          parentName: b.parentName,
          forkTxid: b.forkTxid,
          headTxid: head.txid,
          virtualCow: b.virtualCow,
          ttlSeconds: b.ttlSeconds,
          expiresAtMs: b.expiresAtMs,
          kekVersion: b.kekVersion,
          tailLtxCount: b.tailLtxCount,
          sharedChunks: b.sharedChunkKeys.length,
          ownChunks: b.ownChunkKeys.length,
          history: b.history.map((h) => ({
            txid: h.txid,
            timestampMs: h.timestampMs,
            label: h.label,
            sql: h.sql,
          })),
        };
      });

      return {
        mode: 'wasm',
        presetId: this.presetId,
        activeBranch,
        pinTxid: entry.txid,
        isTimeTraveling: entry.txid !== branch.history[branch.history.length - 1].txid,
        tables,
        branches,
        stats: { ...this.stats },
        wireLog: this.wireLog.slice(0, 40),
        lastCommand: this.lastCommand,
      };
    }

    execSql(branchName, sql) {
      const b = this._branch(branchName);
      const head = b.history[b.history.length - 1];
      const db = new this.SQL.Database(head.bytes);
      let queryResult = null;
      try {
        const results = db.exec(sql);
        if (results.length > 0) {
          queryResult = {
            columns: results[results.length - 1].columns,
            rows: results[results.length - 1].values.map((r) => r.map(normalizeSqlVal)),
          };
        }
        const afterBytes = db.export();
        // Detect whether SQL mutated database bytes
        let changed = afterBytes.length !== head.bytes.length;
        if (!changed) {
          for (let i = 0; i < afterBytes.length; i++) {
            if (afterBytes[i] !== head.bytes[i]) {
              changed = true;
              break;
            }
          }
        }
        if (changed) {
          const nextTxid = head.txid + 1;
          // Count dirty 4 KB pages for realistic LTX delta size
          let dirtyPages = 0;
          const totalPages = Math.ceil(afterBytes.length / 4096);
          for (let p = 0; p < totalPages; p++) {
            const off = p * 4096;
            let diff = false;
            for (let i = 0; i < 4096; i++) {
              if ((afterBytes[off + i] || 0) !== (head.bytes[off + i] || 0)) {
                diff = true;
                break;
              }
            }
            if (diff) dirtyPages += 1;
          }
          const ltxBytes = Math.max(384, Math.round(dirtyPages * 4096 * 0.38) + 96);
          const cleanLabel = sql.trim().split('\n')[0].slice(0, 68);
          b.history.push({
            txid: nextTxid,
            timestampMs: Date.now(),
            label: cleanLabel,
            sql: sql.trim(),
            bytes: afterBytes,
            ltxBytes,
          });
          b.tailLtxCount += 1;
          this.stats.storedBytes += ltxBytes;
          this._logWire(
            'PUT',
            `${b.prefix}/ltx/${String(nextTxid).padStart(16, '0')}.ltx`,
            ltxBytes,
            `If-None-Match: * · ${dirtyPages} dirty 4 KB page(s) LZ4+GCM (txid ${nextTxid})`
          );
          this._setCmd(
            `litebucket sql --prefix ${b.prefix} --rw "${cleanLabel.replace(/"/g, '\\"')}"`,
            `const db = openDatabase('${b.prefix}', { sync: 'strict' });\ndb.exec(${JSON.stringify(sql.trim())});`,
            `conn = litebucket.connect("${b.prefix}", sync="strict")\nconn.executescript(${JSON.stringify(sql.trim())})`
          );
        } else {
          this._logWire(
            'GET',
            `${b.prefix}/ltx/`,
            256,
            `L1 RAM cache hit (0 page GETs · read-only SQL)`
          );
        }
        return { ok: true, queryResult, state: this.getState(branchName) };
      } finally {
        db.close();
      }
    }

    forkBranch(fromName, newName, { ttlSeconds = 3600, pinTxid = null } = {}) {
      const cleanName = String(newName || '')
        .trim()
        .toLowerCase()
        .replace(/[^a-z0-9_-]+/g, '-');
      if (!cleanName || cleanName === 'main') throw new Error('Enter a unique branch name (e.g. agent-a)');
      if (this.branches.has(cleanName)) throw new Error(`Branch "${cleanName}" already exists`);
      const src = this._branch(fromName);
      const entry = pinTxid
        ? src.history.find((h) => h.txid === Number(pinTxid)) || src.history[src.history.length - 1]
        : src.history[src.history.length - 1];

      const dstPrefix = `${this.baseRoot.split('/')[0]}/branches/${cleanName}`;
      const pinHash = Math.abs(
        Array.from(dstPrefix).reduce((h, ch) => ((h << 5) - h + ch.charCodeAt(0)) | 0, 0)
      )
        .toString(16)
        .padStart(8, '0');
      const now = Date.now();
      const ttl = ttlSeconds && ttlSeconds > 0 ? Number(ttlSeconds) : null;

      this.branches.set(cleanName, {
        name: cleanName,
        prefix: dstPrefix,
        parentName: src.name,
        forkTxid: entry.txid,
        virtualCow: true,
        ttlSeconds: ttl,
        expiresAtMs: ttl ? now + ttl * 1000 : null,
        kekVersion: src.kekVersion,
        envelopeEncrypted: src.envelopeEncrypted,
        sharedChunkKeys: [...src.sharedChunkKeys],
        ownChunkKeys: [],
        tailLtxCount: 0,
        history: [
          {
            txid: entry.txid,
            timestampMs: now,
            label: `Forked from ${src.name}@txid ${entry.txid} (1-PUT CoW)`,
            sql: `-- 1-PUT virtual CoW fork from ${src.prefix}@${entry.txid}`,
            bytes: new Uint8Array(entry.bytes),
            ltxBytes: 0,
          },
        ],
      });

      this.stats.storedBytes += 920;
      this.stats.fullCopyBytesSaved += entry.bytes.length;
      this._logWire(
        'PUT',
        `${src.prefix}/branches/${pinHash}.json`,
        280,
        `Fail-closed GC pin marker (ttl=${ttl ? ttl + 's' : 'none'})`
      );
      this._logWire(
        'PUT',
        `${dstPrefix}/manifest.json`,
        640,
        `1-PUT CoW branch · 0 chunks copied (${formatBytes(entry.bytes.length)} shared)`
      );
      const ttlFlag = ttl ? ` --ttl ${ttl}s` : '';
      const txFlag = pinTxid ? ` --txid ${entry.txid}` : '';
      this._setCmd(
        `litebucket branch --from ${src.prefix} --to ${dstPrefix}${txFlag}${ttlFlag}`,
        `const { prefix } = agent.fork('${cleanName}', { ttlSeconds: ${ttl || 'null'} });`,
        `cp = store.save_checkpoint("${cleanName}", ttl_seconds=${ttl || 'None'})`
      );
      return this.getState(cleanName);
    }

    setBranchTtl(branchName, ttlSeconds) {
      const b = this._branch(branchName);
      const ttl = ttlSeconds && ttlSeconds > 0 ? Number(ttlSeconds) : null;
      b.ttlSeconds = ttl;
      b.expiresAtMs = ttl ? Date.now() + ttl * 1000 : null;
      this._logWire(
        'PUT',
        `${b.prefix}/manifest.json`,
        640,
        `If-Match CAS · ${ttl ? `TTL extended to ${ttl}s` : 'TTL cleared (persistent)'}`
      );
      this._setCmd(
        `litebucket ttl --prefix ${b.prefix} ${ttl ? `--ttl ${ttl}s` : '--clear'}`,
        `agent.setTtl('${b.prefix}', ${ttl || 'null'});`,
        `store.set_ttl("${b.prefix}", ${ttl || 'None'})`
      );
      return this.getState(branchName);
    }

    compactBranch(branchName) {
      const b = this._branch(branchName);
      const head = b.history[b.history.length - 1];
      const chunkBytes = Math.max(4096, Math.round(head.bytes.length * 0.42));
      const newKey = `${b.prefix}/snapshots/c00000000-${String(head.txid).padStart(16, '0')}.ltx`;
      b.ownChunkKeys = [newKey];
      b.tailLtxCount = 0;
      this.stats.storedBytes += chunkBytes;
      this._logWire('PUT', newKey, chunkBytes, `Compact ${b.name} dirty chunk at txid ${head.txid}`);
      this._logWire('PUT', `${b.prefix}/manifest.json`, 660, `If-Match CAS · preserves fork_txid & wrapped_dek`);
      this._setCmd(
        `litebucket compact --prefix ${b.prefix}`,
        `// automatic background compaction (or S3SqliteDb::compact_and_gc())`,
        `# automatic background compaction on tail LTX threshold`
      );
      return this.getState(branchName);
    }

    rekeyEnvelope(branchName) {
      const b = this._branch(branchName);
      b.kekVersion += 1;
      this._logWire(
        'PUT',
        `${b.prefix}/manifest.json`,
        672,
        `If-Match CAS · 1-PUT KEK rotation -> kek-v${b.kekVersion} (0 chunks rewritten!)`
      );
      this._setCmd(
        `litebucket rekey --prefix ${b.prefix} --envelope --kek-id kek-v${b.kekVersion}`,
        `// CLI or Rust: rekey_envelope_with_store(..., "kek-v${b.kekVersion}")`,
        `# 1-PUT O(1) KEK rotation across any DB size: 0 snapshot chunks rewritten`
      );
      return this.getState(branchName);
    }

    shredBranch(branchName) {
      if (branchName === 'main') throw new Error('Cannot shred main in playground');
      const b = this._branch(branchName);
      this.branches.delete(branchName);
      this._logWire('DELETE', `${b.prefix}/*`, 0, `Shredded branch & released parent GC pin`);
      this._setCmd(
        `litebucket shred --prefix ${b.prefix} --yes`,
        `shredPrefix('${b.prefix}');`,
        `litebucket.shred_prefix("${b.prefix}")`
      );
      return this.getState('main');
    }

    diffBranches(baseName, branchName) {
      const base = this._openAt(baseName);
      const br = this._openAt(branchName);
      const baseSnaps = this._snapshotTables(base.db);
      const brSnaps = this._snapshotTables(br.db);
      base.db.close();
      br.db.close();

      const allNames = Array.from(new Set([...Object.keys(baseSnaps), ...Object.keys(brSnaps)])).sort();
      const changedTables = [];
      const rowDiffs = [];
      for (const name of allNames) {
        const bT = baseSnaps[name];
        const brT = brSnaps[name];
        const pkCols = (brT || bT).pkColumns;
        const allPks = Array.from(
          new Set([...(bT ? bT.rowsMap.keys() : []), ...(brT ? brT.rowsMap.keys() : [])])
        );
        let inserted = 0;
        let modified = 0;
        let deleted = 0;
        const changes = [];
        for (const k of allPks) {
          const bEntry = bT ? bT.rowsMap.get(k) : null;
          const brEntry = brT ? brT.rowsMap.get(k) : null;
          if (!bEntry && brEntry) {
            inserted++;
            changes.push({ kind: 'inserted', pk: brEntry.pk, before: null, after: brEntry.row, changed_columns: [] });
          } else if (bEntry && !brEntry) {
            deleted++;
            changes.push({ kind: 'deleted', pk: bEntry.pk, before: bEntry.row, after: null, changed_columns: [] });
          } else if (bEntry && brEntry) {
            const cols = Array.from(new Set([...bT.columns, ...brT.columns]));
            const changedCols = cols.filter((c) => valKey(bEntry.row[c]) !== valKey(brEntry.row[c]));
            if (changedCols.length > 0) {
              modified++;
              changes.push({
                kind: 'modified',
                pk: brEntry.pk,
                before: bEntry.row,
                after: brEntry.row,
                changed_columns: changedCols,
              });
            }
          }
        }
        if (inserted + modified + deleted > 0) {
          rowDiffs.push({ table: name, pk_columns: pkCols, inserted, modified, deleted, truncated: false, changes });
        }
        if (!bT && brT) {
          changedTables.push({ table: name, status: 'added', base_rows: null, branch_rows: brT.rowsList.length, row_delta: brT.rowsList.length, schema_changed: true });
        } else if (bT && !brT) {
          changedTables.push({ table: name, status: 'removed', base_rows: bT.rowsList.length, branch_rows: null, row_delta: -bT.rowsList.length, schema_changed: true });
        } else if (bT && brT) {
          const schemaChanged = bT.ddl !== brT.ddl;
          const delta = brT.rowsList.length - bT.rowsList.length;
          if (schemaChanged || delta !== 0 || inserted + modified + deleted > 0) {
            changedTables.push({ table: name, status: schemaChanged && inserted + modified + deleted === 0 ? 'schema_changed' : 'modified', base_rows: bT.rowsList.length, branch_rows: brT.rowsList.length, row_delta: delta, schema_changed: schemaChanged });
          }
        }
      }

      const bHead = base.entry.txid;
      const brObj = br.branch;
      const canFastForward = brObj.parentName === baseName && brObj.forkTxid === bHead;
      return {
        base_prefix: base.branch.prefix,
        branch_prefix: brObj.prefix,
        base_txid: bHead,
        branch_txid: br.entry.txid,
        fork_txid: brObj.parentName === baseName ? brObj.forkTxid : null,
        can_fast_forward: canFastForward,
        is_virtual_descendant: brObj.virtualCow && brObj.parentName === baseName,
        shared_chunks: brObj.sharedChunkKeys.length,
        divergent_chunks: brObj.ownChunkKeys.length,
        branch_tail_ltx_frames: brObj.tailLtxCount,
        total_tables_compared: allNames.length,
        changed_tables: changedTables,
        row_diffs: rowDiffs,
      };
    }

    promoteBranch(branchName, targetName = 'main') {
      const br = this._branch(branchName);
      const tgt = this._branch(targetName);
      const tgtHead = tgt.history[tgt.history.length - 1];
      if (br.forkTxid && br.parentName === targetName && tgtHead.txid !== br.forkTxid) {
        throw new Error(
          `Target "${targetName}" diverged (expected txid ${br.forkTxid}, live head is ${tgtHead.txid}). Use 3-Way SQL Merge instead!`
        );
      }
      const brHead = br.history[br.history.length - 1];
      const nextTxid = tgtHead.txid + 1;
      tgt.history.push({
        txid: nextTxid,
        timestampMs: Date.now(),
        label: `Fast-forward CAS promote from ${branchName}`,
        sql: `-- litebucket promote --from ${br.prefix} --to ${tgt.prefix}`,
        bytes: new Uint8Array(brHead.bytes),
        ltxBytes: 512,
      });
      this._logWire(
        'PUT',
        `${tgt.prefix}/ltx/${String(nextTxid).padStart(16, '0')}.ltx`,
        512,
        `If-None-Match: * · CHUNK_COMMIT fast-forward promote (0 downloads!)`
      );
      this._logWire(
        'PUT',
        `${tgt.prefix}/manifest.json`,
        660,
        `If-Match CAS · atomic pointer swap onto ${tgt.prefix} (txid ${nextTxid})`
      );
      this._setCmd(
        `litebucket promote --from ${br.prefix} --to ${tgt.prefix} --expect-txid ${tgtHead.txid}`,
        `agent.promote('${br.prefix}', { expectParentTxid: ${tgtHead.txid} });`,
        `store.promote("${br.prefix}", expect_parent_txid=${tgtHead.txid})`
      );
      return {
        mode: 'fast_forward',
        applied: true,
        previous_target_txid: tgtHead.txid,
        new_target_txid: nextTxid,
        state: this.getState(targetName),
      };
    }

    mergeBranch(
      branchName,
      targetName = 'main',
      {
        onConflict = 'fail',
        granularity = 'column',
        conflictOverrides = null,
        validateSql = null,
        dryRun = false,
      } = {}
    ) {
      const br = this._branch(branchName);
      const tgt = this._branch(targetName);
      const tgtHead = tgt.history[tgt.history.length - 1];
      const brHead = br.history[br.history.length - 1];
      const baseTxid = br.parentName === targetName && br.forkTxid ? br.forkTxid : 1;

      const baseOpen = this._openAt(targetName, baseTxid);
      const tgtOpen = this._openAt(targetName, tgtHead.txid);
      const brOpen = this._openAt(branchName, brHead.txid);
      const baseSnaps = this._snapshotTables(baseOpen.db);
      const tgtSnaps = this._snapshotTables(tgtOpen.db);
      const brSnaps = this._snapshotTables(brOpen.db);
      baseOpen.db.close();
      brOpen.db.close();

      const allTables = Array.from(
        new Set([...Object.keys(baseSnaps), ...Object.keys(tgtSnaps), ...Object.keys(brSnaps)])
      ).sort();

      const tablesCreated = [];
      const tablesToCreate = [];
      const tablesToDrop = [];
      const ops = [];
      const conflicts = [];
      let hasSchemaConflict = false;
      let hasUnresolvedConflict = false;
      let rowsInserted = 0;
      let rowsUpdated = 0;
      let rowsDeleted = 0;
      let columnsMerged = 0;
      const overrides = conflictOverrides || {};

      for (const name of allTables) {
        const bT = baseSnaps[name];
        const tT = tgtSnaps[name];
        const brT = brSnaps[name];
        if (!bT && !brT) continue;
        if (!bT && !tT && brT) {
          tablesCreated.push(name);
          tablesToCreate.push(brT.ddl);
          for (const [, e] of brT.rowsMap.entries()) {
            rowsInserted++;
            ops.push({ kind: 'insert', table: brT, entry: e });
          }
          continue;
        }
        if (!bT && tT && brT) {
          if (tT.ddl !== brT.ddl) {
            hasSchemaConflict = true;
            conflicts.push({ table: name, kind: 'schema_conflict', detail: 'Both sides created table with different DDL', resolution: 'unresolved' });
            continue;
          }
        }
        if (bT && tT && !brT) {
          tablesToDrop.push(name);
          continue;
        }
        if (bT && tT && brT) {
          if (brT.ddl !== bT.ddl && tT.ddl !== brT.ddl) {
            hasSchemaConflict = true;
            conflicts.push({ table: name, kind: 'schema_conflict', detail: 'Diverged DDL on table ' + name, resolution: 'unresolved' });
            continue;
          }
          const allPks = Array.from(new Set([...bT.rowsMap.keys(), ...tT.rowsMap.keys(), ...brT.rowsMap.keys()]));
          for (const k of allPks) {
            const bE = bT.rowsMap.get(k);
            const tE = tT.rowsMap.get(k);
            const brE = brT.rowsMap.get(k);
            const brSameBase = (!bE && !brE) || (bE && brE && rowsEqual(bE.row, brE.row, brT.columns));
            if (brSameBase) continue;
            const tSameBr = (!tE && !brE) || (tE && brE && rowsEqual(tE.row, brE.row, brT.columns));
            if (tSameBr) continue;
            const tSameBase = (!bE && !tE) || (bE && tE && rowsEqual(bE.row, tE.row, bT.columns));
            if (tSameBase) {
              if (!bE && brE) {
                rowsInserted++;
                ops.push({ kind: 'insert', table: brT, entry: brE });
              } else if (brE) {
                rowsUpdated++;
                ops.push({ kind: 'update', table: brT, entry: brE });
              } else {
                rowsDeleted++;
                ops.push({ kind: 'delete', table: brT, entry: bE });
              }
              continue;
            }
            // Column-level 3-way merge when both sides updated the same PK!
            const pkObj = (brE || tE || bE).pk;
            const conflictKey = `${name}:${JSON.stringify(pkObj)}`;
            const effPolicy = overrides[conflictKey] || onConflict;
            if (granularity === 'column' && bE && tE && brE) {
              const mergedRow = { ...tE.row };
              const conflictingCols = [];
              let appliedCols = 0;
              for (const col of brT.columns) {
                const bVal = bE.row[col];
                const tVal = tE.row[col];
                const brVal = brE.row[col];
                const brChanged = valKey(brVal) !== valKey(bVal);
                const tChanged = valKey(tVal) !== valKey(bVal);
                if (!brChanged) continue;
                if (!tChanged || valKey(tVal) === valKey(brVal)) {
                  mergedRow[col] = brVal;
                  appliedCols++;
                } else {
                  conflictingCols.push(col);
                  if (effPolicy === 'branch-wins') mergedRow[col] = brVal;
                }
              }
              if (conflictingCols.length === 0 && appliedCols > 0) {
                rowsUpdated++;
                columnsMerged++;
                ops.push({ kind: 'update', table: brT, entry: { pk: pkObj, row: mergedRow } });
                continue;
              }
              if (conflictingCols.length > 0) {
                let resolution = 'unresolved';
                if (effPolicy === 'target-wins') {
                  resolution = 'target_wins';
                  if (appliedCols > 0) {
                    rowsUpdated++;
                    columnsMerged++;
                    ops.push({ kind: 'update', table: brT, entry: { pk: pkObj, row: mergedRow } });
                  }
                } else if (effPolicy === 'branch-wins') {
                  resolution = 'branch_wins';
                  rowsUpdated++;
                  ops.push({ kind: 'update', table: brT, entry: { pk: pkObj, row: mergedRow } });
                } else {
                  hasUnresolvedConflict = true;
                }
                conflicts.push({
                  table: name,
                  kind: 'column_update_update',
                  conflict_key: conflictKey,
                  conflicting_columns: conflictingCols,
                  pk: pkObj,
                  base_row: bE.row,
                  target_row: tE.row,
                  branch_row: brE.row,
                  resolution,
                });
                continue;
              }
            }
            // True row-level 3-way conflict!
            const kind = !bE ? 'row_insert_insert' : !brE ? 'row_update_delete' : !tE ? 'row_delete_update' : 'row_update_update';
            let resolution = 'unresolved';
            if (effPolicy === 'target-wins') {
              resolution = 'target_wins';
            } else if (effPolicy === 'branch-wins') {
              resolution = 'branch_wins';
              if (!tE && brE) {
                rowsInserted++;
                ops.push({ kind: 'insert', table: brT, entry: brE });
              } else if (tE && brE) {
                rowsUpdated++;
                ops.push({ kind: 'update', table: brT, entry: brE });
              } else if (tE && !brE) {
                rowsDeleted++;
                ops.push({ kind: 'delete', table: brT, entry: tE });
              }
            } else {
              hasUnresolvedConflict = true;
            }
            conflicts.push({
              table: name,
              kind,
              conflict_key: conflictKey,
              conflicting_columns: [],
              pk: pkObj,
              base_row: bE ? bE.row : null,
              target_row: tE ? tE.row : null,
              branch_row: brE ? brE.row : null,
              resolution,
            });
          }
        }
      }

      if (hasSchemaConflict || hasUnresolvedConflict) {
        tgtOpen.db.close();
        this._setCmd(
          `litebucket merge --from ${br.prefix} --to ${tgt.prefix} --granularity ${granularity} --on-conflict fail`,
          `agent.merge('${br.prefix}', { granularity: '${granularity}', onConflict: 'fail' });`,
          `store.merge("${br.prefix}", granularity="${granularity}", on_conflict="fail")`
        );
        return {
          mode: 'conflict',
          applied: false,
          dry_run: dryRun,
          granularity,
          columns_merged: columnsMerged,
          base_txid: baseTxid,
          previous_target_txid: tgtHead.txid,
          new_target_txid: tgtHead.txid,
          tables_created: tablesCreated,
          tables_dropped: tablesToDrop,
          rows_inserted: rowsInserted,
          rows_updated: rowsUpdated,
          rows_deleted: rowsDeleted,
          conflicts,
          state: this.getState(targetName),
        };
      }

      if (dryRun) {
        tgtOpen.db.close();
        return {
          mode: 'dry_run',
          applied: false,
          dry_run: true,
          granularity,
          columns_merged: columnsMerged,
          base_txid: baseTxid,
          previous_target_txid: tgtHead.txid,
          new_target_txid: tgtHead.txid,
          tables_created: tablesCreated,
          tables_dropped: tablesToDrop,
          rows_inserted: rowsInserted,
          rows_updated: rowsUpdated,
          rows_deleted: rowsDeleted,
          conflicts,
          state: this.getState(targetName),
        };
      }

      if (tgtHead.txid === baseTxid && (!validateSql || validateSql.length === 0)) {
        tgtOpen.db.close();
        const promo = this.promoteBranch(branchName, targetName);
        return {
          ...promo,
          granularity,
          columns_merged: columnsMerged,
          base_txid: baseTxid,
          tables_created: tablesCreated,
          tables_dropped: tablesToDrop,
          rows_inserted: rowsInserted,
          rows_updated: rowsUpdated,
          rows_deleted: rowsDeleted,
          conflicts,
        };
      }

      // Apply atomically inside BEGIN IMMEDIATE ... COMMIT on target + run SQL invariants!
      const db = tgtOpen.db;
      try {
        db.run('BEGIN IMMEDIATE;');
        for (const ddl of tablesToCreate) db.run(ddl);
        for (const op of ops) {
          const t = op.table;
          const qT = quoteIdent(t.name);
          if (op.kind === 'insert') {
            const cols = t.usesRowid ? ['_rowid_', ...t.columns] : t.columns;
            const vals = t.usesRowid
              ? [toBindVal(op.entry.pk._rowid_), ...t.columns.map((c) => toBindVal(op.entry.row[c]))]
              : t.columns.map((c) => toBindVal(op.entry.row[c]));
            const ph = cols.map(() => '?').join(', ');
            db.run(`INSERT INTO ${qT} (${cols.map((c) => (c === '_rowid_' ? c : quoteIdent(c))).join(', ')}) VALUES (${ph})`, vals);
          } else if (op.kind === 'update') {
            const setCols = t.usesRowid ? t.columns : t.columns.filter((c) => !t.pkColumns.includes(c));
            if (setCols.length > 0) {
              const vals = setCols.map((c) => toBindVal(op.entry.row[c]));
              const where = t.usesRowid
                ? (vals.push(toBindVal(op.entry.pk._rowid_)), '_rowid_ = ?')
                : (t.pkColumns.forEach((c) => vals.push(toBindVal(op.entry.pk[c]))),
                  t.pkColumns.map((c) => `${quoteIdent(c)} = ?`).join(' AND '));
              db.run(`UPDATE ${qT} SET ${setCols.map((c) => `${quoteIdent(c)} = ?`).join(', ')} WHERE ${where}`, vals);
            }
          } else if (op.kind === 'delete') {
            const vals = [];
            const where = t.usesRowid
              ? (vals.push(toBindVal(op.entry.pk._rowid_)), '_rowid_ = ?')
              : (t.pkColumns.forEach((c) => vals.push(toBindVal(op.entry.pk[c]))),
                t.pkColumns.map((c) => `${quoteIdent(c)} = ?`).join(' AND '));
            db.run(`DELETE FROM ${qT} WHERE ${where}`, vals);
          }
        }
        for (const dropName of tablesToDrop) db.run(`DROP TABLE ${quoteIdent(dropName)};`);
        if (validateSql && validateSql.length > 0) {
          for (const vSql of validateSql) {
            const cleaned = String(vSql || '').trim();
            if (!cleaned) continue;
            const res = db.exec(cleaned);
            if (res && res.length > 0 && res[0].values && res[0].values.length > 0) {
              const first = res[0].values[0][0];
              const violated =
                first !== null &&
                first !== undefined &&
                ((typeof first === 'number' && first !== 0) ||
                  (typeof first === 'string' && first.trim().length > 0) ||
                  (first instanceof Uint8Array && first.length > 0));
              if (violated) {
                throw new Error(`SQL invariant violated: ${String(first)} (query: ${cleaned})`);
              }
            }
          }
        }
        db.run('COMMIT;');

        const mergedBytes = db.export();
        const nextTxid = tgtHead.txid + 1;
        const ltxBytes = Math.max(512, (rowsInserted + rowsUpdated + rowsDeleted + 1) * 420);
        tgt.history.push({
          txid: nextTxid,
          timestampMs: Date.now(),
          label: `3-way ${granularity} merge from ${branchName} (base@txid ${baseTxid})`,
          sql: `-- litebucket merge --from ${br.prefix} --to ${tgt.prefix} --granularity ${granularity} --on-conflict ${onConflict}`,
          bytes: mergedBytes,
          ltxBytes,
        });
        tgt.tailLtxCount += 1;
        this.stats.storedBytes += ltxBytes;
        this._logWire(
          'GET',
          `${tgt.prefix}/ltx/${String(baseTxid).padStart(16, '0')}.ltx`,
          1024,
          `Read immutable common ancestor base@txid ${baseTxid} via PITR`
        );
        this._logWire(
          'PUT',
          `${tgt.prefix}/ltx/${String(nextTxid).padStart(16, '0')}.ltx`,
          ltxBytes,
          `If-None-Match: * · ACID ${granularity} merge (+${rowsInserted} ~${rowsUpdated} -${rowsDeleted}${columnsMerged ? ` · ${columnsMerged} col-merged` : ''})`
        );
        this._setCmd(
          `litebucket merge --from ${br.prefix} --to ${tgt.prefix} --granularity ${granularity} --on-conflict ${onConflict}`,
          `agent.merge('${br.prefix}', { granularity: '${granularity}', onConflict: '${onConflict}' });`,
          `store.merge("${br.prefix}", granularity="${granularity}", on_conflict="${onConflict}")`
        );
        return {
          mode: 'three_way',
          applied: true,
          dry_run: false,
          granularity,
          columns_merged: columnsMerged,
          base_txid: baseTxid,
          previous_target_txid: tgtHead.txid,
          new_target_txid: nextTxid,
          tables_created: tablesCreated,
          tables_dropped: tablesToDrop,
          rows_inserted: rowsInserted,
          rows_updated: rowsUpdated,
          rows_deleted: rowsDeleted,
          conflicts,
          state: this.getState(targetName),
        };
      } catch (e) {
        try { db.run('ROLLBACK;'); } catch {}
        throw e;
      } finally {
        db.close();
      }
    }
  }

  // ---------- Live Rust Backend Adapter (`litebucket playground`) ----------
  class LiveRustBackend {
    async _req(path, body = null) {
      const opts = body
        ? { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }
        : { method: 'GET' };
      const res = await fetch(path, opts);
      const json = await res.json();
      if (!res.ok || json.ok === false) {
        throw new Error(json.error || `Request failed (${res.status})`);
      }
      return json;
    }
    resetPreset(presetId) { return this._req('/api/preset', { presetId }); }
    getState(activeBranch, pinTxid) {
      const q = new URLSearchParams({ branch: activeBranch || 'main' });
      if (pinTxid) q.set('txid', String(pinTxid));
      return this._req(`/api/state?${q}`);
    }
    execSql(branchName, sql) { return this._req('/api/sql', { branch: branchName, sql }); }
    forkBranch(fromName, newName, opts) { return this._req('/api/branch', { from: fromName, name: newName, ...opts }); }
    setBranchTtl(branchName, ttlSeconds) { return this._req('/api/ttl', { branch: branchName, ttlSeconds }); }
    compactBranch(branchName) { return this._req('/api/compact', { branch: branchName }); }
    rekeyEnvelope(branchName) { return this._req('/api/rekey', { branch: branchName }); }
    shredBranch(branchName) { return this._req('/api/shred', { branch: branchName }); }
    diffBranches(baseName, branchName) { return this._req('/api/diff', { base: baseName, branch: branchName }); }
    promoteBranch(branchName, targetName) { return this._req('/api/promote', { branch: branchName, target: targetName }); }
    mergeBranch(branchName, targetName, opts) { return this._req('/api/merge', { branch: branchName, target: targetName, ...opts }); }
  }

  root.__LiteBucketPlaygroundEngine = { LiteBucketWasmEngine, PRESETS };

  // ---------- Browser UI Controller ----------
  if (typeof document === 'undefined') return;

  async function bootPlayground() {
    const mount = document.getElementById('pg-app');
    if (!mount) return;

    const isLive = root.LITEBUCKET_PLAYGROUND_MODE === 'live';
    let engine;
    if (isLive) {
      engine = new LiveRustBackend();
    } else {
      if (typeof root.initSqlJs !== 'function') {
        mount.innerHTML = '<div class="pg-empty">Loading SQLite WASM runtime failed — check sql-wasm.js.</div>';
        return;
      }
      const SQL = await root.initSqlJs({
        locateFile: (file) => `./${file}`,
      });
      engine = new LiteBucketWasmEngine(SQL);
    }

    const ui = {
      state: await engine.getState('main'),
      activeTab: 'data',
      activeTable: null,
      sqlDraft: '',
      sqlStatus: null,
      sqlResult: null,
      diffBase: 'main',
      diffBranch: null,
      diffReport: null,
      mergeConflictReport: null,
      mergeGranularity: 'column',
      mergeValidateSql: '',
      conflictOverrides: {},
      sdkLang: 'cli',
      toastTimer: null,
    };

    function showToast(msg) {
      let el = document.getElementById('pg-toast');
      if (!el) {
        el = document.createElement('div');
        el.id = 'pg-toast';
        el.className = 'pg-toast';
        document.body.appendChild(el);
      }
      el.textContent = msg;
      el.style.opacity = '1';
      clearTimeout(ui.toastTimer);
      ui.toastTimer = setTimeout(() => {
        el.style.opacity = '0';
      }, 2800);
    }

    async function refreshDiff() {
      const others = ui.state.branches.filter((b) => b.name !== ui.diffBase);
      if (!ui.diffBranch || !ui.state.branches.some((b) => b.name === ui.diffBranch) || ui.diffBranch === ui.diffBase) {
        ui.diffBranch = others.length ? others[others.length - 1].name : null;
      }
      if (ui.diffBranch) {
        ui.diffReport = await engine.diffBranches(ui.diffBase, ui.diffBranch);
      } else {
        ui.diffReport = null;
      }
    }

    function ensureActiveTable() {
      const names = ui.state.tables.map((t) => t.name);
      if (!ui.activeTable || !names.includes(ui.activeTable)) {
        ui.activeTable = names[0] || null;
      }
    }

    async function render() {
      ensureActiveTable();
      const s = ui.state;
      const preset = PRESETS[s.presetId] || PRESETS.agents;
      const activeBr = s.branches.find((b) => b.name === s.activeBranch) || s.branches[0];
      const maxTxIdx = Math.max(0, activeBr.history.length - 1);
      const curTxIdx = Math.max(
        0,
        activeBr.history.findIndex((h) => h.txid === s.pinTxid)
      );
      const curCommit = activeBr.history[curTxIdx] || activeBr.history[maxTxIdx];

      const totalChanges = ui.diffReport
        ? ui.diffReport.row_diffs.reduce((acc, t) => acc + t.inserted + t.modified + t.deleted, 0)
        : 0;

      const sdkCmd = s.lastCommand
        ? s.lastCommand[ui.sdkLang] || s.lastCommand.cli
        : `litebucket branch --from ${activeBr.prefix} --to ${activeBr.prefix}/agent-a --ttl 1h`;

      mount.innerHTML = `
        <div class="pg-hero-bar">
          <div class="pg-title-group">
            <h1>Database <em>Time Machine</em> &amp; Branching Playground</h1>
            <p>${escHtml(preset.subtitle)}</p>
          </div>
          <div class="pg-presets">
            <span class="pg-mode-pill ${isLive ? 'live' : ''}">
              <span class="pg-dot"></span>
              ${isLive ? 'Live Rust litebucket-vfs' : 'Real SQLite WASM · Zero Server'}
            </span>
            ${Object.values(PRESETS)
              .map(
                (p) =>
                  `<button class="pg-preset-btn" type="button" data-preset="${p.id}" aria-pressed="${p.id === s.presetId}">${escHtml(p.name)}</button>`
              )
              .join('')}
          </div>
        </div>

        <div class="pg-kpis">
          <div class="pg-kpi">
            <span class="pg-kpi-label">Object Storage Calls</span>
            <span class="pg-kpi-val">${s.stats.s3Requests}</span>
            <span class="pg-kpi-sub">${s.stats.s3Puts} PUT · ${s.stats.s3Gets} GET · ${s.stats.s3Deletes} DEL</span>
          </div>
          <div class="pg-kpi">
            <span class="pg-kpi-label">Bytes Over Wire</span>
            <span class="pg-kpi-val">${formatBytes(s.stats.bytesTransferred)}</span>
            <span class="pg-kpi-sub">${formatBytes(s.stats.fullCopyBytesSaved)} saved via 0-copy CoW</span>
          </div>
          <div class="pg-kpi">
            <span class="pg-kpi-label">Incremental R2 Cost</span>
            <span class="pg-kpi-val accent">${formatR2Cost(s.stats.storedBytes)}</span>
            <span class="pg-kpi-sub">${formatBytes(s.stats.storedBytes)} stored @ $0.015/GB</span>
          </div>
          <div class="pg-kpi">
            <span class="pg-kpi-label">Active Branches &amp; Crypto</span>
            <span class="pg-kpi-val">${s.branches.length} <span style="font-size:13px;font-weight:500;color:var(--muted)">branches</span></span>
            <span class="pg-kpi-sub">Envelope AES-256-GCM · kek-v${activeBr.kekVersion}</span>
          </div>
        </div>

        <div class="pg-grid">
          <!-- LEFT RAIL: Branch DAG & Time Machine -->
          <section class="pg-panel" aria-label="Branch Graph and Time Machine">
            <div class="pg-panel-head">
              <span class="pg-panel-title">Branches (CoW DAG)</span>
              <button class="pg-btn primary sm" type="button" data-action="fork-prompt">+ Fork</button>
            </div>
            <div class="pg-panel-body">
              <div class="pg-branch-list">
                ${s.branches
                  .map((b) => {
                    const isActive = b.name === s.activeBranch;
                    const isChild = b.name !== 'main';
                    return `<button class="pg-branch-card ${isActive ? 'active' : ''} ${isChild ? 'child' : ''}" type="button" data-select-branch="${escHtml(b.name)}">
                      <div class="pg-branch-top">
                        <span class="pg-branch-name">${escHtml(b.name)}</span>
                        <span class="pg-tx-badge">txid ${b.headTxid}</span>
                      </div>
                      <div class="pg-branch-meta">
                        ${b.virtualCow ? `<span class="pg-tag cow">1-PUT CoW · @${b.forkTxid}</span>` : '<span class="pg-tag">primary</span>'}
                        ${b.ttlSeconds ? `<span class="pg-tag ttl">TTL ${b.ttlSeconds >= 3600 ? Math.round(b.ttlSeconds / 3600) + 'h' : b.ttlSeconds + 's'}</span>` : ''}
                        <span class="pg-tag enc">kek-v${b.kekVersion}</span>
                      </div>
                    </button>`;
                  })
                  .join('')}
              </div>

              <div class="pg-branch-actions">
                <button class="pg-btn sm" type="button" data-action="compact" title="Compact tail LTX into chunked snapshot">📦 Compact</button>
                <button class="pg-btn sm" type="button" data-action="rekey" title="Rotate master KEK in 1 S3 PUT">🔐 1-PUT Rekey</button>
                ${
                  activeBr.name !== 'main'
                    ? `<button class="pg-btn sm" type="button" data-action="clear-ttl">${activeBr.ttlSeconds ? '∞ Persist' : '⏱ Set 1h TTL'}</button>
                       <button class="pg-btn sm danger" type="button" data-action="shred">🗑 Shred</button>`
                    : ''
                }
              </div>

              <div class="pg-timemachine">
                <div class="pg-tm-head">
                  <span class="pg-panel-title">⏱ Time Machine (--txid)</span>
                  <span class="pg-tx-badge">${s.pinTxid} / ${activeBr.headTxid}</span>
                </div>
                <input class="pg-tm-range" type="range" min="0" max="${maxTxIdx}" value="${curTxIdx}" data-tm-slider ${maxTxIdx === 0 ? 'disabled' : ''}>
                <div class="pg-tm-commit">
                  <div><strong>txid #${curCommit.txid}</strong> · ${new Date(curCommit.timestampMs).toLocaleTimeString()}</div>
                  <div style="margin-top:3px;color:var(--ink)">${escHtml(curCommit.label)}</div>
                </div>
              </div>
            </div>
          </section>

          <!-- CENTER: SQL Console, Data Explorer, Visual Row Diff & 3-Way Merge -->
          <section class="pg-panel" aria-label="SQL and Diff Workbench">
            <div class="pg-tabs" role="tablist">
              <button class="pg-tab" type="button" role="tab" data-tab="data" aria-selected="${ui.activeTab === 'data'}">
                SQL &amp; Live Tables <span class="pg-tab-badge">${s.tables.length}</span>
              </button>
              <button class="pg-tab" type="button" role="tab" data-tab="diff" aria-selected="${ui.activeTab === 'diff'}">
                Row Diff &amp; 3-Way Merge ${totalChanges ? `<span class="pg-tab-badge">${totalChanges}</span>` : ''}
              </button>
            </div>

            <div class="pg-panel-body">
              ${
                s.isTimeTraveling
                  ? `<div class="pg-tm-banner">
                      <span>⏱ <strong>Time-traveling read-only</strong> on <code>${escHtml(activeBr.name)}@txid ${s.pinTxid}</code> — 0 files restored.</span>
                      <div style="display:flex;gap:6px">
                        <button class="pg-btn primary sm" type="button" data-action="fork-at-txid">⚡ Fork from txid ${s.pinTxid}</button>
                        <button class="pg-btn sm" type="button" data-action="jump-head">Return to Head</button>
                      </div>
                    </div>`
                  : ''
              }

              ${ui.activeTab === 'data' ? renderDataTab(s, preset, activeBr) : renderDiffTab(s)}
            </div>
          </section>

          <!-- RIGHT RAIL: Live S3/R2 Wire Telemetry & SDK Snippet -->
          <aside class="pg-panel pg-wire-col" aria-label="S3 Wire Telemetry">
            <div class="pg-panel-head">
              <span class="pg-panel-title">S3 / R2 Wire Telemetry</span>
              <span class="pg-tx-badge">${s.wireLog.length} ops</span>
            </div>
            <div class="pg-wire-log">
              ${s.wireLog
                .map(
                  (w) => `<div class="pg-wire-item">
                    <div class="pg-wire-top">
                      <span class="pg-http-method ${w.method}">${w.method}</span>
                      <span class="pg-wire-key" title="${escHtml(w.key)}">${escHtml(w.key)}</span>
                      <span class="pg-wire-bytes">${w.bytes ? formatBytes(w.bytes) : '0 B'}</span>
                    </div>
                    <div class="pg-wire-note">${escHtml(w.note)}</div>
                  </div>`
                )
                .join('')}
            </div>
            <div class="pg-sdk-box">
              <div class="pg-sdk-tabs">
                <div class="pg-sdk-pills">
                  ${['cli', 'node', 'python']
                    .map(
                      (lang) =>
                        `<button class="pg-btn sm ${ui.sdkLang === lang ? 'primary' : ''}" type="button" data-sdk-lang="${lang}">${lang === 'cli' ? 'CLI' : lang === 'node' ? 'Node 24' : 'Python'}</button>`
                    )
                    .join('')}
                </div>
                <button class="pg-btn sm" type="button" data-copy-sdk>Copy</button>
              </div>
              <pre class="pg-sdk-pre"><code>${escHtml(sdkCmd)}</code></pre>
            </div>
          </aside>
        </div>
      `;

      wireHandlers();
    }

    function renderDataTab(s, preset, activeBr) {
      const activeTbl = s.tables.find((t) => t.name === ui.activeTable) || s.tables[0];
      const defaultSql = ui.sqlDraft || (activeTbl ? `SELECT * FROM ${activeTbl.name};` : 'SELECT 1;');

      return `
        <div class="pg-quick-actions">
          ${preset.quickActions
            .map(
              (qa) =>
                `<button class="pg-chip ${qa.warn ? 'warn' : ''}" type="button" data-quick="${qa.id}">${escHtml(qa.label)}</button>`
            )
            .join('')}
          ${
            s.branches.length > 1
              ? `<button class="pg-chip" type="button" data-tab="diff" style="border-color:var(--accent-line);color:var(--accent-ink)">🔀 Open Diff &amp; 3-Way Merge →</button>`
              : ''
          }
        </div>

        <div class="pg-sql-box">
          <div class="pg-sql-bar">
            <span>SQLite on <strong>${escHtml(activeBr.prefix)}</strong> ${s.isTimeTraveling ? `(pinned @txid ${s.pinTxid})` : '(read-write · SyncMode::Strict)'}</span>
            <button class="pg-btn primary sm" type="button" data-action="run-sql" ${s.isTimeTraveling ? 'disabled' : ''}>Run SQL (⌘↵)</button>
          </div>
          <textarea class="pg-sql-input" id="pg-sql-editor" spellcheck="false" placeholder="Write any SQLite query (CREATE TABLE, INSERT, UPDATE, DELETE, SELECT)...">${escHtml(defaultSql)}</textarea>
          ${
            ui.sqlStatus
              ? `<div class="pg-sql-status ${ui.sqlStatus.ok ? 'ok' : 'err'}"><span>${escHtml(ui.sqlStatus.text)}</span></div>`
              : `<div class="pg-sql-status"><span>Tip: click a quick action above to watch parallel agents fork, write, diff, and 3-way merge.</span></div>`
          }
        </div>

        ${
          ui.sqlResult && ui.sqlResult.columns.length
            ? `<div style="margin-bottom:14px">
                <div class="pg-panel-title" style="margin-bottom:6px">Query Output (${ui.sqlResult.rows.length} rows)</div>
                <div class="pg-table-scroll">
                  <table class="pg-data-table">
                    <thead><tr>${ui.sqlResult.columns.map((c) => `<th>${escHtml(c)}</th>`).join('')}</tr></thead>
                    <tbody>${ui.sqlResult.rows
                      .slice(0, 50)
                      .map((r) => `<tr>${r.map((cell) => `<td>${displayVal(cell)}</td>`).join('')}</tr>`)
                      .join('')}</tbody>
                  </table>
                </div>
              </div>`
            : ''
        }

        <div class="pg-table-pills">
          ${s.tables
            .map(
              (t) =>
                `<button class="pg-btn sm ${t.name === (activeTbl && activeTbl.name) ? 'primary' : ''}" type="button" data-select-table="${escHtml(t.name)}">${escHtml(t.name)} (${t.rows.length})</button>`
            )
            .join('')}
        </div>

        ${
          activeTbl
            ? `<div class="pg-table-scroll">
                <table class="pg-data-table">
                  <thead><tr>${activeTbl.columns
                    .map((c) => `<th>${escHtml(c)}${activeTbl.pkColumns.includes(c) ? ' 🔑' : ''}</th>`)
                    .join('')}</tr></thead>
                  <tbody>${
                    activeTbl.rows.length
                      ? activeTbl.rows
                          .map(
                            (r) =>
                              `<tr>${activeTbl.columns.map((c) => `<td>${displayVal(r[c])}</td>`).join('')}</tr>`
                          )
                          .join('')
                      : `<tr><td colspan="${activeTbl.columns.length}" class="pg-empty">0 rows</td></tr>`
                  }</tbody>
                </table>
              </div>`
            : '<div class="pg-empty">No user tables yet. Run a CREATE TABLE statement above.</div>'
        }
      `;
    }

    function renderDiffTab(s) {
      if (s.branches.length < 2) {
        return `<div class="pg-empty">
          <p style="margin:0 0 12px">Fork a branch first (takes <strong>1 S3 PUT</strong>, 0 bytes copied) to inspect row-level diffs, fast-forward CAS promote, or 3-way SQL merge.</p>
          <button class="pg-btn primary" type="button" data-action="quick-parallel-demo">⚡ Auto-Run Parallel Agent Demo (Fork A + B &amp; Edit)</button>
        </div>`;
      }

      const d = ui.diffReport;
      const otherBranches = s.branches.filter((b) => b.name !== ui.diffBase);
      const canFF = d && d.can_fast_forward;

      return `
        <div class="pg-diff-controls">
          <span style="font-size:12.5px;font-weight:600;color:var(--muted)">Target:</span>
          <select class="pg-select" id="pg-diff-base">
            ${s.branches.map((b) => `<option value="${escHtml(b.name)}" ${b.name === ui.diffBase ? 'selected' : ''}>${escHtml(b.name)} (txid ${b.headTxid})</option>`).join('')}
          </select>
          <span style="color:var(--muted)">←</span>
          <span style="font-size:12.5px;font-weight:600;color:var(--muted)">Branch:</span>
          <select class="pg-select" id="pg-diff-branch">
            ${otherBranches.map((b) => `<option value="${escHtml(b.name)}" ${b.name === ui.diffBranch ? 'selected' : ''}>${escHtml(b.name)} (txid ${b.headTxid})</option>`).join('')}
          </select>
          <select class="pg-select" id="pg-merge-granularity" title="3-way merge granularity">
            <option value="column" ${ui.mergeGranularity === 'column' ? 'selected' : ''}>Column-level merge</option>
            <option value="row" ${ui.mergeGranularity === 'row' ? 'selected' : ''}>Row-level merge</option>
          </select>
          <div style="margin-left:auto;display:flex;gap:6px;flex-wrap:wrap">
            ${
              canFF
                ? `<button class="pg-btn primary" type="button" data-action="promote">⚡ Fast-Forward CAS Promote</button>`
                : ''
            }
            <button class="pg-btn ${canFF ? '' : 'primary'}" type="button" data-action="merge-fail">🔀 3-Way SQL Merge</button>
          </div>
        </div>
        <div style="display:flex;gap:8px;align-items:center;margin:0 0 10px;flex-wrap:wrap">
          <label for="pg-validate-sql" style="font-size:12px;font-weight:600;color:var(--muted)">Post-merge SQL Invariant (optional violation query):</label>
          <input id="pg-validate-sql" type="text" class="pg-select" style="flex:1;min-width:240px;font-family:var(--mono);font-size:12px" placeholder="e.g. SELECT 'negative balance' FROM accounts WHERE balance_cents < 0 LIMIT 1" value="${escHtml(ui.mergeValidateSql || '')}">
        </div>

        ${
          d
            ? `<div class="pg-diff-summary">
                <div class="pg-diff-stat">
                  <strong>${d.fork_txid ? `base@txid ${d.fork_txid}` : 'manual'}</strong>
                  <span>Common Ancestor ${canFF ? '(Fast-Forward Ready)' : '(Diverged · 3-Way Needed)'}</span>
                </div>
                <div class="pg-diff-stat">
                  <strong>${d.shared_chunks} shared · ${d.branch_tail_ltx_frames} LTX</strong>
                  <span>0 full DB downloads</span>
                </div>
                <div class="pg-diff-stat">
                  <strong>${d.row_diffs.length} table(s) changed</strong>
                  <span>${d.row_diffs.reduce((a, t) => a + t.inserted, 0)} ins · ${d.row_diffs.reduce((a, t) => a + t.modified, 0)} mod · ${d.row_diffs.reduce((a, t) => a + t.deleted, 0)} del</span>
                </div>
              </div>

              ${
                ui.mergeConflictReport
                  ? renderConflictBox(ui.mergeConflictReport)
                  : ''
              }

              ${
                d.row_diffs.length === 0
                  ? '<div class="pg-empty">No row differences between these branches. Edit rows on a branch to see live + / ~ / - diffs!</div>'
                  : d.row_diffs
                      .map(
                        (td) => `<div style="margin-bottom:14px">
                          <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px">
                            <span class="pg-panel-title">Table: ${escHtml(td.table)}</span>
                            <span class="pg-tx-badge">+${td.inserted} ~${td.modified} -${td.deleted}</span>
                          </div>
                          <div class="pg-table-scroll">
                            <table class="pg-data-table">
                              <thead><tr><th>Op</th><th>PK</th><th>Changes (before → after)</th></tr></thead>
                              <tbody>
                                ${td.changes
                                  .map((c) => {
                                    const rowCls =
                                      c.kind === 'inserted'
                                        ? 'pg-diff-row-ins'
                                        : c.kind === 'deleted'
                                          ? 'pg-diff-row-del'
                                          : 'pg-diff-row-mod';
                                    const pkStr = Object.entries(c.pk)
                                      .map(([k, v]) => `${k}=${v}`)
                                      .join(', ');
                                    let detail = '';
                                    if (c.kind === 'inserted') {
                                      detail = Object.entries(c.after || {})
                                        .map(([k, v]) => `<span><strong>${escHtml(k)}</strong>: ${displayVal(v)}</span>`)
                                        .join(' · ');
                                    } else if (c.kind === 'deleted') {
                                      detail = Object.entries(c.before || {})
                                        .map(([k, v]) => `<span><strong>${escHtml(k)}</strong>: ${displayVal(v)}</span>`)
                                        .join(' · ');
                                    } else {
                                      detail = (c.changed_columns || [])
                                        .map(
                                          (col) =>
                                            `<span class="pg-val-change"><strong>${escHtml(col)}</strong>: <span class="pg-val-old">${displayVal(c.before[col])}</span> → <span class="pg-val-new">${displayVal(c.after[col])}</span></span>`
                                        )
                                        .join(' &nbsp;·&nbsp; ');
                                    }
                                    return `<tr class="${rowCls}">
                                      <td><span class="pg-kind-pill ${c.kind}">${c.kind}</span></td>
                                      <td><code>${escHtml(pkStr)}</code></td>
                                      <td style="white-space:normal;max-width:none">${detail}</td>
                                    </tr>`;
                                  })
                                  .join('')}
                              </tbody>
                            </table>
                          </div>
                        </div>`
                      )
                      .join('')
              }`
            : ''
        }
      `;
    }

    function renderConflictBox(rep) {
      return `
        <div class="pg-conflict-box">
          <div class="pg-conflict-head">
            <h4>⚠️ 3-Way Merge Failed Closed: ${rep.conflicts.length} Conflict(s) Detected (Target Untouched)</h4>
            <div style="display:flex;gap:6px;flex-wrap:wrap">
              ${
                Object.keys(ui.conflictOverrides || {}).length > 0
                  ? `<button class="pg-btn primary sm" type="button" data-action="merge-apply-overrides">Apply Per-Row Picks (${Object.keys(ui.conflictOverrides).length})</button>`
                  : ''
              }
              <button class="pg-btn primary sm" type="button" data-action="merge-branch-wins">All: Branch Wins</button>
              <button class="pg-btn sm" type="button" data-action="merge-target-wins">All: Target Wins</button>
              <button class="pg-btn sm" type="button" data-action="dismiss-conflict">Cancel</button>
            </div>
          </div>
          ${rep.conflicts
            .map(
              (c) => {
                const cKey = c.conflict_key || `${c.table}:${JSON.stringify(c.pk || {})}`;
                const picked = (ui.conflictOverrides || {})[cKey];
                const colBadge =
                  c.conflicting_columns && c.conflicting_columns.length
                    ? ` · cols: <code>${escHtml(c.conflicting_columns.join(', '))}</code>`
                    : '';
                return `<div style="margin-top:8px">
                <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;font:600 12px/1.3 var(--mono)">
                  <span>${escHtml(c.table)} · <code>${escHtml(c.kind)}</code> ${c.pk ? '· PK ' + escHtml(JSON.stringify(c.pk)) : ''}${colBadge}</span>
                  ${
                    c.kind !== 'schema_conflict'
                      ? `<span style="display:flex;gap:4px">
                          <button class="pg-btn sm ${picked === 'branch-wins' ? 'primary' : ''}" type="button" data-pick-key="${escHtml(cKey)}" data-pick-val="branch-wins">Pick Branch</button>
                          <button class="pg-btn sm ${picked === 'target-wins' ? 'primary' : ''}" type="button" data-pick-key="${escHtml(cKey)}" data-pick-val="target-wins">Pick Target</button>
                        </span>`
                      : ''
                  }
                </div>
                ${
                  c.detail
                    ? `<div style="font-size:12.5px;margin-top:4px">${escHtml(c.detail)}</div>`
                    : `<div class="pg-conflict-cols">
                        <div class="pg-conflict-col"><strong>Base (@txid ${rep.base_txid})</strong>${escHtml(JSON.stringify(c.base_row, null, 2))}</div>
                        <div class="pg-conflict-col"><strong>Target (${escHtml(ui.diffBase)})</strong>${escHtml(JSON.stringify(c.target_row, null, 2))}</div>
                        <div class="pg-conflict-col"><strong>Branch (${escHtml(ui.diffBranch)})</strong>${escHtml(JSON.stringify(c.branch_row, null, 2))}</div>
                      </div>`
                }
              </div>`;
              }
            )
            .join('')}
        </div>
      `;
    }

    function wireHandlers() {
      mount.querySelectorAll('[data-preset]').forEach((btn) => {
        btn.addEventListener('click', async () => {
          ui.state = await engine.resetPreset(btn.dataset.preset);
          ui.activeTable = null;
          ui.sqlDraft = '';
          ui.sqlStatus = null;
          ui.sqlResult = null;
          ui.diffBase = 'main';
          ui.diffBranch = null;
          ui.diffReport = null;
          ui.mergeConflictReport = null;
          ui.activeTab = 'data';
          render();
          showToast(`Loaded ${PRESETS[btn.dataset.preset].name} preset`);
        });
      });

      mount.querySelectorAll('[data-select-branch]').forEach((btn) => {
        btn.addEventListener('click', async () => {
          ui.state = await engine.getState(btn.dataset.selectBranch);
          ui.sqlResult = null;
          ui.sqlStatus = null;
          ui.mergeConflictReport = null;
          if (ui.activeTab === 'diff') await refreshDiff();
          render();
        });
      });

      mount.querySelectorAll('[data-tab]').forEach((btn) => {
        btn.addEventListener('click', async () => {
          ui.activeTab = btn.dataset.tab;
          ui.mergeConflictReport = null;
          if (ui.activeTab === 'diff') await refreshDiff();
          render();
        });
      });

      mount.querySelectorAll('[data-select-table]').forEach((btn) => {
        btn.addEventListener('click', () => {
          ui.activeTable = btn.dataset.selectTable;
          render();
        });
      });

      mount.querySelectorAll('[data-sdk-lang]').forEach((btn) => {
        btn.addEventListener('click', () => {
          ui.sdkLang = btn.dataset.sdkLang;
          render();
        });
      });

      const copyBtn = mount.querySelector('[data-copy-sdk]');
      if (copyBtn) {
        copyBtn.addEventListener('click', async () => {
          const codeEl = mount.querySelector('.pg-sdk-pre code');
          if (codeEl && navigator.clipboard) {
            await navigator.clipboard.writeText(codeEl.textContent);
            showToast('Copied command to clipboard');
          }
        });
      }

      const slider = mount.querySelector('[data-tm-slider]');
      if (slider) {
        slider.addEventListener('input', async () => {
          const activeBr = ui.state.branches.find((b) => b.name === ui.state.activeBranch);
          const idx = Number(slider.value);
          const targetCommit = activeBr.history[idx];
          if (targetCommit) {
            ui.state = await engine.getState(ui.state.activeBranch, targetCommit.txid);
            render();
          }
        });
      }

      const editor = mount.querySelector('#pg-sql-editor');
      if (editor) {
        editor.addEventListener('input', () => {
          ui.sqlDraft = editor.value;
        });
        editor.addEventListener('keydown', (e) => {
          if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
            e.preventDefault();
            runEditorSql();
          }
        });
      }

      async function runEditorSql() {
        const el = mount.querySelector('#pg-sql-editor');
        const sql = (el ? el.value : ui.sqlDraft).trim();
        if (!sql) return;
        ui.sqlDraft = sql;
        try {
          const res = await engine.execSql(ui.state.activeBranch, sql);
          ui.state = res.state;
          ui.sqlResult = res.queryResult;
          ui.sqlStatus = { ok: true, text: `Executed on ${ui.state.activeBranch} (txid ${ui.state.pinTxid})` };
          render();
        } catch (err) {
          ui.sqlStatus = { ok: false, text: err.message || String(err) };
          render();
        }
      }

      const diffBaseSel = mount.querySelector('#pg-diff-base');
      const diffBrSel = mount.querySelector('#pg-diff-branch');
      if (diffBaseSel) {
        diffBaseSel.addEventListener('change', async () => {
          ui.diffBase = diffBaseSel.value;
          ui.mergeConflictReport = null;
          await refreshDiff();
          render();
        });
      }
      if (diffBrSel) {
        diffBrSel.addEventListener('change', async () => {
          ui.diffBranch = diffBrSel.value;
          ui.mergeConflictReport = null;
          ui.conflictOverrides = {};
          await refreshDiff();
          render();
        });
      }
      const granSel = mount.querySelector('#pg-merge-granularity');
      if (granSel) {
        granSel.addEventListener('change', () => {
          ui.mergeGranularity = granSel.value;
          ui.mergeConflictReport = null;
          ui.conflictOverrides = {};
          render();
        });
      }
      const valInput = mount.querySelector('#pg-validate-sql');
      if (valInput) {
        valInput.addEventListener('input', () => {
          ui.mergeValidateSql = valInput.value;
        });
      }
      mount.querySelectorAll('[data-pick-key]').forEach((btn) => {
        btn.addEventListener('click', () => {
          ui.conflictOverrides = {
            ...(ui.conflictOverrides || {}),
            [btn.dataset.pickKey]: btn.dataset.pickVal,
          };
          render();
        });
      });

      mount.querySelectorAll('[data-quick]').forEach((btn) => {
        btn.addEventListener('click', async () => {
          const preset = PRESETS[ui.state.presetId];
          const qa = preset.quickActions.find((q) => q.id === btn.dataset.quick);
          if (!qa) return;
          try {
            if (qa.kind === 'fork') {
              if (ui.state.branches.some((b) => b.name === qa.branchName)) {
                ui.state = await engine.getState(qa.branchName);
                showToast(`Switched to existing branch "${qa.branchName}"`);
              } else {
                ui.state = await engine.forkBranch('main', qa.branchName, { ttlSeconds: qa.ttlSeconds });
                showToast(`Forked "${qa.branchName}" in 1 S3 PUT (0 chunks copied)`);
              }
            } else if (qa.kind === 'sql') {
              if (!ui.state.branches.some((b) => b.name === qa.targetBranch)) {
                ui.state = await engine.forkBranch('main', qa.targetBranch, { ttlSeconds: 3600 });
              }
              ui.sqlDraft = qa.sql;
              const res = await engine.execSql(qa.targetBranch, qa.sql);
              ui.state = res.state;
              ui.sqlResult = res.queryResult;
              ui.sqlStatus = { ok: true, text: `Applied on ${qa.targetBranch} (txid ${ui.state.pinTxid})` };
              showToast(`Executed on "${qa.targetBranch}"`);
            }
            render();
          } catch (err) {
            showToast(err.message || String(err));
          }
        });
      });

      mount.querySelectorAll('[data-action]').forEach((btn) => {
        btn.addEventListener('click', async () => {
          const act = btn.dataset.action;
          try {
            if (act === 'run-sql') {
              await runEditorSql();
            } else if (act === 'fork-prompt') {
              const suggestion = `branch-${ui.state.branches.length}`;
              const name = window.prompt('New branch name (1-PUT zero-copy CoW):', suggestion);
              if (name) {
                ui.state = await engine.forkBranch(ui.state.activeBranch, name, {
                  ttlSeconds: 3600,
                  pinTxid: ui.state.isTimeTraveling ? ui.state.pinTxid : null,
                });
                showToast(`Forked "${name}" in 1 S3 PUT`);
                render();
              }
            } else if (act === 'fork-at-txid') {
              const name = `from-tx${ui.state.pinTxid}`;
              ui.state = await engine.forkBranch(ui.state.activeBranch, name, {
                ttlSeconds: 3600,
                pinTxid: ui.state.pinTxid,
              });
              showToast(`Forked "${name}" from historical txid ${ui.state.pinTxid}`);
              render();
            } else if (act === 'jump-head') {
              ui.state = await engine.getState(ui.state.activeBranch);
              render();
            } else if (act === 'compact') {
              ui.state = await engine.compactBranch(ui.state.activeBranch);
              showToast(`Compacted ${ui.state.activeBranch} snapshot chunk`);
              render();
            } else if (act === 'rekey') {
              ui.state = await engine.rekeyEnvelope(ui.state.activeBranch);
              showToast(`Rotated master KEK in 1 S3 PUT (0 chunks rewritten)`);
              render();
            } else if (act === 'clear-ttl') {
              const br = ui.state.branches.find((b) => b.name === ui.state.activeBranch);
              ui.state = await engine.setBranchTtl(br.name, br.ttlSeconds ? null : 3600);
              showToast(br.ttlSeconds ? 'TTL cleared (branch persisted)' : 'TTL set to 1h');
              render();
            } else if (act === 'shred') {
              const name = ui.state.activeBranch;
              ui.state = await engine.shredBranch(name);
              ui.diffBranch = null;
              showToast(`Shredded branch "${name}" & released GC pin`);
              render();
            } else if (act === 'promote') {
              const rep = await engine.promoteBranch(ui.diffBranch, ui.diffBase);
              ui.state = rep.state;
              ui.mergeConflictReport = null;
              await refreshDiff();
              showToast(`Fast-forward promoted "${ui.diffBranch}" -> "${ui.diffBase}" (txid ${rep.new_target_txid})`);
              render();
            } else if (
              act === 'merge-fail' ||
              act === 'merge-branch-wins' ||
              act === 'merge-target-wins' ||
              act === 'merge-apply-overrides'
            ) {
              const policy =
                act === 'merge-branch-wins'
                  ? 'branch-wins'
                  : act === 'merge-target-wins'
                    ? 'target-wins'
                    : 'fail';
              const validateSql = ui.mergeValidateSql && ui.mergeValidateSql.trim()
                ? [ui.mergeValidateSql.trim()]
                : [];
              const rep = await engine.mergeBranch(ui.diffBranch, ui.diffBase, {
                onConflict: policy,
                granularity: ui.mergeGranularity || 'column',
                conflictOverrides: act === 'merge-apply-overrides' ? ui.conflictOverrides : {},
                validateSql,
              });
              ui.state = rep.state;
              if (rep.mode === 'conflict') {
                ui.mergeConflictReport = rep;
                showToast(`Merge paused: ${rep.conflicts.length} conflict(s) detected (target untouched)`);
              } else {
                ui.mergeConflictReport = null;
                ui.conflictOverrides = {};
                await refreshDiff();
                const colNote = rep.columns_merged ? ` · ${rep.columns_merged} row(s) column-merged` : '';
                showToast(`Merged "${ui.diffBranch}" -> "${ui.diffBase}" (${rep.mode}${colNote}, txid ${rep.new_target_txid})`);
              }
              render();
            } else if (act === 'dismiss-conflict') {
              ui.mergeConflictReport = null;
              render();
            } else if (act === 'quick-parallel-demo') {
              await engine.forkBranch('main', 'agent-a', { ttlSeconds: 3600 });
              await engine.forkBranch('main', 'agent-b', { ttlSeconds: 3600 });
              const preset = PRESETS[ui.state.presetId];
              const aWork = preset.quickActions.find((q) => q.id === 'agent-a-work');
              const bWork = preset.quickActions.find((q) => q.id === 'agent-b-work');
              if (aWork) await engine.execSql('agent-a', aWork.sql);
              if (bWork) await engine.execSql('agent-b', bWork.sql);
              ui.state = await engine.getState('main');
              ui.diffBase = 'main';
              ui.diffBranch = 'agent-a';
              await refreshDiff();
              showToast('Forked Agent A & B and applied parallel changes — ready to Promote A then 3-Way Merge B!');
              render();
            }
          } catch (err) {
            showToast(err.message || String(err));
          }
        });
      });
    }

    render();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', bootPlayground);
  } else {
    bootPlayground();
  }
})(typeof globalThis !== 'undefined' ? globalThis : window);
