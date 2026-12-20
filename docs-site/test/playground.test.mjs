import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const here = dirname(fileURLToPath(import.meta.url));
const require = createRequire(import.meta.url);
const initSqlJs = require('sql.js');

const src = readFileSync(join(here, '..', 'src', 'playground.js'), 'utf8');
const sandbox = {
  globalThis: {},
  Buffer,
  Date,
  Math,
  Number,
  String,
  Array,
  Object,
  Map,
  Set,
  Error,
  Uint8Array,
  JSON,
  URLSearchParams,
};
sandbox.globalThis = sandbox;
vm.runInNewContext(src, sandbox);
const { LiteBucketWasmEngine } = sandbox.__LiteBucketPlaygroundEngine;

test('Playground WASM engine runs parallel AI agent fork, row diff, fast-forward promote, 3-way merge, conflict & PITR', async () => {
  const SQL = await initSqlJs();
  const engine = new LiteBucketWasmEngine(SQL);

  // 1. Seed state
  const initState = engine.getState('main');
  assert.equal(initState.presetId, 'agents');
  assert.equal(initState.tables.find((t) => t.name === 'tasks').rows.length, 3);

  // 2. Fork Agent A & Agent B (1-PUT CoW)
  engine.forkBranch('main', 'agent-a', { ttlSeconds: 3600 });
  engine.forkBranch('main', 'agent-b', { ttlSeconds: 3600 });
  assert.equal(engine.getState('main').branches.length, 3);

  // 3. Parallel non-conflicting edits
  engine.execSql(
    'agent-a',
    "UPDATE tasks SET owner = 'agent-a', status = 'done' WHERE id = 1; INSERT INTO tasks VALUES (4, 'Ship playground', 'agent-a', 'open', 'high');"
  );
  engine.execSql(
    'agent-b',
    "UPDATE tasks SET owner = 'agent-b', status = 'review' WHERE id = 2; DELETE FROM tasks WHERE id = 3; CREATE TABLE tool_audit (id INTEGER PRIMARY KEY, msg TEXT); INSERT INTO tool_audit VALUES (1, 'ok');"
  );

  // 4. Row-level diff catches inserted, modified, deleted
  const diffB = engine.diffBranches('main', 'agent-b');
  const tasksDiff = diffB.row_diffs.find((t) => t.table === 'tasks');
  assert.equal(tasksDiff.modified, 1);
  assert.equal(tasksDiff.deleted, 1);
  assert.equal(diffB.row_diffs.find((t) => t.table === 'tool_audit').inserted, 1);

  // 5. Fast-forward promote Agent A -> main
  const promo = engine.promoteBranch('agent-a', 'main');
  assert.equal(promo.mode, 'fast_forward');
  assert.equal(promo.applied, true);

  // 6. 3-way merge diverged Agent B -> main (0 conflicts, preserves both!)
  const mergeB = engine.mergeBranch('agent-b', 'main', { onConflict: 'fail' });
  assert.equal(mergeB.mode, 'three_way');
  assert.equal(mergeB.applied, true);
  assert.equal(mergeB.conflicts.length, 0);
  const mainTasks = mergeB.state.tables.find((t) => t.name === 'tasks').rows;
  assert.equal(mainTasks.find((r) => r.id === 1).status, 'done');
  assert.equal(mainTasks.find((r) => r.id === 2).status, 'review');
  assert.equal(mainTasks.find((r) => r.id === 3), undefined);
  assert.equal(mainTasks.find((r) => r.id === 4).owner, 'agent-a');
  assert.equal(mergeB.state.tables.find((t) => t.name === 'tool_audit').rows.length, 1);

  // 7. Time Machine scrub back to txid 1 still sees original 3 open tasks!
  const past = engine.getState('main', 1);
  assert.equal(past.isTimeTraveling, true);
  assert.equal(past.tables.find((t) => t.name === 'tasks').rows.length, 3);
  assert.equal(past.tables.find((t) => t.name === 'tasks').rows.find((r) => r.id === 1).status, 'open');

  // 8. Column-level 3-way merge: main edits `priority` while agent-c edits `status` on SAME PK id=1 -> 0 conflicts!
  engine.forkBranch('main', 'agent-c', { ttlSeconds: 600 });
  engine.execSql('main', "UPDATE tasks SET priority = 'urgent' WHERE id = 1;");
  engine.execSql('agent-c', "UPDATE tasks SET status = 'agent-c-shipped' WHERE id = 1;");

  const colMerge = engine.mergeBranch('agent-c', 'main', { granularity: 'column', onConflict: 'fail' });
  assert.equal(colMerge.mode, 'three_way');
  assert.equal(colMerge.applied, true);
  assert.equal(colMerge.columns_merged, 1);
  assert.equal(colMerge.conflicts.length, 0);
  const row1AfterCol = colMerge.state.tables.find((t) => t.name === 'tasks').rows.find((r) => r.id === 1);
  assert.equal(row1AfterCol.priority, 'urgent');
  assert.equal(row1AfterCol.status, 'agent-c-shipped');

  // 8b. Same-column conflict + SQL invariant rollback + per-conflict override!
  engine.forkBranch('main', 'agent-d', { ttlSeconds: 600 });
  engine.execSql('main', "UPDATE tasks SET status = 'main-shipped' WHERE id = 1;");
  engine.execSql('agent-d', "UPDATE tasks SET status = 'agent-d-reopened' WHERE id = 1;");

  const failRep = engine.mergeBranch('agent-d', 'main', { granularity: 'column', onConflict: 'fail' });
  assert.equal(failRep.mode, 'conflict');
  assert.equal(failRep.applied, false);
  assert.equal(failRep.conflicts.length, 1);
  assert.equal(failRep.conflicts[0].kind, 'column_update_update');
  assert.deepEqual([...failRep.conflicts[0].conflicting_columns], ['status']);

  // Failing SQL invariant rolls back cleanly
  assert.throws(
    () =>
      engine.mergeBranch('agent-d', 'main', {
        granularity: 'column',
        onConflict: 'branch-wins',
        validateSql: ["SELECT 'reopened task blocked' FROM tasks WHERE status = 'agent-d-reopened' LIMIT 1"],
      }),
    /SQL invariant violated/
  );

  // Per-conflict override succeeds with passing SQL invariant
  const winRep = engine.mergeBranch('agent-d', 'main', {
    granularity: 'column',
    onConflict: 'fail',
    conflictOverrides: { [failRep.conflicts[0].conflict_key]: 'branch-wins' },
    validateSql: ["SELECT COUNT(*) FROM tasks WHERE title IS NULL"],
  });
  assert.equal(winRep.mode, 'three_way');
  assert.equal(winRep.applied, true);
  assert.equal(
    winRep.state.tables.find((t) => t.name === 'tasks').rows.find((r) => r.id === 1).status,
    'agent-d-reopened'
  );

  // 9. 1-PUT KEK rotation & Ledger/Commerce presets load cleanly
  const rk = engine.rekeyEnvelope('main');
  assert.equal(rk.branches.find((b) => b.name === 'main').kekVersion, 2);
  assert.equal(engine.resetPreset('ledger').tables.find((t) => t.name === 'accounts').rows.length, 3);
  assert.equal(engine.resetPreset('commerce').tables.find((t) => t.name === 'products').rows.length, 3);
});
