// A query in a transaction needs rows from the bucket, and gets an error. If the app catches it and goes on, all of its transaction is saved, or
// nothing. SQLite ended the transaction, and what the app wrote after that was saved by itself.
import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import { openDatabase } from '../index.mjs';
import { wrapBetterSqlite3 } from '../adapters.mjs';

const ALL = 'SELECT id, length(x) FROM cold';

test('half a transaction is never saved', async (t) => {
  const s3 = spawn(process.execPath, [path.join(import.meta.dirname, 'mock_s3.mjs')], { stdio: ['ignore', 'pipe', 'inherit'] });
  t.after(() => s3.kill());
  const [ready] = await once(s3.stdout, 'data');
  Object.assign(process.env, {
    LITEBUCKET_BUCKET: 'node-failed-query', AWS_ACCESS_KEY_ID: 'testkey', AWS_SECRET_ACCESS_KEY: 'testsecret', AWS_REGION: 'us-east-1',
    AWS_ENDPOINT_URL: String(ready).match(/READY (\S+)/)[1], AWS_USE_PATH_STYLE_ENDPOINT: 'true',
  });
  const open = (name, readahead = 8) => openDatabase(name, { sync: 'strict', diskCacheMb: 0, readahead, warmup: 'off' });
  // The outage begins and ends in the middle of a transaction, which can't wait for anything.
  const waits = new Int32Array(new SharedArrayBuffer(4));
  const outage = () => { process.kill(s3.pid, 'SIGUSR2'); Atomics.wait(waits, 0, 0, 200); };

  const aLargeTable = () => {
    const name = `node/${randomUUID()}`;
    const first = open(name);
    first.exec(`CREATE TABLE log(id INTEGER PRIMARY KEY); CREATE TABLE cold(id INTEGER PRIMARY KEY, x);
      WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO cold SELECT i, randomblob(3000) FROM n`);
    first.close();
    return name;
  };

  await t.test('an error between two rows is never the end of them', () => {
    const name = aLargeTable();
    for (const inMemory of [0, 250, 499]) {
      const raw = open(name, 1);
      raw.exec('BEGIN');
      raw.prepare(`SELECT sum(length(x)) FROM (SELECT x FROM cold LIMIT ${inMemory})`).all();
      const rows = [];
      outage();
      try {
        assert.throws(() => raw.prepare(ALL).all(), /^Error: query aborted$/);
        assert.throws(() => { for (const row of raw.prepare(ALL).iterate()) rows.push(row); }, /^Error: query aborted$/);
      } finally {
        outage();
      }
      assert.ok(rows.length < 500);
      assert.equal(raw.prepare(ALL).all().length, 500);
      raw.close();
    }
  });

  for (const [end, saved] of [['COMMIT', [1, 2]], ['ROLLBACK', []]]) {
    await t.test(end, () => {
      const name = aLargeTable();
      const raw = open(name);
      const db = wrapBetterSqlite3(raw);
      const work = db.transaction(() => {
        raw.exec('INSERT INTO log VALUES (1)');
        outage();
        try {
          assert.throws(() => raw.prepare(ALL).all(), /^Error: query aborted$/);
        } finally {
          outage();
        }
        assert.ok(raw.isTransaction);
        assert.equal(raw.prepare(ALL).all().length, 500);
        raw.exec('INSERT INTO log VALUES (2)');
        if (end === 'ROLLBACK') throw new Error('the app takes it back');
      });
      if (end === 'ROLLBACK') assert.throws(work, /the app takes it back/); else work();
      raw.close();
      const other = open(name);
      assert.deepEqual(other.prepare('SELECT id FROM log ORDER BY id').all().map((row) => row.id), saved);
      other.close();
    });
  }
  await sleep(0);
});
