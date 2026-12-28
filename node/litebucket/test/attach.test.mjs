// `ATTACH` with a file on this machine, on a connection to the bucket.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const APP = `
import assert from 'node:assert/strict';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import * as litebucket from ${JSON.stringify(path.join(here, '..', 'index.mjs'))};
const rows = (db) => db.prepare('SELECT name FROM t ORDER BY 1').all().map((row) => row.name);
const local = new DatabaseSync('import.db');
const app = litebucket.openDatabase('shop/primary');
for (const [db, name] of [[local, 'local'], [app, 'the app']]) {
  db.exec('CREATE TABLE t (name)');
  db.prepare('INSERT INTO t VALUES (?)').run(name);
}
for (const name of ['import.db', path.resolve('import.db'), 'file:import.db?vfs=litebucket']) {
  assert.throws(() => app.exec(\`ATTACH '\${name}' AS x\`), /unable to open database/, name);
}
assert.match(litebucket.lastError(), /Up to v0\\.8\\.1, that was the database "shop\\/primary"/);
app.exec(\`ATTACH 'file:\${path.resolve('import.db')}?vfs=unix' AS x; DELETE FROM x.t\`);
assert.deepEqual([rows(app), rows(local)], [['the app'], []]);
// The app's own database opens by any name.
assert.deepEqual(rows(new DatabaseSync('file:app.db?vfs=litebucket')), ['the app']);
`;

test('A local file in ATTACH stays local', async (t) => {
  const mock = spawn(process.execPath, [path.join(here, 'mock_s3.mjs')], { stdio: ['ignore', 'pipe', 'inherit'] });
  t.after(() => mock.kill());
  const [ready] = await once(mock.stdout, 'data');
  const { S3_PREFIX, ...env } = process.env;
  Object.assign(env, {
    LITEBUCKET_PREFIX: 'shop/primary', LITEBUCKET_BUCKET: 'attach', AWS_ENDPOINT_URL: String(ready).split('\n')[0].replace('READY ', '').trim(),
    AWS_REGION: 'us-east-1', AWS_USE_PATH_STYLE_ENDPOINT: 'true', AWS_ACCESS_KEY_ID: 'testkey', AWS_SECRET_ACCESS_KEY: 'testsecret',
  });
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-attach-'));
  t.after(() => fs.rmSync(cwd, { recursive: true }));
  const run = spawnSync(process.execPath, ['--input-type=module', '-e', APP], { env, cwd, encoding: 'utf8', timeout: 60_000 });
  assert.equal(run.status, 0, run.stderr);
  assert.match(run.stderr, /"import\.db" for ATTACH or VACUUM INTO: it looks like a file on this machine/);
});
