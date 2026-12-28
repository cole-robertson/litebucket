// `shredPrefix` with other databases below the name.
import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const APP = `
import assert from 'node:assert/strict';
import { openDatabase, prefixExists, shredPrefix } from ${JSON.stringify(path.join(here, '..', 'index.mjs'))};
import { AgentStateBrancher } from ${JSON.stringify(path.join(here, '..', 'adapters.mjs'))};
const database = (name) => {
  const db = openDatabase(name, { sync: 'strict', diskCacheMb: 0 });
  db.exec('CREATE TABLE t (v); INSERT INTO t VALUES (1); PRAGMA litebucket_compact');
  db.close();
};
database('shop/production');
const { prefix: sandbox } = new AgentStateBrancher('shop/production').fork('run');
database('shop/production/queue');
let said;
assert.throws(() => shredPrefix('shop/production'), (error) => { said = error.message; return true; });
assert.match(said, /\\(1\\): 'shop\\/production\\/queue'/);
assert(prefixExists('shop/production') && prefixExists(sandbox) && prefixExists('shop/production/queue'));
// Exactly as it stands there.
const report = eval(said.split('To delete them as well: ')[1]);
assert(report.deleted_objects > 5 && !prefixExists('shop/production/queue') && !prefixExists(sandbox));

// What the brancher makes belongs to its database, so nobody needs the option for that.
database('agent/state');
const first = new AgentStateBrancher('agent/state').fork('a');
const second = new AgentStateBrancher(first.prefix).fork('b');
shredPrefix('agent/state');
assert(!prefixExists(first.prefix) && !prefixExists(second.prefix));
assert.equal(shredPrefix('agent/stat').deleted_objects, 0);
`;

test('Other databases below the name stop it', async (t) => {
  const mock = spawn(process.execPath, [path.join(here, 'mock_s3.mjs')], { stdio: ['ignore', 'pipe', 'inherit'] });
  t.after(() => mock.kill());
  const [ready] = await once(mock.stdout, 'data');
  const { S3_PREFIX, LITEBUCKET_PREFIX, ...env } = process.env;
  Object.assign(env, {
    LITEBUCKET_BUCKET: 'shred', AWS_ENDPOINT_URL: String(ready).split('\n')[0].replace('READY ', '').trim(), AWS_REGION: 'us-east-1',
    AWS_USE_PATH_STYLE_ENDPOINT: 'true', AWS_ACCESS_KEY_ID: 'testkey', AWS_SECRET_ACCESS_KEY: 'testsecret',
  });
  const run = spawnSync(process.execPath, ['--input-type=module', '-e', APP], { env, encoding: 'utf8', timeout: 60_000 });
  assert.equal(run.status, 0, run.stderr);
  assert.match(run.stderr, /There is nothing named 'agent\/stat' in this bucket/);
  assert.equal(run.stderr.split('There is nothing named').length, 2, run.stderr);
});
