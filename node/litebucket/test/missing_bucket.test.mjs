// With a typo in the bucket's name, an app begins empty, and everybody else finds a bucket there afterwards. So a line on stderr says that it's new.
import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));

test('a line says that the bucket is new', async (t) => {
  const server = spawn(process.execPath, [path.join(here, 'mock_s3.mjs')], { stdio: ['ignore', 'pipe', 'inherit'] });
  t.after(() => server.kill('SIGKILL'));
  const [ready] = await once(server.stdout, 'data');
  const run = (bucket, code) => spawnSync(process.execPath, ['--input-type=module', '-e', `
    import { doctor, lastError, load, openDatabase } from ${JSON.stringify(path.join(here, '..', 'index.mjs'))};
    load();
    ${code}`], {
    encoding: 'utf8',
    env: {
      ...process.env, AWS_ENDPOINT_URL: String(ready).replace('READY ', '').trim(), AWS_REGION: 'us-east-1', AWS_USE_PATH_STYLE_ENDPOINT: 'true',
      AWS_ACCESS_KEY_ID: 'k', AWS_SECRET_ACCESS_KEY: 's', LITEBUCKET_BUCKET: bucket,
    },
  });
  for (const [bucket, code, says] of [
    ['missing-app', "openDatabase('shop').exec('CREATE TABLE IF NOT EXISTS t (id)'); console.log(lastError());", () => 'null\n'],
    ['missing-doctor', 'const { ok, bucket_created } = doctor(); console.log(ok, bucket_created);', (isNew) => `true ${isNew}\n`],
  ]) {
    const line = `[litebucket] there was no bucket '${bucket}', so LiteBucket has made one, and nothing is in it.`;
    for (const isNew of [true, false]) {
      const { status, stdout, stderr } = run(bucket, code);
      assert.deepEqual([status, stdout, stderr.split(line).length - 1], [0, says(isNew), isNew ? 1 : 0], `${bucket}: ${stderr}`);
    }
  }
});
