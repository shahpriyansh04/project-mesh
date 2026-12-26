// Tests scripts/agent-demo.sh with a fake mesh: it must notice a second booking.

import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { examples } from './helpers.mjs';

const demo = (env) => new Promise((resolve) => {
  const options = { env: { ...process.env, MESH_BIN: join(examples, 'tests/mesh-stub.mjs'), ...env } };
  // /bin/bash is version 3.2 on macOS, which people there use.
  execFile('/bin/bash', [join(examples, '../scripts/agent-demo.sh')], options, (err, stdout, stderr) =>
    resolve({ code: err?.code ?? 0, output: stdout + stderr }));
});

test('the takeover demo', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'mesh-demo-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const good = await demo({ TMPDIR: dir });
  assert.equal(good.code, 0, good.output);
  assert.match(good.output, /Done: exactly one booking/);

  const bad = await demo({ TMPDIR: dir, DOUBLE_BOOKING: '1' });
  assert.equal(bad.code, 1, bad.output);
  assert.match(bad.output, /failed: wanted exactly one booking: .*"count":2/);
  assert.deepEqual(readdirSync(dir), [], 'the demo leaves files behind');
});
