import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

import { FakeMesh } from './fake-mesh.mjs';

export const examples = dirname(dirname(fileURLToPath(import.meta.url)));

/** Waits until check returns something true, and returns that. */
export async function until(what, check, timeout = 10_000) {
  for (const end = Date.now() + timeout; ; await sleep(10)) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) throw new Error(`timeout: ${what}`);
  }
}

/** Runs a file of the examples as a process. Its output is in out(). */
export function run(t, file, env = {}) {
  const child = spawn(process.execPath, [join(examples, file)], { env: { ...process.env, ...env } });
  let out = '';
  for (const stream of [child.stdout, child.stderr]) stream.on('data', (chunk) => (out += chunk));
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await once(child, 'exit');
    }
  });
  return { child, out: () => out };
}

/** Starts a fake mesh with nodes, and removes everything after the test. */
export async function cluster(t, nodes = 1) {
  const mesh = new FakeMesh();
  t.after(() => mesh.close());
  for (let i = 1; i <= nodes; i++) await mesh.addNode(`node${i}`);

  const dir = mkdtempSync(join(tmpdir(), 'mesh-examples-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, 'bookings.jsonl');
  let port = 21000 + (process.pid % 250) * 20; // away from the default ports and the demo

  /** Starts an example service that registers with a node. */
  const serve = async (name, node = mesh.nodes[0], env = {}) => {
    const before = mesh.copies.size;
    const service = run(t, `${name}/server.js`, {
      PORT: String(port++), MESH_CONTROL: node.controlURL, BOOKINGS_FILE: file, STEP_DELAY_MS: '0', ...env,
    });
    await until(`${name} joins: ${service.out()}`, () => mesh.copies.size > before);
    return service;
  };
  const get = async (path) => (await fetch(mesh.nodes[0].url + path)).json();
  return { mesh, serve, get, file };
}
