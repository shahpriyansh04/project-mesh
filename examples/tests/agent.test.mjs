// Tests of agent.js against the step API of docs/AGENT_TASKS.md.

import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { Server } from 'node:net';
import { test } from 'node:test';

import { RefusedError, runAgent } from '../trip/agent.js';
import { FakeMesh, isFinal } from './fake-mesh.mjs';
import { until } from './helpers.mjs';

// Runs work as an agent in this process, with a tool that counts its calls.
async function setup(t, work, { copies = 1, limits } = {}) {
  const mesh = new FakeMesh();
  t.after(() => mesh.close());
  const calls = [];
  const tool = createServer((req, res) => {
    let body = '';
    req.on('data', (chunk) => (body += chunk));
    req.on('end', () => {
      calls.push(`${req.method} ${req.url} ${body}`);
      if (req.url === '/fails') res.statusCode = 500;
      res.setHeader('Content-Type', 'application/json; charset=utf-8');
      res.end(JSON.stringify({ call: calls.length }));
    });
  });
  await new Promise((resolve) => tool.listen(0, '127.0.0.1', resolve));
  t.after(() => tool.close());
  for (let i = 0; i < copies; i++) {
    const node = await mesh.addNode(`node${i}`);
    mesh.copies.set(`agent${i}`, { id: `agent${i}`, service: 'agent', node, agent: { enabled: true, ...limits } });
  }
  mesh.copies.set('tool', { id: 'tool', service: 'tool', node: mesh.nodes[0], port: tool.address().port });
  await listenAgent(t, mesh, work);
  return { mesh, calls, finish: (task) => until('the task ends', () => isFinal(task)) };
}

// runAgent registers through the control API, so it needs one that agrees. All
// copies share one server.
async function listenAgent(t, mesh, work) {
  const port = await freePort();
  process.env.PORT = String(port);
  t.mock.method(globalThis, 'fetch', async () => Response.json({ id: 'copy' }));
  t.mock.method(console, 'log', () => {});
  // runAgent runs until the process ends, so the test has to undo it.
  const { listen } = Server.prototype;
  const mock = t.mock.method(Server.prototype, 'listen', function (...args) {
    t.after(() => this.close());
    return listen.apply(this, args);
  });
  await runAgent('agent', port, work);
  mock.mock.restore();
  for (const signal of ['SIGINT', 'SIGTERM']) process.off(signal, process.listeners(signal).at(-1));
  for (const copy of mesh.copies.values()) if (copy.service === 'agent') copy.port = port;
}

async function freePort() {
  const server = createServer();
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

test('steps are numbered, and results come back parsed', async (t) => {
  const { mesh, calls, finish } = await setup(t, async (task) => {
    const value = await task.value('kept', () => ({ a: 1 }));
    const first = await task.call('tool', 'POST', '/a?b=c', { x: 1 });
    const failed = await task.call('tool', 'GET', '/fails');
    return { input: task.input, value, first, failed: failed.status };
  });
  const task = mesh.start('agent', { hello: 'world' });
  await finish(task);
  assert.deepEqual(task.result, {
    input: { hello: 'world' }, value: { a: 1 }, failed: 500,
    first: { status: 200, body: { call: 1 }, replayed: false, omitted: false },
  });
  assert.deepEqual(calls, ['POST /a?b=c {"x":1}', 'GET /fails ']);
  assert.deepEqual(task.steps.map((s) => s.number), [1, 2, 3]);
});

for (const kind of ['unavailable', 'starting', 'break_before', 'break_after', 'break_half']) {
  test(`a step is sent again after ${kind}`, async (t) => {
    const { mesh, calls, finish } = await setup(t, async (task) => {
      await task.call('tool', 'POST', '/one', {});
      return (await task.call('tool', 'POST', '/two', {})).body;
    });
    mesh.faults.push({ step: 1, kind }, { step: 2, kind }, { step: 2, kind });
    const task = mesh.start('agent');
    await finish(task);
    assert.deepEqual(task.result, { call: 2 });
    assert.equal(calls.length, 2);
    assert.equal(mesh.runs.length, 1);
  });
}

test('steps started at once are sent one after another, in order', async (t) => {
  const { mesh, calls, finish } = await setup(t, async (task) => {
    const all = await Promise.all(['/a', '/b', '/c'].map((path) => task.call('tool', 'GET', path)));
    task.value('nobody waits for this', 1);
    return all.map((r) => r.body.call);
  });
  const task = mesh.start('agent');
  await finish(task);
  assert.deepEqual(task.result, [1, 2, 3]);
  assert.deepEqual(calls, ['GET /a ', 'GET /b ', 'GET /c ']);
  assert.equal(task.steps.length, 4);
});

test('a new owner gets the saved results', async (t) => {
  let release;
  const { mesh, calls, finish } = await setup(t, async (task) => {
    const random = await task.value('random', Math.random);
    const { replayed } = await task.call('tool', 'POST', '/book', { random });
    if (task.turn === 1) await new Promise((resolve) => (release = resolve));
    await task.call('tool', 'POST', '/after', {});
    return { random, replayed };
  }, { copies: 2 });
  const task = mesh.start('agent');
  await until('the first owner has two steps', () => release);
  const [{ value }] = task.steps;
  mesh.kill(task.owner);
  mesh.copies.get('tool').node = mesh.nodes[1];
  release(); // the old owner goes on, and must not get anywhere
  await finish(task);
  assert.deepEqual(task.result, { random: value, replayed: true });
  assert.equal(task.turn, 2);
  assert.equal(calls.length, 2);
});

test('approval pauses the run, and the approved step runs once', async (t) => {
  const { mesh, calls, finish } = await setup(t, async (task) => {
    try {
      await task.call('tool', 'POST', '/risky', { n: 1 });
    } catch (err) {
      if (err instanceof RefusedError) return 'refused';
      // The end of a run cannot be swallowed by mistake.
    }
    return 'done';
  });
  mesh.rules.set('risky', { method: 'POST', path: '/tool/risky', approval: 'required' });
  for (const approve of [true, false]) {
    const task = mesh.start('agent');
    await until('the task waits', () => task.state === 'waiting_approval');
    await until('the run has ended', () => mesh.runs.at(-1).answer);
    assert.deepEqual(mesh.runs.at(-1).answer, { paused: true });
    mesh.decide(task, 1, task.steps[0].hash, approve);
    await finish(task);
    assert.equal(task.result, approve ? 'done' : 'refused');
  }
  assert.equal(calls.length, 1);
});

test('an earlier turn ends without a result', async (t) => {
  let release;
  const { mesh, finish } = await setup(t, async (task) => {
    if (task.turn === 1) await new Promise((resolve) => (release = resolve));
    await task.call('tool', 'GET', '/');
    return task.turn;
  });
  const task = mesh.start('agent');
  await until('the first run', () => release);
  task.turn++; // as if the leader had assigned the task to someone else
  task.token = 'other';
  release();
  await until('the first run ends', () => mesh.runs[0].answer);
  assert.deepEqual(mesh.runs[0].answer, { paused: true });
  assert.equal(task.steps.length, 0);
  task.state = 'cancelled';
  await finish(task);
});

test('a wrong token ends the run without a result', async (t) => {
  const { mesh } = await setup(t, (task) => task.call('tool', 'GET', '/'));
  const task = mesh.start('agent');
  task.token = `${task.turn}.other`; // before the agent sends its first step
  await until('the first run ends', () => mesh.runs[0].answer);
  assert.deepEqual(mesh.runs[0].answer, { paused: true });
  mesh.cancel(task);
});

test('a service that stays unknown fails the task after a minute', async (t) => {
  const { mesh, finish } = await setup(t, async (task) => {
    // An agent that catches this error must not go on: a later run could then
    // take other steps.
    await task.call('nobody', 'GET', '/').catch(() => {});
    return 'went on';
  });
  let later = 0;
  const now = Date.now;
  t.mock.method(Date, 'now', () => now() + later);
  const logged = () => console.log.mock.calls.filter((c) => /not registered, waiting/.test(c.arguments[0])).length;
  const task = mesh.start('agent');
  await until('the agent waits', logged);
  later = 59_000;
  await new Promise((resolve) => setTimeout(resolve, 700)); // at least two more attempts
  assert.equal(task.state, 'running');
  assert.equal(logged(), 1);
  later = 60_000;
  await finish(task);
  assert.equal(task.state, 'failed');
  assert.equal(task.reason, 'step 1: GET nobody/: the service nobody is not registered');
});

test('a step that differs from the saved one ends the run', async (t) => {
  const { mesh, finish } = await setup(t, async (task) => {
    await task.call('tool', 'GET', `/${task.turn}`);
    throw new Error('never reached in turn 2');
  });
  const task = mesh.start('agent');
  await until('the first run ends', () => mesh.runs[0].answer);
  task.state = 'queued';
  task.owner = null;
  mesh.faults.push({ step: 1, kind: 'unavailable' });
  mesh.nextTurn(task);
  await finish(task);
  assert.equal(task.reason, 'step mismatch');
});

test('a cancelled task stops the run at once', async (t) => {
  let runs = 0;
  const { mesh, calls } = await setup(t, async (task) => {
    runs++;
    for (;;) await task.call('tool', 'GET', '/');
  }, { limits: { max_steps: 1000 } });
  const task = mesh.start('agent');
  await until('some steps', () => calls.length > 3);
  mesh.cancel(task);
  await until('the connection is closed', () => mesh.runs[0].broken);
  const { length } = task.steps;
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.ok(task.steps.length <= length);
  assert.equal(runs, 1);
});

test('mistakes of the agent fail the task with a clear reason', async (t) => {
  const { mesh, finish } = await setup(t, async (task) => {
    if (task.input === 'throws') throw new Error('my own bug');
    return task.call('tool', 'GET', 'no-slash');
  });
  for (const [input, reason] of [
    ['throws', /my own bug/], ['path', /bad_request/],
  ]) {
    const task = mesh.start('agent', input);
    await finish(task);
    assert.equal(task.state, 'failed');
    assert.match(task.reason, reason);
  }
});
