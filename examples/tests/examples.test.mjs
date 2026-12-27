// Runs the example services as processes against the fake mesh.

import assert from 'node:assert/strict';
import { once } from 'node:events';
import { appendFileSync, existsSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';

import { isFinal } from './fake-mesh.mjs';
import { cluster, examples, run, until } from './helpers.mjs';

const services = readdirSync(examples).filter((name) => existsSync(join(examples, name, 'server.js')));

test('shared files are identical, and say so when they are started', async (t) => {
  assert.equal(services.length, 9);
  for (const part of ['join.js', 'agent.js']) {
    const users = services.filter((name) => existsSync(join(examples, name, part)));
    assert.equal(users.length, part === 'join.js' ? 9 : 3);
    const texts = users.map((name) => readFileSync(join(examples, name, part), 'utf8'));
    assert.equal(new Set(texts).size, 1, `${part} differs`);
    for (const name of users) {
      const { child, out } = run(t, join(name, part));
      const [code] = await once(child, 'close');
      assert.equal(code, 1);
      assert.match(out(), new RegExp(`^${part} is only a part .*node .*${name}/server.js\n$`));
    }
  }
});

const tripState = (task, state) => until(`the trip is ${state}`, () => task.state === state);
const approve = (mesh, task, yes = true) => mesh.decide(task, 5, task.steps[4].hash, yes);

async function tripCluster(t, nodes, env) {
  const c = await cluster(t, nodes);
  for (const name of ['flights', 'bookings', 'model']) await c.serve(name);
  c.trips = [];
  for (const node of nodes === 1 ? c.mesh.nodes : c.mesh.nodes.slice(1)) c.trips.push(await c.serve('trip', node, env));
  return c;
}

test('trip books the cheapest flight after approval', async (t) => {
  const { mesh, get, trips } = await tripCluster(t, 1);
  assert.deepEqual([...mesh.rules.keys()].sort(), ['POST /bookings', 'POST /model/*']);
  const task = mesh.start('trip', { from: 'Rome', to: 'Oslo', passenger: 'Grace', date: '2027-03-01' });
  await tripState(task, 'waiting_approval');
  assert.equal((await get('/bookings/')).count, 0);
  approve(mesh, task);
  await until('the trip ends', () => isFinal(task));
  assert.equal(task.state, 'completed', task.reason);
  const { count, repeats, bookings } = await get('/bookings/');
  assert.deepEqual([count, repeats], [1, 0]);
  assert.deepEqual(task.result.booking, bookings[0]);
  const offers = JSON.parse(task.steps[2].response.body).flights.map((f) => f.price);
  assert.equal(bookings[0].price, Math.min(...offers));
  assert.match(task.result.summary, /Booked MX\d+ from Rome to Oslo on 2027-03-01 for Grace/);
  assert.match(trips[0].out(), /turn 2\] step 3: GET flights\/ -> 200 \(replayed\)/);
});

test('trip accepts a refusal', async (t) => {
  const { mesh, get } = await tripCluster(t, 1);
  const task = mesh.start('trip');
  await tripState(task, 'waiting_approval');
  approve(mesh, task, false);
  await tripState(task, 'completed');
  assert.deepEqual(task.result, { summary: 'Nothing was booked: a person refused this booking.', booking: null });
  assert.equal((await get('/bookings/')).count, 0);
});

// The node dies at every point of the booking. There is always one booking, and
// the request reaches the tool once.
for (const kind of ['die_before_call', 'die_after_call']) {
  test(`one booking although the node dies ${kind.slice(4).replace("_", " its ")}`, async (t) => {
    const { mesh, get } = await tripCluster(t, 3);
    const task = mesh.start('trip');
    await tripState(task, 'waiting_approval');
    mesh.faults.push({ step: 5, kind });
    approve(mesh, task);
    await tripState(task, 'completed');
    assert.equal(mesh.nodes.filter((n) => !n.alive).length, 1);
    assert.equal(task.turn, 3);
    const { count, repeats } = await get('/bookings/');
    assert.deepEqual([count, repeats], [1, 0]);
  });
}

test('a lost search for flights is repeated without a rule', async (t) => {
  const { mesh } = await tripCluster(t, 3);
  mesh.faults.push({ step: 3, kind: 'die_after_call' });
  const task = mesh.start('trip');
  await tripState(task, 'waiting_approval');
  assert.equal(mesh.sent.filter((s) => s.startsWith('GET /flights')).length, 2);
});

test('trip waits for a tool that is restarted', async (t) => {
  const { mesh, get, serve, trips } = await tripCluster(t, 1);
  const task = mesh.start('trip');
  await tripState(task, 'waiting_approval');
  const old = [...mesh.copies.values()].find((c) => c.service === 'flights');
  mesh.copies.delete(old.id);
  const second = mesh.start('trip');
  await until('trip waits', () => /the service flights is not registered, waiting/.test(trips[0].out()));
  assert.equal(second.state, 'running');
  await serve('flights');
  await tripState(second, 'waiting_approval');
  approve(mesh, second);
  await tripState(second, 'completed');
  assert.equal((await get('/bookings/')).count, 1);
  assert.equal(trips[0].out().match(/not registered/g).length, 1);
});

test('trip moves to another node between two steps', async (t) => {
  const { mesh, get, trips } = await tripCluster(t, 3, { STEP_DELAY_MS: '300' });
  const task = mesh.start('trip');
  await until('the flights are known', () => task.steps[2]?.state === 'done');
  const dead = task.owner;
  mesh.kill(dead);
  await tripState(task, 'waiting_approval');
  assert.notEqual(task.owner, dead);
  assert.equal(mesh.sent.filter((s) => s.startsWith('GET /flights')).length, 1);
  const old = trips[mesh.nodes.indexOf(dead) - 1];
  await until('the old run ends', () => /ends: the mesh closed the connection/.test(old.out()));

  // The dead node does not take part any more, so the same copy goes on.
  approve(mesh, task);
  await tripState(task, 'completed');
  assert.equal((await get('/bookings/')).count, 1);
});

test('trip uses another model server by its environment', async (t) => {
  const { mesh, serve } = await cluster(t);
  await serve('flights');
  await serve('bookings');
  await serve('model');
  const model = [...mesh.copies.values()].find((c) => c.service === 'model');
  mesh.copies.delete(model.id);
  mesh.copies.set('ollama', { ...model, id: 'ollama', service: 'ollama' });
  await serve('trip', undefined, { MODEL_SERVICE: 'ollama', MODEL_NAME: 'qwen3' });
  const task = mesh.start('trip');
  await tripState(task, 'waiting_approval');
  assert.equal(task.steps[1].request.service, 'ollama');
  assert.equal(JSON.parse(task.steps[1].request.body).model, 'qwen3');
});

const greet = { name: 'greet', description: 'Greets.', call: 'GET /hello/', input: { name: 'Whom to greet' } };
const saveNote = { name: 'save_note', description: 'Saves a note.', call: 'POST /notes/', input: { text: 'The note' } };

test('assistant reaches a goal with the tools of the task', async (t) => {
  const { mesh, serve, get } = await cluster(t);
  for (const name of ['hello', 'notes', 'model', 'assistant']) await serve(name);
  const task = mesh.start('assistant', { goal: 'Plan & ship', tools: [greet, saveNote] });
  await until('the task ends', () => isFinal(task));
  assert.equal(task.state, 'completed', task.reason);
  assert.deepEqual(task.steps.map((s) => s.request.service), ['model', 'hello', 'model', 'notes', 'model']);
  assert.deepEqual(task.result, { answer: 'Done. Tools used: greet, save_note.' });
  assert.match(task.steps[1].response.body, /Hello, Plan & ship!/);
  assert.deepEqual((await get('/notes/')).notes, [{ text: 'Plan & ship' }]);

  for (const input of [{}, { goal: 'x', tools: [{ name: 'a', call: 'hello' }] }]) {
    const bad = mesh.start('assistant', input);
    await until('the bad task ends', () => isFinal(bad));
    assert.deepEqual([bad.state, bad.steps.length], ['failed', 0]);
  }
});

test('assistant accepts that a person refuses a tool', async (t) => {
  const { mesh, serve, get } = await cluster(t);
  for (const name of ['notes', 'model', 'assistant']) await serve(name);
  mesh.rules.set('POST /notes', { method: 'POST', path: '/notes', approval: 'required' });
  const task = mesh.start('assistant', { goal: 'x', tools: [saveNote] });
  await until('the note waits', () => task.state === 'waiting_approval');
  mesh.decide(task, 2, task.steps[1].hash, false);
  await until('the task ends', () => isFinal(task));
  assert.equal(task.state, 'completed', task.reason);
  assert.match(task.steps[2].request.body, /a person refused this call/);
  assert.deepEqual((await get('/notes/')).notes, []);
});

test('loop is stopped at its step limit', async (t) => {
  const { mesh, serve } = await cluster(t);
  await serve('model');
  const loop = await serve('loop');
  const task = mesh.start('loop');
  await until('the loop ends', () => isFinal(task));
  assert.deepEqual([task.state, task.reason, task.steps.length], ['failed', 'step limit', 10]);
  await until('the run ends', () => /ends: /.test(loop.out()));
});

test('copies of bookings agree, also after a restart', async (t) => {
  const { mesh, serve, file } = await cluster(t);
  const first = await serve('bookings');
  await serve('bookings');
  const [a, b] = [...mesh.copies.values()].map((c) => `http://127.0.0.1:${c.port}`);
  const book = (url, key, flight = 'MX1') => fetch(`${url}/`, {
    method: 'POST', headers: { 'Idempotency-Key': key }, body: JSON.stringify({ flight, passenger: 'Ada' }),
  });
  const read = async (url) => (await fetch(url)).json();

  assert.deepEqual(await read(`${a}/status?key=k%201`), { outcome: 'not_done' });
  const answers = await Promise.all(Array.from({ length: 20 }, (_, i) => book(i % 2 ? a : b, 'k 1').then((r) => r.json())));
  assert.equal(new Set(answers.map((x) => x.id)).size, 1);
  assert.equal((await book(a, 'k 1', 'MX2')).status, 422);

  appendFileSync(file, '\n{"key":"unfini'); // a process died while it wrote
  assert.equal((await book(b, 'k2')).status, 201);
  first.child.kill('SIGINT');
  assert.equal((await once(first.child, 'exit'))[0], 0);
  assert.equal(mesh.copies.size, 1);
  await serve('bookings');
  for (const { port } of mesh.copies.values()) {
    const { count, bookings } = await read(`http://127.0.0.1:${port}/`);
    assert.equal(count, 2);
    assert.equal(bookings[0].id, answers[0].id);
  }
  assert.deepEqual(await read(`${b}/status?key=k%201`), {
    outcome: 'completed',
    response: { status_code: 201, content_type: 'application/json', body: answers[0] },
  });
});
