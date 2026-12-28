// Stress test for a mesh on two or more machines, in one file.
//
//   node stress.mjs          on every other machine
//   node stress.mjs start    on one machine, which leads the test
//
// It starts its own services, sends load, has you cut a machine off, and then
// checks that nothing was lost or done twice. Ctrl-C removes what it added.
// Needs Node.js 20 and a running mesh node. No packages.

import { spawn } from 'node:child_process';
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { Agent, createServer, request } from 'node:http';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const PROXY = process.env.MESH_PROXY ?? 'http://127.0.0.1:8080';
const CONTROL = process.env.MESH_CONTROL ?? 'http://127.0.0.1:8081';
const lead = process.argv[2] === 'start';
const withoutCut = process.argv.includes('--no-cut');

const ECHO = 'stress-echo';
const LEDGER = 'stress-ledger';
const AGENT = 'stress-agent';
const BOX = 'stress-box-'; // plus the name of the node: reaches one machine
const RULE = {
  method: 'POST',
  path: `/${LEDGER}/*`,
  idempotency_key: 'required',
  check: { method: 'GET', target: `/${LEDGER}/status?key={key}` },
};
const AGENT_STEPS = 8;
const STEP_PAUSE_MS = 1200;
const CALL_TIMEOUT_MS = 40_000;
const RUN = `${Date.now().toString(36)}`;

// ---------------------------------------------------------------- calls

const pool = new Agent({ keepAlive: true, maxSockets: 512 });

/** Sends a request and returns { status, headers, body, ms }. status 0 means no answer. */
function call(method, url, { body, headers = {}, signal, timeout = CALL_TIMEOUT_MS } = {}) {
  const started = performance.now();
  return new Promise((resolve) => {
    const done = (status, res, text) => {
      let parsed = text;
      try {
        parsed = JSON.parse(text);
      } catch {
        // Not JSON: keep the text.
      }
      resolve({ status, headers: res?.headers ?? {}, body: parsed, ms: performance.now() - started });
    };
    const text = body === undefined ? undefined : JSON.stringify(body);
    const all = text === undefined ? headers : { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(text), ...headers };
    const req = request(url, { method, headers: all, agent: pool, signal, timeout }, (res) => {
      const chunks = [];
      res.on('data', (chunk) => chunks.push(chunk));
      res.on('end', () => done(res.statusCode, res, Buffer.concat(chunks).toString()));
      res.on('error', (err) => done(0, null, err.message));
    });
    req.on('timeout', () => req.destroy(new Error('timeout')));
    req.on('error', (err) => done(0, null, err.code ?? err.message));
    req.end(text);
  });
}

/** Calls the control API and throws if it does not answer with success. */
async function node(method, path, body) {
  const res = await call(method, CONTROL + path, { body, timeout: 15_000 });
  if (res.status >= 200 && res.status < 300) return res.body;
  throw new Error(`${method} ${path}: ${res.status || 'no answer'} ${JSON.stringify(res.body)}`);
}

const say = (text = '') => console.log(text);
const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;
const sum = (list) => list.reduce((a, b) => a + b, 0);

/** Waits until check returns something true, or returns undefined after ms. */
async function until(check, ms, every = 250) {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(every)) {
    const value = await Promise.resolve(check()).catch(() => undefined);
    if (value) return value;
  }
  return undefined;
}

// ------------------------------------------------------------- services

let me; // this node: { id, name, peer_addr, ... }
let answered = 0;
let refusedAlone = 0;
/** What this machine has done: path of the job to { key, times, result }. */
const jobs = new Map();

const routes = [
  ['GET', '/health', () => [200, { status: 'ok' }]],
  ['GET', '/', () => [200, { machine: me.name, answered: ++answered }]],

  // Does a job. It does not notice repeats: preventing them is up to the mesh.
  ['POST', /^\/job\//, (req, url, body) => {
    const job = jobs.get(url.pathname) ?? { key: req.headers['idempotency-key'], times: 0 };
    job.times++;
    job.result = { job: url.pathname, machine: me.name, times: job.times };
    jobs.set(url.pathname, job);
    // The work is done, but the answer gets lost.
    return body?.lose_answer ? null : [201, job.result];
  }],

  // The check hook: tells the mesh what became of a job. A copy that does not
  // know asks the others. If nobody knows, a machine may be out of reach.
  ['GET', '/status', async (_req, url) => {
    const key = url.searchParams.get('key');
    const known = findByKey(key) ?? (await askOthers(`/known?key=${encodeURIComponent(key)}`)).find((x) => x?.result)?.result;
    if (!known) return [200, { outcome: 'unsure' }];
    return [200, { outcome: 'completed', response: { status_code: 201, content_type: 'application/json', body: known } }];
  }],
  ['GET', '/known', (_req, url) => [200, { result: findByKey(url.searchParams.get('key')) ?? null }]],
  ['GET', '/report', () => [200, { machine: me.name, refused_alone: refusedAlone, jobs: [...jobs].map(([path, { times, result }]) => [path, times, result]) }]],
  // Sends a request through the node of this machine.
  ['POST', '/repeat', async (_req, _url, { path, key, body }) => {
    const res = await sendJob(path, key, body);
    return [200, { status: res.status, replayed: isReplay(res), body: res.body }];
  }],
  ['POST', '/run', runTask],
];

const findByKey = (key) => [...jobs.values()].find((job) => job.key === key)?.result;
const isReplay = (res) => res.headers['mesh-idempotent-replay'] === 'true';
const sendJob = (path, key, body) => call('POST', `${PROXY}/${LEDGER}${path}`, { body, headers: { 'Idempotency-Key': key } });

/** Asks every other machine of the test. One that is out of reach answers undefined. */
async function askOthers(path) {
  const { services } = await node('GET', '/api/v1/services');
  const others = services.filter((s) => s.name.startsWith(BOX) && s.name !== BOX + me.name);
  return Promise.all(others.map(async (s) => {
    const res = await call('GET', `${PROXY}/${s.name}${path}`, { timeout: 4000 });
    return res.status === 200 ? res.body : undefined;
  }));
}

function startServer() {
  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url, 'http://localhost');
      const route = routes.find(([method, path]) => method === req.method && (path instanceof RegExp ? path.test(url.pathname) : path === url.pathname));
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : undefined;
      const answer = route ? await route[2](req, url, body, res) : [404, { error: 'not found' }];
      if (!answer) return void res.destroy();
      res.writeHead(answer[0], { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(answer[1]));
    } catch (err) {
      if (!res.headersSent) res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: err.message }));
    }
  });
  server.keepAliveTimeout = 60_000;
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve(server.address().port));
  });
}

// An agent without a model: its steps are a read and a job in turn. After a
// takeover it runs from the start again, and the mesh returns finished steps.
async function runTask(_req, _url, run, res) {
  const closed = new AbortController();
  res.on('close', () => closed.abort());
  let last = null;
  for (let n = 1; n <= AGENT_STEPS; n++) {
    const step = n % 2
      ? { call: { service: ECHO, method: 'GET', path: '/' } }
      : { call: { service: LEDGER, method: 'POST', path: `/job/${run.task_id}-${n}`, body: '{}' } };
    for (let delay = 200; ; delay = Math.min(delay * 2, 3000)) {
      if (closed.signal.aborted) return [200, { paused: true }];
      const { status, headers, body } = await call('POST', `${run.steps_url}/${n}`, {
        body: step, headers: { Authorization: `Bearer ${run.token}` }, signal: closed.signal, timeout: 15 * 60_000,
      });
      if (status === 200) {
        last = body.response?.body ?? null;
        if (!body.replayed) await sleep(STEP_PAUSE_MS);
        break;
      }
      // Paused, stopped or taken over. The mesh knows how it goes on.
      if (status === 409 || status === 401) return [200, { paused: true }];
      if (status !== 0 && status < 500 && headers['mesh-error'] !== 'unknown_service') {
        return [200, { error: `step ${n}: ${status} ${JSON.stringify(body)}` }];
      }
      await sleep(delay);
    }
  }
  return [200, { result: { last } }];
}

// ---------------------------------------------------- joining and leaving

const copies = [];
let helper; // the extra node that this program started: { id }
const here = dirname(fileURLToPath(import.meta.url));
const helperDir = join(process.cwd(), 'stress-helper');

async function joinMesh() {
  await until(async () => {
    const list = (await node('GET', '/api/v1/nodes')).nodes;
    return (me = list.find((n) => n.self));
  }, 5000);
  if (!me) throw new Error(`no mesh node answers at ${CONTROL}. Start it first with ./mesh`);
  await removeLeftovers();
  const port = await startServer();
  await node('PUT', '/api/v1/rules', RULE);
  for (const service of [ECHO, LEDGER, AGENT, BOX + me.name]) {
    const extra = service === AGENT ? { agent: { enabled: true, max_steps: AGENT_STEPS + 2 } } : {};
    copies.push((await node('POST', '/api/v1/services', { service, port, ...extra })).id);
  }
  say(`Services of the test run on ${me.name}.`);
}

/** Removes copies that an earlier run on this machine left behind. */
async function removeLeftovers() {
  const { services } = await node('GET', '/api/v1/services');
  const old = services.filter((s) => s.name.startsWith('stress-')).flatMap((s) => s.copies).filter((c) => c.node_id === me.id);
  for (const copy of old) await node('DELETE', `/api/v1/copies?id=${encodeURIComponent(copy.id)}`);
}

let leaving = false;
async function leave() {
  if (leaving) process.exit(1); // a second Ctrl-C
  leaving = true;
  say('\nCleaning up. Press Ctrl-C again to quit at once.');
  for (const id of copies) await node('DELETE', `/api/v1/copies?id=${encodeURIComponent(id)}`).catch((err) => say(err.message));
  if (lead) {
    await node('DELETE', `/api/v1/rules?id=${encodeURIComponent(`${RULE.method} ${RULE.path}`)}`).catch((err) => say(err.message));
    await removeHelper().catch((err) => say(`The extra node keeps running, because it cannot leave now: ${err.message}\nRemove ${helper.name} in the dashboard later, then stop process ${helper.pid}.`));
  }
  process.exit(0);
}

/** Two nodes cannot lose one. A third on this machine lets the other machine fail. */
async function addHelper() {
  const program = [process.cwd(), here].map((dir) => join(dir, 'mesh')).find(existsSync);
  if (!program) throw new Error('only two nodes, and no ./mesh here to start a third one. Run this in the folder of mesh');
  if (existsSync(helperDir)) throw new Error(`${helperDir} is left from an earlier run. Remove its node in the dashboard, then delete the folder`);
  const host = me.peer_addr.slice(0, me.peer_addr.lastIndexOf(':'));
  const name = `${me.name}-helper`.slice(-63);
  mkdirSync(helperDir);
  const config = join(helperDir, 'mesh.yaml');
  writeFileSync(config, `node: {name: ${name}, data_dir: ${JSON.stringify(join(helperDir, 'data'))}, advertise: ${JSON.stringify(host)}}
listen: {proxy: "127.0.0.1:18082", control: "127.0.0.1:18092", peer: "0.0.0.0:17453", gossip: "0.0.0.0:17956"}
`);
  const { token, server } = await node('POST', '/api/v1/join-tokens', {});
  const log = openSync(join(helperDir, 'mesh.log'), 'a');
  const child = spawn(program, ['join', '--server', server, '--token', token, '--config', config], { detached: true, stdio: ['ignore', log, log] });
  closeSync(log);
  child.unref();
  helper = { name, pid: child.pid };
  const joined = await until(async () => (await node('GET', '/api/v1/nodes')).nodes.find((n) => n.name === name && n.liveness === 'alive'), 30_000);
  if (joined) helper.id = joined.id;
  const voting = joined && (await until(async () => (await node('GET', '/api/v1/status')).voters >= 3, 30_000));
  if (!voting) throw new Error(`the extra node did not join:\n${readFileSync(join(helperDir, 'mesh.log'), 'utf8').slice(-800)}`);
}

async function removeHelper() {
  if (!helper) return;
  if (helper.id) await node('DELETE', `/api/v1/nodes/${helper.id}`);
  try {
    process.kill(helper.pid);
  } catch {
    // It has ended by itself after the removal.
  }
  await sleep(1000);
  rmSync(helperDir, { recursive: true, force: true });
}

// ----------------------------------------------------------------- load

/** Sends reads from many clients at once and returns the figures. */
async function readsAtOnce(clients, ms) {
  const times = [];
  const machines = {};
  let failed = 0;
  const end = Date.now() + ms;
  await Promise.all(Array.from({ length: clients }, async () => {
    while (Date.now() < end) {
      const res = await call('GET', `${PROXY}/${ECHO}/`);
      if (res.status !== 200) failed++;
      else {
        times.push(res.ms);
        machines[res.body.machine] = (machines[res.body.machine] ?? 0) + 1;
      }
    }
  }));
  times.sort((a, b) => a - b);
  const at = (share) => (times[Math.floor(times.length * share)] ?? NaN).toFixed(1);
  return { clients, perSecond: Math.round(times.length / (ms / 1000)), p50: at(0.5), p95: at(0.95), failed, machines };
}

/** Jobs that this machine has asked for: path to { key, body }. */
const asked = new Map();
const seen = { replayed: 0, unclear: 0, refused: 0 };

/** Asks for one job three times: twice from here, once from another machine. */
async function job(others) {
  const path = `/job/${RUN}-${asked.size + 1}`;
  const key = `stress-${RUN}-${asked.size + 1}`;
  const body = { lose_answer: Math.random() < 0.03 };
  asked.set(path, { key, body });
  const count = (status, replayed, code) => {
    if (replayed) seen.replayed++;
    if (code === 'outcome_unknown') seen.unclear++;
    if (code === 'no_quorum' || code === 'no_healthy_copy') seen.refused++;
  };
  const [first, second] = await Promise.all([sendJob(path, key, body), sleep(5).then(() => sendJob(path, key, body))]);
  for (const res of [first, second]) count(res.status, isReplay(res), res.headers['mesh-error']);
  const other = others[asked.size % others.length];
  if (!other) return;
  const { status, body: far } = await call('POST', `${PROXY}/${other}/repeat`, { body: { path, key, body }, timeout: 15_000 });
  if (status === 200) count(far.status, far.replayed, far.body?.error?.code);
}

const newTask = () => node('POST', '/api/v1/tasks', { agent: AGENT, input: null, key: `stress-${RUN}-${Math.random()}` });
const ENDED = ['completed', 'failed', 'cancelled'];
async function getTasks(ids) {
  const all = (await node('GET', '/api/v1/tasks?limit=1000')).tasks;
  return all.filter((t) => ids.has(t.id));
}

// ----------------------------------------------------------------- test

const report = [];
const note = (text) => {
  say(text);
  report.push(text);
};
let failures = 0;
const check = (good, text) => {
  if (!good) failures++;
  note(`  ${good ? 'PASS' : 'FAIL'}  ${text}`);
};
const phase = (number, title, look) => {
  note(`\n${number}. ${title}`);
  if (look) say(`   Dashboard: ${look}`);
};

async function test() {
  say('Waiting for the other machine. Run there: node stress.mjs');
  const otherBoxes = async () => {
    const { services } = await node('GET', '/api/v1/services');
    const names = services.filter((x) => x.name !== BOX + me.name && x.name.startsWith(BOX) && x.copies.some((c) => c.routable)).map((x) => x.name);
    return names.length > 0 && names; // an empty list would count as found
  };
  const others = await until(otherBoxes, 60 * 60_000, 1000);
  say(`Found ${others.map((n) => n.slice(BOX.length)).join(', ')}.`);
  if ((await node('GET', '/api/v1/status')).voters < 3) {
    say('Only two nodes: starting a third one on this machine, so that the other machine can fail.');
    await addHelper();
  }
  const { nodes } = await node('GET', '/api/v1/nodes');
  const down = nodes.filter((n) => n.liveness !== 'alive').map((n) => n.name);
  if (down.length) throw new Error(`these machines are down: ${down.join(', ')}. Start or remove them first`);
  await until(async () => (await call('GET', `${PROXY}/${ECHO}/`)).status === 200, 10_000);
  await sleep(2000);
  note(`Project Mesh stress test, ${new Date().toISOString()}\nMachines: ${nodes.map((n) => n.name).join(', ')}`);

  phase(1, 'Many reads at once, spread over the machines', 'Map. The lines between the machines get thicker.');
  for (const clients of [4, 16, 64]) {
    const r = await readsAtOnce(clients, 8000);
    note(`   ${String(r.clients).padStart(3)} clients: ${r.perSecond} requests/s, half within ${r.p50} ms, 95% within ${r.p95} ms, ${r.failed} failed (${Object.entries(r.machines).map(([m, n]) => `${m} ${n}`).join(', ')})`);
    if (clients === 16) {
      check(r.failed === 0, 'no read failed');
      check(Object.keys(r.machines).length > 1, 'more than one machine answered');
    }
  }

  phase(2, 'Jobs that must run once, each asked for three times', 'Map. "Repeats answered without running again" goes up.');
  const stop = Date.now() + 20_000;
  await Promise.all(Array.from({ length: 12 }, async () => {
    while (Date.now() < stop) {
      await job(others);
      await sleep(100); // each job stays saved for a day, so not too many
    }
  }));
  note(`   ${asked.size} jobs, ${seen.replayed} repeats got the saved answer, ${seen.unclear} answers said that the outcome is not known yet`);

  phase(3, 'Twelve agents at once', `Tasks. Each has ${AGENT_STEPS} steps.`);
  const tasks = new Set();
  for (let i = 0; i < 12; i++) tasks.add((await newTask()).id);
  const began = Date.now();
  const allEnded = async () => (await getTasks(tasks)).every((t) => ENDED.includes(t.state));
  await until(allEnded, 120_000, 500);
  const states = await getTasks(tasks);
  check(states.length === 12 && states.every((t) => t.state === 'completed'), `${states.filter((t) => t.state === 'completed').length} of 12 agents finished in ${seconds(Date.now() - began)}`);

  if (!withoutCut) await cut(others, tasks);
  await verify(tasks, others);
}

async function cut(others, tasks) {
  const machine = others[0].slice(BOX.length);
  phase(4, `Cutting ${machine} off while everything runs`, 'Map, then Tasks. Watch its machine turn red and its agents move.');
  let running = true;
  const reads = { good: 0, bad: 0, slowest: 0, longestGap: 0, last: performance.now() };
  const every = (ms, work) => (async () => {
    const open = new Set();
    while (running) {
      const one = work().catch(() => {}).finally(() => open.delete(one));
      open.add(one);
      await sleep(ms);
    }
    await Promise.all(open);
  })();
  const load = [
    every(20, async () => {
      const res = await call('GET', `${PROXY}/${ECHO}/`);
      if (res.status !== 200) return void reads.bad++;
      reads.good++;
      reads.slowest = Math.max(reads.slowest, res.ms);
      reads.longestGap = Math.max(reads.longestGap, performance.now() - reads.last);
      reads.last = performance.now();
    }),
    every(150, () => job(others)),
  ];
  // Six agents at any time, so that some run on the machine when it goes.
  let feeding = true;
  const feed = (async () => {
    while (feeding) {
      const open = (await getTasks(tasks).catch(() => [])).filter((t) => !ENDED.includes(t.state));
      if (open.length < 6) await newTask().then((t) => tasks.add(t.id)).catch(() => {});
      await sleep(400);
    }
  })();
  const nodeState = async () => (await node('GET', '/api/v1/nodes')).nodes.find((n) => n.name === machine);
  await sleep(5000);
  say(`\n\x07   >>> TURN OFF WI-FI ON ${machine} NOW <<<   (waiting up to 10 minutes)`);
  const gone = await until(async () => (await nodeState())?.liveness !== 'alive', 10 * 60_000, 100);
  if (gone) {
    const cutAt = Date.now();
    feeding = false;
    const moving = (await getTasks(tasks)).filter((t) => t.state === 'running' && t.owner_name === machine);
    say(`   ${machine} does not answer any more. ${moving.length} agents ran there. Leave Wi-Fi off.`);
    const ids = new Set(moving.map((t) => t.id));
    const moved = moving.length && (await until(async () => (await getTasks(ids)).every((t) => t.owner_name !== machine || t.state !== 'running'), 60_000, 200));
    const took = Date.now() - cutAt;
    if (moving.length) check(moved, `${moving.length} agents left ${machine}${moved ? ` ${seconds(took)} after the mesh noticed` : ' too late'}`);
    else note('   No agent ran there at that moment.');
    await sleep(Math.max(0, 25_000 - took));
    say(`\n\x07   >>> TURN WI-FI ON AGAIN ON ${machine} <<<`);
    const back = await until(async () => (await nodeState())?.liveness === 'alive', 10 * 60_000, 200);
    check(back, `${machine} came back by itself`);
    await until(async () => (await call('GET', `${PROXY}/${others[0]}/health`, { timeout: 3000 })).status === 200, 60_000);
    await sleep(3000);
  } else check(false, `${machine} was not cut off within 10 minutes`);
  running = false;
  feeding = false;
  await Promise.all([...load, feed]);
  const total = reads.good + reads.bad;
  note(`   Reads: ${reads.good} of ${total} answered, ${reads.bad} failed. The slowest took ${seconds(reads.slowest)}, the longest pause between answers was ${seconds(reads.longestGap)}`);
  check(reads.longestGap < 5000, 'reads went on within 5 s');
  note(`   Jobs: ${seen.refused} requests were refused before they ran, ${seen.unclear} answers were unclear at first`);
}

/** Counts what every machine did. Returns path to { times, result }. */
async function countJobs(others) {
  const reports = [{ jobs: [...jobs].map(([path, { times, result }]) => [path, times, result]) }];
  for (const name of others) {
    const res = await until(async () => {
      const r = await call('GET', `${PROXY}/${name}/report`);
      return r.status === 200 && r.body;
    }, 60_000, 1000);
    if (!res) throw new Error(`${name} does not report`);
    reports.push(res);
  }
  const all = new Map();
  for (const [path, times, result] of reports.flatMap((r) => r.jobs)) {
    all.set(path, { times: times + (all.get(path)?.times ?? 0), result });
  }
  return { all, refusedAlone: sum(reports.map((r) => r.refused_alone ?? 0)) };
}

/** Does what an operator would do: looks up what happened and tells the mesh. */
async function settle(others) {
  const { open } = await node('GET', '/api/v1/idempotency');
  const ours = open.filter((r) => r.state === 'unknown' && !r.retry_allowed && r.path.includes('/job/'));
  if (ours.length === 0) return 0;
  const { all } = await countJobs(others);
  let settled = 0;
  for (const r of ours) {
    const done = all.get(r.path.slice(r.path.indexOf('/job/')));
    const answer = done
      ? { outcome: 'completed', response: { status_code: 201, content_type: 'application/json', body: done.result } }
      : { outcome: 'not_done' };
    // It fails if the check hook was faster, which is fine.
    settled += await node('POST', '/api/v1/idempotency/resolve', { attempt_id: r.attempt_id, ...answer }).then(() => 1, () => 0);
  }
  return settled;
}

async function verify(tasks, others) {
  phase(5, 'Checking every job on every machine', 'Overview. It should say again that all is well.');
  await sleep(20_000); // the check hooks of the mesh settle what they can
  let settled = await settle(others);
  await until(async () => {
    const left = (await getTasks(tasks)).filter((t) => !ENDED.includes(t.state));
    if (left.some((t) => t.state === 'waiting_outcome')) settled += await settle(others);
    return left.length === 0;
  }, 120_000, 1000);
  if (settled) note(`   ${settled} outcomes stayed unclear, so the test looked them up like a person would`);

  // Asking again must give the answer of the one run, or run a job that never ran.
  let unanswered = 0;
  const list = [...asked];
  await Promise.all(Array.from({ length: 16 }, async () => {
    for (let next; (next = list.pop()); ) {
      const [path, { key, body }] = next;
      const ok = await until(async () => [200, 201].includes((await sendJob(path, key, body)).status), 40_000, 500);
      if (!ok) unanswered++;
    }
  }));
  const { all, refusedAlone: alone } = await countJobs(others);
  const twice = [...all.values()].filter((j) => j.times > 1).length;
  const missing = [...asked.keys()].filter((path) => !all.has(path)).length;
  const ended = await getTasks(tasks);
  const completed = ended.filter((t) => t.state === 'completed').length;
  check(twice === 0, `${twice} of ${all.size} jobs ran twice`);
  check(missing === 0 && unanswered === 0, `${missing} jobs were lost, ${unanswered} have no answer`);
  check(ended.length === tasks.size && completed === tasks.size, `${completed} of ${tasks.size} agents finished`);
  for (const t of ended.filter((x) => x.state !== 'completed').slice(0, 5)) note(`        ${t.id.slice(0, 8)}: ${t.state} ${t.reason ?? ''}`);
  if (!withoutCut) check(alone > 0, `the machine that was cut off refused to run jobs alone (${alone} times)`);
  note(failures ? `\n${failures} checks FAILED.` : '\nAll checks passed.');
  writeFileSync('stress-report.txt', `${report.join('\n')}\n`);
  say(`Saved as ${join(process.cwd(), 'stress-report.txt')}. Report that file, and what you saw in the dashboard.`);
  say('The services keep running, so that you can look around. Press Ctrl-C on both machines to clean up.');
}

/** On the other machines: says what the node sees, and tries a job when it is alone. */
async function watch() {
  say('Ready. Now run this on the machine that leads the test: node stress.mjs start');
  for (let alone = false, n = 0; ; await sleep(1000)) {
    const status = await node('GET', '/api/v1/status').catch(() => null);
    const now = status?.has_leader === false;
    if (now !== alone) say(now ? 'This machine is cut off from the others.' : 'Connected to the others again.');
    alone = now;
    if (!alone) continue;
    const res = await sendJob(`/job/${RUN}-alone-${++n}`, `stress-${RUN}-alone-${n}`, {});
    if (res.headers['mesh-error'] === 'no_quorum') refusedAlone++;
  }
}

process.on('SIGINT', leave);
process.on('SIGTERM', leave);
if (process.platform === 'darwin') spawn('caffeinate', ['-i', '-w', String(process.pid)], { stdio: 'ignore' }).on('error', () => {});
try {
  await joinMesh();
  await (lead ? test() : watch());
  await new Promise((resolve) => setInterval(resolve, 2 ** 30));
} catch (err) {
  say(`\nStopped: ${err.message}`);
  await leave();
}
