// Long stress test for two machines, in one file. It takes about 15 minutes.
//
//   node stress-long.mjs          on the other machine
//   node stress-long.mjs start    on the machine that leads the test
//
// Both need a running node of the same mesh. The test uses that mesh only to
// reach the other machine. It starts a second mesh of its own, with three nodes
// on each machine, and crashes those. Your own nodes are never touched.
// Ctrl-C removes what it added. Needs Node.js 20 and ./mesh. No packages.

import { execFile, spawn } from 'node:child_process';
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { Agent, createServer, request } from 'node:http';
import { connect } from 'node:net';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const PROXY = process.env.MESH_PROXY ?? 'http://127.0.0.1:8080';
const CONTROL = process.env.MESH_CONTROL ?? 'http://127.0.0.1:8081';
const PORTS = Number(process.env.STRESS_PORTS ?? 18000); // the test uses the 100 ports from here
const lead = process.argv[2] === 'start';
const quick = process.argv.includes('--quick'); // for trying the test itself
const withoutCut = process.argv.includes('--no-cut');
const lastCutOnly = process.argv.includes('--last-cut'); // about 3 minutes, without the parts 1 to 4

const NODES = 3; // on each machine
const BOX = 'stress-long-'; // in your mesh: reaches the program on one machine
const RULE = {
  method: 'POST',
  path: '/ledger/*',
  idempotency_key: 'required',
  check: { method: 'GET', target: '/ledger/status?key={key}' },
};
const CRASHING_MS = quick ? 75_000 : 6 * 60_000;
const AGENTS_AT_ONCE = quick ? 30 : 100;
const AGENTS_OPEN = quick ? 8 : 20;
const AGENT_STEPS = 8;
const STEP_PAUSE_MS = 1200;
const EDGE_MS = 3000; // the start and the end of a cut, which prove nothing
const RUN = Date.now().toString(36);
const ENDED = ['completed', 'failed', 'cancelled'];

// ---------------------------------------------------------------- tools

const pool = new Agent({ keepAlive: true, maxSockets: 1024 });

/** Sends a request and returns { status, headers, body, ms }. status 0 means no answer. */
function call(method, url, { body, headers = {}, signal, timeout = 40_000 } = {}) {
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

/** Like call, but throws if the answer is no success. Returns its body. */
async function must(method, url, body, timeout = 15_000) {
  const res = await call(method, url, { body, timeout });
  if (res.status >= 200 && res.status < 300) return res.body;
  throw new Error(`${method} ${url}: ${res.status || 'no answer'} ${JSON.stringify(res.body)}`);
}

const say = (text = '') => console.log(text);
const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;
const between = (low, high) => low + Math.random() * (high - low);
const oneOf = (list) => list[Math.floor(Math.random() * list.length)];
const percentile = (times, share) => [...times].sort((a, b) => a - b)[Math.floor(times.length * share)] ?? NaN;

/** Waits until check returns something true, or returns undefined after ms. */
async function until(check, ms, every = 250) {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(every)) {
    const value = await Promise.resolve().then(check).catch(() => undefined);
    if (value) return value;
  }
  return undefined;
}

/** Starts work every ms, without waiting for the one before, until running is false. */
async function repeat(ms, work) {
  const open = new Set();
  while (load.running) {
    const one = Promise.resolve().then(work).catch(() => {}).finally(() => open.delete(one));
    open.add(one);
    await sleep(ms);
  }
  await Promise.all(open);
}

// ------------------------------------------- the test's nodes on this machine

const here = dirname(fileURLToPath(import.meta.url));
const dir = join(process.cwd(), 'stress-long-nodes');
let me; // your node on this machine: { id, name, peer_addr, ... }
let side; // 'a' leads, 'b' is the other machine
let host; // the address of this machine
let port; // of the services of the test

/** Number to { i, up, life, child, proxy, control }. life counts starts and crashes. */
const mine = new Map();
const program = () => [process.cwd(), here].map((d) => join(d, 'mesh')).find(existsSync);
const upNodes = () => [...mine.values()].filter((n) => n.up);
const ports = (i) => ({ proxy: PORTS + i, control: PORTS + 10 + i, peer: PORTS + 20 + i, gossip: PORTS + 30 + i });

function launch(n, args) {
  const log = openSync(join(dir, `${side}${n.i}.log`), 'a');
  n.child = spawn(program(), [...args, '--config', n.config], { stdio: ['ignore', log, log] });
  closeSync(log);
  n.child.on('error', () => {});
  writeFileSync(join(dir, `${side}${n.i}.pid`), String(n.child.pid));
}

/** Waits until the node serves requests. */
async function ready(n) {
  const ok = await until(async () => (await call('GET', `${n.proxy}/echo/`, { timeout: 2000 })).status === 200, 45_000, 200);
  if (!ok) throw new Error(`node ${side}${n.i} does not work:\n${readFileSync(join(dir, `${side}${n.i}.log`), 'utf8').slice(-600)}`);
  n.life++;
  n.up = true;
}

/** Creates a node. Without an invitation it creates the mesh of the test. */
async function create(i, invitation) {
  const p = ports(i);
  const data = join(dir, `${side}${i}`);
  const n = { i, up: false, life: 0, config: join(dir, `${side}${i}.yaml`), proxy: `http://127.0.0.1:${p.proxy}`, control: `http://127.0.0.1:${p.control}` };
  rmSync(data, { recursive: true, force: true });
  writeFileSync(n.config, `node: {name: ${side}${i}, data_dir: ${JSON.stringify(data)}, advertise: ${JSON.stringify(host)}}
listen: {proxy: "127.0.0.1:${p.proxy}", control: "127.0.0.1:${p.control}", peer: "0.0.0.0:${p.peer}", gossip: "0.0.0.0:${p.gossip}"}
services:
  - {name: echo, port: ${port}}
  - {name: ledger, port: ${port}}
  - {name: agent, port: ${port}, agent: {max_steps: ${AGENT_STEPS + 2}}}
  - {name: box-${side}, port: ${port}}
`);
  mine.set(i, n);
  if (invitation) launch(n, ['join', '--server', invitation.server, '--token', invitation.token]);
  else {
    await promisify(execFile)(program(), ['init', '--config', n.config]);
    launch(n, ['run']);
  }
  await ready(n);
}

function crash(i) {
  const n = mine.get(i);
  n.up = false;
  n.life++;
  n.child.kill('SIGKILL');
}

async function restart(i) {
  const n = mine.get(i);
  launch(n, ['run']);
  await ready(n);
}

/** Ends nodes of an earlier run that did not clean up, and removes their files. */
async function clearNodes() {
  for (const n of mine.values()) n.child?.kill('SIGKILL');
  for (const s of ['a', 'b']) {
    for (let i = 1; i <= NODES; i++) {
      const file = join(dir, `${s}${i}.pid`);
      if (!existsSync(file)) continue;
      const pid = readFileSync(file, 'utf8');
      const { stdout } = await promisify(execFile)('ps', ['-o', 'command=', '-p', pid]).catch(() => ({ stdout: '' }));
      if (stdout.includes(dir)) process.kill(Number(pid), 'SIGKILL'); // the number may belong to another program by now
    }
  }
  await sleep(300);
  rmSync(dir, { recursive: true, force: true });
}

/** Memory of the nodes in MB, by number. */
async function memory() {
  const out = {};
  for (const n of upNodes()) {
    const { stdout } = await promisify(execFile)('ps', ['-o', 'rss=', '-p', String(n.child.pid)]).catch(() => ({ stdout: '' }));
    if (stdout.trim()) out[n.i] = Math.round(Number(stdout) / 1024);
  }
  return out;
}

// ------------------------------------------------------------- services

/** What the service on this machine has done: path to { key, times, result }. */
const jobs = new Map();
const findByKey = (key) => [...jobs.values()].find((job) => job.key === key)?.result;
const otherSide = () => (side === 'a' ? 'b' : 'a');

const routes = [
  ['GET', '/health', () => [200, { status: 'ok' }]],
  ['GET', '/', () => [200, { machine: side }]],
  // Does a job. It does not notice repeats: preventing them is up to the mesh.
  ['POST', /^\/job\//, (req, url, body) => {
    const job = jobs.get(url.pathname) ?? { key: req.headers['idempotency-key'], times: 0 };
    job.times++;
    job.result = { job: url.pathname, machine: side, times: job.times };
    jobs.set(url.pathname, job);
    return body?.lose_answer ? null : [201, job.result]; // null: done, but the answer gets lost
  }],
  // The check hook. A job is entered as soon as it arrives. So if both machines
  // answer and none knows it, it did not happen.
  ['GET', '/status', async (_req, url) => {
    const key = url.searchParams.get('key');
    let known = findByKey(key);
    if (!known) {
      const far = await call('GET', `${oneOf(upNodes()).proxy}/box-${otherSide()}/known?key=${encodeURIComponent(key)}`, { timeout: 4000 });
      if (far.status !== 200) return [200, { outcome: 'unsure' }];
      known = far.body.result ?? findByKey(key);
    }
    if (!known) return [200, { outcome: 'not_done' }];
    return [200, { outcome: 'completed', response: { status_code: 201, content_type: 'application/json', body: known } }];
  }],
  ['GET', '/known', (_req, url) => [200, { result: findByKey(url.searchParams.get('key')) ?? null }]],
  ['POST', '/repeat', async (_req, _url, { path, key, body }) => {
    count(await sendJob(path, key, body));
    return [200, {}];
  }],
  ['POST', '/run', runTask],
  // Orders from the machine that leads. They arrive through your mesh.
  ['POST', '/order', async (_req, _url, { name, args }) => [200, { result: (await orders[name](...args)) ?? null }]],
];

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
  for (let n = 1; n <= AGENT_STEPS; n++) {
    const step = n % 2
      ? { call: { service: 'echo', method: 'GET', path: '/' } }
      : { call: { service: 'ledger', method: 'POST', path: `/job/${run.task_id}-${n}`, body: '{}' } };
    for (let delay = 200; ; delay = Math.min(delay * 2, 3000)) {
      if (closed.signal.aborted) return [200, { paused: true }];
      const { status, headers, body } = await call('POST', `${run.steps_url}/${n}`, {
        body: step, headers: { Authorization: `Bearer ${run.token}` }, signal: closed.signal, timeout: 15 * 60_000,
      });
      if (status === 200) {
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
  return [200, { result: 'done' }];
}

// ----------------------------------------------------------------- load

const load = { running: false, done: undefined };
/** Jobs that this machine has asked for: path to { key, body }. */
const asked = new Map();
const seen = { replayed: 0, unclear: 0, refused: 0 };
const reads = { good: 0, bad: 0, lostNode: 0, longestGap: 0, last: 0, times: [], codes: {} };

/** Sends a request through a node here. lostNode: that node was crashed meanwhile. */
async function send(method, path, options, gate = oneOf(upNodes())) {
  if (!gate) return { status: 0, headers: {}, lostNode: true };
  const life = gate.life;
  const res = await call(method, gate.proxy + path, options);
  res.lostNode = gate.life !== life;
  return res;
}
const sendJob = (path, key, body, gate) => send('POST', `/ledger${path}`, { body, headers: { 'Idempotency-Key': key } }, gate);

function count(res) {
  const code = res.headers['mesh-error'];
  const replay = res.headers['mesh-idempotent-replay'] === 'true';
  if (replay) seen.replayed++;
  if (code === 'outcome_unknown') seen.unclear++;
  if (code === 'no_quorum' || code === 'no_healthy_copy') seen.refused++;
  if (apart && res.status === 201 && !replay) apart.done.push(Date.now());
  if (apart && code === 'no_quorum') apart.refused.push(Date.now());
}

/** Asks for one job three times: through two nodes here, and one of the other machine. */
async function job() {
  const id = `${side}-${RUN}-${asked.size + 1}`;
  const path = `/job/${id}`;
  const body = { lose_answer: Math.random() < 0.03 };
  asked.set(path, { key: id, body });
  const [first, second] = [...upNodes()].sort(() => Math.random() - 0.5);
  await Promise.all([
    sendJob(path, id, body, first).then(count),
    sleep(5).then(() => sendJob(path, id, body, second ?? first)).then(count),
  ]);
  if (!apart) await send('POST', `/box-${otherSide()}/repeat`, { body: { path, key: id, body }, timeout: 15_000 });
}

async function read() {
  const res = await send('GET', '/echo/');
  if (res.status === 200) {
    const now = performance.now();
    reads.good++;
    reads.longestGap = Math.max(reads.longestGap, now - reads.last);
    reads.last = now;
    reads.times.push({ at: now, ms: res.ms });
  } else if (res.lostNode) reads.lostNode++;
  else {
    reads.bad++;
    const why = res.headers['mesh-error'] ?? String(res.body).slice(0, 40);
    reads.codes[why] = (reads.codes[why] ?? 0) + 1;
  }
}

function startLoad() {
  load.running = true;
  reads.last = performance.now();
  load.done = Promise.all([repeat(25, read), repeat(quick ? 200 : 350, job)]);
}

async function stopLoad() {
  load.running = false;
  await load.done;
}

// While the machines cannot reach each other, only the side with most votes may
// run jobs. The own node of the other machine shows it, as it never crashes.
let apart; // { from, done: [times], refused: [times] }
const cuts = []; // { ms, done, refused }

async function watchLink(address) {
  const at = address.lastIndexOf(':');
  const target = { host: address.slice(0, at).replace(/^\[|\]$/g, ''), port: Number(address.slice(at + 1)) };
  const reachable = () => new Promise((resolve) => {
    const socket = connect(target);
    const end = (ok) => {
      socket.destroy();
      resolve(ok);
    };
    socket.setTimeout(1000, () => end(false));
    socket.on('connect', () => end(true));
    socket.on('error', () => end(false));
  });
  for (let failed = 0, since = 0; ; await sleep(400)) {
    const asking = Date.now();
    if (!(await reachable())) {
      if (failed++ === 0) since = asking;
      if (failed === 2) {
        apart = { from: since, done: [], refused: [] };
        if (!lead) say('This machine is cut off from the other one.');
      }
      continue;
    }
    failed = 0;
    if (!apart) continue;
    const { from, done, refused } = apart;
    const inside = (t) => t > from + EDGE_MS && t < asking - EDGE_MS;
    cuts.push({ ms: asking - from, done: done.filter(inside).length, refused: refused.filter(inside).length });
    apart = undefined;
    if (!lead) say('Connected to the other machine again.');
  }
}

/** Asks again for every job of this machine. Returns how many get no answer. */
let recheck;
async function askAgain() {
  const list = [...asked];
  let unanswered = 0;
  await Promise.all(Array.from({ length: 12 }, async () => {
    for (let next; (next = list.pop()); ) {
      const [path, { key, body }] = next;
      if (!(await until(async () => [200, 201].includes((await sendJob(path, key, body)).status), 40_000, 500))) unanswered++;
    }
  }));
  return unanswered;
}

/** What the leading machine can ask of each machine. All answer quickly. */
const orders = {
  setUp: async (as, link) => {
    side = as;
    host = me.peer_addr.slice(0, me.peer_addr.lastIndexOf(':'));
    await clearNodes();
    mkdirSync(dir);
    void watchLink(link);
  },
  create,
  crash,
  restart,
  retire: (i) => {
    const n = mine.get(i);
    n.up = false;
    n.life++;
  },
  kill: (i) => mine.get(i).child.kill('SIGKILL'),
  memory,
  startLoad,
  stopLoad: () => void stopLoad(),
  recheck: () => {
    recheck = undefined;
    void askAgain().then((unanswered) => { recheck = { unanswered }; });
  },
  rechecked: () => recheck,
  lastCut: () => cuts.at(-1),
  figures: () => ({ asked: [...asked.keys()], jobs: [...jobs].map(([path, { times, result }]) => [path, times, result]), seen, reads: { ...reads, times: undefined } }),
};

// ----------------------------------------------------- the leading machine

let far; // name of the box of the other machine in your mesh
/** Runs an order on machine a (here) or b. */
async function order(to, name, ...args) {
  if (to === 'a') return orders[name](...args);
  // After a cut, your own mesh may need a moment longer than that of the test.
  await until(async () => (await call('GET', `${PROXY}/${far}/health`, { timeout: 3000 })).status === 200, 60_000);
  return (await must('POST', `${PROXY}/${far}/order`, { name, args }, 60_000)).result;
}

/** Calls the control API of the test's mesh, through any node here that is up. */
const control = (method, path, body, timeout) => {
  const n = oneOf(upNodes());
  if (!n) throw new Error('no node of the test is up here');
  return must(method, n.control + path, body, timeout);
};
const nodeList = async () => (await control('GET', '/api/v1/nodes')).nodes;
const allAlive = async () => {
  const list = await nodeList();
  return list.length === 2 * NODES && list.every((n) => n.liveness === 'alive');
};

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

const tasks = new Set();
async function newTask() {
  const body = { agent: 'agent', input: null, key: `${RUN}-${Math.random()}` };
  // The same key again: a start whose answer was lost is not a second task.
  const task = await until(() => control('POST', '/api/v1/tasks', body), 60_000, 500);
  if (!task) throw new Error('no agent task can be started');
  tasks.add(task.id);
}
const getTasks = async () => (await control('GET', '/api/v1/tasks?limit=1000')).tasks.filter((t) => tasks.has(t.id));
const openTasks = async () => (await getTasks()).filter((t) => !ENDED.includes(t.state));

/** Gets a token to join. A node that has just joined cannot give one yet. */
async function invite() {
  const invitation = await until(() => control('POST', '/api/v1/join-tokens', {}), 30_000);
  if (!invitation) throw new Error('no node of the test can invite another one');
  return { token: invitation.token, server: invitation.server };
}
const voters = async () => (await nodeList()).filter((n) => ['leader', 'voter'].includes(n.raft_role)).map((n) => n.name).sort();

async function buildMesh() {
  say('Starting three nodes on each machine.');
  await order('a', 'create', 1);
  if (!(await until(() => control('PUT', '/api/v1/rules', RULE), 30_000))) throw new Error('the rule of the test cannot be set');
  // The first three vote: a1, b1 and a2. So this machine has most votes.
  for (const [to, i] of [['b', 1], ['a', 2], ['b', 2], ['a', 3], ['b', 3]]) {
    await order(to, 'create', i, await invite());
    if (to + i === 'b1' || to + i === 'a2') {
      const wanted = to + i === 'b1' ? 2 : 3;
      if (!(await until(async () => (await voters()).length === wanted, 30_000))) throw new Error(`${to}${i} does not get a vote`);
    }
  }
  if (!(await until(allAlive, 30_000))) throw new Error('the six nodes do not see each other');
}

async function findLimit() {
  phase(1, 'More and more clients, until it gets no faster', 'Map. All six nodes share the reads.');
  const ramp = async (title, sizes, work) => {
    let best = 0;
    for (const clients of sizes) {
      const times = [];
      let failed = 0;
      const ms = quick ? 2000 : 5000;
      const end = Date.now() + ms;
      await Promise.all(Array.from({ length: clients }, async () => {
        while (Date.now() < end) {
          const res = await work();
          if (res.status === 200 || res.status === 201) times.push(res.ms);
          else failed++;
        }
      }));
      const rate = Math.round(times.length / (ms / 1000));
      note(`   ${title}, ${String(clients).padStart(3)} clients: ${rate} per second, half within ${percentile(times, 0.5).toFixed(1)} ms, 95% within ${percentile(times, 0.95).toFixed(1)} ms, ${failed} failed`);
      if (clients <= 64) check(failed === 0, `none of the ${title} failed`); // more is there to find the limit
      if (rate < best * 1.1) break;
      best = Math.max(best, rate);
    }
  };
  await ramp('reads', [16, 64, 128, 256, 512], () => send('GET', '/echo/'));
  await ramp('jobs', [4, 16, 64, 128], () => {
    const id = `a-${RUN}-${asked.size + 1}`;
    asked.set(`/job/${id}`, { key: id, body: {} });
    return sendJob(`/job/${id}`, id, {});
  });
}

async function crashNodes() {
  phase(2, `${AGENTS_AT_ONCE} agents at once, while nodes crash one after the other`, 'Map and Tasks. A node turns red every 20 to 30 seconds.');
  const began = Date.now();
  await Promise.all(Array.from({ length: AGENTS_AT_ONCE }, newTask));
  const first = new Set(tasks);
  const firstDone = until(async () => (await getTasks()).filter((t) => first.has(t.id)).every((t) => ENDED.includes(t.state)) && Date.now() - began, 10 * 60_000, 1000);
  const elections = [];
  let crashes = 0;
  let last; // no other node twice in a row
  let lost = 0;
  while (Date.now() - began < CRASHING_MS) {
    const started = Date.now();
    const list = await until(nodeList, 30_000);
    if (!list) throw new Error('the mesh of the test does not answer');
    const leader = list.find((n) => n.raft_role === 'leader');
    // Every third time the leader. Never a3 and b3, whose memory is watched.
    const victim = crashes % 3 === 0 && leader ? leader : oneOf(list.filter((n) => !n.name.endsWith(String(NODES)) && n.name !== last));
    last = victim.name;
    const [to, i] = [victim.name[0], Number(victim.name.slice(1))];
    const leads = victim.id === leader?.id;
    const down = between(2000, 14_000);
    say(`   ${victim.name}${leads ? ', the leader,' : ''} crashes and stays down for ${seconds(down)}`);
    await order(to, 'crash', i);
    crashes++;
    const at = Date.now();
    if (leads) {
      const next = await until(async () => {
        const s = await control('GET', '/api/v1/status', undefined, 2000);
        return s.has_leader && s.leader_id !== victim.id;
      }, 30_000, 50);
      elections.push(next ? Date.now() - at : Infinity);
    }
    await sleep(Math.max(0, down - (Date.now() - at)));
    await order(to, 'restart', i).catch((err) => {
      lost++;
      say(`   ${victim.name} did not come back: ${err.message}`);
    });
    if (!(await until(allAlive, 45_000))) lost++;
    await sleep(Math.max(3000, between(20_000, 30_000) - (Date.now() - started)));
  }
  check(lost === 0, `${crashes} crashes, and the node came back ${lost === 0 ? 'every time' : `not in ${lost} cases`}`);
  check(elections.every((ms) => ms < 5000), `${elections.length} of them hit the leader. A new one led after ${seconds(Math.max(...elections))} at most`);
  const took = await firstDone;
  check(took, `the first ${AGENTS_AT_ONCE} agents ended ${took ? `within ${seconds(took)}` : 'not within 10 minutes'}`);
}

/**
 * Lets a person cut the machine off that has fewer votes. keeps: the other side.
 * It has to be that one: without Wi-Fi a Mac has no address, so that even the
 * nodes on it cannot reach each other.
 */
async function cut(number, title, keeps, short) {
  phase(number, title, 'Map. The three nodes of the other machine turn red.');
  const name = keeps === 'a' ? far.slice(BOX.length) : me.name;
  const before = cuts.length;
  say(short
    ? `\n\x07   >>> TURN WI-FI ON ${name} OFF, AND RIGHT AWAY ON AGAIN <<<`
    : `\n\x07   >>> TURN OFF WI-FI ON ${name} NOW <<<`);
  if (!(await until(() => apart || cuts.length > before, 10 * 60_000, 100))) return void check(false, `${name} was not cut off within 10 minutes`);
  if (!short) {
    say(`   ${name} is cut off. Leave Wi-Fi off.`);
    await sleep(30_000);
    say(`\n\x07   >>> TURN WI-FI ON AGAIN ON ${name} <<<`);
  }
  if (!(await until(() => !apart && cuts.length > before, 10 * 60_000, 100))) return void check(false, `${name} did not come back within 10 minutes`);
  const at = Date.now();
  say(`   ${name} is back.`);
  const whole = await until(allAlive, 90_000);
  check(whole, `all six nodes were together again ${whole ? `${seconds(Date.now() - at)} after the connection` : 'too late'}`);
  const works = await until(async () => {
    const id = `a-${RUN}-${asked.size + 1}`;
    asked.set(`/job/${id}`, { key: id, body: {} });
    return (await sendJob(`/job/${id}`, id, {})).status === 201;
  }, 60_000);
  check(works, `jobs ran again ${works ? `${seconds(Date.now() - at)} after the connection` : 'too late'}`);
  const here = cuts.at(-1);
  const there = await until(async () => (await order('b', 'lastCut')), 60_000, 1000);
  note(`   The connection was gone for ${seconds(here.ms)}`);
  if (short || !there) return;
  const [most, few] = keeps === 'a' ? [here, there] : [there, here];
  const [mostName, fewName] = keeps === 'a' ? [me.name, name] : [far.slice(BOX.length), name];
  check(most.done > 0, `${mostName}, with two of three votes, went on alone (${most.done} jobs)`);
  check(few.done === 0 && few.refused > 0, `${fewName}, with one vote, ran ${few.done} jobs alone and refused ${few.refused} requests`);
}

/** Gives the other machine most votes, by removing nodes here and adding new ones. */
async function moveVotes() {
  phase(5, 'Two nodes leave the mesh and join again, so that the votes move', 'Map. a3 and a2 disappear and come back.');
  for (const i of [3, 2]) { // a2 last, so that only nodes of the other machine can get its vote
    const id = await until(async () => (await nodeList()).find((n) => n.name === `a${i}`)?.id, 30_000);
    if (!id) throw new Error(`a${i} is not in the mesh`);
    await order('a', 'retire', i);
    await until(() => control('DELETE', `/api/v1/nodes/${id}`, undefined, 45_000).then(() => true), 120_000, 1000);
    if (!(await until(async () => !(await nodeList()).some((n) => n.id === id), 30_000))) throw new Error(`a${i} cannot leave`);
    await order('a', 'kill', i);
  }
  const moved = await until(async () => {
    const v = await voters();
    return v.length === 3 && v.filter((n) => n.startsWith('b')).length === 2 && v;
  }, 60_000);
  for (const i of [2, 3]) await order('a', 'create', i, await invite());
  const whole = await until(allAlive, 45_000);
  check(moved && whole, `both left and joined under load. Now ${moved ? moved.join(', ') : 'the wrong nodes'} vote`);
  return moved;
}

/** Does what an operator would do: looks up what happened and tells the mesh. */
async function settle() {
  const records = await until(() => control('GET', '/api/v1/idempotency'), 30_000);
  if (!records) throw new Error('the mesh of the test does not answer');
  const { open } = records;
  const left = open.filter((r) => r.state === 'unknown' && !r.retry_allowed);
  if (left.length === 0) return 0;
  const all = countJobs(await order('a', 'figures'), await order('b', 'figures'));
  let settled = 0;
  for (const r of left) {
    const done = all.get(r.path.slice(r.path.indexOf('/job/')));
    const answer = done
      ? { outcome: 'completed', response: { status_code: 201, content_type: 'application/json', body: done.result } }
      : { outcome: 'not_done' };
    // It fails if the check hook was faster, which is fine.
    settled += await control('POST', '/api/v1/idempotency/resolve', { attempt_id: r.attempt_id, ...answer }).then(() => 1, () => 0);
  }
  return settled;
}

function countJobs(...figures) {
  const all = new Map();
  for (const [path, times, result] of figures.flatMap((f) => f.jobs)) all.set(path, { times: times + (all.get(path)?.times ?? 0), result });
  return all;
}

async function verify(memories) {
  phase(7, 'Checking every job on both machines', 'Overview. It should say again that all is well.');
  await order('b', 'stopLoad');
  await stopLoad();
  const steady = reads.times;
  const minute = quick ? 15_000 : 60_000;
  const p95 = (list) => percentile(list.map((x) => x.ms), 0.95).toFixed(1);
  const [early, late] = [steady.filter((x) => x.at < steady[0].at + minute), steady.filter((x) => x.at > steady.at(-1).at - minute)];
  await sleep(20_000); // the check hooks of the mesh settle what they can
  let settled = await settle();
  await until(async () => {
    const left = await openTasks();
    if (left.some((t) => t.state === 'waiting_outcome')) settled += await settle();
    return left.length === 0;
  }, 180_000, 1000);
  if (settled) note(`   ${settled} outcomes stayed unclear, so the test looked them up like a person would`);
  // Asking again must give the answer of the one run, or run a job that never ran.
  for (const to of ['a', 'b']) await order(to, 'recheck');
  const answers = [];
  for (const to of ['a', 'b']) answers.push(await until(() => order(to, 'rechecked'), 10 * 60_000, 1000));
  const unanswered = answers.reduce((n, r) => n + (r?.unanswered ?? NaN), 0);

  const [a, b] = [await order('a', 'figures'), await order('b', 'figures')];
  const all = countJobs(a, b);
  const twice = [...all.values()].filter((j) => j.times > 1).length;
  const missing = [...a.asked, ...b.asked].filter((path) => !all.has(path)).length;
  const ended = (await until(getTasks, 30_000)) ?? [];
  const completed = ended.filter((t) => t.state === 'completed').length;
  const good = a.reads.good + b.reads.good;
  const bad = a.reads.bad + b.reads.bad;
  const share = (100 * good) / (good + bad);
  const gap = Math.max(a.reads.longestGap, b.reads.longestGap);
  check(twice === 0, `${twice} of ${all.size} jobs ran twice`);
  check(missing === 0 && unanswered === 0, `${missing} jobs were lost, ${unanswered} have no answer`);
  check(ended.length === tasks.size && completed === tasks.size, `${completed} of ${tasks.size} agents finished`);
  for (const t of ended.filter((x) => x.state !== 'completed').slice(0, 5)) note(`        ${t.id.slice(0, 8)}: ${t.state} ${t.reason ?? ''}`);
  const answered = `${good} of ${good + bad} reads were answered (${share.toFixed(2)}%) through all failures`;
  // Reads fail in the seconds before a cut is noticed, which is most of a short run.
  if (!withoutCut && (lastCutOnly || quick)) note(`   ${answered}`);
  else check(share >= 99, answered);
  if (bad) note(`        not answered: ${JSON.stringify([a.reads.codes, b.reads.codes])}`);
  check(gap < 5000, `the longest pause between two answered reads was ${seconds(gap)}`);
  note(`   ${a.reads.lostNode + b.reads.lostNode} more reads broke because their own node was crashed`);
  note(`   Repeats that got the saved answer: ${a.seen.replayed + b.seen.replayed}. Unclear at first: ${a.seen.unclear + b.seen.unclear}. Refused: ${a.seen.refused + b.seen.refused}`);
  note(`   95% of the reads took at most ${p95(early)} ms at the start and ${p95(late)} ms at the end`);
  if (memories.length) note(`   Memory of b3, which ran all the time: ${memories.map((m) => `${m} MB`).join(', ')}. It keeps every job for a day`);
}

async function test() {
  say('Waiting for the other machine. Run there: node stress-long.mjs');
  const other = await until(async () => {
    const { services } = await must('GET', `${CONTROL}/api/v1/services`);
    return services.find((s) => s.name.startsWith(BOX) && s.name !== BOX + me.name && s.copies.some((c) => c.routable));
  }, 60 * 60_000, 1000);
  if (!other) throw new Error('no other machine came');
  far = other.name;
  const owner = (await must('GET', `${CONTROL}/api/v1/nodes`)).nodes.find((n) => n.id === other.copies[0].node_id);
  say(`Found ${owner.name}.`);
  await order('a', 'setUp', 'a', owner.peer_addr);
  await order('b', 'setUp', 'b', me.peer_addr);
  await buildMesh();
  say(`\nThe dashboard of the test is at http://localhost:${ports(NODES).control}. That node never crashes, but it leaves for a moment in part 5.`);
  const began = Date.now();
  note(`Project Mesh long stress test, ${new Date().toISOString()}\nMachines: a = ${me.name}, b = ${owner.name}, with ${NODES} nodes each. Votes: ${(await voters()).join(', ')}`);

  if (!lastCutOnly) await findLimit();
  await order('b', 'startLoad');
  startLoad();
  let feeding = true;
  const memories = [];
  const feed = (async () => {
    await sleep(5000);
    while (feeding) {
      const open = await openTasks().catch(() => []);
      if (tasks.size >= AGENTS_AT_ONCE && open.length < AGENTS_OPEN && tasks.size < 900) await newTask().catch(() => {});
      await sleep(300);
    }
  })();
  const watchMemory = (async () => {
    for (let n = 0; feeding; await sleep(1000)) {
      if (n++ % (quick ? 30 : 150) !== 0 || apart) continue;
      const mb = await order('b', 'memory').catch(() => ({}));
      if (mb[NODES]) memories.push(mb[NODES]);
    }
  })();
  if (lastCutOnly) {
    await Promise.all(Array.from({ length: AGENTS_AT_ONCE }, newTask));
    await sleep(10_000);
  } else await crashNodes();
  if (!withoutCut && !lastCutOnly) {
    await cut(3, 'Half a minute without Wi-Fi', 'a');
    await cut(4, 'A short dropout', 'a', true);
  }
  await moveVotes();
  if (!withoutCut) await cut(6, 'This machine without Wi-Fi, while the other one has most votes', 'b');
  feeding = false;
  await Promise.all([feed, watchMemory]);
  await verify(memories);
  note(`   The test took ${Math.round((Date.now() - began) / 60_000)} minutes`);
  note(failures ? `\n${failures} checks FAILED.` : '\nAll checks passed.');
  writeFileSync('stress-long-report.txt', `${report.join('\n')}\n`);
  say(`Saved as ${join(process.cwd(), 'stress-long-report.txt')}. Report that file, and what you saw in the dashboard.`);
  say('The nodes keep running, so that you can look around. Press Ctrl-C on both machines to clean up.');
}

// ---------------------------------------------------- joining and leaving

let copy;
async function joinMesh() {
  if (!program()) throw new Error('no ./mesh here. Run this in the folder of mesh');
  me = await until(async () => (await must('GET', `${CONTROL}/api/v1/nodes`)).nodes.find((n) => n.self), 5000);
  if (!me) throw new Error(`no mesh node answers at ${CONTROL}. Start it first with ./mesh`);
  const { services } = await must('GET', `${CONTROL}/api/v1/services`);
  const old = services.filter((s) => s.name.startsWith(BOX)).flatMap((s) => s.copies).filter((c) => c.node_id === me.id);
  for (const c of old) await must('DELETE', `${CONTROL}/api/v1/copies?id=${encodeURIComponent(c.id)}`);
  port = await startServer();
  copy = (await must('POST', `${CONTROL}/api/v1/services`, { service: (BOX + me.name).slice(0, 63), port })).id;
}

let leaving = false;
async function leave() {
  if (leaving) process.exit(1); // a second Ctrl-C
  leaving = true;
  say('\nCleaning up. Press Ctrl-C again to quit at once.');
  if (side) await clearNodes().catch((err) => say(err.message));
  if (copy) await must('DELETE', `${CONTROL}/api/v1/copies?id=${encodeURIComponent(copy)}`).catch((err) => say(err.message));
  process.exit(0);
}

process.on('SIGINT', leave);
process.on('SIGTERM', leave);
if (process.platform === 'darwin') spawn('caffeinate', ['-i', '-w', String(process.pid)], { stdio: 'ignore' }).on('error', () => {});
try {
  await joinMesh();
  if (lead) await test();
  else say('Ready. Now run this on the machine that leads the test: node stress-long.mjs start');
  await new Promise((resolve) => setInterval(resolve, 2 ** 30));
} catch (err) {
  say(`\nStopped: ${err.message}`);
  if (report.length) writeFileSync('stress-long-report.txt', `${report.join('\n')}\n\nStopped: ${err.message}\n`);
  await leave();
}
