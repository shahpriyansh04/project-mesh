// A small fake of the mesh for testing the example agents: some nodes in one
// process, without Raft. It follows docs/AGENT_TASKS.md, and is stricter than
// the mesh where that finds mistakes of an agent.

import { createHash, randomUUID } from 'node:crypto';
import { createServer, request } from 'node:http';

const FINAL = ['completed', 'failed', 'cancelled'];
const MAX_FRUITLESS = 5;

export class FakeMesh {
  nodes = [];
  copies = new Map();
  rules = new Map();
  tasks = new Map();
  runs = []; // the body and the answer of every POST /run
  faults = []; // { step, kind }, each used once
  sent = []; // requests that reached a service
  #records = new Map(); // key of a step to { response } or { unknown: true }

  /** Starts a node. Port 0 means any free port. */
  async addNode(name, proxyPort = 0, controlPort = 0) {
    const node = { id: `id-${name}`, name, alive: true, calls: new Set() };
    node.proxy = await listen((...a) => this.#proxy(node, ...a), proxyPort);
    node.control = await listen((...a) => this.#control(node, ...a), controlPort);
    node.url = `http://127.0.0.1:${node.proxy.address().port}`;
    node.controlURL = `http://127.0.0.1:${node.control.address().port}`;
    this.nodes.push(node);
    return node;
  }

  /** Ends a node like kill -9: every connection breaks at once. */
  kill(node) {
    node.alive = false;
    for (const server of [node.proxy, node.control]) {
      server.close();
      server.closeAllConnections();
    }
    for (const call of node.calls) call.destroy();
    for (const task of this.tasks.values()) {
      if (task.state === 'running' && task.owner === node) this.#endTurn(task, task.turn, { incomplete: true });
    }
  }

  close() {
    for (const node of this.nodes) if (node.alive) this.kill(node);
  }

  start(agent, input = {}, limits = {}) {
    const copy = [...this.copies.values()].find((c) => c.service === agent && c.agent?.enabled);
    if (!copy) throw new ApiError(404, 'unknown_service');
    const task = {
      id: randomUUID(), agent, input, state: 'queued', turn: 0, steps: [], fruitless: 0,
      limits: { max_steps: copy.agent.max_steps ?? 50, ...limits },
    };
    this.tasks.set(task.id, task);
    this.#schedule(task);
    return task;
  }

  decide(task, n, hash, approve) {
    const step = task.steps[n - 1];
    if (step?.state !== 'waiting_approval' || step.hash !== hash) throw new ApiError(409, 'conflict');
    step.state = approve ? 'started' : 'refused';
    task.state = 'queued';
    this.#schedule(task);
  }

  cancel(task) {
    task.state = 'cancelled';
    task.call?.destroy();
  }

  /** Starts a new turn of a queued task. */
  nextTurn(task) {
    this.#schedule(task);
  }

  // Gives a queued task to a copy, another one than last time if possible.
  #schedule(task) {
    if (task.state !== 'queued') return;
    const copies = [...this.copies.values()].filter((c) => c.service === task.agent && c.node.alive);
    const copy = copies.find((c) => c.id !== task.ownerCopy) ?? copies[0];
    if (!copy) return void setTimeout(() => this.#schedule(task), 20).unref();
    Object.assign(task, { state: 'running', ownerCopy: copy.id, owner: copy.node, progress: false });
    task.turn++;
    task.token = `${task.turn}.${randomUUID()}`;
    this.#run(task, task.turn, copy);
  }

  async #run(task, turn, copy) {
    const body = {
      task_id: task.id, turn, input: task.input, token: task.token,
      steps_url: `${copy.node.url}/_mesh/tasks/${task.id}/steps`,
    };
    const run = { copy: copy.id, body };
    this.runs.push(run);
    let outcome = { incomplete: true };
    try {
      const res = await send(`http://127.0.0.1:${copy.port}/run`, 'POST', JSON.stringify(body), {}, (req) => {
        task.call = req;
        copy.node.calls.add(req);
      });
      run.status = res.status;
      run.answer = JSON.parse(res.body);
      if (res.status === 200 && 'result' in run.answer) outcome = { result: run.answer.result };
      else if (res.status === 200 && 'error' in run.answer) outcome = { error: run.answer.error };
    } catch {
      run.broken = true;
    }
    this.#endTurn(task, turn, outcome);
  }

  #endTurn(task, turn, { result, error }) {
    if (task.turn !== turn || task.state !== 'running') return;
    if (error !== undefined) return this.#fail(task, error);
    if (result !== undefined) {
      if (task.steps.some((s) => s.state === 'started')) return this.#fail(task, 'unfinished step');
      Object.assign(task, { state: 'completed', result });
      return;
    }
    task.fruitless = task.progress ? 0 : task.fruitless + 1;
    if (task.fruitless >= MAX_FRUITLESS) return this.#fail(task, 'too many runs without a new step');
    task.state = 'queued';
    this.#schedule(task);
  }

  #fail(task, reason) {
    Object.assign(task, { state: 'failed', reason });
    task.call?.destroy();
  }

  #takeFault(step, kind) {
    const i = this.faults.findIndex((f) => f.step === step && f.kind === kind);
    return i >= 0 && this.faults.splice(i, 1).length > 0;
  }

  async #step(node, req, res, taskID, n) {
    const task = this.tasks.get(taskID);
    if (!task) throw new ApiError(404, 'not_found');
    if (req.headers['content-type'] !== 'application/json') throw new ApiError(415, 'unsupported_media_type');
    const body = JSON.parse(await read(req));
    if (this.#takeFault(n, 'unavailable')) throw new ApiError(503, 'no_quorum');
    if (this.#takeFault(n, 'starting')) return json(res, 503, {}); // the node has just started
    if (this.#takeFault(n, 'break_before')) return req.socket.destroy();

    const turn = task.turn;
    const { step, replayed } = this.#begin(task, n, body, req.headers.authorization);
    if (step.state === 'started') await this.#execute(node, task, step);
    if (step.state === 'started') return; // the node is dead
    if (task.turn !== turn) throw new ApiError(409, 'not_owner');
    if (this.#takeFault(n, 'break_after')) return req.socket.destroy();
    if (this.#takeFault(n, 'break_half')) {
      res.writeHead(200, { 'Content-Length': 1000 });
      return res.write('{"status":', () => req.socket.destroy());
    }
    if (step.state === 'refused') return json(res, 200, { status: 'refused' });
    const answer = step.request.kind === 'value' ? { value: step.value } : { response: step.response };
    json(res, 200, { status: 'done', replayed, ...answer });
  }

  // begin_step, with the checks in the order of the contract.
  #begin(task, n, body, authorization) {
    if (authorization !== `Bearer ${task.token}`) {
      const earlier = Number(/^Bearer (\d+)\./.exec(authorization)?.[1]) < task.turn;
      throw earlier ? new ApiError(409, 'not_owner') : new ApiError(401, 'bad_token');
    }
    if (task.state.startsWith('waiting')) throw new ApiError(409, 'task_paused');
    if (task.state !== 'running') throw new ApiError(409, 'task_stopped');
    const request = this.#parse(body);
    const hash = createHash('sha256').update(JSON.stringify(request)).digest('hex');
    const known = task.steps[n - 1];
    if (known) {
      if (known.hash !== hash) {
        this.#fail(task, 'step mismatch');
        throw new ApiError(422, 'step_mismatch');
      }
      return { step: known, replayed: known.state !== 'started' };
    }
    if (n !== task.steps.length + 1 || task.steps.some((s) => s.state === 'started')) throw new ApiError(400, 'bad_request');
    if (n > task.limits.max_steps) {
      this.#fail(task, 'step limit');
      throw new ApiError(409, 'task_stopped');
    }
    const step = { number: n, hash, request, state: 'started' };
    task.steps.push(step);
    if (request.kind === 'value') {
      Object.assign(step, { state: 'done', value: body.value.value });
      task.progress = true;
    } else if (this.#rule(request)?.approval === 'required') {
      step.state = task.state = 'waiting_approval';
      throw new ApiError(409, 'task_paused');
    }
    return { step, replayed: false };
  }

  #parse({ call, value, ...rest }) {
    if (Object.keys(rest).length > 0 || !call === !value) throw new ApiError(400, 'bad_request');
    if (value) {
      if (typeof value.name !== 'string' || value.value === undefined) throw new ApiError(400, 'bad_request');
      return { kind: 'value', name: value.name };
    }
    if (!call.path?.startsWith('/') || !call.method) throw new ApiError(400, 'bad_request');
    if (![...this.copies.values()].some((c) => c.service === call.service)) throw new ApiError(404, 'unknown_service');
    return { kind: 'call', ...call };
  }

  #rule({ method, service, path }) {
    const target = `/${service}${path.split('?')[0]}`;
    return [...this.rules.values()].find((r) => {
      if (r.method !== method) return false;
      if (r.path.endsWith('/*')) return target.startsWith(r.path.slice(0, -1));
      return r.path.replace(/\/$/, '') === target.replace(/\/$/, '');
    });
  }

  // Sends the call of a started step once, or finds out what became of it.
  async #execute(node, task, step) {
    const { service, method, path, body } = step.request;
    const key = `mesh-task-${task.id}-${step.number}`;
    let record = this.#records.get(key);
    if (record?.unknown) {
      const rule = this.#rule(step.request);
      const repeatable = rule?.repeatable || method === 'GET' || method === 'HEAD';
      if (!repeatable && !rule?.check) throw new ApiError(500, 'needs_a_person');
      if (!repeatable) {
        const res = await this.#dispatch('GET', rule.check.target.replace('{key}', encodeURIComponent(key)));
        const verdict = JSON.parse(res.body);
        if (verdict.outcome === 'completed') {
          const { status_code, content_type, body: saved } = verdict.response;
          record = { response: { status_code, content_type, body: JSON.stringify(saved) } };
        }
        if (verdict.outcome === 'unsure') throw new ApiError(500, 'needs_a_person');
      }
    }
    if (!record?.response) {
      this.#records.set(key, { unknown: true });
      if (this.#takeFault(step.number, 'die_before_call')) return this.kill(node);
      const res = await this.#dispatch(method, `/${service}${path}`, body, key);
      if (this.#takeFault(step.number, 'die_after_call')) return this.kill(node);
      record = { response: { status_code: res.status, content_type: res.type, body: res.body } };
    }
    this.#records.set(key, record);
    if (step.state === 'started') task.progress = true;
    Object.assign(step, { state: 'done', response: record.response });
  }

  async #dispatch(method, target, body, key) {
    const [, service, path] = /^\/([^/]+)(.*)$/.exec(target);
    const copy = [...this.copies.values()].find((c) => c.service === service && c.node.alive);
    if (!copy) throw new ApiError(503, 'no_healthy_copy');
    this.sent.push(`${method} ${target}`);
    return send(`http://127.0.0.1:${copy.port}${path || '/'}`, method, body, key ? { 'Idempotency-Key': key } : {});
  }

  async #proxy(node, req, res) {
    const step = /^\/_mesh\/tasks\/([^/]+)\/steps\/(\d+)$/.exec(req.url);
    if (step && req.method === 'POST') return this.#step(node, req, res, step[1], Number(step[2]));
    if (req.url === '/_mesh/tasks' && req.method === 'POST') {
      const { agent, input, limits } = JSON.parse(await read(req));
      return json(res, 201, this.#view(this.start(agent, input, limits)));
    }
    const answer = await this.#dispatch(req.method, req.url, await read(req), req.headers['idempotency-key']);
    res.writeHead(answer.status, { 'Content-Type': answer.type });
    res.end(answer.body);
  }

  async #control(node, req, res) {
    const url = new URL(req.url, 'http://localhost');
    const body = await read(req);
    const [, , , what, id, action, n] = url.pathname.split('/');
    switch (`${req.method} ${what}`) {
      case 'GET status':
        return json(res, 200, { voters: this.nodes.filter((x) => x.alive).length });
      case 'POST join-tokens':
        return json(res, 200, { token: 'fake-token' });
      case 'GET services':
        return json(res, 200, { services: this.#services() });
      case 'POST services': {
        const { service, port, agent, ...rest } = JSON.parse(body);
        if (Object.keys(rest).length > 0) throw new ApiError(400, 'invalid');
        const copy = { id: `${node.id}/${service}/${port}`, service, port, agent, node };
        this.copies.set(copy.id, copy);
        return json(res, 201, { id: copy.id });
      }
      case 'DELETE copies':
        this.copies.delete(url.searchParams.get('id'));
        return json(res, 204);
      case 'PUT rules': {
        const rule = JSON.parse(body);
        this.rules.set(`${rule.method} ${rule.path}`, rule);
        return json(res, 200, rule);
      }
      case 'GET tasks': {
        const task = this.tasks.get(id);
        if (!task) throw new ApiError(404, 'not_found');
        return json(res, 200, { task: this.#view(task), steps: task.steps });
      }
      case 'POST tasks': {
        const { hash, approve } = JSON.parse(body);
        if (action !== 'steps') throw new ApiError(404, 'not_found');
        this.decide(this.tasks.get(id), Number(n), hash, approve);
        return json(res, 204);
      }
      default:
        throw new ApiError(404, 'not_found');
    }
  }

  #view({ id, agent, input, state, reason, result, turn, owner, steps }) {
    return { id, agent, input, state, reason, result, turn, owner_name: owner?.name, steps: steps.length };
  }

  #services() {
    const services = new Map();
    for (const { service, port, node } of this.copies.values()) {
      if (!services.has(service)) services.set(service, []);
      services.get(service).push({ port, healthy: node.alive, routable: node.alive });
    }
    return [...services].map(([name, copies]) => ({ name, copies }));
  }
}

export const isFinal = (task) => FINAL.includes(task.state);

class ApiError extends Error {
  constructor(status, code) {
    super(code);
    this.status = status;
  }
}

function json(res, status, body) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(body && JSON.stringify(body));
}

async function read(stream) {
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  return Buffer.concat(chunks).toString();
}

function listen(handler, port) {
  const server = createServer((req, res) => {
    handler(req, res).catch((err) => {
      if (res.headersSent || res.destroyed) return;
      const code = err instanceof ApiError ? err.message : 'internal';
      if (code === 'internal') console.error(err);
      res.setHeader('Mesh-Error', code);
      json(res, err.status ?? 500, { error: { code, message: `fake mesh: ${code}` } });
    });
  });
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', () => resolve(server));
  });
}

function send(url, method, body, headers = {}, started = () => {}) {
  return new Promise((resolve, reject) => {
    const req = request(url, { method, agent: false, headers: { 'Content-Type': 'application/json', ...headers } }, (res) => {
      read(res).then((text) => resolve({ status: res.statusCode, type: res.headers['content-type'], body: text }), reject);
    });
    started(req);
    req.on('error', reject);
    req.end(body);
  });
}
