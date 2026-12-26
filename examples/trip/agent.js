// Runs an agent whose steps are saved by the mesh. Copy this file and join.js
// next to your own server.js.
//
//   await runAgent('trip', 9401, async (task) => {
//     const day = await task.value('today', () => new Date().toISOString());
//     const res = await task.call('flights', 'GET', '/?from=Berlin');
//     return { day, flights: res.body };
//   });
//
// After a takeover the function runs again from the start, on another copy.
// Finished steps then return their saved results at once. So the function must
// take the same steps in the same order every time: whatever can differ, such
// as the time, a random number or a model's answer, must come from a step.

import { request } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import { notAProgram, readJSON, reply, serve } from './join.js';

notAProgram(import.meta.url);

const FIRST_DELAY_MS = 200;
const MAX_DELAY_MS = 5000;
// How long a step waits for a service that is not registered. It may be restarting.
const UNKNOWN_SERVICE_MS = 60_000;

// Why a run is over although the agent did not finish. It is no failure: the
// mesh already knows, and gives the task to a new owner if it has to go on.
const RUN_OVER = {
  task_paused: 'the task waits for a person',
  task_stopped: 'the task was stopped',
  not_owner: 'the task has a new owner',
  bad_token: 'the mesh does not know the token of this run',
  step_mismatch: 'the step differs from the saved one, so the task has failed',
};
const BAD_CALL = [400, 404, 413];

/** A person refused the step, or nobody decided in time. Catch it to choose another way. */
export class RefusedError extends Error {
  constructor(step) {
    super(`refused: ${step}`);
    this.name = 'RefusedError';
  }
}

/** Ends the run with this answer to the mesh. Every later step throws it again. */
class RunEnd extends Error {
  constructor(message, status, answer) {
    super(message);
    this.status = status;
    this.answer = answer;
  }
}

/**
 * Runs an agent as a service of the mesh. work gets the task and returns the
 * result, any JSON value. An error that it throws fails the task for good.
 * limits can hold max_steps, max_tokens and max_runtime_seconds.
 */
export function runAgent(name, port, work, limits = {}) {
  const routes = { 'POST /run': (req, res) => handleRun(req, res, work) };
  return serve(name, port, routes, undefined, { agent: { enabled: true, ...limits } });
}

async function handleRun(req, res, work) {
  // The mesh closes the connection when the turn is over.
  const closed = new AbortController();
  res.on('close', () => closed.abort());
  const task = new Task(await readJSON(req), closed.signal);
  task.log('starts');
  const { status, answer, message } = await task.run(work);
  task.log(`ends: ${message}`);
  if (!closed.signal.aborted) reply(res, status, answer);
}

class Task {
  #url;
  #token;
  #closed;
  #label;
  #next = 1;
  #last = Promise.resolve();
  #end = null;

  constructor(run, closed) {
    this.id = run.task_id;
    this.turn = run.turn;
    this.input = run.input;
    this.#url = run.steps_url;
    this.#token = run.token;
    this.#closed = closed;
    this.#label = `[task ${String(run.task_id).slice(0, 8)}, turn ${run.turn}]`;
  }

  log(text) {
    console.log(`${this.#label} ${text}`);
  }

  /**
   * Calls a service as the next step. body is sent as JSON, a string as it is.
   * Returns { status, body, replayed, omitted }. An error status such as 500 is
   * a result too. omitted means that the body was too large to be saved.
   */
  call(service, method, path, body) {
    return this.#inOrder(async () => {
      const call = { service, method, path };
      if (body !== undefined) call.body = typeof body === 'string' ? body : JSON.stringify(body);
      const name = `${method} ${service}${path.split('?')[0]}`;
      const { replayed, response } = await this.#send(name, { call });
      return { status: response.status_code, body: readBody(response), replayed, omitted: response.body_omitted ?? false };
    });
  }

  /**
   * Keeps a value as the next step, and returns the value that was saved first.
   * A function runs again after a takeover, so it must not have side effects.
   */
  value(name, value) {
    return this.#inOrder(async () => {
      const made = typeof value === 'function' ? await value() : value;
      return (await this.#send(`value ${name}`, { value: { name, value: made ?? null } })).value;
    });
  }

  async run(work) {
    try {
      const result = JSON.parse(JSON.stringify((await work(this)) ?? null));
      await this.#last; // a step that the agent did not wait for
      // An agent that caught the end of its run has no valid result.
      if (!this.#end) return { status: 200, answer: { result }, message: 'done' };
    } catch (err) {
      await this.#last;
      if (!this.#end) return { status: 200, answer: { error: err?.message || String(err) }, message: `failed: ${err?.message}` };
    }
    return this.#end;
  }

  // The mesh takes one step at a time, also if the agent starts several.
  #inOrder(step) {
    const result = this.#last.then(step);
    this.#last = result.catch(() => {});
    return result;
  }

  // Sends the step until it has an answer. Sending it again is always safe.
  async #send(name, step) {
    const label = `step ${this.#next}: ${name}`;
    let giveUpAt = 0; // set once the service turns out to be unknown
    for (let delay = FIRST_DELAY_MS; ; delay = Math.min(2 * delay, MAX_DELAY_MS)) {
      if (this.#end) throw this.#end;
      if (this.#closed.aborted) this.#stop('the mesh closed the connection', 200, { paused: true });
      let problem;
      try {
        const res = await post(`${this.#url}/${this.#next}`, this.#token, JSON.stringify(step), this.#closed);
        if (res.status === 200) return this.#finished(label, JSON.parse(res.text));
        if (res.code === 'unknown_service') {
          // Nothing was saved, so the step can be sent again.
          const { service } = step.call;
          if (giveUpAt === 0) {
            giveUpAt = Date.now() + UNKNOWN_SERVICE_MS;
            this.log(`${label}: the service ${service} is not registered, waiting up to ${UNKNOWN_SERVICE_MS / 1000} s for it`);
          } else if (Date.now() >= giveUpAt) {
            const reason = `${label}: the service ${service} is not registered`;
            this.#stop(reason, 200, { error: reason });
          }
        } else if (res.status < 500) this.#rejected(label, res);
        else problem = res.code ?? `status ${res.status}`;
      } catch (err) {
        if (err instanceof RunEnd || err instanceof RefusedError) throw err;
        problem = err.code ?? err.message;
      }
      if (this.#closed.aborted) continue;
      if (problem) this.log(`${label}: ${problem}, trying again`);
      await sleep(delay, undefined, { signal: this.#closed }).catch(() => {});
    }
  }

  #finished(label, done) {
    this.#next++;
    const replayed = done.replayed ? ' (replayed)' : '';
    if (done.status === 'refused') {
      this.log(`${label} -> refused${replayed}`);
      throw new RefusedError(label);
    }
    this.log(`${label} -> ${done.response?.status_code ?? 'saved'}${replayed}`);
    return done;
  }

  #rejected(label, { status, code, text }) {
    if (code in RUN_OVER) this.#stop(`${label}: ${RUN_OVER[code]}`, 200, { paused: true });
    // Nothing was saved. If the agent went on after such a call, a later run
    // could take other steps, so the task fails here.
    const reason = `${label}: ${code ?? status} ${meshMessage(text)}`.trim();
    if (BAD_CALL.includes(status)) this.#stop(reason, 200, { error: reason });
    this.#stop(`${reason}: unexpected answer`, 500, { error: reason });
  }

  #stop(message, status, answer) {
    this.#end = new RunEnd(message, status, answer);
    throw this.#end;
  }
}

// A step can take 10 minutes. fetch gives up after 5, node:http does not.
function post(url, token, body, signal) {
  return new Promise((resolve, reject) => {
    const headers = {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      'Content-Length': Buffer.byteLength(body),
    };
    const req = request(url, { method: 'POST', agent: false, headers, signal }, async (res) => {
      try {
        const chunks = [];
        for await (const chunk of res) chunks.push(chunk);
        resolve({ status: res.statusCode, code: res.headers['mesh-error'], text: Buffer.concat(chunks).toString() });
      } catch (err) {
        reject(err);
      }
    });
    req.on('error', reject);
    req.end(body);
  });
}

// Returns parsed JSON, text, or a Buffer for binary data.
function readBody({ content_type: type = '', body, body_base64: binary }) {
  if (binary !== undefined) return Buffer.from(binary, 'base64');
  if (body === undefined) return null;
  if (!/[/+]json\b/i.test(type)) return body;
  try {
    return JSON.parse(body);
  } catch {
    return body;
  }
}

function meshMessage(text) {
  try {
    return JSON.parse(text).error.message ?? '';
  } catch {
    return '';
  }
}
