// Runs a service and keeps it registered with the mesh node on this machine.
// This file is the same in all examples, so that each one stands alone.

import { realpathSync } from 'node:fs';
import { createServer } from 'node:http';
import { basename, dirname, join, relative } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const NODE_URL = process.env.MESH_CONTROL ?? 'http://127.0.0.1:8081';
const RETRY_MS = 2000;
const STOP_MS = 5000;
const PORTS_TO_TRY = 10;
const MAX_BODY = 1024 * 1024;

/**
 * Ends the process with a hint if the file at url was started directly. A file
 * that only helps server.js would otherwise exit without a word.
 */
export function notAProgram(url) {
  const file = fileURLToPath(url);
  const started = process.argv[1] ?? '';
  if (basename(started, '.js') !== basename(file, '.js')) return;
  if (realpathSync(dirname(started)) !== dirname(file)) return;
  const program = relative(realpathSync(process.cwd()), join(dirname(file), 'server.js'));
  console.error(`${basename(file)} is only a part of this service. Start the service with: node ${program}`);
  process.exit(1);
}
notAProgram(import.meta.url);

/** An error that the client gets as a JSON reply. */
export class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

export function reply(res, status, body) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(`${JSON.stringify(body)}\n`);
}

/** Reads a JSON object from a request. */
export async function readJSON(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_BODY) throw new HttpError(413, 'the body is too large');
    chunks.push(chunk);
  }
  try {
    const value = JSON.parse(Buffer.concat(chunks).toString());
    if (value !== null && typeof value === 'object') return value;
  } catch {
    // Reported below.
  }
  throw new HttpError(400, 'send a JSON object');
}

/** Calls the control API of the mesh node. */
export async function callNode(method, path, body) {
  const res = await fetch(NODE_URL + path, {
    method,
    headers: { 'Content-Type': 'application/json' },
    body: body && JSON.stringify(body),
    signal: AbortSignal.timeout(STOP_MS),
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${text.trim()}`);
  return text === '' ? null : JSON.parse(text);
}

/** Turns { 'GET /': handler } into a server that also has GET /health. */
export function createService(routes) {
  const all = { 'GET /health': (_req, res) => reply(res, 200, { status: 'ok' }), ...routes };
  return createServer(async (req, res) => {
    try {
      const url = new URL(req.url, 'http://localhost');
      const handler = all[`${req.method} ${url.pathname}`];
      if (!handler) throw new HttpError(404, 'not found');
      await handler(req, res, url.searchParams);
    } catch (err) {
      if (!(err instanceof HttpError)) console.error(err);
      if (!res.headersSent) reply(res, err.status ?? 500, { error: err.status ? err.message : 'internal error' });
    }
  });
}

/**
 * Runs the service until Ctrl-C. setup, if given, runs before the registration,
 * so that rules are in place before the first request. extra holds more fields
 * of the registration.
 * Uses PORT if it is set, and otherwise the first free port from defaultPort
 * on, so that a second copy can simply be started.
 */
export async function serve(name, defaultPort, routes, setup = async () => {}, extra = {}) {
  const server = createService(routes);
  const port = await listen(server, defaultPort);
  console.log(`${name} listens on http://127.0.0.1:${port}`);

  let copyID;
  let stopping = false;
  const stop = async () => {
    if (stopping) process.exit(1); // a second Ctrl-C ends the process at once
    stopping = true;
    // Leave first, so that no new request arrives during the shutdown.
    if (copyID) await callNode('DELETE', `/api/v1/copies?id=${encodeURIComponent(copyID)}`).catch(report);
    server.close(() => process.exit(0));
    server.closeIdleConnections();
    setTimeout(() => process.exit(1), STOP_MS).unref();
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);

  const report = (err) => console.log(`mesh node: ${err.cause?.code ?? err.message}`);
  for (let reported; !stopping; ) {
    try {
      await setup();
      copyID = (await callNode('POST', '/api/v1/services', { service: name, port, ...extra })).id;
      console.log(`joined the mesh: http://localhost:8080/${name}/`);
      return;
    } catch (err) {
      const message = err.cause?.code ?? err.message;
      if (message !== reported) console.log(`waiting for the mesh node: ${message}`);
      reported = message;
    }
    await sleep(RETRY_MS);
  }
}

async function listen(server, defaultPort) {
  const first = Number(process.env.PORT ?? defaultPort);
  const last = process.env.PORT ? first : first + PORTS_TO_TRY - 1;
  for (let port = first; ; port++) {
    try {
      await new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, '127.0.0.1', () => {
          server.off('error', reject);
          resolve();
        });
      });
      return port;
    } catch (err) {
      if (err.code !== 'EADDRINUSE' || port >= last) throw err;
    }
  }
}
