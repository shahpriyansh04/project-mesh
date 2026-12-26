// The "orders" sample service: creates orders and pays them through the mesh.

import { createHash, randomUUID } from 'node:crypto';
import { createServer } from 'node:http';

const MAX_BODY = 64 * 1024;

class RequestError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

/**
 * Creates the HTTP server. Orders are kept in memory, per copy.
 *
 * @param {object} options
 * @param {string} options.meshURL base URL of the local mesh node
 * @param {number} options.paymentTimeoutMs how long to wait for a payment
 * @param {(message: string, fields?: object) => void} options.log
 */
export function createOrdersServer({ meshURL, paymentTimeoutMs, log }) {
  const orders = new Map();

  async function createOrder(request) {
    const input = parseOrder(await readBody(request));
    // Everything the payment call contains follows from the incoming key. If
    // the mesh runs a retry of this request, the same payment is asked for and
    // the mesh recognizes it.
    const key = request.headers['idempotency-key'];
    const id = key ? `o-${digest(key)}` : `o-${randomUUID()}`;
    const payment = await pay({ order_id: id, amount: input.amount }, `order-${id}`);
    const order = { id, ...input, ...payment.order };
    orders.set(id, order);
    return [payment.status, order];
  }

  async function pay(charge, key) {
    let response, body;
    try {
      response = await fetch(new URL('/payments/', meshURL), {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': key },
        body: JSON.stringify(charge),
        signal: AbortSignal.timeout(paymentTimeoutMs),
      });
      body = await response.json();
    } catch (error) {
      // The request may have arrived, so the payment is not known to have failed.
      log('payment call failed', { order: charge.order_id, error: error.name });
      return { status: 502, order: { status: 'payment_unknown' } };
    }
    if (response.ok) {
      return { status: 201, order: { status: 'paid', payment_id: body.id } };
    }
    // Without a mesh error the service itself answered. A 5xx then says nothing
    // about whether it charged.
    const code = response.headers.get('mesh-error') ?? (response.status >= 500 ? 'service_error' : 'refused');
    log('payment not made', { order: charge.order_id, status: response.status, code });
    if (['outcome_unknown', 'in_progress', 'service_error'].includes(code)) {
      return { status: 502, order: { status: 'payment_unknown' } };
    }
    return { status: response.status >= 500 ? 503 : 422, order: { status: 'payment_failed' } };
  }

  async function route(request, path) {
    const read = request.method === 'GET' || request.method === 'HEAD';
    if (path === '/health' && read) return [200, { status: 'ok' }];
    if (path === '/' && read) return [200, { orders: [...orders.values()] }];
    if (path === '/' && request.method === 'POST') return createOrder(request);
    const order = orders.get(path.slice(1));
    if (read && order) return [200, order];
    throw new RequestError(404, 'not found');
  }

  const server = createServer(async (request, response) => {
    const start = performance.now();
    const path = request.url.split('?', 1)[0];
    let status, value;
    try {
      [status, value] = await route(request, path);
    } catch (error) {
      status = error instanceof RequestError ? error.status : 500;
      value = { error: status === 500 ? 'internal error' : error.message };
      if (status === 500) log('request failed', { error: error.message });
    }
    const payload = JSON.stringify(value);
    if (status === 413) response.setHeader('connection', 'close'); // the rest stays unread
    response.writeHead(status, {
      'content-type': 'application/json',
      'content-length': Buffer.byteLength(payload),
    });
    response.end(request.method === 'HEAD' ? undefined : payload);
    if (path !== '/health') {
      log('request', { method: request.method, path, status, ms: Math.round((performance.now() - start) * 10) / 10 });
    }
  });
  server.keepAliveTimeout = 10_000;
  return server;
}

function digest(text) {
  return createHash('sha256').update(text).digest('hex').slice(0, 24);
}

async function readBody(request) {
  const chunks = [];
  let size = 0;
  // By default, leaving the loop early would also destroy the connection.
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > MAX_BODY) throw new RequestError(413, 'body is too large');
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

function parseOrder(text) {
  let body;
  try {
    body = JSON.parse(text);
  } catch {
    throw new RequestError(400, 'body must be JSON');
  }
  if (typeof body?.user_id !== 'string' || body.user_id === '') {
    throw new RequestError(400, 'user_id must be a non-empty string');
  }
  if (!Number.isSafeInteger(body.amount) || body.amount < 1) {
    throw new RequestError(400, 'amount must be a positive integer (cents)');
  }
  return { user_id: body.user_id, amount: body.amount };
}
