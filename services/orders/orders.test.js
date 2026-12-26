// Tests for the orders service. Run: node --test (in this directory)

import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';

import { createOrdersServer } from './orders.js';

async function listen(t, server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  return `http://127.0.0.1:${server.address().port}`;
}

// start runs the service against a fake mesh that answers with reply.
async function start(t, reply, paymentTimeoutMs = 10_000) {
  const payments = [];
  const mesh = createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) body += chunk;
    payments.push({ url: request.url, key: request.headers['idempotency-key'], body: JSON.parse(body) });
    reply(response);
  });
  const meshURL = await listen(t, mesh);
  const url = await listen(t, createOrdersServer({ meshURL, paymentTimeoutMs, log: () => {} }));
  return { url, payments };
}

function answer(status, body, headers = {}) {
  return (response) => {
    response.writeHead(status, { 'content-type': 'application/json', ...headers });
    response.end(JSON.stringify(body));
  };
}

function post(url, body, headers = {}) {
  return fetch(url, { method: 'POST', body: JSON.stringify(body), headers });
}

const order = { user_id: '1', amount: 1250 };

test('an order is paid through the mesh and can be read', async (t) => {
  const { url, payments } = await start(t, answer(201, { id: 'p-1' }));
  const response = await post(url, order);
  assert.equal(response.status, 201);
  const created = await response.json();
  assert.deepEqual(created, { id: created.id, ...order, status: 'paid', payment_id: 'p-1' });
  assert.deepEqual(payments, [
    { url: '/payments/', key: `order-${created.id}`, body: { order_id: created.id, amount: 1250 } },
  ]);
  assert.deepEqual(await (await fetch(`${url}/${created.id}`)).json(), created);
  assert.deepEqual(await (await fetch(url)).json(), { orders: [created] });
  assert.equal((await fetch(`${url}/health`)).status, 200);
});

test('a repeat of the same request asks for the same payment', async (t) => {
  const { url, payments } = await start(t, answer(201, { id: 'p-1' }));
  for (const key of ['a', 'a', 'b']) {
    await (await post(url, order, { 'Idempotency-Key': key })).text();
  }
  assert.deepEqual(payments[0], payments[1]);
  assert.notEqual(payments[0].key, payments[2].key);
});

test('payment problems are told apart', async (t) => {
  const cases = [
    [answer(409, {}, { 'Mesh-Error': 'outcome_unknown' }), 502, 'payment_unknown'],
    [answer(502, {}, { 'Mesh-Error': 'outcome_unknown' }), 502, 'payment_unknown'],
    [answer(503, {}, { 'Mesh-Error': 'no_healthy_copy' }), 503, 'payment_failed'],
    [answer(500, {}), 502, 'payment_unknown'],
    [answer(400, {}), 422, 'payment_failed'],
    [(response) => response.destroy(), 502, 'payment_unknown'],
    [() => {}, 502, 'payment_unknown'],
  ];
  for (const [reply, status, orderStatus] of cases) {
    const { url } = await start(t, reply, 500);
    const response = await post(url, order);
    assert.equal(response.status, status);
    assert.equal((await response.json()).status, orderStatus);
  }
});

test('bad input is refused without a payment', async (t) => {
  const { url, payments } = await start(t, answer(201, {}));
  for (const body of [null, {}, { user_id: '1' }, { user_id: '1', amount: 1.5 }, { user_id: 1, amount: 5 }]) {
    assert.equal((await post(url, body)).status, 400);
  }
  assert.equal((await fetch(url, { method: 'POST', body: '{' })).status, 400);
  assert.equal((await fetch(`${url}/nope`)).status, 404);
  assert.equal((await post(url, { ...order, note: 'x'.repeat(70_000) })).status, 413);
  assert.equal(payments.length, 0);
});
