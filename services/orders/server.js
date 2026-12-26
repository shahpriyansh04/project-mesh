// Starts the orders service. See ../README.md for the environment variables.

import { createOrdersServer } from './orders.js';

function log(message, fields = {}) {
  console.error(JSON.stringify({ service: 'orders', msg: message, ...fields }));
}

const server = createOrdersServer({
  meshURL: process.env.MESH_URL ?? 'http://localhost:8080',
  // Below the mesh's 30 s, so that this service can still answer its own caller.
  paymentTimeoutMs: Number(process.env.PAYMENT_TIMEOUT_MS ?? 25_000),
  log,
});

server.listen(Number(process.env.PORT ?? 9002), process.env.HOST ?? '0.0.0.0', () => {
  log('listening', { port: server.address().port });
});

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => {
    // Running requests finish; idle connections would keep the process alive.
    server.close(() => log('stopped'));
    server.closeIdleConnections();
  });
}
