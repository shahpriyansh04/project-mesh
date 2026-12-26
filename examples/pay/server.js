// A service that pretends to charge a card. It does not recognize repeats: two
// executions are two charges. Preventing the second is the job of the mesh.

import { callNode, HttpError, readJSON, reply, serve } from './join.js';

const charges = [];

const routes = {
  'GET /': (_req, res) => reply(res, 200, { count: charges.length, charges }),

  // With ?lose=reply it charges and then drops the connection, as if the
  // network had failed at the worst moment.
  'POST /': async (req, res, query) => {
    const { amount } = await readJSON(req);
    if (!Number.isInteger(amount) || amount <= 0) throw new HttpError(400, 'send {"amount":1250}');
    const charge = { id: `charge-${charges.length + 1}`, amount, key: req.headers['idempotency-key'] ?? null };
    charges.push(charge);
    console.log(`charged ${amount} as ${charge.id}`);
    if (query.get('lose') === 'reply') {
      res.destroy();
      return;
    }
    reply(res, 201, charge);
  },

  // Tells the mesh what became of a payment. This copy knows only its own
  // charges. If it has none, the honest answer is "unsure", and never
  // "not_done", which would allow a second charge.
  'GET /status': (_req, res, query) => {
    const key = query.get('key');
    const charge = key && charges.find((c) => c.key === key);
    if (!charge) return reply(res, 200, { outcome: 'unsure' });
    reply(res, 200, {
      outcome: 'completed',
      response: { status_code: 201, content_type: 'application/json', body: charge },
    });
  },
};

// The rule makes the mesh insist on a key, and tells it whom to ask if it does
// not learn how a payment ended.
await serve('pay', 9301, routes, () =>
  callNode('PUT', '/api/v1/rules', {
    method: 'POST',
    path: '/pay',
    idempotency_key: 'required',
    check: { method: 'GET', target: '/pay/status?key={key}' },
  }),
);
