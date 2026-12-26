// A tool that lists flights. The same question always has the same answer.

import { createHash } from 'node:crypto';
import { callNode, HttpError, reply, serve } from './join.js';

const DEPARTURES = ['07:15', '12:40', '18:05'];

const routes = {
  'GET /': (_req, res, query) => {
    const [from, to, date] = ['from', 'to', 'date'].map((name) => query.get(name));
    if (!from || !to || !/^\d{4}-\d\d-\d\d$/.test(date ?? '')) {
      throw new HttpError(400, 'send ?from=Berlin&to=Lisbon&date=2027-03-01');
    }
    const seed = createHash('sha256').update(JSON.stringify([from, to, date])).digest();
    const flights = DEPARTURES.map((departure, i) => ({
      flight: `MX${100 + seed[i]}${i + 1}`, from, to, date, departure, price: 60 + seed[i + 3],
    }));
    console.log(`listed ${flights.length} flights`);
    reply(res, 200, { flights });
  },
};

// Asking twice does no harm, so the mesh may repeat a lost request by itself.
await serve('flights', 9501, routes, () =>
  callNode('PUT', '/api/v1/rules', {
    method: 'GET',
    path: '/flights',
    idempotency_key: 'optional',
    repeatable: true,
  }),
);
