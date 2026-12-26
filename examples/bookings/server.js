// A tool that books flights, which cannot be undone. A person must approve each
// booking of an agent, and the mesh can ask what became of a request.

import { randomUUID } from 'node:crypto';
import { appendFileSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { callNode, HttpError, readJSON, reply, serve } from './join.js';

const FILE = process.env.BOOKINGS_FILE ?? fileURLToPath(new URL('bookings.jsonl', import.meta.url));

// The file has one line for every request, and all copies on this machine add
// to it. The first line with a key is the booking and later ones are repeats.
// So copies agree without a lock, and one key can never book twice.
function readRequests() {
  let text;
  try {
    text = readFileSync(FILE, 'utf8');
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    throw err;
  }
  return text.split('\n').flatMap((line) => {
    try {
      return line === '' ? [] : [JSON.parse(line)];
    } catch {
      return []; // the process died while it wrote this line
    }
  });
}

const firstWith = (key) => readRequests().find((r) => r.key === key);

const routes = {
  'GET /': (_req, res) => {
    const requests = readRequests();
    const firsts = [...new Map([...requests].reverse().map((r) => [r.key, r])).values()].reverse();
    const bookings = firsts.map((r) => r.booking);
    reply(res, 200, { count: bookings.length, repeats: requests.length - bookings.length, bookings });
  },

  'POST /': async (req, res) => {
    const { flight, passenger, from, to, date, departure, price } = await readJSON(req);
    if (typeof flight !== 'string' || typeof passenger !== 'string' || !flight || !passenger) {
      throw new HttpError(400, 'send {"flight":"MX1011","passenger":"Ada"}');
    }
    const key = req.headers['idempotency-key'] ?? randomUUID();
    const wanted = JSON.stringify({ flight, passenger, from, to, date, departure, price });
    const id = `booking-${randomUUID().slice(0, 8)}`;
    // The line break in front ends a line that a dying process left unfinished.
    appendFileSync(FILE, `\n${JSON.stringify({ key, booking: { id, ...JSON.parse(wanted) } })}\n`);

    const { booking } = firstWith(key);
    const { id: firstID, ...first } = booking;
    if (JSON.stringify(first) !== wanted) throw new HttpError(422, 'this key was used for another booking');
    console.log(firstID === id ? `booked ${flight} as ${id}` : `repeat of ${firstID}, not booked again`);
    reply(res, 201, booking);
  },

  // Tells the mesh what became of a booking. "not_done" is safe because the
  // retry has the same key: if the first request still arrives, both together
  // are one booking. This holds only while all copies share the file.
  'GET /status': (_req, res, query) => {
    const key = query.get('key');
    if (!key) throw new HttpError(400, 'send ?key=');
    const done = firstWith(key);
    if (!done) return reply(res, 200, { outcome: 'not_done' });
    reply(res, 200, {
      outcome: 'completed',
      response: { status_code: 201, content_type: 'application/json', body: done.booking },
    });
  },
};

await serve('bookings', 9601, routes, () =>
  callNode('PUT', '/api/v1/rules', {
    method: 'POST',
    path: '/bookings',
    idempotency_key: 'required',
    approval: 'required',
    check: { method: 'GET', target: '/bookings/status?key={key}' },
  }),
);
