// A service that keeps each user's notes in memory. That is a planted bug:
// with two copies, a note is only on the copy that received it.

import { HttpError, readJSON, reply, serve } from './join.js';

const MAX_NOTES = 10_000;
const notesOf = new Map(); // session ID to notes
let count = 0;

const session = (req) => req.headers['x-session-id'] ?? 'default';

await serve('notes', 9201, {
  'GET /': (req, res) => reply(res, 200, { notes: notesOf.get(session(req)) ?? [] }),
  'POST /': async (req, res) => {
    const { text } = await readJSON(req);
    if (typeof text !== 'string' || text === '') throw new HttpError(400, 'send {"text":"..."}');
    if (count >= MAX_NOTES) throw new HttpError(507, 'too many notes');
    count++;
    const note = { text };
    notesOf.set(session(req), [...(notesOf.get(session(req)) ?? []), note]);
    reply(res, 201, note);
  },
});
