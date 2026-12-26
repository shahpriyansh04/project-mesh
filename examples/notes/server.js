// A service that keeps notes in memory. That is a planted bug: with two
// copies, a note is only on the copy that received it.

import { HttpError, readJSON, reply, serve } from './join.js';

const MAX_NOTES = 1000;
const notes = [];

await serve('notes', 9201, {
  'GET /': (_req, res) => reply(res, 200, { notes }),
  'POST /': async (req, res) => {
    const { text } = await readJSON(req);
    if (typeof text !== 'string' || text === '') throw new HttpError(400, 'send {"text":"..."}');
    if (notes.length >= MAX_NOTES) throw new HttpError(507, 'too many notes');
    const note = { text };
    notes.push(note);
    reply(res, 201, note);
  },
});
