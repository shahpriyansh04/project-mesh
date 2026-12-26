// A service that says which copy of it answered.

import { reply, serve } from './join.js';

let answered = 0;

await serve('hello', 9101, {
  'GET /': (_req, res, query) => {
    answered++;
    reply(res, 200, { message: `Hello, ${query.get('name') ?? 'world'}!`, copy: process.pid, answered });
  },
});
