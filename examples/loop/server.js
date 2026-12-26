// An agent with a bug: it asks the model again and again, and never ends. The
// mesh stops it at its step limit.

import { setTimeout as sleep } from 'node:timers/promises';
import { runAgent } from './agent.js';

const STEP_DELAY_MS = Number(process.env.STEP_DELAY_MS ?? 500);
const QUESTION = { model: 'scripted', messages: [{ role: 'user', content: 'Are you done?' }] };

await runAgent('loop', 9801, async (task) => {
  for (;;) {
    const { replayed } = await task.call('model', 'POST', '/v1/chat/completions', QUESTION);
    if (!replayed) await sleep(STEP_DELAY_MS);
  }
}, { max_steps: 10 });
