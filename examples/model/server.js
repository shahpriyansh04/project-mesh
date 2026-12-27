// A scripted stand-in for a language model, with the interface of an
// OpenAI-compatible server. The same conversation always gets the same answer.

import { createHash } from 'node:crypto';
import { callNode, HttpError, readJSON, reply, serve } from './join.js';

const ORDER = /from (.+) to (.+) on (\d{4}-\d\d-\d\d)/;

/**
 * Uses each offered tool once, in order, with the goal as every argument. It
 * understands nothing, but it lets the assistant run without a real model.
 */
function useTools(messages, tools) {
  const used = messages.flatMap((m) => m.tool_calls ?? []).map((c) => c.function.name);
  const next = tools.map((t) => t.function).find((t) => !used.includes(t.name));
  if (!next) return { content: `Done. Tools used: ${used.join(', ')}.` };
  const goal = messages.find((m) => m.role === 'user')?.content ?? '';
  const names = Object.keys(next.parameters?.properties ?? {});
  return { tool: next.name, args: Object.fromEntries(names.map((name) => [name, goal])) };
}

/** Decides what to say next: { content } or { tool, args }. */
function decide(messages, tools) {
  if (tools?.length > 0 && !tools.some((t) => t.function.name === 'book_flight')) return useTools(messages, tools);
  const last = messages.at(-1);
  if (last.role === 'user') {
    const [, from, to, date] = ORDER.exec(last.content) ?? [];
    if (from) return { tool: 'search_flights', args: { from, to, date } };
    return { content: 'Not yet. Ask me again.' };
  }
  if (last.role !== 'tool') return { content: 'What can I do for you?' };

  const result = JSON.parse(last.content);
  if (result.error) return { content: `Nothing was booked: ${result.error}.` };
  if (result.flights?.length > 0) {
    const cheapest = result.flights.reduce((a, b) => (b.price < a.price ? b : a));
    return { tool: 'book_flight', args: { flight: cheapest.flight } };
  }
  if (result.id) {
    const { flight, passenger, from, to, date, price, id } = result;
    return { content: `Booked ${flight} from ${from} to ${to} on ${date} for ${passenger}, ${price} euros (${id}).` };
  }
  return { content: 'Nothing was booked: there is no flight.' };
}

const count = (value) => Math.ceil(JSON.stringify(value).length / 4); // about one token

const routes = {
  'POST /v1/chat/completions': async (req, res) => {
    const { model = 'scripted', messages, tools, stream } = await readJSON(req);
    if (stream) throw new HttpError(400, 'streaming is not supported');
    if (!Array.isArray(messages) || !messages.every((m) => typeof m?.content === 'string') || messages.length === 0) {
      throw new HttpError(400, 'send {"messages":[{"role":"user","content":"..."}]}');
    }
    let next;
    try {
      next = decide(messages, tools);
    } catch {
      throw new HttpError(400, 'the tools or the messages are not valid');
    }
    const id = createHash('sha256').update(JSON.stringify(messages)).digest('hex').slice(0, 12);
    const message = { role: 'assistant', content: next.content ?? null };
    if (next.tool) {
      message.tool_calls = [
        { id: `call_${id}`, type: 'function', function: { name: next.tool, arguments: JSON.stringify(next.args) } },
      ];
    }
    const usage = { prompt_tokens: count(messages), completion_tokens: count(message) };
    usage.total_tokens = usage.prompt_tokens + usage.completion_tokens;
    console.log(next.tool ? `asked for ${next.tool}` : 'answered');
    reply(res, 200, {
      id: `chatcmpl-${id}`,
      object: 'chat.completion',
      created: 0,
      model,
      choices: [{ index: 0, message, finish_reason: next.tool ? 'tool_calls' : 'stop' }],
      usage,
    });
  },
};

// A real model can need minutes, and asking it twice does no harm.
await serve('model', 9701, routes, () =>
  callNode('PUT', '/api/v1/rules', {
    method: 'POST',
    path: '/model/*',
    idempotency_key: 'optional',
    timeout_ms: 5 * 60 * 1000,
    repeatable: true,
  }),
);
