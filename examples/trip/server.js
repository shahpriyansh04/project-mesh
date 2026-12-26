// An agent that books a flight. The model decides what happens next: this
// program only runs the tools it asks for, until it answers without a tool.

import { setTimeout as sleep } from 'node:timers/promises';
import { RefusedError, runAgent } from './agent.js';

const MODEL_SERVICE = process.env.MODEL_SERVICE ?? 'model';
const MODEL_PATH = process.env.MODEL_PATH ?? '/v1/chat/completions';
const MODEL_NAME = process.env.MODEL_NAME ?? 'scripted';
// A pause after each new call, so that a person can watch and interrupt.
const STEP_DELAY_MS = Number(process.env.STEP_DELAY_MS ?? 2000);
const DAY_MS = 24 * 60 * 60 * 1000;

const SYSTEM = `You book one flight. First call search_flights. Then call book_flight once with the
cheapest flight. If a booking is refused, do not book anything else. When you are done, answer without
a tool call: one sentence that says what was booked, or why nothing was.`;

const text = (description) => ({ type: 'string', description });
const tool = (name, description, properties) => ({
  type: 'function',
  function: { name, description, parameters: { type: 'object', properties, required: Object.keys(properties) } },
});
const TOOLS = [
  tool('search_flights', 'Lists the flights of one day.', {
    from: text('City of departure'),
    to: text('City of arrival'),
    date: text('Day of departure, YYYY-MM-DD'),
  }),
  tool('book_flight', 'Books a flight that search_flights has returned.', { flight: text('Flight number, such as MX101') }),
];

await runAgent('trip', 9401, async (task) => {
  const { from = 'Berlin', to = 'Lisbon', passenger = 'Ada', date } = task.input ?? {};
  for (const value of [from, to, passenger]) {
    if (typeof value !== 'string' || value === '') throw new Error('from, to and passenger must be texts');
  }
  // A later run may be on another day, so the date must come from a step.
  const day = await task.value('date', () => date ?? new Date(Date.now() + 14 * DAY_MS).toISOString().slice(0, 10));

  const call = async (...args) => {
    const res = await task.call(...args);
    if (!res.replayed) await sleep(STEP_DELAY_MS);
    return res;
  };
  const trip = { passenger, offers: new Map(), booking: null };
  const messages = [
    { role: 'system', content: SYSTEM },
    { role: 'user', content: `Book a flight for ${passenger} from ${from} to ${to} on ${day}.` },
  ];
  // An endless conversation ends at the step limit of the task.
  for (;;) {
    const res = await call(MODEL_SERVICE, 'POST', MODEL_PATH, {
      model: MODEL_NAME, messages, tools: TOOLS, temperature: 0, stream: false,
    });
    const answer = res.body?.choices?.[0]?.message;
    if (res.status !== 200 || !answer) throw new Error(`the model answered ${res.status}: ${JSON.stringify(res.body).slice(0, 300)}`);

    const calls = answer.tool_calls ?? [];
    if (calls.length === 0) return { summary: answer.content, booking: trip.booking };
    messages.push({ role: 'assistant', content: answer.content ?? '', tool_calls: calls });
    for (const { id, function: wanted } of calls) {
      task.log(`the model asks for ${wanted.name}`);
      const result = await runTool(call, trip, wanted);
      messages.push({ role: 'tool', tool_call_id: id, content: JSON.stringify(result) });
    }
  }
}, { max_steps: 30 });

// A mistake of the model is an answer to the model, so that it can correct it.
async function runTool(call, trip, wanted) {
  let args;
  try {
    args = JSON.parse(wanted.arguments || '{}') ?? {};
  } catch {
    return { error: 'the arguments are not valid JSON' };
  }
  switch (wanted.name) {
    case 'search_flights':
      return searchFlights(call, trip, args);
    case 'book_flight':
      return bookFlight(call, trip, args);
    default:
      return { error: `there is no tool ${wanted.name}` };
  }
}

async function searchFlights(call, trip, { from, to, date }) {
  const query = new URLSearchParams({ from: String(from), to: String(to), date: String(date) });
  const res = await call('flights', 'GET', `/?${query}`);
  if (res.status !== 200) return { error: res.body?.error ?? `status ${res.status}` };
  for (const offer of res.body.flights) trip.offers.set(offer.flight, offer);
  return res.body;
}

async function bookFlight(call, trip, { flight }) {
  const offer = trip.offers.get(flight);
  if (!offer) return { error: 'search_flights has not returned this flight' };
  if (trip.booking) return { error: 'a flight is already booked' };
  try {
    const res = await call('bookings', 'POST', '/', { ...offer, passenger: trip.passenger });
    if (res.status !== 201) return { error: res.body?.error ?? `status ${res.status}` };
    trip.booking = res.body;
    return res.body;
  } catch (err) {
    if (!(err instanceof RefusedError)) throw err;
    return { error: 'a person refused this booking' };
  }
}
