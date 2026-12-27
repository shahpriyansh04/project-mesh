// An agent for any goal. The task brings the goal and the tools, and a tool is
// any service of the mesh. The model decides which tool to use next.
//
//   {"goal": "Keep a note about the release",
//    "tools": [{"name": "save_note", "description": "Saves a note.",
//               "call": "POST /notes/", "input": {"text": "The note"}}]}

import { setTimeout as sleep } from 'node:timers/promises';
import { RefusedError, runAgent } from './agent.js';

const MODEL_SERVICE = process.env.MODEL_SERVICE ?? 'model';
const MODEL_PATH = process.env.MODEL_PATH ?? '/v1/chat/completions';
const MODEL_NAME = process.env.MODEL_NAME ?? 'scripted';
// A pause after each new call, so that a person can watch and interrupt.
const STEP_DELAY_MS = Number(process.env.STEP_DELAY_MS ?? 2000);

const SYSTEM = `Reach the goal with the tools. Call one tool at a time. If a person refuses a call, do not
try it again. When you are done, answer without a tool call: say in one or two sentences what you did.`;

const CALL = /^(GET|POST|PUT|PATCH|DELETE) \/([^/?#]+)(\/[^?#]*)$/;

/** Reads a tool of the task: where it is, and how the model sees it. */
function readTool({ name, description = '', call, input = {} }) {
  const [, method, service, path] = CALL.exec(call) ?? [];
  if (!/^[\w-]{1,64}$/.test(name) || !method) {
    throw new Error('a tool needs a name such as save_note and a call such as "POST /notes/"');
  }
  const properties = Object.fromEntries(Object.entries(input).map(([key, text]) => [key, { type: 'string', description: String(text) }]));
  const parameters = { type: 'object', properties, required: Object.keys(properties) };
  return { method, service, path, offer: { type: 'function', function: { name, description, parameters } } };
}

await runAgent('assistant', 9851, async (task) => {
  const { goal, tools: list = [] } = task.input ?? {};
  if (typeof goal !== 'string' || goal === '' || !Array.isArray(list)) throw new Error('send {"goal":"...","tools":[...]}');
  const tools = new Map(list.map((tool) => [tool.name, readTool(tool)]));

  const call = async (...args) => {
    const res = await task.call(...args);
    if (!res.replayed) await sleep(STEP_DELAY_MS);
    return res;
  };
  const question = { model: MODEL_NAME, temperature: 0, stream: false };
  if (tools.size > 0) question.tools = [...tools.values()].map((tool) => tool.offer);
  const messages = [{ role: 'system', content: SYSTEM }, { role: 'user', content: goal }];

  // An endless conversation ends at the step limit of the task.
  for (;;) {
    const res = await call(MODEL_SERVICE, 'POST', MODEL_PATH, { ...question, messages });
    const answer = res.body?.choices?.[0]?.message;
    if (res.status !== 200 || !answer) throw new Error(`the model answered ${res.status}: ${JSON.stringify(res.body).slice(0, 300)}`);

    const wanted = answer.tool_calls ?? [];
    if (wanted.length === 0) return { answer: answer.content };
    messages.push({ role: 'assistant', content: answer.content ?? '', tool_calls: wanted });
    for (const { id, function: { name, arguments: args } } of wanted) {
      task.log(`the model asks for ${name}`);
      messages.push({ role: 'tool', tool_call_id: id, content: JSON.stringify(await useTool(call, tools.get(name), args)) });
    }
  }
}, { max_steps: 50 });

// A mistake of the model is an answer to the model, so that it can correct it.
async function useTool(call, tool, text) {
  if (!tool) return { error: 'there is no such tool' };
  let args;
  try {
    args = JSON.parse(text || '{}') ?? {};
  } catch {
    return { error: 'the arguments are not valid JSON' };
  }
  const { service, method, path } = tool;
  try {
    const res = method === 'GET'
      ? await call(service, method, `${path}?${new URLSearchParams(args)}`)
      : await call(service, method, path, args);
    return { status: res.status, body: res.body };
  } catch (err) {
    if (!(err instanceof RefusedError)) throw err;
    return { error: 'a person refused this call' };
  }
}
