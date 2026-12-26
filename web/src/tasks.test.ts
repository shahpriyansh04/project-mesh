import { afterEach, expect, it, vi } from "vitest";
import { api } from "./api.ts";
import { formatSpan } from "./format.ts";
import { agentsOf, reasonText, runtimeOf, turnsOf } from "./tasks.ts";
import { makeCopy, makeStep, makeTask } from "./testdata.ts";

afterEach(() => {
  vi.unstubAllGlobals();
});

it("groups the steps by turn and always shows the current one", () => {
  const steps = [makeStep(1), makeStep(2), makeStep(3, { turn: 3 })];
  const groups = (turn: number) => turnsOf(makeTask({ turn }), steps).map((t) => [t.turn, t.steps.length]);
  expect(groups(3)).toEqual([[1, 2], [3, 1]]);
  expect(groups(4)).toEqual([[1, 2], [3, 1], [4, 0]]);
  expect(turnsOf(makeTask({ turn: 0 }), [])).toEqual([]);
});

it("offers the lowest limits of the copies of an agent", () => {
  const agent = { enabled: true, max_steps: 50, max_tokens: 0, max_runtime_seconds: 600 };
  const copies = [makeCopy({ agent }), makeCopy({ agent: { ...agent, max_steps: 60, max_tokens: 900 } }), makeCopy({})];
  const agents = agentsOf([
    { name: "trip", copies },
    { name: "free", copies: [makeCopy({ agent })] },
    { name: "users", copies: [makeCopy({})] },
  ]);
  expect(Object.fromEntries(agents)).toEqual({
    trip: { max_steps: 50, max_tokens: 900, max_runtime_seconds: 600 },
    free: { max_steps: 50, max_tokens: 0, max_runtime_seconds: 600 },
  });
});

it("counts the running time of the current turn, but never backwards", () => {
  const task = makeTask({ runtime_ms: 5000, running_since: "2027-01-01T00:00:00Z" });
  expect(runtimeOf(task, Date.parse("2027-01-01T00:00:10Z"))).toBe(15_000);
  expect(runtimeOf(task, Date.parse("2026-12-31T23:59:00Z"))).toBe(5000);
});

it("explains why a task stopped", () => {
  expect(reasonText(makeTask({ reason: "step limit" }))).toBe("It reached its limit of 50 steps.");
  expect(reasonText(makeTask({ reason: "no such city" }))).toBe("No such city.");
  expect(reasonText(makeTask())).toBe("");
});

it.each([[0, "0 s"], [59_999, "59 s"], [60_000, "1 min"], [125_000, "2 min 5 s"], [5_400_000, "1 h 30 min"], [3_605_000, "1 h"]])(
  "writes %i ms as %s",
  (ms, text) => {
    expect(formatSpan(ms)).toBe(text);
  },
);

it("keeps numbers exactly, in both directions", async () => {
  let sent = "";
  vi.stubGlobal("fetch", (_url: string, init: { body?: string }) => {
    sent = init.body ?? "";
    return Promise.resolve(new Response('{"task":{"input":{"id":12345678901234567890,"n":1.0,"m":2}},"steps":[]}'));
  });
  await api.startTask({ agent: "trip", input: '{"id":12345678901234567890}', key: "k", limits: { max_steps: 5 } });
  expect(sent).toBe('{"agent":"trip","key":"k","limits":{"max_steps":5},"input":{"id":12345678901234567890}}');
  const { task } = await api.task("t1");
  expect(JSON.stringify(task.input)).toBe('{"id":12345678901234567890,"n":1.0,"m":2}');
});
