import { afterEach, expect, it, vi } from "vitest";
import { api } from "./api.ts";

const bodies: string[] = [];

afterEach(() => {
  vi.unstubAllGlobals();
  bodies.length = 0;
});

function stubFetch(answer: unknown): void {
  vi.stubGlobal("fetch", (_url: string, init: { body: string }) => {
    bodies.push(init.body);
    return Promise.resolve(Response.json(answer));
  });
}

it("sends the bodies of a check as they were written", async () => {
  stubFetch({ consistent: true, findings: [] });
  await api.checkEndpoint("cart", [
    { method: "POST", path: "/cart", body: '{"id": 12345678901234567890, "n": 1.0}' },
    { method: "POST", path: "/cart", body: '"text"' },
    { method: "GET", path: "/cart", body: "" },
  ]);
  expect(bodies).toEqual([
    '{"service":"cart","confirm_test_data":true,"steps":[' +
      '{"method":"POST","path":"/cart","body":{"id": 12345678901234567890, "n": 1.0}},' +
      '{"method":"POST","path":"/cart","body":"text"},' +
      '{"method":"GET","path":"/cart"}]}',
  ]);
});

it("sends the saved response of a resolution as it was written", async () => {
  stubFetch(null);
  const response = { status_code: 201, content_type: "application/json", body: '{"id": "p1"}' };
  await api.resolve({ attempt_id: "a1", outcome: "completed", response });
  await api.resolve({ attempt_id: "a1", outcome: "not_done" });
  expect(bodies).toEqual([
    '{"attempt_id":"a1","outcome":"completed","response":{"status_code":201,"content_type":"application/json","body":{"id": "p1"}}}',
    '{"attempt_id":"a1","outcome":"not_done"}',
  ]);
});
