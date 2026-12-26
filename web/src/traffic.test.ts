import { expect, it } from "vitest";
import type { MeshEvent, RequestInfo } from "./api.ts";
import { makeEvent } from "./testdata.ts";
import { figuresOf, formatRate, formatShare, formatSplit, nodeIdOf, recentTraffic } from "./traffic.ts";

const now = Date.parse("2027-01-01T01:00:00Z");

function requestAt(seq: number, secondsAgo: number, change: Partial<RequestInfo> = {}): MeshEvent {
  const event = makeEvent(seq, "request");
  if (!event.request) throw new Error("not a request");
  return { ...event, time: new Date(now - secondsAgo * 1000).toISOString(), request: { ...event.request, ...change } };
}

it("keeps the requests of the last minute", () => {
  const traffic = recentTraffic([requestAt(3, 1), requestAt(2, 59), requestAt(1, 61)], now);
  expect(traffic.entries.map((e) => e.seq)).toEqual([3, 2]);
  expect(traffic.spanMs).toBe(60_000);
});

it("scales the rate when the feed holds less than a minute", () => {
  const events = Array.from({ length: 500 }, (_, i) => requestAt(500 - i, (i + 1) * 0.06));
  const { entries, spanMs } = recentTraffic(events, now);
  expect(spanMs).toBe(30_000);
  expect(figuresOf(entries, spanMs).perMinute).toBe(1000);
});

it("computes the figures", () => {
  const events = [4, 3, 2, 1].map((ms) => requestAt(ms, ms, { duration_ms: ms, status: ms === 1 ? 503 : 200 }));
  const { entries, spanMs } = recentTraffic(events, now);
  expect(figuresOf(entries, spanMs)).toEqual({ perMinute: 4, median: 3, p95: 4, failedShare: 0.25 });
  expect(figuresOf([], spanMs).median).toBeNull();
});

it("reads the node from a copy ID", () => {
  const request = requestAt(1, 0).request;
  if (!request) throw new Error("not a request");
  expect(nodeIdOf(request)).toBe("");
  expect(nodeIdOf({ ...request, copy: "n2/users/9001" })).toBe("n2");
});

it.each([
  [0, "0%"],
  [0.004, "0.4%"],
  [0.25, "25%"],
  [0.0004, "<0.1%"],
  [0.0996, "10%"],
  [0.99, "99%"],
  [0.999, ">99%"],
  [1, "100%"],
])("formats the share %s", (share, want) => expect(formatShare(share)).toBe(want));

it("shows few requests per second as more than none", () => {
  expect([0, 0.03, 0.5, 9.94, 9.96, 1234.5].map(formatRate)).toEqual(["0/s", "<0.1/s", "0.5/s", "9.9/s", "10/s", `${(1235).toLocaleString()}/s`]);
});

it("rounds the parts of a whole so that they add up", () => {
  expect(formatSplit([0.475, 0.525])).toEqual(["48%", "52%"]);
  expect(formatSplit([1 / 3, 1 / 3, 1 / 3])).toEqual(["34%", "33%", "33%"]);
  expect(formatSplit([0.29, 0.07, 0.64])).toEqual(["29%", "7%", "64%"]);
  expect(formatSplit([0.0004, 0.9996])).toEqual(["<1%", ">99%"]);
  expect(formatSplit([0, 1])).toEqual(["0%", "100%"]);
  // The rest went to a copy that is not in the list yet.
  expect(formatSplit([0.3, 0.2])).toEqual(["30%", "20%"]);
  expect(formatSplit([])).toEqual([]);
});
