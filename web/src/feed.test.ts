import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { setLoginRequiredHandler, type MeshEvent } from "./api.ts";
import { Feed, mergeEvents } from "./feed.ts";
import { FakeSocket, makeEvent, makeSnapshot } from "./testdata.ts";

let feed: Feed;
let history: MeshEvent[];
let sessionOver: boolean;

beforeEach(() => {
  vi.useFakeTimers();
  FakeSocket.all = [];
  history = [];
  sessionOver = false;
  vi.stubGlobal("WebSocket", FakeSocket);
  vi.stubGlobal("fetch", (url: string) => {
    if (sessionOver) return Promise.resolve(Response.json({ error: { code: "login_required", message: "log in first" } }, { status: 401 }));
    const events = url.startsWith("/api/v1/events") ? history : [];
    return Promise.resolve(Response.json({ events }));
  });
  feed = new Feed();
  feed.connect();
});

afterEach(() => {
  feed.close();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

const seqs = () => feed.getState().events.map((e) => e.seq);

it("is live after the first snapshot", () => {
  expect(feed.getState().connection).toBe("connecting");
  FakeSocket.last.send({ type: "snapshot", ...makeSnapshot() });
  expect(feed.getState()).toMatchObject({ connection: "live", snapshot: { status: { name: "laptop-a" } } });
});

it("merges history with events that arrive meanwhile and batches updates", async () => {
  history = [makeEvent(2), makeEvent(1)];
  const updates = vi.fn();
  FakeSocket.last.onopen?.();
  FakeSocket.last.send({ type: "event", event: makeEvent(2) });
  FakeSocket.last.send({ type: "event", event: makeEvent(3) });
  FakeSocket.last.send({ type: "event", event: makeEvent(4, "request") });
  feed.subscribe(updates);
  await vi.advanceTimersByTimeAsync(300);
  expect(seqs()).toEqual([3, 2, 1]);
  expect(feed.getState().requests.map((e) => e.seq)).toEqual([4]);
  expect(updates.mock.calls.length).toBeLessThanOrEqual(2);
});

it("reconnects with a growing delay and keeps the old state", async () => {
  FakeSocket.last.send({ type: "snapshot", ...makeSnapshot() });
  FakeSocket.last.onclose?.();
  expect(feed.getState().connection).toBe("lost");
  expect(feed.getState().snapshot).not.toBeNull();
  await vi.advanceTimersByTimeAsync(1000);
  expect(FakeSocket.all).toHaveLength(2);
  FakeSocket.last.onclose?.();
  await vi.advanceTimersByTimeAsync(1500);
  expect(FakeSocket.all).toHaveLength(2);
  await vi.advanceTimersByTimeAsync(500);
  expect(FakeSocket.all).toHaveLength(3);
});

it("treats silence as a lost connection", async () => {
  const first = FakeSocket.last;
  first.send({ type: "snapshot", ...makeSnapshot() });
  await vi.advanceTimersByTimeAsync(12_000);
  expect(feed.getState().connection).toBe("lost");
  expect(first.closed).toBe(true);
});

it("replaces old events when the node has restarted", async () => {
  history = [makeEvent(90)];
  FakeSocket.last.onopen?.();
  await vi.advanceTimersByTimeAsync(0);
  history = [makeEvent(1)];
  FakeSocket.last.onclose?.();
  await vi.advanceTimersByTimeAsync(1000);
  FakeSocket.last.onopen?.();
  await vi.advanceTimersByTimeAsync(0);
  expect(seqs()).toEqual([1]);
});

it("reports a session that has ended", async () => {
  const handler = vi.fn();
  setLoginRequiredHandler(handler);
  sessionOver = true;
  FakeSocket.last.onclose?.();
  await vi.advanceTimersByTimeAsync(0);
  expect(handler).toHaveBeenCalled();
});

it("keeps merged lists bounded", () => {
  const many = Array.from({ length: 800 }, (_, i) => makeEvent(i));
  const merged = mergeEvents(many, many);
  expect(merged).toHaveLength(500);
  expect(merged[0]?.seq).toBe(799);
});
