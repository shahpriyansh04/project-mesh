/** Runs the whole dashboard in a test against stubbed answers of the node. */

import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, vi } from "vitest";
import type { Snapshot } from "./api.ts";
import { App } from "./App.tsx";
import { FakeSocket, makeSnapshot } from "./testdata.ts";

export type Answer = [status: number, body: unknown];

export const node = {
  /** By method and path without the query, such as "GET /session". */
  answers: {} as Record<string, Answer>,
  calls: [] as string[],
  /** The body of the last call, by method and path. */
  sent: {} as Record<string, string>,
};

/** Call this at the top of a test file. */
export function stubNode(): void {
  beforeEach(() => {
    history.replaceState(null, "", "/");
    FakeSocket.all = [];
    node.calls = [];
    node.sent = {};
    node.answers = {
      "GET /session": [200, { login_required: false, authenticated: true, decisions_need_login: false, logged_in: false }],
      "GET /requests": [200, { events: [] }],
      "GET /mesh-requests": [200, { nodes: [], events: [] }],
      "GET /events": [200, { events: [] }],
      "GET /idempotency": [200, { counts: { unknown: 0, in_progress: 0, completed: 0 }, open: [] }],
    };
    vi.stubGlobal("WebSocket", FakeSocket);
    vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
      const call = `${init.method ?? "GET"} ${url.replace("/api/v1", "").replace(/\?.*/, "")}`;
      node.calls.push(call);
      if (typeof init.body === "string") node.sent[call] = init.body;
      const [status, body] = node.answers[call] ?? [404, { error: { code: "not_found", message: "not stubbed" } }];
      return Promise.resolve(new Response(body === null ? null : JSON.stringify(body), { status }));
    });
    // jsdom has no layout and only partial dialog support.
    vi.stubGlobal("scrollTo", () => undefined);
    Element.prototype.scrollIntoView = () => undefined;
    HTMLDialogElement.prototype.showModal = function () {
      this.open = true;
    };
    HTMLDialogElement.prototype.close = function () {
      this.open = false;
    };
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });
}

export function sendSnapshot(snapshot: Snapshot): void {
  act(() => FakeSocket.last.send({ type: "snapshot", ...snapshot }));
}

export async function openApp(snapshot = makeSnapshot()): Promise<void> {
  render(<App />);
  await screen.findByText("Loading the cluster state…");
  // The text is on screen a moment before the effect that connects has run.
  await waitFor(() => FakeSocket.last);
  sendSnapshot(snapshot);
}
