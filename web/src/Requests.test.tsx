import { act, fireEvent, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import type { LoggedRequest } from "./api.ts";
import { node, openApp, stubNode } from "./testapp.tsx";
import { makeEvent } from "./testdata.ts";

stubNode();
afterEach(() => void vi.useRealTimers());

function logged(nodeId: string, seq: number, path: string): LoggedRequest {
  const event = makeEvent(seq, "request");
  if (!event.request) throw new Error("not a request");
  return { ...event, node_id: nodeId, request: { ...event.request, path } };
}

const reported = (n3 = true) => [
  { node_id: "n1", reported: true },
  { node_id: "n2", reported: true },
  { node_id: "n3", reported: n3 },
];

async function openRequests(): Promise<void> {
  await openApp();
  fireEvent.click(screen.getByRole("link", { name: "Traffic" }));
}

it("shows the requests of every machine, also with equal numbers", async () => {
  node.answers["GET /mesh-requests"] = [200, { nodes: reported(), events: [logged("n2", 1, "/there"), logged("n1", 1, "/here")] }];
  await openRequests();
  const there = (await screen.findByText("/there")).closest("tr");
  expect(there?.textContent).toContain("laptop-b");
  expect(screen.getByText("/here").closest("tr")?.textContent).toContain("laptop-a");
  expect(screen.queryByText(/are missing/)).toBeNull();
});

it("says whose requests are missing", async () => {
  node.answers["GET /mesh-requests"] = [200, { nodes: reported(false), events: [] }];
  await openRequests();
  await screen.findByText("Requests that entered at laptop-c are missing, because it did not answer.");
});

it("counts what arrives from any machine while paused", async () => {
  const old = logged("n1", 50, "/old");
  node.answers["GET /mesh-requests"] = [200, { nodes: reported(), events: [old] }];
  await openRequests();
  await screen.findByText("/old");
  fireEvent.click(screen.getByRole("button", { name: "Pause" }));
  node.answers["GET /mesh-requests"] = [200, { nodes: reported(), events: [logged("n2", 2, "/new"), old] }];
  act(() => void document.dispatchEvent(new Event("visibilitychange")));
  fireEvent.click(await screen.findByRole("button", { name: "Resume (1 new)" }));
  await screen.findByText("/new");
});
