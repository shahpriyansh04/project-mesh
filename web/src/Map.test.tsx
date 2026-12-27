import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { MeshContext, type Mesh } from "./mesh.ts";
import { makeCopy, makeCovered, makeNode, makeSnapshot, makeTraffic } from "./testdata.ts";
import { MapView } from "./views/Map.tsx";

type Answer = () => Promise<Response>;
const json = (body: unknown, status = 200): Answer => () => Promise.resolve(new Response(JSON.stringify(body), { status }));
let answers: Record<string, Answer>;

beforeEach(() => {
  vi.useFakeTimers();
  answers = { "10": json(makeTraffic()), "60": json(makeTraffic({ window_seconds: 60, ...makeCovered(60, 60, 60), ingress: { ...makeTraffic().ingress, replayed: 55 } })) };
  vi.stubGlobal("fetch", (url: string) => (answers[url.split("window=")[1] ?? ""] ?? json({}, 404))());
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe = () => undefined;
      disconnect = () => undefined;
    },
  );
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

function makeMesh(connection: "live" | "lost" = "live"): Mesh {
  const copies = [makeCopy({}), makeCopy({ id: "n2/users/9001", node_id: "n2", node_name: "laptop-b" })];
  return {
    ...makeSnapshot(),
    services: [{ name: "users", copies }],
    feed: { connection, snapshot: null, updatedAt: 0, retryAt: 0, clockSkew: 0, requests: [], events: [] },
    idempotency: { data: null, error: null, reload: () => Promise.resolve() },
    session: { login_required: false, authenticated: true, decisions_need_login: false, logged_in: false },
    reloadSession: () => Promise.resolve(),
  };
}

const page = (mesh: Mesh) => (
  <MeshContext value={mesh}>
    <MapView />
  </MeshContext>
);
const settle = (ms = 0) => act(() => vi.advanceTimersByTimeAsync(ms));

async function open(mesh = makeMesh()) {
  const view = render(page(mesh));
  await settle();
  return view;
}

const repeats = () => screen.getByText("Repeats answered without running again").parentElement?.textContent ?? "";
const machine = (name: string) => {
  const item = screen.getByRole("button", { name }).closest("li");
  if (!item) throw new Error(`${name} is not in the list`);
  return item;
};

it("shows each machine with its state, copies and numbers", async () => {
  await open();
  expect(repeats()).toContain("7");
  expect(machine("laptop-a").textContent).toContain("Leader");
  expect(machine("laptop-b").textContent).toContain("Answering");
  expect(within(machine("laptop-b")).getByRole("button", { name: /^users/ }).textContent).toContain("75% 30");
  expect(screen.getByRole("list", { name: "Requests between machines" }).textContent).toBe("laptop-a to laptop-b: 3.0/s, 30 requests, 1 failed");
});

it("shows no numbers for a machine that does not report, and says that it is missing", async () => {
  await open();
  expect(machine("laptop-c").textContent).toMatch(/Down.*No figures.*Last report at/);
  expect(screen.getByText("The numbers leave out laptop-c.")).toBeTruthy();
});

it("selects a service, a machine and a copy, and clears with Escape", async () => {
  await open();
  const service = screen.getByRole("button", { name: /^users 40 requests/ });
  fireEvent.click(service);
  expect(service.getAttribute("aria-expanded")).toBe("true");
  expect(screen.getByRole("list", { name: "Copies of users" }).textContent).toMatch(/laptop-a.*25%10.*laptop-b.*75%30/);
  expect(machine("laptop-c").className).toContain("dim");
  expect(machine("laptop-b").className).not.toContain("dim");

  const name = screen.getByRole("button", { name: "laptop-b" });
  fireEvent.click(name);
  expect(name.getAttribute("aria-pressed")).toBe("true");
  expect(screen.getByRole("region", { name: "laptop-b" }).textContent).toContain("Share of all requests75%");

  fireEvent.click(within(machine("laptop-a")).getByRole("button", { name: /^users/ }));
  expect(screen.getByRole("region", { name: "users on laptop-a" }).textContent).toContain("Share of users25%");

  fireEvent.keyDown(document.body, { key: "Escape" });
  expect(screen.queryByRole("region", { name: "users on laptop-a" })).toBeNull();
  expect(machine("laptop-c").className).not.toContain("dim");
});

it("puts no control inside another, so that every one works from the keyboard", async () => {
  const { container } = await open();
  expect(container.querySelector("button button, button a, a button, [tabindex='-1'] button")).toBeNull();
  for (const button of screen.getAllByRole("button")) {
    button.focus();
    expect(document.activeElement).toBe(button);
  }
});

it("never shows the numbers of the other window", async () => {
  await open();
  let answer: (response: Response) => void = () => undefined;
  const late = await answers["60"]?.();
  answers["60"] = () => new Promise((resolve) => (answer = resolve));
  fireEvent.click(screen.getByRole("button", { name: "60 s" }));
  await settle();
  expect(repeats()).toMatch(/–.*counting/);
  expect(machine("laptop-a").textContent).not.toContain("4.0/s");
  if (late) answer(late);
  await settle();
  expect(repeats()).toContain("55");
  expect(repeats()).toContain("last 60 s");
});

const idle = { ingress: { requests: 0, per_second: 0, failed: 0, replayed: 0, p50_ms: null, p95_ms: null }, entries: [], copies: [], links: [] };

it("counts instead of claiming silence when no machine has measured any time", async () => {
  answers["10"] = json(makeTraffic({ ...idle, ...makeCovered(0, 0, 0) }));
  await open();
  expect(repeats()).toMatch(/–.*counting/);
  expect(document.body.textContent).not.toMatch(/No requests|0\/s|just started/);
});

it("says who has counted for less than the window", async () => {
  answers["10"] = json(makeTraffic({ ...idle, ...makeCovered(10, 3, 10) }));
  await open();
  expect(screen.getByText("laptop-b has counted for only 3 s")).toBeTruthy();
  expect(screen.getByText("No requests counted so far.")).toBeTruthy();

  answers["10"] = json(makeTraffic({ ...idle, ...makeCovered(4, 3, 4) }));
  await settle(2000);
  expect(screen.getByText("laptop-a, laptop-b and laptop-c have counted for less than 10 s")).toBeTruthy();
  expect(repeats()).toContain("in the last 4 s");

  answers["10"] = json(makeTraffic({ ...idle, ...makeCovered(10, 10, 10) }));
  await settle(2000);
  expect(screen.queryByText(/counted for/)).toBeNull();
  expect(screen.getByText("No requests in the last 10 s.")).toBeTruthy();
});

it("shows dashes on a machine that has just started to count", async () => {
  answers["10"] = json(makeTraffic(makeCovered(10, 0, 10)));
  await open();
  expect(screen.getByText("laptop-b has just started to count")).toBeTruthy();
  expect(machine("laptop-b").textContent).toMatch(/Enters here–Handles–/);
  expect(machine("laptop-b").textContent).not.toContain("75%");
});

it("returns the focus to what opened the details", async () => {
  await open();
  const name = screen.getByRole("button", { name: "laptop-b" });
  fireEvent.click(name);
  screen.getByRole("button", { name: /^Close/ }).focus();
  fireEvent.click(screen.getByRole("button", { name: /^Close/ }));
  expect(document.activeElement).toBe(name);

  const copy = within(machine("laptop-a")).getByRole("button", { name: /^users/ });
  fireEvent.click(copy);
  screen.getByRole("button", { name: /^Close/ }).focus();
  fireEvent.keyDown(document.activeElement ?? document.body, { key: "Escape" });
  expect(document.activeElement).toBe(copy);
});

it("leaves the focus alone when Escape is pressed outside of the details", async () => {
  await open();
  fireEvent.click(screen.getByRole("button", { name: "laptop-b" }));
  const other = screen.getByRole("button", { name: "60 s" });
  other.focus();
  fireEvent.keyDown(other, { key: "Escape" });
  expect(document.activeElement).toBe(other);
});

it("removes the numbers when they cannot be loaded, and brings them back", async () => {
  await open();
  answers["10"] = json({ error: { code: "internal", message: "could not count" } }, 500);
  await settle(2000);
  expect(screen.getByRole("alert").textContent).toContain("Could not count.");
  expect(repeats()).toContain("–");
  expect(screen.queryByRole("list", { name: "Requests between machines" })).toBeNull();
  answers["10"] = json(makeTraffic());
  await settle(2000);
  expect(screen.queryByRole("alert")).toBeNull();
  expect(repeats()).toContain("7");
});

it("removes the numbers when the answers stop", async () => {
  await open();
  answers["10"] = () => new Promise(() => undefined);
  await settle(10_000);
  expect(repeats()).toMatch(/–.*counting/);
});

it("still shows numbers when each answer takes longer than the time between two polls", async () => {
  answers["10"] = () => new Promise((resolve) => setTimeout(() => resolve(new Response(JSON.stringify(makeTraffic()))), 3000));
  await open();
  await settle(3100);
  expect(repeats()).toContain("7");
});

it("shows no numbers as current once the feed is lost", async () => {
  const { rerender } = await open();
  rerender(page(makeMesh("lost")));
  expect(screen.getByRole("heading", { level: 1 }).textContent).toBe("Last known state");
  expect(repeats()).toMatch(/–.*not known now/);
  expect(machine("laptop-a").textContent).not.toContain("4.0/s");
});

it("explains a mesh without services", async () => {
  await open({ ...makeMesh(), services: [] });
  expect(screen.getByText("No services yet.")).toBeTruthy();
  expect(machine("laptop-a").textContent).toContain("No copies here");
});

it("says in words what a selected machine exchanges with the others when there are too many for lines", async () => {
  const mesh = makeMesh();
  const more = Array.from({ length: 5 }, (_, i) => makeNode({ id: `m${i}`, name: `node-${i}` }));
  await open({ ...mesh, nodes: [...mesh.nodes, ...more] });
  expect(machine("laptop-b").textContent).toContain("Handles 3.0/s");
  fireEvent.click(screen.getByRole("button", { name: "laptop-a" }));
  expect(machine("laptop-b").textContent).toContain("gets 3.0/s");
  expect(machine("node-4").className).toContain("dim");
});
