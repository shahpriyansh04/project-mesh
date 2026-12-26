import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { expect, it } from "vitest";
import type { Rule, Step, Task } from "./api.ts";
import { node, openApp, sendSnapshot, stubNode } from "./testapp.tsx";
import { makeCopy, makeSnapshot, makeStep, makeTask } from "./testdata.ts";

stubNode();

const agent = { enabled: true, max_steps: 50, max_tokens: 0, max_runtime_seconds: 3600 };

function snapshotWith(...tasks: Task[]) {
  const task_counts: Partial<Record<Task["state"], number>> = {};
  for (const t of tasks) task_counts[t.state] = (task_counts[t.state] ?? 0) + 1;
  return { ...makeSnapshot(), tasks, task_counts, services: [{ name: "trip", copies: [makeCopy({ service: "trip", agent })] }] };
}

const waiting = makeTask({ state: "waiting_approval", waiting_since: "2027-01-01T00:01:00Z" });
const pending = (change: Partial<Step> = {}): Step => ({ ...makeStep(2), state: "waiting_approval", ...change });

function serve(task: Task, ...steps: Step[]) {
  node.answers[`GET /tasks/${task.id}`] = [200, { task: { ...task, input: { to: "Lisbon" } }, steps }];
}

async function openAt(path: string, ...tasks: Task[]) {
  history.replaceState(null, "", path);
  await openApp(snapshotWith(...tasks));
}

async function openDecision(step = pending()) {
  serve(waiting, makeStep(1), step);
  node.answers["POST /tasks/t1/steps/2/decide"] = [204, null];
  await openAt("/tasks", waiting);
  fireEvent.click(screen.getByRole("button", { name: /Review the request/ }));
  const dialog = await screen.findByRole("dialog", { name: "Allow this request of trip?" });
  return within(dialog);
}

const decideCall = "POST /tasks/t1/steps/2/decide";

it("counts the tasks that wait for a person on every page, and lists them first", async () => {
  await openAt("/", makeTask({ id: "t2" }), waiting, makeTask({ id: "t3", state: "waiting_outcome" }));
  const link = screen.getByRole("link", { name: /^Tasks/ });
  expect(link.textContent).toContain("2 to decide");
  fireEvent.click(link);
  const first = screen.getByRole("region", { name: "2 tasks wait for you" });
  expect(first.textContent).toContain("asks for your approval");
  expect(within(first).getByRole("link", { name: /Settle the outcome/ }).getAttribute("href")).toBe("/idempotency");
  expect(within(screen.getByRole("table")).getAllByRole("row")).toHaveLength(2);
});

it("shows the exact request and sends the hash of precisely that one", async () => {
  const dialog = await openDecision();
  expect(dialog.getByRole("region", { name: "The exact request" }).textContent).toContain("POST /bookings/Service");
  expect(dialog.getByLabelText("Body of the request").textContent).toBe('{"n":2}');
  expect(dialog.getByText(/any program on this computer could approve this request too/)).toBeTruthy();
  expect(dialog.queryByLabelText(/password/i)).toBeNull();
  fireEvent.click(dialog.getByRole("button", { name: "Approve" }));
  await screen.findByText("Approved. The task goes on.");
  expect(JSON.parse(node.sent[decideCall] ?? "")).toEqual({ hash: "hash-2", approve: true });
  expect(screen.queryByRole("dialog")).toBeNull();
});

it("sends a refusal", async () => {
  const dialog = await openDecision();
  fireEvent.click(dialog.getByRole("button", { name: "Refuse" }));
  await screen.findByText(/^Refused/);
  expect(JSON.parse(node.sent[decideCall] ?? "")).toEqual({ hash: "hash-2", approve: false });
});

it("shows hostile content as text, in full, with hidden characters named", async () => {
  const body = `<img src=x onerror=alert(1)> https://evil.example \u202eabc${"x".repeat(20_000)}END`;
  const dialog = await openDecision(pending({ request: { kind: "call", service: "bookings", method: "POST", path: "/\u200b?a", body } }));
  const shown = dialog.getByLabelText("Body of the request");
  expect(shown.textContent).toBe(body.replace("\u202e", "U+202E"));
  expect(shown.querySelector("img, a, script")).toBeNull();
  expect(dialog.getByText("U+200B", { selector: ".request-line *" })).toBeTruthy();
  expect(dialog.getByText(/normally invisible/)).toBeTruthy();
  expect(dialog.getByText(/20,0\d\d bytes, 1 line/)).toBeTruthy();
});

it("says that a body is not text instead of guessing", async () => {
  const request = { kind: "call" as const, service: "bookings", method: "POST", path: "/", body_base64: "/wA=" };
  const dialog = await openDecision(pending({ request }));
  expect(dialog.getByText("2 bytes, not text")).toBeTruthy();
  expect(dialog.getByLabelText("Body of the request").textContent).toBe("/wA=");
});

it("shows a request that changed on the node again instead of deciding", async () => {
  const dialog = await openDecision();
  node.answers[decideCall] = [409, { error: { code: "conflict", message: "the request differs" } }];
  serve(waiting, makeStep(1), pending({ hash: "other", request: { kind: "call", service: "payments", method: "POST", path: "/", body: "new" } }));
  fireEvent.click(dialog.getByRole("button", { name: "Approve" }));
  expect((await dialog.findByRole("alert")).textContent).toContain("The request has changed. Nothing was decided.");
  expect(dialog.getByLabelText("Body of the request").textContent).toBe("new");
  expect(dialog.queryByRole("button", { name: "Approve" })).toBeNull();

  node.answers[decideCall] = [204, null];
  fireEvent.click(dialog.getByRole("button", { name: "I have read the new request" }));
  fireEvent.click(dialog.getByRole("button", { name: "Approve" }));
  await screen.findByText("Approved. The task goes on.");
  expect(JSON.parse(node.sent[decideCall] ?? "")).toEqual({ hash: "other", approve: true });
});

it("takes away the decision when the live feed brings another request", async () => {
  const dialog = await openDecision();
  serve(waiting, makeStep(1), makeStep(2), pending({ number: 3, hash: "hash-3" }));
  sendSnapshot(snapshotWith({ ...waiting, updated_at: "2027-01-01T00:02:00Z" }));
  await dialog.findByText("The request has changed.");
  expect(dialog.queryByRole("button", { name: "Approve" })).toBeNull();
  expect(node.calls.filter((c) => c.endsWith("/decide"))).toEqual([]);
});

it("says so when the task no longer waits", async () => {
  const dialog = await openDecision();
  const cancelled = makeTask({ state: "cancelled", updated_at: "2027-01-01T00:02:00Z" });
  serve(cancelled, makeStep(1), pending());
  sendSnapshot(snapshotWith(cancelled));
  await dialog.findByText(/no longer waits for an approval/);
  expect(dialog.queryByRole("button", { name: "Approve" })).toBeNull();
});

it("asks for the password where a decision needs it, and stays on the page", async () => {
  const session = { login_required: false, authenticated: true, decisions_need_login: true, logged_in: false };
  node.answers["GET /session"] = [200, session];
  node.answers["POST /login"] = [401, { error: { code: "wrong_password", message: "wrong password" } }];
  const dialog = await openDecision();
  expect(dialog.queryByText(/any program on this computer/)).toBeNull();
  const approve = dialog.getByRole<HTMLButtonElement>("button", { name: "Log in and approve" });
  expect(approve.disabled).toBe(true);
  const password = dialog.getByLabelText(/Dashboard password/);
  fireEvent.change(password, { target: { value: "x" } });
  fireEvent.click(approve);
  expect((await dialog.findByRole("alert")).textContent).toBe("Wrong password.");
  expect(node.calls).not.toContain(decideCall);

  node.answers["POST /login"] = [204, null];
  node.answers["GET /session"] = [200, { ...session, logged_in: true }];
  fireEvent.click(dialog.getByRole("button", { name: "Log in and approve" }));
  await screen.findByText("Approved. The task goes on.");
  expect(node.calls.indexOf("POST /login")).toBeLessThan(node.calls.indexOf(decideCall));
  expect(screen.getByRole("button", { name: "Log out" })).toBeTruthy();
});

it("asks for the password again when the login has expired", async () => {
  const session = { login_required: false, authenticated: true, decisions_need_login: true, logged_in: true };
  node.answers["GET /session"] = [200, session];
  const dialog = await openDecision();
  node.answers[decideCall] = [401, { error: { code: "login_required", message: "log in first" } }];
  node.answers["GET /session"] = [200, { ...session, logged_in: false }];
  fireEvent.click(dialog.getByRole("button", { name: "Approve" }));
  await dialog.findByLabelText(/Dashboard password/);
  expect(dialog.getByRole("button", { name: "Log in and approve" })).toBeTruthy();
});

it("shows a takeover as a break between turns", async () => {
  const task = makeTask({ turn: 3, owner_name: "laptop-b", tokens: 1200, limits: { max_steps: 50, max_tokens: 2000, max_runtime_seconds: 3600 } });
  serve(task, makeStep(1, { tokens: 1200 }), makeStep(2, { response: { status_code: 503 } }), makeStep(3, { turn: 3, state: "started" }));
  await openAt("/tasks/t1", task);
  const first = await screen.findByRole("region", { name: "Turn 1, machine not recorded" });
  expect(within(first).getAllByRole("listitem")).toHaveLength(2);
  expect(first.textContent).toContain("answered 503");
  const second = screen.getByRole("region", { name: "Turn 3 on laptop-b" });
  expect(second.textContent).toContain("1 turn before this one ended without a new step.");
  expect(second.textContent).toContain("The first 2 steps were already saved and did not run again.");
  expect(second.textContent).toContain("waits for the answer");
  expect(screen.getByText("of 2,000")).toBeTruthy();
});

it("opens the content of a step, the input and the result only on demand", async () => {
  const task = makeTask({ state: "completed" });
  const long = "y".repeat(9000);
  node.answers["GET /tasks/t1"] = [200, {
    task: { ...task, input: { to: "Lisbon" }, result: { booked: "<b>yes</b>" } },
    steps: [makeStep(1, { response: { status_code: 200, body: long } })],
  }];
  await openAt("/tasks/t1", task);
  await screen.findByRole("heading", { level: 1, name: "trip has finished" });
  expect(document.body.textContent).not.toContain("Lisbon");
  fireEvent.click(screen.getByRole("button", { name: "Input" }));
  expect(screen.getByLabelText("Input").textContent).toContain('"to": "Lisbon"');
  fireEvent.click(screen.getByRole("button", { name: "Result" }));
  expect(screen.getByLabelText("Result").textContent).toContain("<b>yes</b>");
  fireEvent.click(screen.getByRole("button", { name: "Details of step 1" }));
  const body = screen.getByLabelText("Answer body of step 1");
  expect(body.textContent).toHaveLength(4000);
  fireEvent.click(screen.getByRole("button", { name: "Cut here. Show all 9,000 characters" }));
  expect(body.textContent).toBe(long);
  expect(screen.queryByRole("button", { name: "Cancel task" })).toBeNull();
});

it("links an unclear outcome to the view that settles it", async () => {
  const task = makeTask({ state: "waiting_outcome", reason: "timeout" });
  serve(task, makeStep(1), makeStep(2, { state: "started" }));
  const record = {
    service: "bookings", method: "POST", path: "/", key: "mesh…", state: "unknown", attempt_id: "a1", owner_node: "n3",
    reason: "timeout", hook_phase: "finished", retry_allowed: false, created_at: "2027-01-01T00:00:00Z", updated_at: "2027-01-01T00:00:00Z",
  };
  const other = { ...record, attempt_id: "a2", service: "payments" };
  node.answers["GET /idempotency"] = [200, { counts: { unknown: 2, in_progress: 0, completed: 0 }, open: [record, other] }];
  await openAt("/tasks/t1", task);
  fireEvent.click(await screen.findByRole("link", { name: "Settle the outcome" }));
  const table = await screen.findByRole("table", { name: "Open records" });
  expect(within(table).getAllByRole("button", { name: /Settle/ })).toHaveLength(1);
});

it("cancels only after a confirmation", async () => {
  const task = makeTask();
  serve(task, makeStep(1));
  node.answers["POST /tasks/t1/cancel"] = [409, { error: { code: "conflict", message: "the task has already ended" } }];
  await openAt("/tasks/t1", task);
  fireEvent.click(await screen.findByRole("button", { name: "Cancel task" }));
  expect(node.calls).not.toContain("POST /tasks/t1/cancel");
  const dialog = within(screen.getByRole("dialog", { name: "Cancel this task of trip" }));
  fireEvent.click(dialog.getByRole("button", { name: "Cancel task" }));
  expect((await dialog.findByRole("alert")).textContent).toBe("The task has already ended.");
  node.answers["POST /tasks/t1/cancel"] = [204, null];
  fireEvent.click(dialog.getByRole("button", { name: "Cancel task" }));
  await screen.findByText("Cancelled the task of trip.");
});

it("starts a task and does not start a second one on a repeat", async () => {
  await openAt("/tasks");
  expect(screen.getByText("No tasks yet.")).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "Start a task" }));
  const dialog = within(screen.getByRole("dialog", { name: "Start a task" }));
  fireEvent.change(dialog.getByLabelText("Input for the agent, as JSON"), { target: { value: '{"to":"Rome"}' } });
  fireEvent.change(dialog.getByLabelText("Minutes"), { target: { value: "1.5" } });
  const submit = () => fireEvent.click(dialog.getByRole("button", { name: "Start task" }));
  const sent = () => JSON.parse(node.sent["POST /tasks"] ?? "{}") as { key: string };

  node.answers["POST /tasks"] = [503, { error: { code: "commit_unknown", message: "It may have been saved" } }];
  submit();
  await dialog.findByRole("alert");
  const { key } = sent();
  expect(sent()).toEqual({ agent: "trip", key, limits: { max_runtime_seconds: 90 }, input: { to: "Rome" } });
  expect(key).toHaveLength(32);

  node.answers["POST /tasks"] = [201, makeTask({ state: "queued" })];
  serve(makeTask({ state: "queued", turn: 0, steps: 0 }));
  submit();
  await screen.findByRole("heading", { level: 1, name: "trip waits for a machine" });
  expect(sent().key).toBe(key);
  expect(location.pathname).toBe("/tasks/t1");
});

it("explains a task that does not exist", async () => {
  await openAt("/tasks/gone");
  expect(await screen.findByText("There is no such task.")).toBeTruthy();
});

it("keeps the new fields of a rule when it is edited", async () => {
  const rule: Rule = { method: "POST", path: "/model/*", idempotency_key: "optional", timeout_ms: 300_000, repeatable: true, approval: "required" };
  node.answers["GET /rules"] = [200, { rules: [rule] }];
  node.answers["PUT /rules"] = [200, rule];
  await openAt("/rules");
  const row = (await screen.findAllByRole("row")).at(-1);
  expect(row?.textContent).toContain("needs approvalsafe to repeatup to 5 min");
  fireEvent.click(screen.getByRole("button", { name: /Edit/ }));
  fireEvent.click(screen.getByRole("checkbox", { name: /Safe to repeat/ }));
  fireEvent.change(screen.getByLabelText(/Time limit/), { target: { value: "0.5" } });
  fireEvent.click(screen.getByRole("button", { name: "Save rule" }));
  await waitFor(() => expect(node.calls).toContain("PUT /rules"));
  expect(JSON.parse(node.sent["PUT /rules"] ?? "")).toEqual({
    method: "POST", path: "/model/*", idempotency_key: "optional", timeout_ms: 500, approval: "required",
  });
  await act(() => Promise.resolve());
});

it("shows which copies are agents", async () => {
  await openAt("/");
  fireEvent.click(screen.getByRole("button", { name: "trip" }));
  expect(screen.getByRole("list", { name: "Copies of trip" }).textContent).toContain("Agent: up to 50 steps, no token limit, 1 h");
});

it("asks for the password when the node wants a login for a weaker rule", async () => {
  const session = { login_required: false, authenticated: true, decisions_need_login: true, logged_in: false };
  const rule: Rule = { method: "POST", path: "/bookings", idempotency_key: "required", approval: "required" };
  node.answers["GET /session"] = [200, session];
  node.answers["GET /rules"] = [200, { rules: [rule] }];
  const refusal: [number, unknown] = [401, { error: { code: "login_required", message: "log in first: it weakens an approval" } }];
  node.answers["PUT /rules"] = refusal;
  node.answers["DELETE /rules"] = refusal;
  node.answers["POST /login"] = [204, null];
  await openAt("/rules");
  fireEvent.click(await screen.findByRole("button", { name: /Edit/ }));
  fireEvent.click(screen.getByRole("checkbox", { name: /Needs approval/ }));
  expect(screen.queryByLabelText(/Dashboard password/)).toBeNull();
  fireEvent.click(screen.getByRole("button", { name: "Save rule" }));
  const password = await screen.findByLabelText(/Dashboard password/);
  expect(screen.getByRole("alert").textContent).toContain("weakens an approval");
  expect(screen.getByRole<HTMLInputElement>("checkbox", { name: /Needs approval/ }).checked).toBe(false);
  fireEvent.change(password, { target: { value: "x" } });
  node.answers["PUT /rules"] = [200, rule];
  fireEvent.click(screen.getByRole("button", { name: "Log in and save" }));
  await screen.findByText(/^Saved the rule/);

  fireEvent.click(screen.getByRole("button", { name: /Remove/ }));
  fireEvent.click(screen.getByRole("button", { name: "Remove rule" }));
  await screen.findByRole("button", { name: "Log in and remove" });
});
