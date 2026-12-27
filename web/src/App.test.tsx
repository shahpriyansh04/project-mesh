import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { expect, it } from "vitest";
import { App } from "./App.tsx";
import { node, openApp, stubNode } from "./testapp.tsx";
import { FakeSocket, makeCopy, makeSnapshot } from "./testdata.ts";

stubNode();
const open = (status = {}) => openApp(makeSnapshot(status));

it("asks for a password and explains a wrong one", async () => {
  node.answers["GET /session"] = [200, { login_required: true, authenticated: false }];
  node.answers["POST /login"] = [401, { error: { code: "wrong_password", message: "wrong password" } }];
  render(<App />);
  fireEvent.change(await screen.findByLabelText("Password"), { target: { value: "x" } });
  fireEvent.click(screen.getByRole("button", { name: "Log in" }));
  expect((await screen.findByRole("alert")).textContent).toBe("Wrong password.");
  expect(FakeSocket.all).toHaveLength(0);

  node.answers["POST /login"] = [204, null];
  node.answers["GET /session"] = [200, { login_required: true, authenticated: true }];
  fireEvent.click(screen.getByRole("button", { name: "Log in" }));
  await screen.findByRole("button", { name: "Log out" });
});

it("blocks a removal that would break the majority", async () => {
  node.answers["GET /nodes/n2/removal-check"] = [200, { allowed: false, reason: "removal would break the voting majority" }];
  await open();
  fireEvent.click(screen.getByRole("button", { name: "Details of laptop-b" }));
  fireEvent.click(screen.getByRole("button", { name: "Remove laptop-b" }));
  const dialog = await screen.findByRole("dialog", { name: "Remove laptop-b" });
  await within(dialog).findByText("Removal would break the voting majority.");
  expect(within(dialog).getByRole<HTMLButtonElement>("button", { name: "Remove machine" }).disabled).toBe(true);
  expect(node.calls).not.toContain("DELETE /nodes/n2");
});

it("offers to remove a machine that is down, and does so after the check allows it", async () => {
  node.answers["GET /nodes/n3/removal-check"] = [200, { allowed: true, reason: "" }];
  node.answers["DELETE /nodes/n3"] = [204, null];
  await open();
  fireEvent.click(screen.getByRole("button", { name: "Remove laptop-c" }));
  await screen.findByText("Enough voting machines remain.");
  fireEvent.click(screen.getByRole("button", { name: "Remove machine" }));
  await screen.findByText("laptop-c was removed.");
  expect(node.calls).toContain("DELETE /nodes/n3");
  expect(screen.queryByRole("dialog")).toBeNull();
});

it("shows the faults view only if the node enables it", async () => {
  await open();
  fireEvent.click(screen.getByRole("link", { name: "Settings" }));
  expect(screen.queryByRole("link", { name: "Faults" })).toBeNull();
  act(() => FakeSocket.last.send({ type: "snapshot", ...makeSnapshot({ faults_enabled: true }) }));
  expect(screen.getByRole("link", { name: "Faults" })).toBeTruthy();
});

it("warns when there is no leader and when the feed is lost", async () => {
  await open({ has_leader: false, leader_id: "" });
  expect(screen.getByRole("alert").textContent).toContain("Protected requests are stopped");
  fireEvent.click(screen.getByRole("link", { name: "Traffic" }));
  expect(screen.getByRole("alert").textContent).toContain("The cluster has no leader.");
  act(() => FakeSocket.last.onclose?.());
  expect(screen.getByRole("alert").textContent).toContain("The live feed is lost.");
  fireEvent.click(screen.getByRole("link", { name: "Overview" }));
  expect(screen.getAllByText("laptop-b").length).toBeGreaterThan(0);
});

it("needs an explicit confirmation to settle an unknown request", async () => {
  const record = {
    service: "payments", method: "POST", path: "/charge", key: "cust…", state: "unknown", attempt_id: "a1", owner_node: "n3",
    reason: "timeout", hook_phase: "finished", retry_allowed: false, created_at: "2027-01-01T00:00:00Z", updated_at: "2027-01-01T00:00:00Z",
  };
  node.answers["GET /idempotency"] = [200, { counts: { unknown: 1, in_progress: 0, completed: 5 }, open: [record] }];
  node.answers["POST /idempotency/resolve"] = [204, null];
  await open();
  fireEvent.click(await screen.findByRole("link", { name: /Protection/ }));
  fireEvent.click(await screen.findByRole("button", { name: /Settle/ }));
  fireEvent.click(screen.getByRole("radio", { name: /did not run/ }));
  const save = screen.getByRole<HTMLButtonElement>("button", { name: "Allow one retry" });
  expect(save.disabled).toBe(true);
  fireEvent.click(screen.getByRole("checkbox"));
  expect(save.disabled).toBe(false);
  fireEvent.click(save);
  await screen.findByText(/One retry with the same key is allowed/);
  expect(node.calls).toContain("POST /idempotency/resolve");
});

it("opens the overview at the address of a former view", async () => {
  history.replaceState(null, "", "/services");
  await open();
  expect(screen.getByRole("heading", { level: 1 }).textContent).toBe("Ready for your first service");
});

it("shows the copies of a service and offers to remove one", async () => {
  await open();
  const copy = makeCopy({ healthy: false, routable: false });
  act(() => FakeSocket.last.send({ type: "snapshot", ...makeSnapshot(), services: [{ name: "users", copies: [copy] }] }));
  fireEvent.click(screen.getByRole("button", { name: "Show its copies" }));
  const copies = screen.getByRole("list", { name: "Copies of users" });
  expect(copies.textContent).toContain("Failing its health check");
  fireEvent.click(within(copies).getByRole("button", { name: /Remove/ }));
  expect(screen.getByRole("dialog")).toBeTruthy();
});
