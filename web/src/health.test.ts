import { describe, expect, it } from "vitest";
import type { MeshNode, OpenRecord, Service, Snapshot, Status } from "./api.ts";
import { assess } from "./health.ts";
import { makeCopy, makeNode, makeStatus } from "./testdata.ts";

const users: Service = { name: "users", copies: [makeCopy({}), makeCopy({ id: "n2/users/9001", node_id: "n2", node_name: "laptop-b" })] };

const node = (id: string, name: string, change: Partial<MeshNode> = {}) => makeNode({ id, name, ...change });

function cluster(change: { status?: Partial<Status>; b?: Partial<MeshNode>; c?: Partial<MeshNode>; services?: Service[] } = {}): Snapshot {
  return {
    status: makeStatus(change.status ?? {}),
    nodes: [
      node("n1", "laptop-a", { raft_role: "leader", self: true }),
      node("n2", "laptop-b", change.b),
      node("n3", "laptop-c", change.c),
    ],
    services: change.services ?? [users],
    tasks: [],
    task_counts: {},
  };
}

const unknown: OpenRecord = {
  service: "payments", method: "POST", path: "/", key: "k…", state: "unknown", attempt_id: "a", owner_node: "n1", reason: "",
  hook_phase: "finished", retry_allowed: false, created_at: "2027-01-01T00:00:00Z", updated_at: "2027-01-01T00:00:00Z",
};

describe("assess", () => {
  it("says that all is well and what may fail", () => {
    const health = assess(cluster(), []);
    expect(health).toMatchObject({ tone: "ok", headline: "All is well", findings: [] });
    expect(health.detail).toBe("users works. The cluster survives the loss of any one machine.");
  });

  it("warns about services that run on a single machine", () => {
    const tax: Service = { name: "tax", copies: [makeCopy({ service: "tax" })] };
    expect(assess(cluster({ services: [users, tax] }), []).detail).toContain("any one machine, but tax runs on only one.");
  });

  it("names a machine that is down, and that no more may fail", () => {
    const health = assess(cluster({ c: { liveness: "dead" } }), []);
    expect(health).toMatchObject({ tone: "warn", headline: "Still answering, with laptop-c down" });
    expect(health.detail).toContain("If one more voting machine stops, protected requests stop too.");
    expect(health.findings.map((f) => f.action?.kind)).toEqual(["remove"]);
  });

  it("blames the machine for services that ran only there", () => {
    const only = (name: string): Service => ({ name, copies: [makeCopy({ service: name, node_id: "n3", routable: false })] });
    const health = assess(cluster({ c: { liveness: "dead" }, services: [users, only("tax"), only("mail")] }), []);
    expect(health).toMatchObject({ tone: "bad", headline: "2 services are not answering" });
    expect(health.findings.map((f) => f.key)).toEqual(["down n3"]);
    expect(health.findings[0]?.detail).toContain("It ran the last copy of tax and mail.");
  });

  it("reports a silent service on a machine that is up", () => {
    const tax: Service = { name: "tax", copies: [makeCopy({ service: "tax", healthy: false, routable: false })] };
    const health = assess(cluster({ services: [users, tax] }), []);
    expect(health).toMatchObject({ tone: "bad", headline: "tax is not answering" });
    expect(health.findings[0]).toMatchObject({ detail: "laptop-a: failing its health check", action: { kind: "service", name: "tax" } });
  });

  it("puts a lost majority and a missing leader first", () => {
    const dead = { liveness: "dead" } as const;
    expect(assess(cluster({ b: dead, c: dead }), []).detail).toContain("1 of 3 voting machines answer and 2 are needed.");
    const electing = assess(cluster({ status: { has_leader: false } }), []);
    expect(electing).toMatchObject({ tone: "bad", headline: "Protected requests are stopped" });
    expect(electing.detail).toContain("electing");
  });

  it("asks for a decision on an unclear request", () => {
    const health = assess(cluster(), [unknown, { ...unknown, retry_allowed: true }]);
    expect(health).toMatchObject({ tone: "warn", headline: "1 request needs your decision" });
    expect(health.findings[0]?.action).toEqual({ kind: "settle" });
  });

  it("reports a machine being checked and a service with fewer copies", () => {
    expect(assess(cluster({ b: { liveness: "suspected" } }), []).headline).toBe("Checking on laptop-b");
    const half: Service = { name: "users", copies: [makeCopy({}), makeCopy({ id: "x", healthy: false, routable: false })] };
    expect(assess(cluster({ services: [half] }), []).headline).toBe("All services answer, on fewer copies");
  });

  it("welcomes a cluster without services", () => {
    expect(assess(cluster({ services: [] }), [])).toMatchObject({ tone: "ok", headline: "Ready for your first service" });
  });
});
