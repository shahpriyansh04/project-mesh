import { describe, expect, it } from "vitest";
import type { Copy, MeshNode, Status } from "./api.ts";
import { copyState, formatAge, formatCountdown, formatDuration, matches, quorumOf } from "./format.ts";
import { makeNode, makeStatus } from "./testdata.ts";

describe("time", () => {
  it.each([
    [900, "0 s"],
    [59_000, "59 s"],
    [60_000, "1 min"],
    [47 * 3_600_000, "47 h"],
    [48 * 3_600_000, "2 d"],
    [-5, "0 s"],
  ])("formats an age of %d ms as %s", (ms, want) => expect(formatAge(ms)).toBe(want));

  it("formats a countdown that never goes below zero", () => {
    expect(formatCountdown(600_900)).toBe("10:00");
    expect(formatCountdown(9_000)).toBe("0:09");
    expect(formatCountdown(-1)).toBe("0:00");
  });

  it("formats durations with useful precision", () => {
    expect([0.42, 12.3, 1530].map(formatDuration)).toEqual(["0.4 ms", "12 ms", "1.53 s"]);
  });
});

describe("quorumOf", () => {
  const cluster = (...liveness: MeshNode["liveness"][]): [Status, MeshNode[]] => [
    makeStatus({ voters: liveness.length }),
    liveness.map((l, i) => makeNode({ id: `n${i}`, liveness: l, raft_role: i === 0 ? "leader" : "voter" })),
  ];

  it.each([
    [cluster("alive"), { up: 1, needed: 1, spare: 0 }],
    [cluster("alive", "alive", "alive"), { up: 3, needed: 2, spare: 1 }],
    [cluster("alive", "suspected", "dead"), { up: 2, needed: 2, spare: 0 }],
    [cluster("alive", "dead", "dead"), { up: 1, needed: 2, spare: -1 }],
  ])("case %#", ([status, nodes], want) => expect(quorumOf(status, nodes)).toMatchObject(want));

  it("ignores nodes without a vote", () => {
    const [status, nodes] = cluster("alive", "alive", "alive");
    expect(quorumOf(status, [...nodes, makeNode({ id: "x", raft_role: "nonvoter", liveness: "dead" })]).up).toBe(3);
  });
});

describe("copyState", () => {
  const copy = (change: Partial<Copy>): Copy => ({
    id: "n1/a/h:1",
    service: "a",
    node_id: "n1",
    node_name: "n1",
    address: "h",
    port: 1,
    health_path: "/",
    healthy: true,
    routable: false,
    ...change,
  });

  it.each([
    [copy({ routable: true }), makeNode({}), "answering"],
    [copy({ routable: true }), makeNode({ liveness: "suspected" }), "answering, last resort"],
    [copy({}), makeNode({ liveness: "suspected" }), "slow to answer"],
    [copy({}), makeNode({ liveness: "dead" }), "down"],
    [copy({}), makeNode({ draining: true }), "leaving"],
    [copy({ healthy: false }), makeNode({}), "failing its health check"],
  ])("case %#", (c, node, want) => expect(copyState(c, node).text).toBe(want));
});

it("matches every word in any field", () => {
  expect(matches("post pay", "POST", "/payments")).toBe(true);
  expect(matches("post cart", "POST", "/payments")).toBe(false);
  expect(matches("", "x")).toBe(true);
});
