import { describe, expect, it } from "vitest";
import { buildMap, litMachines, machineState, shownCopies, validSelection } from "./meshmap.ts";
import { makeCopy, makeCovered, makeNode, makeSnapshot, makeTraffic } from "./testdata.ts";

const { nodes } = makeSnapshot();
const services = [
  {
    name: "users",
    copies: [
      makeCopy({ id: "n2/users/9001", node_id: "n2", node_name: "laptop-b" }),
      makeCopy({}),
      makeCopy({ id: "gone/users/9001", node_id: "gone", node_name: "old-laptop", routable: false }),
    ],
  },
  { name: "alerts", copies: [makeCopy({ id: "n3/alerts/9004", service: "alerts", node_id: "n3", node_name: "laptop-c", routable: false })] },
];

describe("buildMap", () => {
  const map = buildMap(nodes, services, makeTraffic());
  const machine = (id: string) => map.machines.find((m) => m.node.id === id);

  it("adds up what the copies of a machine handle", () => {
    expect(machine("n2")?.handled).toEqual({ requests: 30, perSecond: 3, failed: 1, share: 0.75 });
    expect(machine("n1")?.ownPerSecond).toBe(1);
    expect(machine("n1")?.entry?.per_second).toBe(4);
    expect(map.services.find((s) => s.name === "users")?.requests).toBe(40);
  });

  it("shows nothing for a machine that did not report, and names it", () => {
    expect(machine("n3")).toMatchObject({ figures: "none", entry: null, handled: null, lastReport: "2027-01-01T00:00:00Z" });
    expect(map.missing.map((m) => m.name)).toEqual(["laptop-c"]);
  });

  it("counts a machine that the answer does not know yet as missing", () => {
    const joined = buildMap([...nodes, makeNode({ id: "n4", name: "laptop-d" })], services, makeTraffic());
    expect(joined.missing).toContainEqual({ id: "n4", name: "laptop-d", lastReport: null });
  });

  it("keeps lines for pairs of different machines, and closes those to a machine that is down", () => {
    const links = [...makeTraffic().links, { from: "n1", to: "n3", requests: 4, per_second: 9, failed: 4 }, { from: "n1", to: "gone", requests: 1, per_second: 1, failed: 0 }];
    expect(buildMap(nodes, services, makeTraffic({ links })).links.map((l) => [l.toName, l.open])).toEqual([
      ["laptop-c", false],
      ["laptop-b", true],
    ]);
  });

  it("lists copies whose machine is not in the list", () => {
    expect(map.strays.map((c) => c.machine)).toEqual(["old-laptop"]);
  });

  it("waits for numbers instead of showing zero", () => {
    const waiting = buildMap(nodes, services, null);
    expect(waiting.machines.map((m) => [m.figures, m.handled])).toEqual(Array(3).fill(["waiting", null]));
    expect(waiting.services[0]?.requests).toBeNull();
    expect(waiting.missing).toEqual([]);
  });

  it("does not take a machine that has not counted yet for one without requests", () => {
    const some = buildMap(nodes, services, makeTraffic(makeCovered(10, 0, 4)));
    expect(some.machines.map((m) => [m.figures, m.handled === null])).toEqual([["known", false], ["waiting", true], ["known", false]]);
    expect(some.partial).toEqual([{ name: "laptop-b", seconds: 0 }, { name: "laptop-c", seconds: 4 }]);
    expect(some.missing).toEqual([]);
    expect(some.coveredSeconds).toBe(10);

    const none = buildMap(nodes, services, makeTraffic(makeCovered(0, 0, 0)));
    expect(none.coveredSeconds).toBe(0);
    expect(none.links).toEqual([]);
    expect(none.services[0]?.requests).toBeNull();
  });

  it("still names a machine that does not report while the others start to count", () => {
    const traffic = makeTraffic();
    const starting = { ...traffic, nodes: traffic.nodes.map((n) => ({ ...n, covered_seconds: 0 })) };
    const early = buildMap(nodes, services, starting);
    expect(early.machines.map((m) => m.figures)).toEqual(["waiting", "waiting", "none"]);
    expect(early.missing.map((m) => m.name)).toEqual(["laptop-c"]);
  });

  it("has no share without requests", () => {
    expect(buildMap(nodes, services, makeTraffic({ copies: [] })).machines[0]?.handled?.share).toBeNull();
  });

  it("lights the machines that a selection concerns", () => {
    expect(litMachines(null, map)).toBeNull();
    expect(litMachines({ kind: "machine", id: "n2" }, map)).toEqual(new Set(["n2", "n1"]));
    expect(litMachines({ kind: "service", service: "alerts" }, map)).toEqual(new Set(["n3"]));
  });

  it("drops a selection whose subject is gone", () => {
    expect(validSelection({ kind: "machine", id: "n9" }, map)).toBeNull();
    expect(validSelection({ kind: "copy", id: "x", service: "users" }, map)).toBeNull();
    expect(validSelection({ kind: "service", service: "users" }, map)).not.toBeNull();
  });

  it("keeps copies with a problem when it cuts the list", () => {
    const copies = map.services.flatMap((s) => s.copies);
    const { shown, more } = shownCopies(copies, 3);
    expect(more).toBe(2);
    expect(shown.map((c) => c.state.tone)).toEqual(["bad", "warn"]);
  });
});

it("says the state of a machine, the worst first", () => {
  expect(machineState(makeNode({ draining: true })).text).toBe("Leaving");
  expect(machineState(makeNode({ draining: true, liveness: "suspected" })).text).toBe("Slow to answer");
  expect(machineState(makeNode({ draining: true, liveness: "dead" })).text).toBe("Down");
});
