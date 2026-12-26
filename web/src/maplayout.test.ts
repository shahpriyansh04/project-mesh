import { describe, expect, it } from "vitest";
import { boxHeight, flowFor, layoutMachines, maxLinked, minLinkedWidth, routeLink, strokeFor, type Box } from "./maplayout.ts";

const overlap = (a: Box, b: Box) => a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height;

/** Points along the lines and curves of a path with absolute M, L, H, V and Q. */
function pointsOf(d: string): { x: number; y: number }[] {
  let at = { x: 0, y: 0 };
  return [...d.matchAll(/([MLHVQ])([^MLHVQ]*)/g)].flatMap(([, command, args = ""]) => {
    const n = args.trim().split(/\s+/).map(Number);
    const from = at;
    if (command === "H") at = { x: n[0] ?? 0, y: from.y };
    else if (command === "V") at = { x: from.x, y: n[0] ?? 0 };
    else at = { x: n.at(-2) ?? 0, y: n.at(-1) ?? 0 };
    const to = at;
    if (command === "M") return [to];
    return Array.from({ length: 21 }, (_, i) => ({ x: from.x + ((to.x - from.x) * i) / 20, y: from.y + ((to.y - from.y) * i) / 20 }));
  });
}

describe("layoutMachines", () => {
  const cases = [[4], [0, 9], [5, 4, 3], [16, 16, 16], [3, 3, 3, 1], [9, 10, 10, 10, 9], [1, 6, 2, 0, 3]];
  it.each(cases.flatMap((counts) => [minLinkedWidth, 756, 1100].map((width) => ({ counts, width }))))(
    "keeps $counts copies at $width px apart and inside",
    ({ counts, width }) => {
      const layout = layoutMachines(width, counts);
      expect(layout.boxes).toHaveLength(counts.length);
      layout.boxes.forEach((box, i) => {
        expect(box.x).toBeGreaterThanOrEqual(0);
        expect(box.x + box.width).toBeLessThanOrEqual(width);
        expect(box.y + box.height).toBeLessThanOrEqual(layout.height);
        expect(layout.boxes.some((other, k) => k !== i && overlap(box, other))).toBe(false);
      });
    },
  );

  it("grows with the copies up to a limit", () => {
    expect(boxHeight(5)).toBeGreaterThan(boxHeight(2));
    expect(boxHeight(0)).toBe(boxHeight(1));
    expect(boxHeight(200)).toBe(boxHeight(16));
  });
});

describe("routeLink", () => {
  it.each([2, 3, 4, maxLinked])("draws no line through a machine, with %i machines", (count) => {
    const layout = layoutMachines(756, Array<number>(count).fill(4));
    for (let from = 0; from < count; from++) {
      for (let to = 0; to < count; to++) {
        if (from === to) continue;
        const points = pointsOf(routeLink(layout, from, to)?.d ?? "");
        expect(points.length).toBeGreaterThan(2);
        const crossed = points.filter((p) => layout.boxes.some((b) => p.x > b.x && p.x < b.x + b.width && p.y > b.y && p.y < b.y + b.height));
        expect(crossed).toEqual([]);
      }
    }
  });

  it("gives each direction its own line", () => {
    const layout = layoutMachines(756, [4, 4, 4]);
    expect(routeLink(layout, 0, 1)?.d).not.toBe(routeLink(layout, 1, 0)?.d);
    expect(routeLink(layout, 1, 2)?.tip.angle).toBe(0);
    expect(Math.abs(routeLink(layout, 2, 1)?.tip.angle ?? 0)).toBe(180);
  });

  it("knows no line to a machine that is not on the map", () => {
    expect(routeLink(layoutMachines(756, [1, 1]), 0, -1)).toBeNull();
  });
});

it("draws more traffic thicker and denser", () => {
  expect(strokeFor(0, 0)).toBe(1.5);
  expect(strokeFor(10, 10)).toBe(7);
  expect(strokeFor(1, 10)).toBeGreaterThan(strokeFor(0.1, 10));
  expect([flowFor(1, 10), flowFor(3, 10), flowFor(9, 10), flowFor(0, 0)]).toEqual(["few", "some", "many", "few"]);
});
