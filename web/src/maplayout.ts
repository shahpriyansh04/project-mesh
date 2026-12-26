/** Places the machines of the map and routes the lines between them. All in px. */

export interface Box {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface Point {
  x: number;
  y: number;
}

export interface Route {
  /** SVG path data. */
  d: string;
  /** The tip of the arrow, and where it points in degrees. */
  tip: Point & { angle: number };
  label: Point & { anchor: "start" | "middle" | "end" };
}

export interface MapLayout {
  width: number;
  height: number;
  boxes: Box[];
  /** The way in from outside, for each box. */
  entries: Route[];
}

/** Lines between more machines than this would only hide each other. */
export const maxLinked = 5;
/** With more machines than this, a line has its number only while one of its machines is selected. */
export const maxLabelled = 4;
/** Below this width the machines are stacked. */
export const minLinkedWidth = 640;
/** More copies than this are shown in two columns, without their numbers. */
export const maxCopyRows = 6;
/** The most copies that a machine lists. */
export const maxCopies = 16;

const rowsFor: Record<number, number[]> = { 1: [1], 2: [2], 3: [1, 2], 4: [2, 2], 5: [1, 2, 2] };
const entryLength = 28;
const lane = 9;
const arrow = 7;
const cornerRadius = 44;

/** Must match .map-machine in the styles. */
export function boxHeight(copies: number): number {
  const list = copies <= maxCopyRows ? Math.max(1, copies) * 25 : Math.ceil(Math.min(copies, maxCopies) / 2) * 24;
  return 126 + list;
}

/** Up to maxLinked machines: rows of one or two, so that no line has to cross a box. */
export function layoutMachines(width: number, copyCounts: number[]): MapLayout {
  const rows = rowsFor[copyCounts.length] ?? [];
  // Five leave room for the lines from the first row to the last.
  const boxWidth = Math.min(270, Math.round(width * (copyCounts.length === 5 ? 0.305 : 0.335)));
  const heights = copyCounts.map(boxHeight);
  const boxes: Box[] = [];
  let y = entryLength + 4;
  rows.forEach((size, row) => {
    const first = boxes.length;
    const rowHeights = heights.slice(first, first + size);
    // The last of three rows moves in, away from the lines of the first.
    const inset = row === 2 ? Math.round(width * 0.11) : size === 2 && rows.length === 1 ? Math.round(width * 0.06) : 0;
    rowHeights.forEach((height, column) => {
      const x = size === 1 ? (width - boxWidth) / 2 : column === 0 ? inset : width - inset - boxWidth;
      boxes.push({ x: Math.round(x), y, width: boxWidth, height });
    });
    // One machine above two sends its lines around the corners, which needs less room.
    y += Math.max(...rowHeights) + (rows.length === 2 && row === 0 && size === 1 ? 48 : 84);
  });
  const lastRow = rows.length - 1;
  const rowOf = rows.flatMap((size, row) => Array<number>(size).fill(row));
  const entries = boxes.map((box, i) => {
    const row = rowOf[i] ?? 0;
    const middle = row > 0 && row < lastRow;
    const x = middle ? (box.x < width / 2 ? box.x + 30 : box.x + box.width - 30) : box.x + box.width / 2;
    return row === lastRow && row > 0
      ? straight({ x, y: box.y + box.height + entryLength }, { x, y: box.y + box.height + 2 })
      : straight({ x, y: box.y - entryLength }, { x, y: box.y - 2 });
  });
  const bottom = Math.max(0, ...boxes.map((b) => b.y + b.height));
  return { width, height: bottom + (lastRow > 0 ? entryLength + 4 : 10), boxes, entries };
}

/** The line from one box to another. The two directions keep to their own side. */
export function routeLink({ boxes, width }: MapLayout, from: number, to: number): Route | null {
  const a = boxes[from];
  const b = boxes[to];
  if (!a || !b) return null;
  // Only the first of three or five machines has a row of its own above two others.
  if (boxes.length % 2 === 1 && Math.min(from, to) === 0 && Math.max(from, to) <= 2) {
    return from === 0 ? aroundCorner(a, b, width, true) : aroundCorner(b, a, width, false);
  }
  const level = a.y === b.y ? a.y + Math.min(a.height, b.height) / 2 : null;
  const start = { x: a.x + a.width / 2, y: level ?? a.y + a.height / 2 };
  const end = { x: b.x + b.width / 2, y: level ?? b.y + b.height / 2 };
  const length = Math.hypot(end.x - start.x, end.y - start.y);
  const u = { x: (end.x - start.x) / length, y: (end.y - start.y) / length };
  const side = { x: -u.y * lane, y: u.x * lane };
  const p = { x: start.x + side.x, y: start.y + side.y };
  const q = { x: end.x + side.x, y: end.y + side.y };
  const out = exit(a, p, u) + 2;
  const into = exit(b, q, { x: -u.x, y: -u.y }) + 3;
  // Never in the middle, where the lines of other pairs cross. The way up to the
  // first machine passes close to the second row, so its number goes further on.
  const at = level !== null ? 0.5 : to === 0 && boxes.length > maxLabelled ? 0.6 : 0.32;
  return straight({ x: p.x + u.x * out, y: p.y + u.y * out }, { x: q.x - u.x * into, y: q.y - u.y * into }, at);
}

/** labelAt is the part of the way at which the number stands. */
function straight(from: Point, to: Point, labelAt = 0.5): Route {
  const length = Math.hypot(to.x - from.x, to.y - from.y);
  const u = { x: (to.x - from.x) / length, y: (to.y - from.y) / length };
  const end = { x: to.x - u.x * arrow, y: to.y - u.y * arrow };
  const side = { x: -u.y, y: u.x };
  return {
    d: `M${round(from.x)} ${round(from.y)}L${round(end.x)} ${round(end.y)}`,
    tip: { x: round(to.x), y: round(to.y), angle: round((Math.atan2(u.y, u.x) * 180) / Math.PI) },
    label: {
      x: round(from.x + u.x * length * labelAt + side.x * 9),
      y: round(from.y + u.y * length * labelAt + side.y * 14 + 4),
      anchor: side.x > 0.4 ? "start" : side.x < -0.4 ? "end" : "middle",
    },
  };
}

/** From the side of the upper box to the top of the lower one, or back. */
function aroundCorner(upper: Box, lower: Box, width: number, down: boolean): Route {
  const left = lower.x + lower.width / 2 < width / 2;
  const sign = left ? -1 : 1;
  // Traffic keeps to its right: on the left side, the way down is the outer one.
  const outer = down === left;
  const shift = outer ? lane : -lane;
  const x = lower.x + lower.width / 2 + sign * shift;
  const y = upper.y + upper.height / 2 - shift;
  const radius = cornerRadius + shift;
  const sideX = left ? upper.x : upper.x + upper.width;
  const top = lower.y;
  const label = { x: round(x + sign * (outer ? 10 : -10)), y: round((y + radius + top) / 2 + 4), anchor: left === outer ? ("end" as const) : ("start" as const) };
  if (down) {
    return {
      d: `M${round(sideX + sign * 2)} ${round(y)}H${round(x - sign * radius)}Q${round(x)} ${round(y)} ${round(x)} ${round(y + radius)}V${round(top - 3 - arrow)}`,
      tip: { x: round(x), y: round(top - 3), angle: 90 },
      label,
    };
  }
  return {
    d: `M${round(x)} ${round(top - 2)}V${round(y + radius)}Q${round(x)} ${round(y)} ${round(x - sign * radius)} ${round(y)}H${round(sideX + sign * (3 + arrow))}`,
    tip: { x: round(sideX + sign * 3), y: round(y), angle: left ? 0 : 180 },
    label,
  };
}

/** How far a ray from inside the box goes until it leaves it. */
function exit(box: Box, p: Point, u: Point): number {
  const x = u.x > 0 ? (box.x + box.width - p.x) / u.x : u.x < 0 ? (box.x - p.x) / u.x : Infinity;
  const y = u.y > 0 ? (box.y + box.height - p.y) / u.y : u.y < 0 ? (box.y - p.y) / u.y : Infinity;
  return Math.min(x, y);
}

const round = (n: number): number => Math.round(n * 10) / 10;

/** 1.5 to 7 px. The square root keeps small streams visible beside large ones. */
export function strokeFor(perSecond: number, busiest: number): number {
  return busiest > 0 ? round(1.5 + 5.5 * Math.sqrt(Math.min(1, perSecond / busiest))) : 1.5;
}

/** How dense the dots on a line are. Few steps, so that they rarely jump. */
export function flowFor(perSecond: number, busiest: number): "few" | "some" | "many" {
  const part = busiest > 0 ? perSecond / busiest : 0;
  return part > 0.55 ? "many" : part > 0.2 ? "some" : "few";
}
