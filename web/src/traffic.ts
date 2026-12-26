/** Figures about the requests of the last minute. */

import type { MeshEvent, RequestInfo } from "./api.ts";
import { formatCount } from "./format.ts";

export const windowMs = 60_000;
/** The feed keeps this many requests, which can be less than a minute of them. */
const feedLimit = 500;

export interface Entry {
  seq: number;
  at: number;
  request: RequestInfo;
}

export interface Traffic {
  entries: Entry[];
  /** How far back the entries really reach. */
  spanMs: number;
}

export interface Figures {
  perMinute: number;
  /** Null without requests. */
  median: number | null;
  p95: number | null;
  failedShare: number | null;
}

export function recentTraffic(events: MeshEvent[], now: number): Traffic {
  const entries = events.flatMap((e) => (e.request ? [{ seq: e.seq, at: Date.parse(e.time), request: e.request }] : []));
  const oldest = entries.at(-1);
  const cut = events.length >= feedLimit && oldest !== undefined && now - oldest.at < windowMs;
  return {
    entries: entries.filter((e) => now - e.at <= windowMs),
    spanMs: cut ? Math.max(1000, now - oldest.at) : windowMs,
  };
}

export const failed = (request: RequestInfo): boolean => request.status >= 500;

/** The node part of a copy ID, or nothing if no copy answered. */
export const nodeIdOf = (request: RequestInfo): string => request.copy?.split("/")[0] ?? "";

export function figuresOf(entries: Entry[], spanMs: number): Figures {
  if (entries.length === 0) return { perMinute: 0, median: null, p95: null, failedShare: null };
  const durations = entries.map((e) => e.request.duration_ms).sort((a, b) => a - b);
  const quantile = (q: number) => durations[Math.min(durations.length - 1, Math.floor(q * durations.length))] ?? null;
  return {
    perMinute: Math.round((entries.length * windowMs) / spanMs),
    median: quantile(0.5),
    p95: quantile(0.95),
    failedShare: entries.filter((e) => failed(e.request)).length / entries.length,
  };
}

/** Only none is 0%, and only all is 100%. */
export function formatShare(share: number): string {
  const percent = share * 100;
  if (percent > 0 && percent < 0.1) return "<0.1%";
  if (percent >= 99.5 && percent < 100) return ">99%";
  return `${percent > 0 && percent < 9.95 ? percent.toFixed(1) : percent.toFixed(0)}%`;
}

/** The parts of one whole in whole percent, rounded so that they add up. */
export function formatSplit(shares: number[]): string[] {
  const percents = shares.map((share) => share * 100);
  const whole = percents.map(Math.floor);
  const left = Math.round(percents.reduce((a, b) => a + b, 0)) - whole.reduce((a, b) => a + b, 0);
  // The largest remainders are rounded up.
  const order = percents.map((percent, i) => ({ i, rest: percent % 1 })).sort((a, b) => b.rest - a.rest);
  for (const { i } of order.slice(0, Math.max(0, left))) whole[i] = (whole[i] ?? 0) + 1;
  return whole.map((percent, i) => {
    const share = shares[i] ?? 0;
    if (percent === 0 && share > 0) return "<1%";
    return percent === 100 && share < 1 ? ">99%" : `${percent}%`;
  });
}

/** Requests per second. Few requests must not look like none. */
export function formatRate(perSecond: number): string {
  if (perSecond === 0) return "0/s";
  if (perSecond < 0.1) return "<0.1/s";
  return `${perSecond < 9.95 ? perSecond.toFixed(1) : formatCount(Math.round(perSecond))}/s`;
}
