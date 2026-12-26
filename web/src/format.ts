/** Pure helpers for text and derived state. */

import type { Copy, Hook, MeshNode, OpenRecord, Rule, Service, Status } from "./api.ts";

const clock = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23",
});
const dateTime = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
const integer = new Intl.NumberFormat(undefined);

export const formatClock = (iso: string | number): string => clock.format(new Date(iso));
export const formatDateTime = (iso: string): string => dateTime.format(new Date(iso));
export const formatCount = (n: number): string => integer.format(n);

export function plural(n: number, one: string, many = `${one}s`): string {
  return `${integer.format(n)} ${n === 1 ? one : many}`;
}

/** The two largest units would be noise: one is enough to judge an age. */
export function formatAge(ms: number): string {
  const seconds = Math.max(0, Math.floor(ms / 1000));
  if (seconds < 60) return `${seconds} s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  return hours < 48 ? `${hours} h` : `${Math.floor(hours / 24)} d`;
}

/** A limit or a sum of time, with two units where the second one matters. */
export function formatSpan(ms: number): string {
  const seconds = Math.max(0, Math.floor(ms / 1000));
  const units: [number, string][] = [
    [Math.floor(seconds / 3600), "h"],
    [Math.floor(seconds / 60) % 60, "min"],
    [seconds % 60, "s"],
  ];
  const first = units.findIndex(([n]) => n > 0);
  if (first < 0) return "0 s";
  return units
    .slice(first, first + 2)
    .filter(([n]) => n > 0)
    .map(([n, unit]) => `${n} ${unit}`)
    .join(" ");
}

export function formatCountdown(ms: number): string {
  const seconds = Math.max(0, Math.floor(ms / 1000));
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}

export function formatDuration(ms: number): string {
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
  return `${ms < 10 ? ms.toFixed(1) : ms.toFixed(0)} ms`;
}

export interface Quorum {
  voters: number;
  up: number;
  needed: number;
  /** How many more voters can fail before the majority is lost. */
  spare: number;
}

export function quorumOf(status: Status, nodes: MeshNode[]): Quorum {
  const up = nodes.filter((n) => isVoter(n) && n.liveness !== "dead").length;
  const needed = Math.floor(status.voters / 2) + 1;
  return { voters: status.voters, up, needed, spare: up - needed };
}

export const isVoter = (node: MeshNode): boolean => node.raft_role === "leader" || node.raft_role === "voter";

export const hookText = (hook: Hook): string => `${hook.method} ${hook.target}`;
export const ruleId = (rule: Rule): string => `${rule.method} ${rule.path}`;
export const needsOperator = (record: OpenRecord): boolean => record.state === "unknown" && !record.retry_allowed;
export const routableCount = (service: Service): number => service.copies.filter((copy) => copy.routable).length;

export interface CopyState {
  tone: "ok" | "warn" | "bad";
  text: string;
}

/** Why a copy does or does not receive traffic. */
export function copyState(copy: Copy, node: MeshNode | undefined): CopyState {
  if (copy.routable) {
    return node?.liveness === "suspected" ? { tone: "warn", text: "answering, last resort" } : { tone: "ok", text: "answering" };
  }
  if (node?.liveness === "dead") return { tone: "bad", text: "down" };
  if (node?.draining) return { tone: "warn", text: "leaving" };
  if (!copy.healthy) return { tone: "bad", text: "failing its health check" };
  return { tone: "warn", text: node?.liveness === "suspected" ? "slow to answer" : "not in use yet" };
}

/** Case-insensitive search: every word has to occur somewhere. */
export function matches(search: string, ...fields: string[]): boolean {
  const text = fields.join(" ").toLowerCase();
  return search.toLowerCase().split(/\s+/).every((word) => text.includes(word));
}

/** node-2 comes before node-10. */
export const byName = (a: { name: string }, b: { name: string }): number => a.name.localeCompare(b.name, undefined, { numeric: true });
