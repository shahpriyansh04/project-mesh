/** Joins the live cluster state with the counted traffic, for the map. */

import type { Copy, Counts, EntryCounts, MeshNode, MeshTraffic, Service } from "./api.ts";
import { byName, copyState, type CopyState } from "./format.ts";
import { formatSplit } from "./traffic.ts";

export interface MapCopy {
  copy: Copy;
  state: CopyState;
  machine: string;
  /** Null while the numbers are not known. */
  counts: (Counts & { share: number | null }) | null;
  /** The share as text. Those of one service add up to 100%. Null without requests. */
  percent: string | null;
}

export interface Handled {
  requests: number;
  perSecond: number;
  failed: number;
  /** The part of all requests sent to copies, or null if there were none. */
  share: number | null;
}

export interface Machine {
  node: MeshNode;
  copies: MapCopy[];
  /** "waiting": nothing is counted yet. "none": it did not report. Neither may look like zero. */
  figures: "waiting" | "none" | "known";
  lastReport: string | null;
  coveredSeconds: number;
  /** Requests that entered here, from clients and from services on this machine. */
  entry: EntryCounts | null;
  /** Requests that its copies got, from any machine. */
  handled: Handled | null;
  /** The part of those that it sent itself, in requests per second. */
  ownPerSecond: number;
}

export interface MapService {
  name: string;
  copies: MapCopy[];
  requests: number | null;
}

export interface MapLink {
  from: string;
  to: string;
  fromName: string;
  toName: string;
  requests: number;
  perSecond: number;
  failed: number;
  /** Requests can still go this way: neither end is down. */
  open: boolean;
}

export interface MissingMachine {
  id: string;
  name: string;
  lastReport: string | null;
}

/** A machine that reports, but has counted for less than the window, as after a restart. */
export interface PartialMachine {
  name: string;
  seconds: number;
}

export interface MeshMap {
  /** The longest time that a machine has counted for. 0 means that there are no numbers yet. */
  coveredSeconds: number;
  partial: PartialMachine[];
  machines: Machine[];
  services: MapService[];
  /** Between two different machines of the list. */
  links: MapLink[];
  /** Copies whose machine is not in the list. */
  strays: MapCopy[];
  /** Machines that the totals leave out. */
  missing: MissingMachine[];
}

export type Selection =
  | { kind: "machine"; id: string }
  | { kind: "copy"; id: string; service: string }
  | { kind: "service"; service: string }
  | null;

export function buildMap(nodes: MeshNode[], services: Service[], answer: MeshTraffic | null): MeshMap {
  const coveredSeconds = Math.max(0, ...(answer?.nodes ?? []).map((n) => (n.reported ? n.covered_seconds : 0)));
  // Zeros from machines that have measured no time say nothing.
  const traffic = coveredSeconds > 0 ? answer : null;
  const sorted = [...nodes].sort(byName);
  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  const reports = new Map(answer?.nodes.map((n) => [n.node_id, n]));
  const entries = new Map(traffic?.entries.map((e) => [e.node_id, e]));
  const countsById = new Map(traffic?.copies.map((c) => [c.copy_id, c]));

  const copiesOf = (service: Service): MapCopy[] => {
    const copies = service.copies
      .map((copy) => ({
        copy,
        state: copyState(copy, nodeById.get(copy.node_id)),
        machine: nodeById.get(copy.node_id)?.name ?? (copy.node_name || copy.node_id),
        counts: countsById.get(copy.id) ?? null,
      }))
      .sort((a, b) => byName({ name: a.machine }, { name: b.machine }) || a.copy.port - b.copy.port);
    const split = formatSplit(copies.map((c) => c.counts?.share ?? 0));
    return copies.map((c, i) => ({ ...c, percent: c.counts?.share == null ? null : (split[i] ?? null) }));
  };

  const mapServices = [...services].sort(byName).map((service) => {
    const copies = copiesOf(service);
    return { name: service.name, copies, requests: traffic && sum(copies, (c) => c.counts?.requests ?? 0) };
  });
  const allCopies = mapServices.flatMap((s) => s.copies);
  const sent = sum(traffic?.copies ?? [], (c) => c.requests);

  const machines = sorted.map((node): Machine => {
    const copies = allCopies.filter((c) => c.copy.node_id === node.id);
    const report = reports.get(node.id);
    const reported = report?.reported === true;
    const known = reported && report.covered_seconds > 0;
    const requests = sum(copies, (c) => c.counts?.requests ?? 0);
    return {
      node,
      copies,
      figures: known ? "known" : answer && !reported ? "none" : "waiting",
      lastReport: report?.last_report ?? null,
      coveredSeconds: report?.covered_seconds ?? 0,
      entry: known ? (entries.get(node.id) ?? null) : null,
      handled: known
        ? {
            requests,
            perSecond: sum(copies, (c) => c.counts?.per_second ?? 0),
            failed: sum(copies, (c) => c.counts?.failed ?? 0),
            share: sent > 0 ? requests / sent : null,
          }
        : null,
      ownPerSecond: traffic?.links.find((l) => l.from === node.id && l.to === node.id)?.per_second ?? 0,
    };
  });

  const links = (traffic?.links ?? []).flatMap((link): MapLink[] => {
    const from = nodeById.get(link.from);
    const to = nodeById.get(link.to);
    if (!from || !to || from === to) return [];
    const open = from.liveness !== "dead" && to.liveness !== "dead";
    const { requests, failed, per_second: perSecond } = link;
    return [{ from: from.id, to: to.id, fromName: from.name, toName: to.name, requests, perSecond, failed, open }];
  });

  return {
    coveredSeconds,
    partial: machines
      .filter((m) => answer && m.figures !== "none" && m.coveredSeconds < answer.window_seconds)
      .map((m) => ({ name: m.node.name, seconds: m.coveredSeconds })),
    machines,
    services: mapServices,
    links: links.sort((a, b) => b.perSecond - a.perSecond),
    strays: allCopies.filter((c) => !nodeById.has(c.copy.node_id)),
    missing: answer ? missingFrom(answer, sorted) : [],
  };
}

/** Also counts a machine that the answer does not know yet, or that has just been removed. */
function missingFrom(traffic: MeshTraffic, nodes: MeshNode[]): MissingMachine[] {
  const reports = new Map(traffic.nodes.map((n) => [n.node_id, n]));
  const names = new Map(nodes.map((n) => [n.id, n.name]));
  return [...new Set([...names.keys(), ...reports.keys()])]
    .filter((id) => !reports.get(id)?.reported)
    .map((id) => ({ id, name: names.get(id) ?? id, lastReport: reports.get(id)?.last_report ?? null }));
}

/** A selection ends with the thing that was selected. */
export function validSelection(selection: Selection, map: MeshMap): Selection {
  switch (selection?.kind) {
    case "machine":
      return map.machines.some((m) => m.node.id === selection.id) ? selection : null;
    case "copy":
      return map.services.some((s) => s.copies.some((c) => c.copy.id === selection.id)) ? selection : null;
    case "service":
      return map.services.some((s) => s.name === selection.service) ? selection : null;
    case undefined:
      return null;
  }
}

/** The machines that the selection concerns, or null if nothing is selected. */
export function litMachines(selection: Selection, map: MeshMap): Set<string> | null {
  if (!selection) return null;
  if (selection.kind !== "machine") {
    const service = map.services.find((s) => s.name === selection.service);
    return new Set(service?.copies.map((c) => c.copy.node_id));
  }
  const { id } = selection;
  const peers = map.links.flatMap((l) => (l.from === id ? [l.to] : l.to === id ? [l.from] : []));
  return new Set([id, ...peers]);
}

const severity = { bad: 0, warn: 1, ok: 2 };

/** Cuts a long list of copies. Those with a problem stay. */
export function shownCopies(copies: MapCopy[], limit: number): { shown: MapCopy[]; more: number } {
  if (copies.length <= limit) return { shown: copies, more: 0 };
  const urgent = [...copies].sort((a, b) => severity[a.state.tone] - severity[b.state.tone]).slice(0, limit - 1);
  return { shown: copies.filter((c) => urgent.includes(c)), more: copies.length - urgent.length };
}

export interface MachineState {
  tone: "ok" | "warn" | "bad";
  text: string;
}

export function machineState({ liveness, draining }: MeshNode): MachineState {
  if (liveness === "dead") return { tone: "bad", text: "Down" };
  if (liveness === "suspected") return { tone: "warn", text: "Slow to answer" };
  return draining ? { tone: "warn", text: "Leaving" } : { tone: "ok", text: "Answering" };
}

function sum<T>(items: T[], value: (item: T) => number): number {
  return items.reduce((total, item) => total + value(item), 0);
}
