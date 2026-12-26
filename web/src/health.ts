/** Turns the cluster state into one sentence, and a list of what needs a person. */

import type { MeshNode, OpenRecord, Snapshot, Status } from "./api.ts";
import { copyState, needsOperator, plural, quorumOf, routableCount } from "./format.ts";

export type HealthTone = "ok" | "warn" | "bad";

export type FindingAction = { kind: "remove"; node: MeshNode } | { kind: "service"; name: string } | { kind: "settle" };

export interface Finding {
  key: string;
  tone: "warn" | "bad";
  title: string;
  detail: string;
  action?: FindingAction;
}

export interface Health {
  tone: HealthTone;
  headline: string;
  detail: string;
  findings: Finding[];
}

export function assess({ status, nodes, services }: Snapshot, open: OpenRecord[]): Health {
  const quorum = quorumOf(status, nodes);
  const down = nodes.filter((n) => n.liveness === "dead");
  const checking = nodes.filter((n) => n.liveness === "suspected");
  const silent = services.filter((s) => routableCount(s) === 0);
  const isDown = (id: string) => nodes.find((n) => n.id === id)?.liveness === "dead";
  // One dead machine is one problem, however many services ran only there.
  const lost = silent.filter((s) => s.copies.length > 0 && s.copies.every((c) => isDown(c.node_id)));
  const unclear = open.filter(needsOperator).length;
  const nodeById = new Map(nodes.map((n) => [n.id, n]));

  // A copy on a machine that is down is a consequence, not a finding of its own.
  const partial = services.filter(
    (s) => routableCount(s) > 0 && s.copies.some((c) => !c.routable && nodeById.get(c.node_id)?.liveness === "alive"),
  );

  const findings: Finding[] = [
    ...down.map((n) => {
      const only = lost.filter((s) => s.copies.some((c) => c.node_id === n.id)).map((s) => s.name);
      return {
        key: `down ${n.id}`,
        tone: "bad" as const,
        title: `${n.name} is down`,
        detail: `${only.length > 0 ? `It ran the last copy of ${listed(only)}. ` : ""}Start it again, or remove it for good.`,
        action: { kind: "remove" as const, node: n },
      };
    }),
    ...silent.filter((s) => !lost.includes(s)).map((s) => ({
      key: `silent ${s.name}`,
      tone: "bad" as const,
      title: `${s.name} is not answering`,
      detail: s.copies.map((c) => `${c.node_name || c.node_id}: ${copyState(c, nodeById.get(c.node_id)).text}`).join(", "),
      action: { kind: "service" as const, name: s.name },
    })),
    ...(unclear > 0
      ? [
          {
            key: "unclear",
            tone: "warn" as const,
            title: `${plural(unclear, "request")} may or may not have run`,
            detail: "Repeats are refused until you say what happened.",
            action: { kind: "settle" as const },
          },
        ]
      : []),
    ...checking.map((n) => ({
      key: `checking ${n.id}`,
      tone: "warn" as const,
      title: `${n.name} is slow to answer`,
      detail: "The other machines are checking on it.",
    })),
    ...partial.map((s) => ({
      key: `partial ${s.name}`,
      tone: "warn" as const,
      title: `${s.name} runs on fewer copies`,
      detail: `${routableCount(s)} of ${plural(s.copies.length, "copy", "copies")} answer.`,
      action: { kind: "service" as const, name: s.name },
    })),
  ];

  const answering = services.length === 1 ? `${services[0]?.name ?? ""} works.` : `All ${services.length} services work.`;
  const single = services.filter((s) => new Set(s.copies.filter((c) => c.routable).map((c) => c.node_id)).size === 1).map((s) => s.name);
  const margin = marginText(quorum.spare, status, single);
  const result = (tone: HealthTone, headline: string, detail: string): Health => ({ tone, headline, detail, findings });

  if (!status.has_leader || quorum.spare < 0) {
    return result(
      "bad",
      "Protected requests are stopped",
      quorum.spare < 0
        ? `${quorum.up} of ${plural(quorum.voters, "voting machine")} answer and ${quorum.needed} are needed. Other requests still reach copies that work.`
        : "The machines are electing a new leader, which normally takes seconds. Other requests still reach copies that work.",
    );
  }
  if (silent.length > 0) {
    const rest = services.length - silent.length;
    return result(
      "bad",
      silent.length === 1 ? `${silent[0]?.name ?? ""} is not answering` : `${silent.length} services are not answering`,
      `${rest > 0 ? `The other ${plural(rest, "service")} work. ` : ""}${margin}`,
    );
  }
  if (services.length === 0) {
    return result(down.length > 0 ? "warn" : "ok", "Ready for your first service", `Start a service, then add its address below. ${margin}`);
  }
  if (down.length > 0) {
    const who = down.length === 1 ? (down[0]?.name ?? "") : `${down.length} machines`;
    return result("warn", `Still answering, with ${who} down`, `${answering} ${margin}`);
  }
  if (checking.length > 0) {
    const who = checking.length === 1 ? (checking[0]?.name ?? "") : `${checking.length} machines`;
    return result("warn", `Checking on ${who}`, `${answering} ${margin}`);
  }
  if (unclear > 0) {
    return result("warn", `${plural(unclear, "request")} ${unclear === 1 ? "needs" : "need"} your decision`, `${answering} ${margin}`);
  }
  if (partial.length > 0) return result("warn", "All services answer, on fewer copies", margin);
  return result("ok", "All is well", `${answering} ${margin}`);
}

/** Names a few and counts the rest. */
export function listed(names: string[]): string {
  const shown = names.length > 4 ? [...names.slice(0, 3), `${names.length - 3} more`] : names;
  return shown.length < 2 ? shown.join("") : `${shown.slice(0, -1).join(", ")} and ${shown.at(-1) ?? ""}`;
}

/** What the next failure would mean. */
function marginText(spare: number, { voters, target_voters: target }: Status, single: string[]): string {
  if (spare > 0) {
    const survives = `The cluster survives the loss of ${spare === 1 ? "any one machine" : `any ${spare} machines`}`;
    return single.length > 0 ? `${survives}, but ${listed(single)} ${single.length === 1 ? "runs" : "run"} on only one.` : `${survives}.`;
  }
  if (spare < 0) return "Protected requests are refused until more machines are back.";
  if (voters < target) return `Add machines until ${target} vote, so that one can fail.`;
  return "If one more voting machine stops, protected requests stop too.";
}
