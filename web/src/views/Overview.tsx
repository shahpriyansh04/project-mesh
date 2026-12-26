import { useState } from "react";
import type { MeshNode } from "../api.ts";
import { formatClock, formatDuration, needsOperator, quorumOf } from "../format.ts";
import { assess, type Finding, type FindingAction } from "../health.ts";
import { useNow } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { figuresOf, formatShare, recentTraffic } from "../traffic.ts";
import { Go } from "../ui/Go.tsx";
import { Mark } from "../ui/Mark.tsx";
import { AddMachine, RemoveMachine } from "./MachineDialogs.tsx";
import { Machines } from "./Machines.tsx";
import { WhatRuns } from "./WhatRuns.tsx";

const shownFindings = 4;
const shownEvents = 5;

export function OverviewView() {
  const mesh = useMesh();
  const { feed, idempotency } = mesh;
  const now = useNow() - feed.clockSkew;
  const [adding, setAdding] = useState(false);
  const [removing, setRemoving] = useState<MeshNode | null>(null);
  const [openService, setOpenService] = useState("");
  const [pinnedService, setPinnedService] = useState("");
  const [allFindings, setAllFindings] = useState(false);

  const open = idempotency.data?.open ?? [];
  const health = assess(mesh, open);
  const traffic = recentTraffic(feed.requests, now);
  // One problem is already in the headline, so its remedy goes next to it.
  const [only] = health.findings.length === 1 ? health.findings : [];

  const remedy = (action: FindingAction, quiet: boolean) => {
    const className = quiet ? "quiet" : undefined;
    switch (action.kind) {
      case "remove":
        return (
          <button type="button" className={className} disabled={action.node.draining} onClick={() => setRemoving(action.node)}>
            Remove {action.node.name}
          </button>
        );
      case "service":
        return (
          <button
            type="button"
            className={className}
            onClick={() => {
              setOpenService(action.name);
              setPinnedService(action.name);
              document.getElementById("what-runs")?.scrollIntoView({ block: "start" });
            }}
          >
            Show its copies
          </button>
        );
      case "settle":
        return (
          <Go to="idempotency" className={quiet ? "quiet-link" : "button"}>
            Decide
          </Go>
        );
    }
  };

  return (
    <>
      <section className="verdict" aria-label="Health" role={health.tone === "bad" ? "alert" : undefined}>
        <div>
          <h1>{health.headline}</h1>
          <p>{health.detail}</p>
        </div>
        <div className="buttons">
          {only?.action && remedy(only.action, false)}
          <button type="button" className="primary" onClick={() => setAdding(true)}>
            Add a machine
          </button>
        </div>
      </section>

      {health.findings.length > 1 && (
        <section className="card findings" aria-label="Needs attention">
          <ul>
            {(allFindings ? health.findings : health.findings.slice(0, shownFindings)).map((finding: Finding) => (
              <li key={finding.key}>
                <Mark tone={finding.tone}>
                  <strong>{finding.title}</strong> <span className="soft">{finding.detail}</span>
                </Mark>
                {finding.action && remedy(finding.action, true)}
              </li>
            ))}
          </ul>
          {health.findings.length > shownFindings && (
            <button type="button" className="quiet" onClick={() => setAllFindings(!allFindings)}>
              {allFindings ? "Show fewer" : `Show ${health.findings.length - shownFindings} more`}
            </button>
          )}
        </section>
      )}

      <Readings now={now} />
      <Machines traffic={traffic} now={now} onRemove={setRemoving} />
      <WhatRuns traffic={traffic} open={openService} pinned={pinnedService} onOpen={setOpenService} />
      {feed.events.length > 0 && (
        <section className="card">
          <header>
            <h2>Latest events</h2>
            <Go to="events" className="quiet-link">
              All events
            </Go>
          </header>
          <ul className="latest">
            {feed.events.slice(0, shownEvents).map((event) => (
              <li key={event.seq}>
                <time className="mono soft">{formatClock(event.time)}</time>
                <span>{event.message}</span>
              </li>
            ))}
          </ul>
        </section>
      )}

      {adding && <AddMachine onClose={() => setAdding(false)} />}
      {removing && <RemoveMachine node={removing} onClose={() => setRemoving(null)} />}
    </>
  );
}

function Readings({ now }: { now: number }) {
  const { status, nodes, feed, idempotency } = useMesh();
  const quorum = quorumOf(status, nodes);
  const leader = nodes.find((n) => n.id === status.leader_id);
  const { entries, spanMs } = recentTraffic(feed.requests, now);
  const figures = figuresOf(entries, spanMs);
  const unclear = idempotency.data?.open.filter(needsOperator).length ?? 0;
  const readings: [label: string, value: string, note: string][] = [
    ["Machines that vote", `${quorum.up} of ${quorum.voters}`, `${quorum.needed} needed`],
    ["Leader", status.has_leader ? (leader?.name ?? status.leader_id) : "None", `term ${status.term}`],
    ["Requests", String(figures.perMinute), `a minute${figures.failedShare ? `, ${formatShare(figures.failedShare)} failed` : ""}`],
    [
      "Typical response",
      figures.median === null ? "–" : formatDuration(figures.median),
      figures.p95 === null ? "no requests yet" : `95% under ${formatDuration(figures.p95)}`,
    ],
    ["Unclear outcomes", String(unclear), unclear > 0 ? "need you" : "nothing to decide"],
  ];
  return (
    <dl className="card readings">
      {readings.map(([label, value, note]) => (
        <div key={label}>
          <dt>{label}</dt>
          <dd>
            <strong>{value}</strong> {note}
          </dd>
        </div>
      ))}
    </dl>
  );
}
