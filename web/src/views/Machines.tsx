import { useState } from "react";
import type { MeshNode } from "../api.ts";
import { byName, formatAge, formatCount, formatDateTime, formatDuration, matches, plural } from "../format.ts";
import { useMesh } from "../mesh.ts";
import { figuresOf, formatShare, nodeIdOf, type Entry, type Traffic } from "../traffic.ts";
import { Icon } from "../ui/Icon.tsx";
import { SearchField, usePage } from "../ui/List.tsx";
import { livenessTone, Mark } from "../ui/Mark.tsx";
import { RequestAxis, RequestField } from "../ui/RequestField.tsx";
import { Empty } from "../ui/States.tsx";

const pageSize = 8;
const urgency = { dead: 0, suspected: 1, alive: 2 };
const roleText = {
  leader: "Leads the cluster and votes",
  voter: "Votes",
  nonvoter: "Runs services, does not vote",
  none: "Not part of the vote yet",
};

function stateText(node: MeshNode, now: number): string {
  const age = node.since ? formatAge(now - Date.parse(node.since)) : "";
  if (node.liveness === "dead") return age ? `Down for ${age}` : "Never seen";
  if (node.liveness === "suspected") return `Slow to answer${age && `, ${age}`}`;
  const up = age ? `up ${age}` : "up";
  if (node.draining) return `Leaving, ${up}`;
  return node.raft_role === "leader" ? `Leader, ${up}` : `Up ${age}`;
}

interface Props {
  traffic: Traffic;
  now: number;
  onRemove: (node: MeshNode) => void;
}

export function Machines({ traffic, now, onRemove }: Props) {
  const { nodes, status } = useMesh();
  const [search, setSearch] = useState("");
  const [open, setOpen] = useState("");
  const many = nodes.length > pageSize;

  const sorted = [...nodes].sort(
    // On one page the order never changes. On several, trouble has to be on the first.
    (a, b) => (many ? urgency[a.liveness] - urgency[b.liveness] : 0) || byName(a, b),
  );
  const found = sorted.filter((n) => matches(search, n.name, n.id, n.liveness, n.peer_addr, roleText[n.raft_role]));
  const { rows, pager } = usePage(found, pageSize);

  const byNode = new Map<string, Entry[]>();
  for (const entry of traffic.entries) {
    const id = nodeIdOf(entry.request);
    const list = byNode.get(id);
    if (list) list.push(entry);
    else byNode.set(id, [entry]);
  }

  return (
    <section className="card machines" aria-labelledby="machines-title">
      <header>
        <h2 id="machines-title">Machines</h2>
        {many && <SearchField label="Search machines" value={search} onChange={setSearch} />}
        <ul className="legend">
          <li className="dot">Request</li>
          <li className="dot-protected">Protected</li>
          <li className="dot-failed">Failed</li>
        </ul>
      </header>
      <div className="machine machine-head" aria-hidden="true">
        <span />
        <span className="span-chart">Response time in ms, last minute</span>
        <span className="number">Per minute</span>
        <span className="number">95% under</span>
        <span className="number">Failed</span>
        <span />
      </div>
      <ul>
        {rows.map((node) => (
          <MachineRow
            key={node.id}
            node={node}
            entries={byNode.get(node.id) ?? []}
            spanMs={traffic.spanMs}
            now={now}
            open={open === node.id}
            onToggle={() => setOpen(open === node.id ? "" : node.id)}
            onRemove={() => onRemove(node)}
          />
        ))}
      </ul>
      {found.length === 0 && <Empty title="No machine matches the search." />}
      <div className="machine machine-foot">
        <span className="caption">
          Each dot is one request that entered through {status.name}
          {status.events_dropped > 0 && ", sampled"}
        </span>
        <div className="times" aria-hidden="true">
          <span>60 s ago</span>
          <span>45 s</span>
          <span>30 s</span>
          <span>15 s</span>
          <span>now</span>
        </div>
      </div>
      {pager}
    </section>
  );
}

interface RowProps {
  node: MeshNode;
  entries: Entry[];
  spanMs: number;
  now: number;
  open: boolean;
  onToggle: () => void;
  onRemove: () => void;
}

function MachineRow({ node, entries, spanMs, now, open, onToggle, onRemove }: RowProps) {
  const { services, status } = useMesh();
  const figures = figuresOf(entries, spanMs);
  const copies = services.flatMap((s) => s.copies).filter((c) => c.node_id === node.id).length;
  const detailsId = `machine-${node.id}`;
  return (
    <li className={`is-${node.liveness}`}>
      <div className="machine">
        <div className="who">
          <h3>{node.name}</h3>
          <Mark tone={livenessTone[node.liveness]}>{stateText(node, now)}</Mark>
          <small className="mono">{node.peer_addr.replace(/:\d+$/, "")}</small>
        </div>
        <RequestAxis />
        <RequestField
          node={node}
          entries={entries}
          now={now}
          label={`${node.name}: ${plural(entries.length, "request")} in the last minute`}
        />
        <Figure label="per minute" value={formatCount(figures.perMinute)} />
        <Figure label="95% under" value={figures.p95 === null ? "–" : formatDuration(figures.p95)} />
        <Figure label="failed" value={figures.failedShare === null ? "–" : formatShare(figures.failedShare)} />
        <button type="button" className="disclose" aria-expanded={open} aria-controls={detailsId} aria-label={`Details of ${node.name}`} onClick={onToggle}>
          <Icon name="chevron" />
        </button>
      </div>
      {open && (
        <div className="details" id={detailsId}>
          <dl className="figures">
            <Detail label="Role" value={roleText[node.raft_role]} />
            <Detail label="Runs" value={plural(copies, "copy", "copies")} />
            <Detail label="Joined" value={formatDateTime(node.joined_at)} />
            <Detail label="Version" value={node.version} />
            <Detail label="Address" value={node.peer_addr} mono />
            <Detail label="ID" value={node.id} mono />
            {node.self && (
              <>
                <Detail label="Log committed" value={formatCount(status.commit_index)} mono />
                <Detail label="Log applied here" value={formatCount(status.applied_index)} mono />
                <Detail label="Snapshot at" value={formatCount(status.snapshot_index)} mono />
              </>
            )}
          </dl>
          <button type="button" className="danger-quiet" disabled={node.draining} onClick={onRemove}>
            Remove {node.name}
          </button>
        </div>
      )}
    </li>
  );
}

function Figure({ label, value }: { label: string; value: string }) {
  return (
    <p className="number">
      {value} <span className="number-label">{label}</span>
    </p>
  );
}

function Detail({ label, value, mono }: { label: string; value: string; mono?: boolean }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd className={mono ? "mono" : undefined}>{value}</dd>
    </div>
  );
}
