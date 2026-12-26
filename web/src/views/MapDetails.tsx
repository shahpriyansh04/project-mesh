import { memo, type ReactNode } from "react";
import type { TrafficWindow } from "../api.ts";
import { formatClock, formatCount, formatDuration, isVoter, plural } from "../format.ts";
import { machineState, type Machine, type MapCopy, type MapLink, type MeshMap, type Selection } from "../meshmap.ts";
import { formatRate, formatShare } from "../traffic.ts";
import { Mark } from "../ui/Mark.tsx";

const shownPeers = 5;

interface Props {
  map: MeshMap;
  selection: Selection;
  window: TrafficWindow;
  onClose: () => void;
}

/** The numbers of the selected machine or copy. A service opens in the list instead. */
export const MapDetails = memo(function MapDetails({ map, selection, window, onClose }: Props) {
  if (selection?.kind === "machine") {
    const machine = map.machines.find((m) => m.node.id === selection.id);
    if (!machine) return null;
    return (
      <Panel title={machine.node.name} onClose={onClose}>
        <MachineDetails machine={machine} links={map.links} window={window} />
      </Panel>
    );
  }
  if (selection?.kind === "copy") {
    const copy = map.services.flatMap((s) => s.copies).find((c) => c.copy.id === selection.id);
    if (!copy) return null;
    return (
      <Panel title={`${copy.copy.service} on ${copy.machine}`} onClose={onClose}>
        <CopyDetails copy={copy} />
      </Panel>
    );
  }
  return null;
});

function Panel({ title, onClose, children }: { title: string; onClose: () => void; children: ReactNode }) {
  return (
    <section className="card map-details" aria-labelledby="map-details-title">
      <header>
        <h2 id="map-details-title">{title}</h2>
        <button type="button" className="quiet" onClick={onClose}>
          Close <span className="hidden">the details</span>
        </button>
      </header>
      {children}
    </section>
  );
}

function MachineDetails({ machine, links, window }: { machine: Machine; links: MapLink[]; window: TrafficWindow }) {
  const { node, copies, entry, handled, figures, coveredSeconds } = machine;
  const state = machineState(node);
  const role = node.raft_role === "leader" ? "Leads and votes" : isVoter(node) ? "Votes" : "Does not vote";
  const id = node.id;
  return (
    <>
      <dl className="figures">
        <Item label="State">
          <Mark tone={state.tone}>{state.text}</Mark>
        </Item>
        <Item label="Role">{role}</Item>
        <Item label="Runs">{plural(copies.length, "copy", "copies")}</Item>
        {figures === "known" && (
          <>
            <Item label="Enters here">
              {formatRate(entry?.per_second ?? 0)} <span className="soft">{plural(entry?.requests ?? 0, "request")}</span>
            </Item>
            <Item label="Of these failed">
              <Failed failed={entry?.failed ?? 0} requests={entry?.requests ?? 0} />
            </Item>
            <Item label="Answered within">
              <Times p50={entry?.p50_ms ?? null} p95={entry?.p95_ms ?? null} />
            </Item>
            <Item label="Its copies handle">
              {formatRate(handled?.perSecond ?? 0)} <span className="soft">{plural(handled?.requests ?? 0, "request")}</span>
            </Item>
            <Item label="Share of all requests">{handled?.share != null ? formatShare(handled.share) : "–"}</Item>
          </>
        )}
      </dl>
      {figures === "none" && (
        <p className="soft">
          No figures: this machine does not report.{" "}
          {machine.lastReport ? `It last did at ${formatClock(machine.lastReport)}.` : "It has not done so yet."}
        </p>
      )}
      {figures === "waiting" && <p className="soft">Counting…</p>}
      {figures === "known" && coveredSeconds < window && (
        <p className="soft">It has counted for {Math.round(coveredSeconds)} s, not the full {window} s.</p>
      )}
      <Peers title="Sends to" peers={links.filter((l) => l.from === id).map((l) => ({ ...l, id: l.to, name: l.toName }))} />
      <Peers title="Gets from" peers={links.filter((l) => l.to === id).map((l) => ({ ...l, id: l.from, name: l.fromName }))} />
    </>
  );
}

function CopyDetails({ copy: { copy, state, counts, percent } }: { copy: MapCopy }) {
  return (
    <dl className="figures">
      <Item label="State">
        <Mark tone={state.tone}>
          {state.text.charAt(0).toUpperCase()}
          {state.text.slice(1)}
        </Mark>
      </Item>
      <Item label="Address">
        <span className="mono">
          {copy.address}:{copy.port}
        </span>
      </Item>
      {counts && (
        <>
          <Item label="Handles">
            {formatRate(counts.per_second)} <span className="soft">{plural(counts.requests, "request")}</span>
          </Item>
          <Item label={`Share of ${copy.service}`}>{percent ?? "–"}</Item>
          <Item label="Failed">
            <Failed failed={counts.failed} requests={counts.requests} />
          </Item>
          <Item label="Starts to answer within">
            <Times p50={counts.p50_ms} p95={counts.p95_ms} />
          </Item>
        </>
      )}
    </dl>
  );
}

function Item({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{children}</dd>
    </div>
  );
}

function Failed({ failed, requests }: { failed: number; requests: number }) {
  if (requests === 0) return "–";
  return (
    <span className={failed > 0 ? "is-failed" : undefined}>
      {formatShare(failed / requests)} <span className="soft">{plural(failed, "request")}</span>
    </span>
  );
}

function Times({ p50, p95 }: { p50: number | null; p95: number | null }) {
  if (p50 === null || p95 === null) return "–";
  return (
    <>
      {formatDuration(p95)} <span className="soft">95%</span>, {formatDuration(p50)} <span className="soft">half</span>
    </>
  );
}

interface Peer {
  id: string;
  name: string;
  perSecond: number;
  failed: number;
}

function Peers({ title, peers }: { title: string; peers: Peer[] }) {
  if (peers.length === 0) return null;
  const more = peers.length - shownPeers;
  return (
    <div className="map-peers">
      <h3>{title}</h3>
      <ul>
        {peers.slice(0, shownPeers).map((p) => (
          <li key={p.id}>
            <span>{p.name}</span>
            <span>
              {p.failed > 0 && <span className="is-failed">{formatCount(p.failed)} failed, </span>}
              {formatRate(p.perSecond)}
            </span>
          </li>
        ))}
        {more > 0 && <li className="soft">and {plural(more, "more machine")}</li>}
      </ul>
    </div>
  );
}
