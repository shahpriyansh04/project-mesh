import { Fragment, useState } from "react";
import type { Agent, Copy, MeshNode, Service } from "../api.ts";
import { byName, copyState, formatCount, formatDuration, formatSpan, matches, plural, routableCount } from "../format.ts";
import { useMesh } from "../mesh.ts";
import { figuresOf, type Traffic } from "../traffic.ts";
import { Icon } from "../ui/Icon.tsx";
import { SearchField, SelectField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { Empty } from "../ui/States.tsx";
import { AddCopy, RemoveCopy } from "./CopyDialogs.tsx";

const pageSize = 12;
/** More machines than this do not fit as columns. */
const maxColumns = 5;
const shows = [
  ["all", "All services"],
  ["trouble", "With problems"],
] as const;

interface Props {
  traffic: Traffic;
  /** The service whose copies are shown in full. */
  open: string;
  /** The service that a finding pointed to. It comes first, so that it is not on a later page. */
  pinned: string;
  onOpen: (name: string) => void;
}

/** Services against machines: which copy runs where, and whether it answers. */
export function WhatRuns({ traffic, open, pinned, onOpen }: Props) {
  const { services, nodes } = useMesh();
  const [search, setSearch] = useState("");
  const [show, setShow] = useState<"all" | "trouble">("all");
  const [adding, setAdding] = useState<string | null>(null);
  const [removing, setRemoving] = useState<Copy | null>(null);
  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  const columns = nodes.length <= maxColumns ? [...nodes].sort(byName) : [];

  const found = services
    .filter(
      (s) =>
        (show === "all" || routableCount(s) < s.copies.length) &&
        matches(search, s.name, ...s.copies.flatMap((c) => [c.node_name, `${c.address}:${c.port}`])),
    )
    .sort((a, b) => Number(b.name === pinned) - Number(a.name === pinned) || byName(a, b));
  const { rows, pager } = usePage(found, pageSize);

  return (
    <section className="card" id="what-runs" aria-labelledby="what-runs-title">
      <header>
        <h2 id="what-runs-title">What runs where</h2>
        {services.length > pageSize && (
          <>
            <SearchField label="Search services" value={search} onChange={setSearch} />
            <SelectField label="Show" value={show} options={shows} onChange={setShow} />
          </>
        )}
        <button type="button" onClick={() => setAdding("")}>
          Add a copy
        </button>
      </header>
      {services.length === 0 && (
        <Empty title="No services yet.">
          <p>Start a service, then add its address here or list it under services in this machine&rsquo;s config file.</p>
        </Empty>
      )}
      {services.length > 0 && found.length === 0 && <Empty title="No service matches the filters." />}
      {rows.length > 0 && (
        <table className="matrix" role="table">
          <caption className="hidden">Services and the machines they run on</caption>
          <thead role="rowgroup">
            <tr role="row">
              <th role="columnheader" scope="col">
                Service
              </th>
              {columns.map((n) => (
                <th key={n.id} role="columnheader" scope="col">
                  {n.name}
                </th>
              ))}
              {columns.length === 0 && (
                <th role="columnheader" scope="col">
                  Copies
                </th>
              )}
              <th role="columnheader" scope="col" className="numeric">
                Typical response
              </th>
            </tr>
          </thead>
          <tbody role="rowgroup">
            {rows.map((service) => {
              const expanded = service.name === open;
              const { median } = figuresOf(
                traffic.entries.filter((e) => e.request.service === service.name && e.request.copy),
                traffic.spanMs,
              );
              return (
                <Fragment key={service.name}>
                  <tr role="row" className={expanded ? "expanded" : undefined}>
                    <th role="rowheader" scope="row">
                      <button type="button" className="service" aria-expanded={expanded} onClick={() => onOpen(expanded ? "" : service.name)}>
                        <Icon name="chevron" />
                        {service.name}
                      </button>
                    </th>
                    {columns.map((n) => (
                      <td key={n.id} role="cell" data-label={n.name}>
                        {service.copies
                          .filter((c) => c.node_id === n.id)
                          .map((c) => (
                            <CopyMark key={c.id} copy={c} node={n} />
                          ))}
                      </td>
                    ))}
                    {columns.length === 0 && (
                      <td role="cell" data-label="Copies">
                        <span className="copies">
                          {service.copies.map((c) => (
                            <CopyMark key={c.id} copy={c} node={nodeById.get(c.node_id)} named />
                          ))}
                        </span>
                      </td>
                    )}
                    <td role="cell" data-label="Typical response" className="numeric mono">
                      {median === null ? "–" : formatDuration(median)}
                    </td>
                  </tr>
                  {expanded && (
                    <tr role="row" className="expansion">
                      <td role="cell" colSpan={Math.max(1, columns.length) + 2}>
                        <CopyList service={service} nodeById={nodeById} onAdd={() => setAdding(service.name)} onRemove={setRemoving} />
                      </td>
                    </tr>
                  )}
                </Fragment>
              );
            })}
          </tbody>
        </table>
      )}
      {pager}
      {adding !== null && <AddCopy service={adding} onClose={() => setAdding(null)} />}
      {removing && <RemoveCopy copy={removing} onClose={() => setRemoving(null)} />}
    </section>
  );
}

const capital = (text: string): string => text.charAt(0).toUpperCase() + text.slice(1);

function CopyMark({ copy, node, named }: { copy: Copy; node: MeshNode | undefined; named?: boolean }) {
  const state = copyState(copy, node);
  const name = copy.node_name || copy.node_id;
  return (
    <Mark tone={state.tone}>
      {named ? (
        <>
          {name}
          {state.tone === "ok" ? <span className="hidden">, answering</span> : <span className="soft"> {state.text}</span>}
        </>
      ) : (
        <>
          {capital(state.text)} <span className="mono soft">:{copy.port}</span>
        </>
      )}
      {copy.agent && <> <span className="tag">agent</span></>}
    </Mark>
  );
}

const agentText = (agent: Agent): string =>
  `Agent: up to ${formatCount(agent.max_steps)} steps, ${agent.max_tokens ? `${formatCount(agent.max_tokens)} tokens` : "no token limit"}, ${formatSpan(agent.max_runtime_seconds * 1000)}`;

interface CopyListProps {
  service: Service;
  nodeById: Map<string, MeshNode>;
  onAdd: () => void;
  onRemove: (copy: Copy) => void;
}

function CopyList({ service, nodeById, onAdd, onRemove }: CopyListProps) {
  return (
    <div className="copy-list">
      <p className="soft">
        {routableCount(service)} of {plural(service.copies.length, "copy", "copies")} answer. Health is checked at the path after the
        address.
      </p>
      <ul aria-label={`Copies of ${service.name}`}>
        {service.copies.map((copy) => {
          const state = copyState(copy, nodeById.get(copy.node_id));
          return (
            <li key={copy.id}>
              <strong>{copy.node_name || copy.node_id}</strong>
              <span className="mono">
                {copy.address}:{copy.port}
                <span className="soft">{copy.health_path}</span>
              </span>
              <span>
                <Mark tone={state.tone}>{capital(state.text)}</Mark>
                {copy.agent && <small className="agent-limits">{agentText(copy.agent)}</small>}
              </span>
              <button type="button" className="quiet" onClick={() => onRemove(copy)}>
                Remove <span className="hidden">{copy.id}</span>
              </button>
            </li>
          );
        })}
      </ul>
      <button type="button" onClick={onAdd}>
        Add a copy <span className="hidden">of {service.name}</span>
      </button>
    </div>
  );
}
