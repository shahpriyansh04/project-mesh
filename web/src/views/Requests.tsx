import { useState } from "react";
import { api, errorText, type LoggedRequest, type RequestInfo } from "../api.ts";
import { formatClock, formatDuration, matches, plural } from "../format.ts";
import { useResource } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { SearchField, SelectField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { Empty } from "../ui/States.tsx";
import { Table, type Column } from "../ui/Table.tsx";

const pageSize = 50;
const pollMs = 2000;
const perMachine = 200;
const load = () => api.meshRequests(perMachine);
const nothing: LoggedRequest[] = [];
const statusFilters = [
  ["all", "Any status"],
  ["2", "2xx"],
  ["3", "3xx"],
  ["4", "4xx"],
  ["5", "5xx"],
] as const;
const kindFilters = [
  ["all", "All requests"],
  ["protected", "Protected"],
  ["replayed", "Replayed"],
  ["retried", "Retried"],
  ["unknown", "Unknown outcome"],
] as const;

type StatusFilter = (typeof statusFilters)[number][0];
type KindFilter = (typeof kindFilters)[number][0];

/** The time is part of it because a node counts from 1 again after a restart. */
const keyOf = (e: LoggedRequest): string => `${e.node_id} ${e.seq} ${e.time}`;

function hasKind(request: RequestInfo, kind: KindFilter): boolean {
  switch (kind) {
    case "all":
      return true;
    case "unknown":
      return request.state === "unknown";
    default:
      return request[kind];
  }
}

export function RequestsView() {
  const { services, nodes } = useMesh();
  const { data, error } = useResource(load, pollMs);
  const latest = data?.events ?? nothing;
  const [paused, setPaused] = useState<LoggedRequest[] | null>(null);
  const [search, setSearch] = useState("");
  const [service, setService] = useState("");
  const [status, setStatus] = useState<StatusFilter>("all");
  const [kind, setKind] = useState<KindFilter>("all");

  const entries = paused ?? latest;
  const names = [...new Set([...services.map((s) => s.name), ...entries.map((e) => e.request.service)])].sort();
  const found = entries.filter(
    ({ request }) =>
      (service === "" || request.service === service) &&
      (status === "all" || String(request.status).startsWith(status)) &&
      hasKind(request, kind) &&
      matches(search, request.method, request.path, request.service, String(request.status)),
  );
  const pause = () => setPaused(latest);
  const { rows, pager } = usePage(found, pageSize, () => setPaused((old) => old ?? latest));
  const known = new Set(paused?.map(keyOf));
  const missed = paused ? latest.filter((e) => !known.has(keyOf(e))).length : 0;

  const nameOf = (id: string): string => nodes.find((n) => n.id === id)?.name ?? id;
  const silent = data?.nodes.filter((n) => !n.reported).map((n) => nameOf(n.node_id)) ?? [];

  const nodeOf = (request: RequestInfo): string => {
    const copy = services.flatMap((s) => s.copies).find((c) => c.id === request.copy);
    return copy?.node_name ?? nodes.find((n) => n.id === request.copy?.split("/")[0])?.name ?? "";
  };

  const columns: Column<LoggedRequest>[] = [
    { title: "Time", className: "figure", render: (e) => formatClock(e.time) },
    {
      title: "Request",
      className: "lead mono wide",
      render: ({ request }) => (
        <>
          <strong>{request.method}</strong> {request.path}
        </>
      ),
    },
    { title: "Service", render: ({ request }) => request.service },
    {
      title: "Status",
      className: "figure",
      render: ({ request }) =>
        request.status >= 500 ? <Mark tone="bad">{request.status}</Mark> : <span>{request.status}</span>,
    },
    { title: "Took", numeric: true, render: ({ request }) => formatDuration(request.duration_ms) },
    { title: "Entered at", className: "figure", render: (e) => nameOf(e.node_id) },
    { title: "Ran on", className: "figure", render: ({ request }) => nodeOf(request) || <span className="soft">no copy</span> },
    { title: "Marks", render: ({ request }) => <Marks request={request} /> },
  ];

  return (
    <>
      <div className="title">
        <h1>Recent requests</h1>
        <button type="button" aria-pressed={paused !== null} onClick={() => (paused ? setPaused(null) : pause())}>
          {paused ? `Resume${missed > 0 ? ` (${missed} new)` : ""}` : "Pause"}
        </button>
      </div>
      <p className="hint">The latest requests of every machine, sampled under load. Bodies and keys are never shown.</p>
      {error !== null && (
        <p role="alert">
          <Mark tone="bad">The requests could not be loaded. {errorText(error)}</Mark>
        </p>
      )}
      {silent.length > 0 && (
        <p role="status">
          <Mark tone="warn">Requests that entered at {silent.join(", ")} are missing, because {silent.length === 1 ? "it" : "they"} did not answer.</Mark>
        </p>
      )}
      <div className="tools">
        <SearchField label="Search path or method" value={search} onChange={setSearch} />
        <SelectField
          label="Service"
          value={service}
          options={[["", "All services"], ...names.map((name) => [name, name] as const)]}
          onChange={setService}
        />
        <SelectField label="Status" value={status} options={statusFilters} onChange={setStatus} />
        <SelectField label="Kind" value={kind} options={kindFilters} onChange={setKind} />
        <p className="soft">{plural(found.length, "request")}</p>
      </div>
      {data && entries.length === 0 && (
        <Empty title="No requests yet.">
          <p>
            Call a service through any machine, for example <code>http://localhost:8080/&lt;service&gt;/</code>.
          </p>
        </Empty>
      )}
      {entries.length > 0 && found.length === 0 && <Empty title="No request matches the filters." />}
      {found.length > 0 && <Table caption="Recent requests" columns={columns} rows={rows} rowKey={keyOf} />}
      {pager}
    </>
  );
}

function Marks({ request }: { request: RequestInfo }) {
  if (!request.protected && !request.replayed && !request.retried && request.state !== "unknown") return null;
  return (
    <span className="tags">
      {request.protected && (
        <span className="tag" title="Carried an Idempotency-Key">
          protected
        </span>
      )}
      {request.replayed && (
        <span className="tag" title="Answered from the saved response">
          replayed
        </span>
      )}
      {request.retried && (
        <span className="tag" title="Sent a second time, to another copy">
          retried
        </span>
      )}
      {request.state === "unknown" && <Mark tone="warn">outcome unknown</Mark>}
    </span>
  );
}
