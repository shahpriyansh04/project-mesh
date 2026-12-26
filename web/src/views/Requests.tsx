import { useState } from "react";
import type { MeshEvent, RequestInfo } from "../api.ts";
import { formatClock, formatDuration, matches, plural } from "../format.ts";
import { useMesh } from "../mesh.ts";
import { SearchField, SelectField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { Empty } from "../ui/States.tsx";
import { Table, type Column } from "../ui/Table.tsx";

const pageSize = 50;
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
type Entry = MeshEvent & { request: RequestInfo };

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
  const { feed, services, nodes } = useMesh();
  const [paused, setPaused] = useState<MeshEvent[] | null>(null);
  const [search, setSearch] = useState("");
  const [service, setService] = useState("");
  const [status, setStatus] = useState<StatusFilter>("all");
  const [kind, setKind] = useState<KindFilter>("all");

  const shown = paused ?? feed.requests;
  const entries = shown.filter((event): event is Entry => event.request !== undefined);
  const names = [...new Set([...services.map((s) => s.name), ...entries.map((e) => e.request.service)])].sort();
  const found = entries.filter(
    ({ request }) =>
      (service === "" || request.service === service) &&
      (status === "all" || String(request.status).startsWith(status)) &&
      hasKind(request, kind) &&
      matches(search, request.method, request.path, request.service, String(request.status)),
  );
  const pause = () => setPaused(feed.requests);
  const { rows, pager } = usePage(found, pageSize, () => setPaused((old) => old ?? feed.requests));
  const missed = paused ? feed.requests.filter((e) => e.seq > (paused[0]?.seq ?? 0)).length : 0;

  const nodeOf = (request: RequestInfo): string => {
    const copy = services.flatMap((s) => s.copies).find((c) => c.id === request.copy);
    return copy?.node_name ?? nodes.find((n) => n.id === request.copy?.split("/")[0])?.name ?? "";
  };

  const columns: Column<Entry>[] = [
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
    { title: "Ran on", render: ({ request }) => nodeOf(request) || <span className="soft">no copy</span> },
    { title: "Marks", render: ({ request }) => <Marks request={request} /> },
  ];

  return (
    <>
      <div className="title">
        <h1>Requests</h1>
        <button type="button" aria-pressed={paused !== null} onClick={() => (paused ? setPaused(null) : pause())}>
          {paused ? `Resume${missed > 0 ? ` (${missed} new)` : ""}` : "Pause"}
        </button>
      </div>
      <p className="hint">Requests that entered the mesh through this node, sampled under load. Bodies and keys are never shown.</p>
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
      {entries.length === 0 && (
        <Empty title="No requests yet.">
          <p>
            Call a service through this node&rsquo;s proxy, for example <code>http://localhost:8080/&lt;service&gt;/</code>.
          </p>
        </Empty>
      )}
      {entries.length > 0 && found.length === 0 && <Empty title="No request matches the filters." />}
      {found.length > 0 && <Table caption="Recent requests" columns={columns} rows={rows} rowKey={(e) => e.seq} />}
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
