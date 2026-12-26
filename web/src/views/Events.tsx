import { useState } from "react";
import type { MeshEvent } from "../api.ts";
import { formatClock, formatCount, matches, plural } from "../format.ts";
import { useMesh } from "../mesh.ts";
import { SearchField, SelectField, usePage } from "../ui/List.tsx";
import { Empty } from "../ui/States.tsx";
import { Table, type Column } from "../ui/Table.tsx";

const pageSize = 50;
const types = [
  ["all", "All types"],
  ["gossip", "Gossip"],
  ["raft", "Raft"],
  ["health", "Health"],
  ["idempotency", "Idempotency"],
  ["cluster", "Cluster"],
] as const;
type Filter = (typeof types)[number][0];

const columns: Column<MeshEvent>[] = [
  { title: "Time", className: "figure", render: (e) => formatClock(e.time) },
  { title: "Type", render: (e) => <span className="tag">{e.type}</span> },
  { title: "What happened", className: "lead wide", render: (e) => e.message },
];

export function EventsView() {
  const { feed, status } = useMesh();
  const [search, setSearch] = useState("");
  const [type, setType] = useState<Filter>("all");
  const found = feed.events.filter((e) => (type === "all" || e.type === type) && matches(search, e.message, e.type));
  const { rows, pager } = usePage(found, pageSize);

  return (
    <>
      <div className="title">
        <h1>What happened</h1>
      </div>
      <p className="hint">
        What this machine noticed since it started.
        {status.events_dropped > 0 && ` ${formatCount(status.events_dropped)} events were left out by sampling.`}
      </p>
      <div className="tools">
        <SearchField label="Search events" value={search} onChange={setSearch} />
        <SelectField label="Type" value={type} options={types} onChange={setType} />
        <p className="soft">{plural(found.length, "event")}</p>
      </div>
      {found.length > 0 ? (
        <Table caption="Events, newest first" columns={columns} rows={rows} rowKey={(e) => e.seq} />
      ) : (
        <Empty title={feed.events.length === 0 ? "No events yet." : "No event matches the filters."} />
      )}
      {pager}
    </>
  );
}
