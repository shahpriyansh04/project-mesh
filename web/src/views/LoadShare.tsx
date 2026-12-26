import { memo, useState } from "react";
import { byName, formatCount, matches, plural } from "../format.ts";
import type { MapCopy, MapService, Selection } from "../meshmap.ts";
import { formatShare } from "../traffic.ts";
import { Icon } from "../ui/Icon.tsx";
import { SearchField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { Empty } from "../ui/States.tsx";

const pageSize = 8;
/** A narrower part of the bar has no room for its label. */
const labelRoom = 0.17;

interface Props {
  services: MapService[];
  selection: Selection;
  /** Comes first, so that it is not on a later page. */
  pinned: string;
  onSelect: (selection: Selection) => void;
}

/** Per service, which part of its requests each copy got. */
export const LoadShare = memo(function LoadShare({ services, selection, pinned, onSelect }: Props) {
  const [search, setSearch] = useState("");
  const many = services.length > pageSize;
  const found = services
    .filter((s) => matches(search, s.name, ...s.copies.map((c) => c.machine)))
    .sort((a, b) => (many ? Number(b.name === pinned) - Number(a.name === pinned) : 0) || byName(a, b));
  const { rows, pager } = usePage(found, pageSize);
  const open = selection && selection.kind !== "machine" ? selection.service : "";

  return (
    <section className="card load" aria-labelledby="load-title">
      <header>
        <h2 id="load-title">Who handles what</h2>
        {many && <SearchField label="Search services" value={search} onChange={setSearch} />}
        <p>Share of the requests sent to each service. This is not CPU load.</p>
      </header>
      {services.length === 0 && (
        <Empty title="No services yet.">
          <p>Once a service has copies, this shows how its requests are split.</p>
        </Empty>
      )}
      {services.length > 0 && found.length === 0 && <Empty title="No service matches the search." />}
      <ul>
        {rows.map((service) => (
          <li key={service.name}>
            <button
              type="button"
              className="load-service"
              aria-expanded={service.name === open}
              onClick={() => onSelect({ kind: "service", service: service.name })}
            >
              <Icon name="chevron" />
              <span className="load-name">{service.name}</span>{" "}
              <span className="soft">{service.requests === null ? "–" : plural(service.requests, "request")}</span>{" "}
              <Split service={service} machine={selection?.kind === "machine" ? selection.id : ""} />
            </button>
            {service.name === open && <Copies service={service} copyId={selection?.kind === "copy" ? selection.id : ""} />}
          </li>
        ))}
      </ul>
      {pager}
    </section>
  );
});

function Split({ service, machine }: { service: MapService; machine: string }) {
  const parts = service.copies.filter((c) => (c.counts?.share ?? 0) > 0);
  return (
    <span className="split">
      {parts.map(({ copy, machine: name, state, counts }) => {
        const share = counts?.share ?? 0;
        const down = state.tone === "bad";
        const label = `${name} ${formatShare(share)}${down ? `, ${state.text}` : ""}`;
        const className = `part${copy.node_id === machine ? " lit" : ""}${down ? " off" : ""}`;
        return (
          <span key={copy.id} className={className} style={{ width: `${share * 100}%` }} title={label}>
            {share >= labelRoom ? (
              <>
                <span className="part-name">{name}</span> <span>{formatShare(share)} </span>
              </>
            ) : (
              <span className="hidden">{label}</span>
            )}
          </span>
        );
      })}
    </span>
  );
}

function Copies({ service, copyId }: { service: MapService; copyId: string }) {
  if (service.copies.length === 0) return <p className="load-copies soft">It has no copies.</p>;
  return (
    <ul className="load-copies" aria-label={`Copies of ${service.name}`}>
      {service.copies.map((c) => (
        <CopyRow key={c.copy.id} copy={c} current={c.copy.id === copyId} />
      ))}
    </ul>
  );
}

function CopyRow({ copy: { copy, state, machine, counts }, current }: { copy: MapCopy; current: boolean }) {
  return (
    <li aria-current={current || undefined}>
      <Mark tone={state.tone}>
        {machine} <span className="mono soft">:{copy.port}</span>
        {state.tone === "ok" ? <span className="hidden">, answering</span> : <span className="soft"> {state.text}</span>}
      </Mark>
      <b>{counts?.share != null ? formatShare(counts.share) : "–"}</b>
      <span className="soft">
        {counts ? formatCount(counts.requests) : "–"}
        <span className="hidden"> requests</span>
        {counts && counts.failed > 0 && <span className="is-failed">, {formatCount(counts.failed)} failed</span>}
      </span>
    </li>
  );
}
