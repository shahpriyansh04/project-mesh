import { memo, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { TrafficWindow } from "../api.ts";
import { layoutMachines, maxLabelled, maxLinked, minLinkedWidth } from "../maplayout.ts";
import type { Machine, MapLink, MeshMap, Selection } from "../meshmap.ts";
import { formatCount, plural } from "../format.ts";
import { formatRate } from "../traffic.ts";
import { Mark } from "../ui/Mark.tsx";
import { MapLinks } from "./MapLinks.tsx";
import { MapMachine } from "./MapMachine.tsx";
import { MapTile } from "./MapTile.tsx";

interface Props {
  map: MeshMap;
  selection: Selection;
  /** The machines the selection concerns, or null without one. */
  lit: Set<string> | null;
  window: TrafficWindow;
  onSelect: (selection: Selection) => void;
}

export const MapCanvas = memo(function MapCanvas({ map, selection, lit, window, onSelect }: Props) {
  const { machines, links, strays, coveredSeconds, partial, missing } = map;
  const [ref, width] = useWidth();
  const dense = machines.length > maxLinked;
  const linked = !dense && width >= minLinkedWidth;
  const layout = useMemo(
    () => (linked ? layoutMachines(width, machines.map((m) => m.copies.length)) : null),
    [linked, width, machines],
  );
  const quiet = coveredSeconds > 0 && machines.every((m) => !m.entry?.requests) && links.length === 0;
  const busiest = Math.max(0, ...machines.map((m) => m.handled?.perSecond ?? 0));

  return (
    <section className="card map" aria-labelledby="map-title">
      <header>
        <h2 id="map-title">Machines and their traffic</h2>
        <ul className="map-legend">
          <li>
            <Mark tone="ok">answering</Mark>
          </li>
          <li>
            <Mark tone="warn">slow or leaving</Mark>
          </li>
          <li>
            <Mark tone="bad">down or failing</Mark>
          </li>
        </ul>
      </header>
      <div className="map-canvas" ref={ref}>
        <ul
          className={dense ? "map-tiles" : linked ? "map-linked" : "map-stack"}
          aria-label="Machines"
          style={layout ? { height: layout.height } : undefined}
        >
          {machines.map((machine, i) =>
            dense ? (
              <MapTile
                key={machine.node.id}
                machine={machine}
                busiest={busiest}
                selection={selection}
                dim={lit !== null && !lit.has(machine.node.id)}
                flow={flowText(selection, machine, links)}
                onSelect={onSelect}
              />
            ) : (
              <MapMachine
                key={machine.node.id}
                machine={machine}
                selection={selection}
                dim={lit !== null && !lit.has(machine.node.id)}
                box={layout?.boxes[i] ?? null}
                sends={linked ? "" : sendsText(machine, links)}
                onSelect={onSelect}
              />
            ),
          )}
        </ul>
        {layout && <MapLinks layout={layout} machines={machines} links={links} selection={selection} />}
      </div>
      <LinkList links={links} />
      <div className="map-notes">
        {strays.length > 0 && (
          <p>
            <Mark tone="warn">
              {plural(strays.length, "copy is", "copies are")} on a machine that is not in the list:{" "}
              {strays.map((c) => `${c.copy.service} on ${c.machine}`).join(", ")}
            </Mark>
          </p>
        )}
        {quiet && <p>{partial.length + missing.length > 0 ? "No requests counted so far." : `No requests in the last ${window} s.`}</p>}
        <p>
          {dense
            ? "Choose a machine to see where its requests go. The bar compares what the machines handle. "
            : linked
              ? `Lines are requests from one machine to another, thicker for more. Short arrows are requests that enter there, from clients and from services. ${machines.length > maxLabelled ? "Choose a machine to see the numbers on its lines. " : ""}`
              : ""}
          {!dense && "Beside each copy: its share of its service’s requests, and how many."}
        </p>
      </div>
    </section>
  );
});

/** The lines in words, for people who do not see them. */
function LinkList({ links }: { links: MapLink[] }) {
  if (links.length === 0) return null;
  return (
    <ul className="hidden" aria-label="Requests between machines">
      {links.map((l) => (
        <li key={`${l.from} ${l.to}`}>
          {l.fromName} to {l.toName}: {formatRate(l.perSecond)}, {plural(l.requests, "request")}
          {l.failed > 0 && `, ${formatCount(l.failed)} failed`}
        </li>
      ))}
    </ul>
  );
}

function sendsText(machine: Machine, links: MapLink[]): string {
  const out = links.filter((l) => l.from === machine.node.id);
  return out
    .map((l) => `${formatRate(l.perSecond)} to ${l.toName}${l.failed > 0 ? ` (${formatCount(l.failed)} failed)` : ""}`)
    .join(", ");
}

/** What a machine has to do with the selected one, where there are no lines to show it. */
function flowText(selection: Selection, { node }: Machine, links: MapLink[]): string {
  if (selection?.kind !== "machine" || selection.id === node.id) return "";
  const gets = links.find((l) => l.from === selection.id && l.to === node.id);
  const sends = links.find((l) => l.to === selection.id && l.from === node.id);
  return [gets && `gets ${formatRate(gets.perSecond)}`, sends && `sends ${formatRate(sends.perSecond)}`].filter(Boolean).join(", ");
}

function useWidth(): [ref: React.RefObject<HTMLDivElement | null>, width: number] {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const element = ref.current;
    if (!element) return undefined;
    const measure = () => setWidth(element.clientWidth);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return [ref, width];
}
