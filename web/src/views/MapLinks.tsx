import { flowFor, maxLabelled, routeLink, strokeFor, type MapLayout, type Route } from "../maplayout.ts";
import type { Machine, MapLink, Selection } from "../meshmap.ts";
import { formatCount } from "../format.ts";
import { formatRate } from "../traffic.ts";

interface Props {
  layout: MapLayout;
  machines: Machine[];
  links: MapLink[];
  selection: Selection;
}

/** The lines of the map. LinkList says the same in words. */
export function MapLinks({ layout, machines, links, selection }: Props) {
  const place = new Map(machines.map((m, i) => [m.node.id, i]));
  const entries = machines.map((m) => m.entry?.per_second ?? 0);
  const busiest = Math.max(0, ...entries, ...links.map((l) => l.perSecond));
  const machine = selection?.kind === "machine" ? selection.id : null;

  return (
    <svg className="map-lines" width={layout.width} height={layout.height} aria-hidden="true">
      {links.map((link) => {
        const route = routeLink(layout, place.get(link.from) ?? -1, place.get(link.to) ?? -1);
        if (!route) return null;
        const touched = link.from === machine || link.to === machine;
        const faint = selection !== null && !touched;
        const labelled = machines.length <= maxLabelled || touched || link.failed > 0;
        return (
          <g key={`${link.from} ${link.to}`} className={`link${link.failed * 2 > link.requests ? " link-failing" : ""}${faint ? " faint" : ""}`}>
            <Line route={route} perSecond={link.perSecond} busiest={busiest} moving={link.open} />
            {labelled && (
              <text x={route.label.x} y={route.label.y} textAnchor={route.label.anchor}>
                {formatRate(link.perSecond)}
                {link.failed > 0 && (
                  <tspan className="failed" x={route.label.x} dy="15">
                    {formatCount(link.failed)} failed
                  </tspan>
                )}
              </text>
            )}
          </g>
        );
      })}
      {machines.map((m, i) => {
        const route = layout.entries[i];
        const perSecond = entries[i] ?? 0;
        if (!route || perSecond === 0) return null;
        const faint = selection !== null && m.node.id !== machine;
        return (
          <g key={m.node.id} className={`link link-entry${faint ? " faint" : ""}`}>
            <Line route={route} perSecond={perSecond} busiest={busiest} moving={m.node.liveness !== "dead"} />
          </g>
        );
      })}
    </svg>
  );
}

interface LineProps {
  route: Route;
  perSecond: number;
  busiest: number;
  /** Dots move only where requests can go now. */
  moving: boolean;
}

function Line({ route: { d, tip }, perSecond, busiest, moving }: LineProps) {
  const width = strokeFor(perSecond, busiest);
  const half = width / 2 + 2.5;
  return (
    <>
      <path className="line" d={d} strokeWidth={width} />
      <path className="tip" d={`M0 0L-8 ${half}V${-half}Z`} transform={`translate(${tip.x} ${tip.y}) rotate(${tip.angle})`} />
      {moving && <path className={`flow flow-${flowFor(perSecond, busiest)}`} d={d} strokeWidth={Math.max(4, width * 0.85)} />}
    </>
  );
}
