import { useCallback, useEffect, useMemo, useState } from "react";
import type { TrafficWindow } from "../api.ts";
import { formatClock } from "../format.ts";
import { assess, listed } from "../health.ts";
import { useMesh } from "../mesh.ts";
import { buildMap, litMachines, validSelection, type MissingMachine, type Selection } from "../meshmap.ts";
import { useMeshTraffic } from "../meshtraffic.ts";
import { Mark } from "../ui/Mark.tsx";
import { Failure } from "../ui/States.tsx";
import { LoadShare } from "./LoadShare.tsx";
import { MapCanvas } from "./MapCanvas.tsx";
import { MapDetails } from "./MapDetails.tsx";
import { MapReadings } from "./MapReadings.tsx";

const windows: TrafficWindow[] = [10, 60];

export function MapView() {
  const mesh = useMesh();
  const { nodes, services, feed, idempotency } = mesh;
  const live = feed.connection === "live";
  const [window, setWindow] = useState<TrafficWindow>(10);
  const { traffic, error, reload } = useMeshTraffic(window, live);
  const [wanted, setWanted] = useState<Selection>(null);
  /** The service of a copy that was chosen on the map. It comes first in the list, so that it is in view. */
  const [pinned, setPinned] = useState("");

  const map = useMemo(() => buildMap(nodes, services, traffic), [nodes, services, traffic]);
  const selection = useMemo(() => validSelection(wanted, map), [wanted, map]);
  const lit = useMemo(() => litMachines(selection, map), [selection, map]);

  const select = useCallback((next: Selection) => {
    setWanted((old) => (JSON.stringify(old) === JSON.stringify(next) ? null : next));
    if (next?.kind === "copy") setPinned(next.service);
  }, []);
  const clear = useCallback(() => setWanted(null), []);

  useEffect(() => {
    if (!selection) return undefined;
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") clear();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [selection, clear]);

  const health = assess(mesh, idempotency.data?.open ?? []);
  const headline = services.length === 0 && health.tone === "ok" && nodes.every((n) => n.liveness === "alive") ? "All machines answer" : health.headline;

  return (
    <>
      <section className="verdict" aria-label="Health" role={live && health.tone === "bad" ? "alert" : undefined}>
        <div>
          <h1>{live ? headline : "Last known state"}</h1>
          <p>
            {!live
              ? "The numbers come back together with the live feed."
              : services.length === 0
                ? "No services yet. Add the first one under Overview."
                : health.detail}
          </p>
        </div>
        <div className="window" role="group" aria-label="Count the requests of the last">
          <span aria-hidden="true">Count the last</span>
          {windows.map((seconds) => (
            <button key={seconds} type="button" aria-pressed={seconds === window} onClick={() => setWindow(seconds)}>
              {seconds} s
            </button>
          ))}
        </div>
      </section>

      {live && <Failure error={error} onRetry={() => void reload()} />}
      <div className="map-numbers">
        <MapReadings traffic={traffic} window={window} waiting={live && !error ? "counting…" : "not known now"} />
        <Missing machines={map.missing} />
      </div>

      <div className="map-page">
        <MapCanvas map={map} selection={selection} lit={lit} window={window} counted={traffic !== null} onSelect={select} />
        <div className="map-side">
          <MapDetails map={map} selection={selection} window={window} onClose={clear} />
          <LoadShare key={pinned} services={map.services} selection={selection} pinned={pinned} onSelect={select} />
        </div>
      </div>
    </>
  );
}

function Missing({ machines }: { machines: MissingMachine[] }) {
  if (machines.length === 0) return null;
  const [only] = machines.length === 1 ? machines : [];
  const last = only && (only.lastReport ? ` It last reported at ${formatClock(only.lastReport)}.` : " It has not reported yet.");
  return (
    <p className="map-missing">
      <Mark tone="warn">
        <strong>The numbers leave out {listed(machines.map((m) => m.name))}.</strong>
        <span className="soft">{last ?? " They do not report."}</span>
      </Mark>
    </p>
  );
}
