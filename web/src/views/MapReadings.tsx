import { memo } from "react";
import type { MeshTraffic, TrafficWindow } from "../api.ts";
import { formatCount, formatDuration, plural } from "../format.ts";
import { formatRate, formatShare } from "../traffic.ts";

interface Props {
  traffic: MeshTraffic | null;
  window: TrafficWindow;
  /** What to say while there are no numbers. */
  waiting: string;
}

/** What entered the mesh, all machines together. */
export const MapReadings = memo(function MapReadings({ traffic, window, waiting }: Props) {
  const total = traffic?.ingress;
  const none = total?.requests === 0;
  return (
    <dl className="card map-readings">
      <div className="repeats">
        <dt>Repeats answered without running again</dt>
        <dd>
          <strong>{total ? formatCount(total.replayed) : "–"}</strong>{" "}
          {total ? `in the last ${window} s, with the saved response` : waiting}
        </dd>
      </div>
      <div>
        <dt>Requests</dt>
        <dd>
          <strong>{total ? formatRate(total.per_second) : "–"}</strong> {total ? `${formatCount(total.requests)} from clients` : waiting}
        </dd>
      </div>
      <div>
        <dt>Failed</dt>
        <dd>
          <strong className={total && total.failed > 0 ? "is-failed" : undefined}>
            {total && !none ? formatShare(total.failed / total.requests) : "–"}
          </strong>{" "}
          {total ? (none ? "no requests" : plural(total.failed, "request")) : waiting}
        </dd>
      </div>
      <div>
        <dt>95% answered within</dt>
        <dd>
          <strong>{total?.p95_ms != null ? formatDuration(total.p95_ms) : "–"}</strong>{" "}
          {total ? (total.p50_ms === null ? "no requests" : `half within ${formatDuration(total.p50_ms)}`) : waiting}
        </dd>
      </div>
    </dl>
  );
});
