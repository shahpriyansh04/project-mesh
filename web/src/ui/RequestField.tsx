import type { MeshNode } from "../api.ts";
import { formatClock, formatDuration } from "../format.ts";
import { failed, windowMs, type Entry } from "../traffic.ts";

const height = 84;
const rebaseMs = 600_000;
/** Below this share of the width the reason does not fit next to its line. */
const labelRoom = 30;

/** Logarithmic: most answers take a few ms, and the slow ones matter. */
function yOf(ms: number): number {
  const share = (Math.log10(Math.min(1000, Math.max(0.1, ms))) + 1) / 4;
  return height - 5 - share * (height - 12);
}

export function RequestAxis() {
  return (
    <svg className="axis" width="34" height={height} aria-hidden="true">
      {[1, 10, 100].map((ms) => (
        <text key={ms} x="27" y={yOf(ms) + 4}>
          {ms}
        </text>
      ))}
    </svg>
  );
}

/**
 * Every request of the last minute as a dot: time runs to the right, slow is
 * up. The dots keep their place in a group that slides, so that the browser
 * animates one transform a second and nothing else.
 */
export function RequestField({ node, entries, now, label }: { node: MeshNode; entries: Entry[]; now: number; label: string }) {
  const base = Math.floor(now / rebaseMs) * rebaseMs;
  const place = (at: number) => ((at - base) / windowMs) * 100;
  const shift = 100 - place(now);
  const quietFrom = node.liveness !== "alive" && node.since ? Date.parse(node.since) : null;
  const quietAt = quietFrom === null ? 100 : Math.max(0, place(quietFrom) + shift);

  return (
    <svg className={`field-chart field-${node.liveness}`} height={height} role="img" aria-label={label}>
      {[0.1, 1, 10, 100, 1000].map((ms) => (
        <line key={ms} className="grid" x1="0" x2="100%" y1={yOf(ms)} y2={yOf(ms)} />
      ))}
      <g key={base} className="slide" style={{ transform: `translateX(${shift}%)` }}>
        {quietFrom !== null && (
          <>
            <rect className="quiet-time" x={`${Math.max(place(quietFrom), place(now - 2 * windowMs))}%`} y="0" width="300%" height={height} />
            <line className="quiet-start" x1={`${place(quietFrom)}%`} x2={`${place(quietFrom)}%`} y1="0" y2={height} />
          </>
        )}
        {entries.map(({ seq, at, request }) => (
          <circle
            key={seq}
            className={failed(request) ? "dot-failed" : request.protected ? "dot-protected" : "dot"}
            cx={`${place(at)}%`}
            cy={yOf(request.duration_ms)}
            r={failed(request) ? 2.6 : 1.8}
          >
            <title>{`${request.method} ${request.path}: ${request.status} in ${formatDuration(request.duration_ms)}`}</title>
          </circle>
        ))}
      </g>
      {quietFrom !== null && 100 - quietAt >= labelRoom && (
        <g className="slide" style={{ transform: `translateX(${quietAt}%)` }}>
          <text x="12" y="20">
            {node.liveness === "dead" ? "No answer" : "Slow to answer"} since {formatClock(quietFrom)}
          </text>
        </g>
      )}
    </svg>
  );
}
