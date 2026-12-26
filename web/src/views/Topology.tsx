import type { MeshNode } from "../api.ts";
import { formatCount, isVoter, plural, quorumOf } from "../format.ts";
import { useMesh } from "../mesh.ts";
import { livenessTone, Mark } from "../ui/Mark.tsx";

const width = 340;
/** Room for the crown and the name above and below the outermost nodes. */
const margin = 38;
const maxChips = 60;

/** The voters as a ring with the leader's replication links; all others as a list. */
export function Topology({ onPick }: { onPick: (name: string) => void }) {
  const { nodes, status } = useMesh();
  const voters = nodes.filter(isVoter);
  const others = nodes
    .filter((n) => !isVoter(n))
    .sort((a, b) => Number(a.liveness === "alive") - Number(b.liveness === "alive"));
  const quorum = quorumOf(status, nodes);

  return (
    <section className="topology" aria-label="Cluster overview">
      <Ring voters={voters} />
      <div className="reading">
        <p>
          <strong>
            {quorum.up} of {plural(quorum.voters, "voter")} up, a majority needs {quorum.needed}.
          </strong>{" "}
          {quorumAdvice(quorum.spare, quorum.voters, status.target_voters)}
        </p>
        <dl className="figures">
          <div>
            <dt>Committed</dt>
            <dd>{formatCount(status.commit_index)}</dd>
          </div>
          <div>
            <dt>Applied here</dt>
            <dd>{formatCount(status.applied_index)}</dd>
          </div>
          <div>
            <dt>Snapshot at</dt>
            <dd>{formatCount(status.snapshot_index)}</dd>
          </div>
        </dl>
        {others.length > 0 && (
          <>
            <h2>{plural(others.length, "node")} without a vote</h2>
            <ul className="chips">
              {others.slice(0, maxChips).map((n) => (
                <li key={n.id}>
                  <button type="button" onClick={() => onPick(n.name)} title={`${n.name}: ${n.liveness}`}>
                    <Mark tone={livenessTone[n.liveness]}>
                      {n.name}
                      <span className="hidden">, {n.liveness}</span>
                    </Mark>
                  </button>
                </li>
              ))}
              {others.length > maxChips && <li className="soft">and {others.length - maxChips} more in the table</li>}
            </ul>
          </>
        )}
      </div>
    </section>
  );
}

function quorumAdvice(spare: number, voters: number, target: number): string {
  if (spare < 0) return "Protected requests and changes are refused until more voters are back.";
  if (spare > 0) return `The cluster keeps working if ${spare === 1 ? "one more voter fails" : `${spare} more voters fail`}.`;
  if (voters < target) return `Add nodes until ${target} vote, so that the cluster survives a failure.`;
  return "If one more fails, protected requests and changes stop.";
}

function Ring({ voters }: { voters: MeshNode[] }) {
  if (voters.length === 0) return <p className="soft">No voter is known yet.</p>;
  const radius = { x: voters.length > 3 ? 112 : 96, y: 66 };
  const placed = voters.map((node, i) => {
    const angle = (i / voters.length) * 2 * Math.PI - Math.PI / 2;
    return { node, x: width / 2 + radius.x * Math.cos(angle), y: radius.y * Math.sin(angle) };
  });
  const top = Math.min(...placed.map((p) => p.y));
  const height = Math.max(...placed.map((p) => p.y)) - top + 2 * margin;
  const leader = placed.find((p) => p.node.raft_role === "leader");
  const summary = voters.map((n) => `${n.name} ${n.raft_role}, ${n.liveness}`).join("; ");

  return (
    <svg viewBox={`0 ${top - margin} ${width} ${height}`} role="img" aria-label={`Voters: ${summary}`}>
      {leader &&
        placed
          .filter((p) => p !== leader)
          .map((p) => (
            <line key={p.node.id} className={`link link-${p.node.liveness}`} x1={leader.x} y1={leader.y} x2={p.x} y2={p.y} />
          ))}
      {placed.map(({ node, x, y }) => (
        <g key={node.id} className={`voter voter-${node.liveness}`} transform={`translate(${x} ${y})`}>
          {node === leader?.node && <circle className="crown" r="16" />}
          <circle className="body" r="10" />
          {node.liveness === "dead" && <path className="glyph" d="M-4-4l8 8M4-4l-8 8" />}
          {node.liveness === "suspected" && <path className="glyph" d="M0-5v6M0 4.5v.5" />}
          <text y={y < 0 ? -22 : 30}>{shorten(node.name)}</text>
        </g>
      ))}
    </svg>
  );
}

const shorten = (name: string): string => (name.length > 16 ? `${name.slice(0, 15)}…` : name);
