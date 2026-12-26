import { formatClock, formatCount } from "../format.ts";
import { maxCopies, maxCopyRows, type Box } from "../maplayout.ts";
import { machineState, shownCopies, type Machine, type MapCopy, type Selection } from "../meshmap.ts";
import { formatRate, formatShare } from "../traffic.ts";
import { Mark } from "../ui/Mark.tsx";

interface Props {
  machine: Machine;
  selection: Selection;
  dim: boolean;
  /** Where it stands on the map, or null in a stack. */
  box: Box | null;
  /** Where its requests go, when there are no lines to show it. */
  sends: string;
  onSelect: (selection: Selection) => void;
}

/** One machine with its copies. A click beside a copy selects the machine. */
export function MapMachine({ machine, selection, dim, box, sends, onSelect }: Props) {
  const { node, copies } = machine;
  const selected = selection?.kind === "machine" && selection.id === node.id;
  const state = machineState(node);
  const compact = copies.length > maxCopyRows;
  const { shown, more } = shownCopies(copies, maxCopies);
  return (
    <li
      className={`map-machine is-${node.liveness}${selected ? " selected" : ""}${dim ? " dim" : ""}`}
      style={box ? { left: box.x, top: box.y, width: box.width, height: box.height } : undefined}
    >
      <div className="map-who">
        <h3>
          <button type="button" className="pick" aria-pressed={selected} title={node.name} onClick={() => onSelect({ kind: "machine", id: node.id })}>
            {node.name}
          </button>
        </h3>
        <Tags machine={machine} />
        <Mark tone={state.tone}>{state.text}</Mark>
      </div>
      <ul className={`map-copies${compact ? " compact" : ""}`} aria-label={`Copies on ${node.name}`}>
        {shown.map((copy) => (
          <li key={copy.copy.id}>
            <CopyButton copy={copy} selection={selection} compact={compact} counted={machine.figures === "known"} onSelect={onSelect} />
          </li>
        ))}
        {more > 0 && <li className="soft">{more} more</li>}
        {copies.length === 0 && <li className="soft">No copies here</li>}
      </ul>
      <MachineFigures machine={machine} />
      {sends && <p className="map-sends">Sends {sends}</p>}
    </li>
  );
}

export function Tags({ machine: { node } }: { machine: Machine }) {
  return (
    <span className="tags">
      {node.raft_role === "leader" && <span className="tag">Leader</span>}
      {node.self && <span className="tag">This one</span>}
    </span>
  );
}

function MachineFigures({ machine }: { machine: Machine }) {
  if (machine.figures === "none") {
    return (
      <p className="map-figures none">
        <strong>No figures</strong>
        <span className="soft">{machine.lastReport ? `Last report at ${formatClock(machine.lastReport)}` : "It has not reported yet"}</span>
      </p>
    );
  }
  const { entry, handled, ownPerSecond } = machine;
  const known = machine.figures === "known";
  return (
    <dl className="map-figures">
      <div>
        <dt>From clients</dt>
        <dd>{known ? formatRate(entry?.per_second ?? 0) : "–"}</dd>
      </div>
      <div>
        <dt>Handles</dt>
        <dd>{handled ? formatRate(handled.perSecond) : "–"}</dd>
      </div>
      <div title="Requests that this machine sent to its own copies">
        <dt>
          <OwnIcon />
          From itself
        </dt>
        <dd>{known ? formatRate(ownPerSecond) : "–"}</dd>
      </div>
    </dl>
  );
}

/** An arrow that comes back to where it started. */
function OwnIcon() {
  return (
    <svg className="own" viewBox="0 0 12 12" aria-hidden="true">
      <path d="M9.6 7.2A4 4 0 1 1 9.8 4.6M10.2 1.8v3h-3" />
    </svg>
  );
}

interface CopyProps {
  copy: MapCopy;
  selection: Selection;
  compact: boolean;
  /** False when the machine has no current numbers. */
  counted: boolean;
  onSelect: (selection: Selection) => void;
}

export function CopyButton({ copy: { copy, state, counts }, selection, compact, counted, onSelect }: CopyProps) {
  const selected = selection?.kind === "copy" && selection.id === copy.id;
  const related = selection !== null && selection.kind !== "machine" && selection.service === copy.service;
  const share = counted && counts?.share != null ? counts : null;
  return (
    <button
      type="button"
      className={`map-copy${related ? " related" : ""}`}
      aria-pressed={selected}
      title={`${copy.service} :${copy.port}, ${state.text}`}
      onClick={() => onSelect({ kind: "copy", id: copy.id, service: copy.service })}
    >
      <Mark tone={state.tone}>{copy.service}</Mark>
      {compact || copy.routable ? <span className="hidden">, {state.text}</span> : <span className="why">{state.text}</span>}{" "}
      {!compact && copy.routable && share && (
        <span className="map-share">
          <b>{formatShare(share.share ?? 0)}</b> <span className="soft">{formatCount(share.requests)}</span>
        </span>
      )}
    </button>
  );
}
