import { machineState, shownCopies, type Machine, type Selection } from "../meshmap.ts";
import { formatRate } from "../traffic.ts";
import { Mark } from "../ui/Mark.tsx";
import { CopyButton, Tags } from "./MapMachine.tsx";

const maxTileCopies = 4;

interface Props {
  machine: Machine;
  /** The highest rate that a machine handles. */
  busiest: number;
  selection: Selection;
  dim: boolean;
  /** What it exchanges with the selected machine. */
  flow: string;
  onSelect: (selection: Selection) => void;
}

/** A machine among many: no lines, and only the numbers that compare. */
export function MapTile({ machine, busiest, selection, dim, flow, onSelect }: Props) {
  const { node, copies, handled, entry, figures } = machine;
  const selected = selection?.kind === "machine" && selection.id === node.id;
  const state = machineState(node);
  const { shown, more } = shownCopies(copies, maxTileCopies);
  return (
    <li className={`map-machine is-${node.liveness}${selected ? " selected" : ""}${dim ? " dim" : ""}`}>
      <div className="map-who">
        <h3>
          <button type="button" className="pick" aria-pressed={selected} title={node.name} onClick={() => onSelect({ kind: "machine", id: node.id })}>
            {node.name}
          </button>
        </h3>
        <Mark tone={state.tone}>{state.text}</Mark>
        <Tags machine={machine} />
      </div>
      <ul className="map-copies" aria-label={`Copies on ${node.name}`}>
        {shown.map((copy) => (
          <li key={copy.copy.id}>
            <CopyButton copy={copy} selection={selection} compact counted={false} onSelect={onSelect} />
          </li>
        ))}
        {more > 0 && <li className="soft">{more} more</li>}
        {copies.length === 0 && <li className="soft">No copies here</li>}
      </ul>
      <div className="tile-figures">
        {figures === "none" ? (
          <p>No figures</p>
        ) : figures === "waiting" ? (
          <p>
            Handles <b>–</b>
            <span className="soft">– enters here</span>
          </p>
        ) : (
          <p>
            Handles <b>{handled ? formatRate(handled.perSecond) : "–"}</b>
            <span className="soft">{flow || `${formatRate(entry?.per_second ?? 0)} enters here`}</span>
          </p>
        )}
        <div className="meter" aria-hidden="true">
          <span style={{ width: `${handled && busiest > 0 ? (handled.perSecond / busiest) * 100 : 0}%` }} />
        </div>
      </div>
    </li>
  );
}
