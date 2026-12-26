import { useState, type SubmitEvent } from "react";
import { api, type FaultRule, type MeshNode } from "../api.ts";
import { matches } from "../format.ts";
import { useAction, useResource } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { SearchField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Empty, Failure, Loading } from "../ui/States.tsx";

const pageSize = 10;
const refreshInterval = 5000;
const noFault: FaultRule = { block: false, drop_rate: 0, delay_ms: 0 };

export function FaultsView() {
  const { nodes, status } = useMesh();
  const { data, error, reload } = useResource(api.faults, refreshInterval);
  const [search, setSearch] = useState("");
  const clearing = useAction();
  const notify = useNotice();
  const found = nodes.filter((n) => !n.self && matches(search, n.name, n.id));
  const { rows, pager } = usePage(found, pageSize);
  const active = Object.values(data ?? {}).some((rule) => describe(rule) !== "");

  const clear = () =>
    clearing.run(async () => {
      await api.clearFaults();
      await reload();
      notify("All faults are cleared.");
    });

  return (
    <>
      <div className="title">
        <h1>Break something on purpose</h1>
        <button type="button" disabled={!active || clearing.busy} onClick={clear}>
          Clear all faults
        </button>
      </div>
      <p className="hint">
        Breaks traffic that {status.name} sends to another machine, for tests. To cut a link fully, set the fault on both ends.
      </p>
      <Failure error={clearing.error ?? error} onRetry={() => void reload()} />
      {!data && !error && <Loading what="the faults" />}
      {data && nodes.length < 2 && <Empty title="There is no other machine yet." />}
      {data && nodes.length > 1 && (
        <>
          <div className="tools">
            <SearchField label="Search machines" value={search} onChange={setSearch} />
          </div>
          <ul className="faults">
            {rows.map((node) => (
              <PeerFault key={node.id} node={node} active={data[node.id] ?? noFault} onSaved={reload} />
            ))}
          </ul>
          {pager}
        </>
      )}
    </>
  );
}

function describe(rule: FaultRule): string {
  if (rule.block) return "blocked";
  return [rule.drop_rate > 0 && `drops ${Math.round(rule.drop_rate * 100)} %`, rule.delay_ms > 0 && `+${rule.delay_ms} ms`]
    .filter(Boolean)
    .join(", ");
}

function PeerFault({ node, active, onSaved }: { node: MeshNode; active: FaultRule; onSaved: () => Promise<void> }) {
  const [draft, setDraft] = useState<{ block: boolean; drop: string; delay: string } | null>(null);
  const { busy, error, run } = useAction();
  const form = draft ?? {
    block: active.block,
    drop: String(Math.round(active.drop_rate * 100)),
    delay: String(active.delay_ms),
  };
  const state = describe(active);

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    run(async () => {
      await api.putFault(node.id, { block: form.block, drop_rate: Number(form.drop) / 100, delay_ms: Number(form.delay) });
      await onSaved();
      setDraft(null);
    });
  };

  return (
    <li>
      <form onSubmit={submit} aria-label={`Fault towards ${node.name}`}>
        <div>
          <h2>{node.name}</h2>
          <Mark tone={state ? "warn" : "idle"}>{state || "no fault"}</Mark>
        </div>
        <label className="choice">
          <input type="checkbox" checked={form.block} onChange={(e) => setDraft({ ...form, block: e.target.checked })} />
          <span>Block</span>
        </label>
        <div className="field">
          <label htmlFor={`drop-${node.id}`}>Drop, %</label>
          <input
            id={`drop-${node.id}`}
            type="number"
            min={0}
            max={100}
            required
            value={form.drop}
            onChange={(e) => setDraft({ ...form, drop: e.target.value })}
          />
        </div>
        <div className="field">
          <label htmlFor={`delay-${node.id}`}>Delay, ms</label>
          <input
            id={`delay-${node.id}`}
            type="number"
            min={0}
            max={60000}
            required
            value={form.delay}
            onChange={(e) => setDraft({ ...form, delay: e.target.value })}
          />
        </div>
        <button type="submit" disabled={busy || !draft}>
          Apply <span className="hidden">to {node.name}</span>
        </button>
      </form>
      <Failure error={error} />
    </li>
  );
}
