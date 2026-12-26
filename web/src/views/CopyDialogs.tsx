import { useState, type SubmitEvent } from "react";
import { api, type Copy } from "../api.ts";
import { useAction } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { Dialog } from "../ui/Dialog.tsx";
import { SelectField } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Failure } from "../ui/States.tsx";

export function AddCopy({ service, onClose }: { service: string; onClose: () => void }) {
  const { nodes, status, services } = useMesh();
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const [form, setForm] = useState({
    service,
    node_id: status.node_id,
    address: "127.0.0.1",
    port: "",
    health_path: "/health",
  });
  const [agent, setAgent] = useState(false);
  const set = (change: Partial<typeof form>) => setForm({ ...form, ...change });

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    run(async () => {
      const copy = await api.addCopy({ ...form, port: Number(form.port), ...(agent && { agent: { enabled: true as const } }) });
      notify(`Added ${copy.service} on ${copy.node_name}. It takes traffic after its first health checks pass.`);
      onClose();
    });
  };

  return (
    <Dialog title="Add a running copy" onClose={onClose}>
      <form onSubmit={submit}>
        <p>The mesh does not start services. It checks and routes to one that already runs.</p>
        <div className="field">
          <label htmlFor="copy-service">Service name</label>
          <input
            id="copy-service"
            required
            pattern="[a-z0-9]([a-z0-9\-]{0,61}[a-z0-9])?"
            title="Lower-case letters, digits and inner hyphens"
            list="service-names"
            autoComplete="off"
            value={form.service}
            onChange={(e) => set({ service: e.target.value })}
          />
          <datalist id="service-names">
            {services.map((s) => (
              <option key={s.name} value={s.name} />
            ))}
          </datalist>
        </div>
        <SelectField
          label="Runs on"
          value={form.node_id}
          options={nodes.map((n) => [n.id, n.liveness === "alive" ? n.name : `${n.name} (${n.liveness === "dead" ? "down" : "slow to answer"})`] as const)}
          onChange={(node_id) => set({ node_id })}
        />
        <div className="pair">
          <div className="field">
            <label htmlFor="copy-address">Address, as seen from that machine</label>
            <input id="copy-address" required value={form.address} onChange={(e) => set({ address: e.target.value })} />
          </div>
          <div className="field">
            <label htmlFor="copy-port">Port</label>
            <input
              id="copy-port"
              type="number"
              required
              min={1}
              max={65535}
              value={form.port}
              onChange={(e) => set({ port: e.target.value })}
            />
          </div>
        </div>
        <div className="field">
          <label htmlFor="copy-health">Health path</label>
          <input
            id="copy-health"
            required
            pattern="/.*"
            title="Starts with /"
            value={form.health_path}
            onChange={(e) => set({ health_path: e.target.value })}
          />
        </div>
        <label className="choice">
          <input type="checkbox" checked={agent} onChange={(e) => setAgent(e.target.checked)} />
          <span>
            It runs agent tasks<small>Each task may take 50 steps and 1 hour of running time. The config file can set other limits.</small>
          </span>
        </label>
        <Failure error={error} />
        <div className="buttons">
          <button type="button" onClick={onClose}>
            Cancel
          </button>
          <button type="submit" className="primary" disabled={busy}>
            {busy ? "Adding…" : "Add copy"}
          </button>
        </div>
      </form>
    </Dialog>
  );
}

export function RemoveCopy({ copy, onClose }: { copy: Copy; onClose: () => void }) {
  const { services } = useMesh();
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const others = services
    .flatMap((s) => (s.name === copy.service ? s.copies : []))
    .filter((c) => c.routable && c.id !== copy.id).length;

  const remove = () =>
    run(async () => {
      await api.removeCopy(copy.id);
      notify(`Removed ${copy.service} on ${copy.node_name}.`);
      onClose();
    });

  return (
    <Dialog title={`Remove a copy of ${copy.service}`} onClose={onClose}>
      <p>
        The copy on <strong>{copy.node_name}</strong> at <span className="mono">{`${copy.address}:${copy.port}`}</span> leaves
        the service list and gets no more requests. The process itself keeps running.
      </p>
      {copy.routable && others === 0 && (
        <p>
          <Mark tone="warn">This is the last copy that takes traffic. Calls to {copy.service} will fail with 503.</Mark>
        </p>
      )}
      <Failure error={error} />
      <div className="buttons">
        <button type="button" onClick={onClose}>
          Keep copy
        </button>
        <button type="button" className="danger" disabled={busy} onClick={remove}>
          {busy ? "Removing…" : "Remove copy"}
        </button>
      </div>
    </Dialog>
  );
}
