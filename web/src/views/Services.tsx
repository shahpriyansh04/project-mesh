import { useState, type SubmitEvent } from "react";
import { api, type Copy, type MeshNode, type Service } from "../api.ts";
import { copyState, matches, plural, routableCount } from "../format.ts";
import { useAction } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { Dialog } from "../ui/Dialog.tsx";
import { SearchField, SelectField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Empty, Failure } from "../ui/States.tsx";

const pageSize = 20;
const shows = [
  ["all", "All services"],
  ["trouble", "With problems"],
] as const;

export function ServicesView() {
  const { services, nodes } = useMesh();
  const [search, setSearch] = useState("");
  const [show, setShow] = useState<"all" | "trouble">("all");
  const [adding, setAdding] = useState<string | null>(null);
  const [removing, setRemoving] = useState<Copy | null>(null);
  const nodeById = new Map(nodes.map((n) => [n.id, n]));

  const found = services.filter(
    (s) =>
      (show === "all" || routableCount(s) < s.copies.length) &&
      matches(search, s.name, ...s.copies.flatMap((c) => [c.node_name, `${c.address}:${c.port}`])),
  );
  const { rows, pager } = usePage(found, pageSize);

  return (
    <>
      <div className="title">
        <h1>Services</h1>
        <button type="button" className="primary" onClick={() => setAdding("")}>
          Add copy
        </button>
      </div>
      <div className="tools">
        <SearchField label="Search services, nodes, ports" value={search} onChange={setSearch} />
        <SelectField label="Show" value={show} options={shows} onChange={setShow} />
        <p className="soft">
          {plural(found.length, "service")}, {plural(found.flatMap((s) => s.copies).length, "copy", "copies")}
        </p>
      </div>
      {services.length === 0 && (
        <Empty title="No services yet.">
          <p>Start a service, then add its address here or list it under services in the node&rsquo;s config file.</p>
        </Empty>
      )}
      {services.length > 0 && found.length === 0 && <Empty title="No service matches the filters." />}
      <ul className="services">
        {rows.map((service) => (
          <ServiceRow
            key={service.name}
            service={service}
            nodeById={nodeById}
            onAdd={() => setAdding(service.name)}
            onRemove={setRemoving}
          />
        ))}
      </ul>
      {pager}
      {adding !== null && <AddCopy service={adding} onClose={() => setAdding(null)} />}
      {removing && <RemoveCopy copy={removing} onClose={() => setRemoving(null)} />}
    </>
  );
}

interface ServiceRowProps {
  service: Service;
  nodeById: Map<string, MeshNode>;
  onAdd: () => void;
  onRemove: (copy: Copy) => void;
}

function ServiceRow({ service, nodeById, onAdd, onRemove }: ServiceRowProps) {
  const routable = routableCount(service);
  const total = service.copies.length;
  return (
    <li>
      <div>
        <h2>{service.name}</h2>
        <Mark tone={routable === 0 ? "bad" : routable < total ? "warn" : "ok"}>
          {routable === 0 ? "no copy takes traffic" : `${routable} of ${total} routable`}
        </Mark>
        <button type="button" className="quiet" onClick={onAdd}>
          Add copy <span className="hidden">of {service.name}</span>
        </button>
      </div>
      <ul aria-label={`Copies of ${service.name}`}>
        {service.copies.map((copy) => {
          const state = copyState(copy, nodeById.get(copy.node_id));
          return (
            <li key={copy.id}>
              <span>{copy.node_name || copy.node_id}</span>
              <span className="mono">
                {copy.address}:{copy.port}
                <span className="soft">{copy.health_path}</span>
              </span>
              <Mark tone={state.tone}>{state.text}</Mark>
              <button type="button" className="quiet" onClick={() => onRemove(copy)}>
                Remove <span className="hidden">{copy.id}</span>
              </button>
            </li>
          );
        })}
      </ul>
    </li>
  );
}

function AddCopy({ service, onClose }: { service: string; onClose: () => void }) {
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
  const set = (change: Partial<typeof form>) => setForm({ ...form, ...change });

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    run(async () => {
      const copy = await api.addCopy({ ...form, port: Number(form.port) });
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
          label="Runs on node"
          value={form.node_id}
          options={nodes.map((n) => [n.id, n.liveness === "alive" ? n.name : `${n.name} (${n.liveness})`] as const)}
          onChange={(node_id) => set({ node_id })}
        />
        <div className="pair">
          <div className="field">
            <label htmlFor="copy-address">Address, as seen from that node</label>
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

function RemoveCopy({ copy, onClose }: { copy: Copy; onClose: () => void }) {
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
