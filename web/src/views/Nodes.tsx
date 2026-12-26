import { useCallback, useEffect, useState } from "react";
import { api, asSentence, type JoinToken, type MeshNode } from "../api.ts";
import { formatAge, formatCount, formatCountdown, formatDateTime, matches, plural } from "../format.ts";
import { useAction, useNow, useResource } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { CopyButton } from "../ui/CopyButton.tsx";
import { Dialog } from "../ui/Dialog.tsx";
import { SearchField, usePage } from "../ui/List.tsx";
import { livenessTone, Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Empty, Failure, Loading } from "../ui/States.tsx";
import { Table, type Column } from "../ui/Table.tsx";
import { Topology } from "./Topology.tsx";

const pageSize = 25;
const roleText = { leader: "leader", voter: "voter", nonvoter: "non-voter", none: "not in Raft" };

export function NodesView() {
  const { nodes, services } = useMesh();
  const [search, setSearch] = useState("");
  const [adding, setAdding] = useState(false);
  const [removing, setRemoving] = useState<MeshNode | null>(null);
  const now = useNow();

  const copies = new Map<string, { total: number; services: Set<string> }>();
  for (const copy of services.flatMap((service) => service.copies)) {
    const entry = copies.get(copy.node_id) ?? { total: 0, services: new Set() };
    entry.total++;
    entry.services.add(copy.service);
    copies.set(copy.node_id, entry);
  }

  const found = nodes.filter((n) =>
    matches(search, n.name, n.id, n.liveness, roleText[n.raft_role], n.peer_addr, n.draining ? "draining" : ""),
  );
  const { rows, pager } = usePage(found, pageSize);

  const columns: Column<MeshNode>[] = [
    {
      title: "Node",
      className: "lead",
      render: (n) => (
        <>
          <strong>{n.name}</strong> {n.self && <span className="tag">this node</span>}
          {n.draining && <span className="tag">draining</span>}
          <small className="mono">{n.id}</small>
        </>
      ),
    },
    {
      title: "Liveness",
      className: "broad",
      render: (n) => (
        <Mark tone={livenessTone[n.liveness]}>
          {n.liveness}
          {n.since && <span className="soft"> for {formatAge(now - Date.parse(n.since))}</span>}
        </Mark>
      ),
    },
    { title: "Raft role", render: (n) => (n.raft_role === "leader" ? <strong>leader</strong> : roleText[n.raft_role]) },
    { title: "Services", numeric: true, render: (n) => formatCount(copies.get(n.id)?.services.size ?? 0) },
    { title: "Copies", numeric: true, render: (n) => formatCount(copies.get(n.id)?.total ?? 0) },
    { title: "Address", className: "broad", render: (n) => <span className="mono">{n.peer_addr}</span> },
    { title: "Version", render: (n) => n.version },
    { title: "Joined", render: (n) => formatDateTime(n.joined_at) },
    {
      title: "Actions",
      className: "actions",
      render: (n) => (
        <button type="button" className="quiet" disabled={n.draining} onClick={() => setRemoving(n)}>
          Remove <span className="hidden">{n.name}</span>
        </button>
      ),
    },
  ];

  return (
    <>
      <div className="title">
        <h1>Nodes</h1>
        <button type="button" className="primary" onClick={() => setAdding(true)}>
          Add node
        </button>
      </div>
      <Topology onPick={setSearch} />
      <div className="tools">
        <SearchField label="Search nodes" value={search} onChange={setSearch} />
        <p className="soft">{plural(found.length, "node")}</p>
      </div>
      {found.length > 0 ? (
        <Table caption="Nodes" columns={columns} rows={rows} rowKey={(n) => n.id} />
      ) : (
        <Empty title="No node matches the search." />
      )}
      {pager}
      {adding && <AddNode onClose={() => setAdding(false)} />}
      {removing && <RemoveNode node={removing} onClose={() => setRemoving(null)} />}
    </>
  );
}

const systems = [
  ["macos", "macOS"],
  ["windows", "Windows"],
  ["linux", "Linux"],
] as const;

function AddNode({ onClose }: { onClose: () => void }) {
  const [join, setJoin] = useState<JoinToken | null>(null);
  const { nodes } = useMesh();
  const [known] = useState(() => new Set(nodes.map((n) => n.id)));
  const { busy, error, run } = useAction();
  const now = useNow();
  const create = () => run(async () => setJoin(await api.createToken()));
  const left = join ? Date.parse(join.expires_at) - now : 0;
  const joined = nodes.filter((n) => !known.has(n.id));

  return (
    <Dialog title="Add a node" onClose={onClose}>
      <Failure error={error} />
      {!join && (
        <>
          <p>
            The new machine needs the mesh binary and a network path to this node. Create a token, then run one command
            there. A token admits one node and expires after a few minutes.
          </p>
          <button type="button" className="primary" onClick={create} disabled={busy}>
            {busy ? "Creating…" : "Create join token"}
          </button>
        </>
      )}
      {join && left > 0 && (
        <>
          <p>
            Valid for <strong className="figure">{formatCountdown(left)}</strong> and for one node. Replace{" "}
            <code>NEW_NAME</code> and <code>THIS_IP</code> with the name and address of the new machine.
          </p>
          {systems.map(([key, name]) => (
            <section key={key} className="command">
              <h3>{name}</h3>
              <CopyButton text={join.commands[key]} label={`Copy the ${name} command`} />
              <pre tabIndex={0} aria-label={`${name} command`}>
                {join.commands[key]}
              </pre>
            </section>
          ))}
          <p className="soft">Anyone with this command can join the cluster until the token is used or expires.</p>
          <p role="status">
            {joined.length > 0 ? (
              <Mark tone="ok">{joined.map((n) => n.name).join(", ")} joined</Mark>
            ) : (
              <Mark tone="idle">Waiting for the node to join…</Mark>
            )}
          </p>
        </>
      )}
      {join && left <= 0 && (
        <>
          <p role="alert">This token has expired.</p>
          <button type="button" className="primary" onClick={create} disabled={busy}>
            Create a new token
          </button>
        </>
      )}
    </Dialog>
  );
}

function RemoveNode({ node, onClose }: { node: MeshNode; onClose: () => void }) {
  const notify = useNotice();
  const load = useCallback(() => api.removalCheck(node.id), [node.id]);
  const check = useResource(load, 3000);
  const { busy, error, run } = useAction();
  const { services, nodes } = useMesh();
  const gone = !nodes.some((n) => n.id === node.id);
  const count = services.flatMap((s) => s.copies).filter((c) => c.node_id === node.id).length;

  useEffect(() => {
    if (gone && !busy) onClose();
  }, [gone, busy, onClose]);

  const remove = () =>
    run(async () => {
      await api.removeNode(node.id);
      notify(`${node.name} was removed.`);
      onClose();
    });

  return (
    <Dialog title={`Remove ${node.name}`} onClose={onClose}>
      {!check.data && !check.error && <Loading what="the removal check" />}
      {!check.data && <Failure error={check.error} onRetry={() => void check.reload()} />}
      {check.data && !check.data.allowed && (
        <div className="failure">
          <p>
            <Mark tone="bad">This node cannot be removed now.</Mark>
          </p>
          <p>{asSentence(check.data.reason)}</p>
        </div>
      )}
      {check.data?.allowed && (
        <p>
          <Mark tone="ok">The remaining voters keep a majority.</Mark>
        </p>
      )}
      <p>
        The node stops taking requests, finishes running ones for up to 30 seconds and leaves the cluster
        {count > 0 && `, together with its ${plural(count, "registered copy", "registered copies")}`}. Its identity cannot
        be used again; to come back it has to join as a new node.
      </p>
      {node.self && (
        <p>
          <strong>You are connected to this node.</strong> The dashboard stops working here once it is removed.
        </p>
      )}
      <Failure error={error} />
      {busy && <p role="status">Draining {node.name}. This can take up to 30 seconds…</p>}
      <div className="buttons">
        <button type="button" onClick={onClose}>
          {busy ? "Close, removal goes on" : "Keep node"}
        </button>
        <button type="button" className="danger" disabled={busy || !check.data?.allowed} onClick={remove}>
          {busy ? "Removing…" : "Remove node"}
        </button>
      </div>
    </Dialog>
  );
}
