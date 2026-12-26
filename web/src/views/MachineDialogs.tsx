import { useCallback, useEffect, useState } from "react";
import { api, asSentence, type JoinToken, type MeshNode } from "../api.ts";
import { formatCountdown, plural } from "../format.ts";
import { useAction, useNow, useResource } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { CopyButton } from "../ui/CopyButton.tsx";
import { Dialog } from "../ui/Dialog.tsx";
import { Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Failure, Loading } from "../ui/States.tsx";

const systems = [
  ["macos", "macOS"],
  ["windows", "Windows"],
  ["linux", "Linux"],
] as const;

export function AddMachine({ onClose }: { onClose: () => void }) {
  const [join, setJoin] = useState<JoinToken | null>(null);
  const { nodes } = useMesh();
  const [known] = useState(() => new Set(nodes.map((n) => n.id)));
  const { busy, error, run } = useAction();
  const now = useNow();
  const create = () => run(async () => setJoin(await api.createToken()));
  const left = join ? Date.parse(join.expires_at) - now : 0;
  const joined = nodes.filter((n) => !known.has(n.id));

  return (
    <Dialog title="Add a machine" onClose={onClose}>
      <Failure error={error} />
      {!join && (
        <>
          <p>
            The new machine needs the mesh program and a network path to this one. Create a token, then run one command
            there. A token admits one machine and expires after a few minutes.
          </p>
          <button type="button" className="primary" onClick={create} disabled={busy}>
            {busy ? "Creating…" : "Create join token"}
          </button>
        </>
      )}
      {join && left > 0 && (
        <>
          <p>
            Valid for <strong className="figure">{formatCountdown(left)}</strong> and for one machine. Replace{" "}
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
              <Mark tone="idle">Waiting for the machine to join…</Mark>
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

export function RemoveMachine({ node, onClose }: { node: MeshNode; onClose: () => void }) {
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
            <Mark tone="bad">This machine cannot be removed now.</Mark>
          </p>
          <p>{asSentence(check.data.reason)}</p>
        </div>
      )}
      {check.data?.allowed && (
        <p>
          <Mark tone="ok">Enough voting machines remain.</Mark>
        </p>
      )}
      <p>
        The machine stops taking requests, finishes running ones for up to 30 seconds and leaves the cluster
        {count > 0 && `, together with its ${plural(count, "registered copy", "registered copies")}`}. Its identity cannot
        be used again; to come back it has to join as a new machine.
      </p>
      {node.self && (
        <p>
          <strong>You are connected to this machine.</strong> The dashboard stops working here once it is removed.
        </p>
      )}
      <Failure error={error} />
      {busy && <p role="status">Draining {node.name}. This can take up to 30 seconds…</p>}
      <div className="buttons">
        <button type="button" onClick={onClose}>
          {busy ? "Close, removal goes on" : "Keep machine"}
        </button>
        <button type="button" className="danger" disabled={busy || !check.data?.allowed} onClick={remove}>
          {busy ? "Removing…" : "Remove machine"}
        </button>
      </div>
    </Dialog>
  );
}
