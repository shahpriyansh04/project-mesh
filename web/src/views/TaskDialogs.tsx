import { useRef, useState, type SubmitEvent } from "react";
import { flushSync } from "react-dom";
import { api, type Task, type TaskLimits } from "../api.ts";
import { formatCount, formatSpan } from "../format.ts";
import { useAction } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { visit } from "../router.ts";
import { agentsOf } from "../tasks.ts";
import { Dialog } from "../ui/Dialog.tsx";
import { JsonField } from "../ui/JsonField.tsx";
import { SelectField } from "../ui/List.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Failure } from "../ui/States.tsx";

/** crypto.randomUUID exists only on HTTPS and localhost. */
const randomKey = (): string => Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, "0")).join("");

export function StartTask({ onClose }: { onClose: () => void }) {
  const agents = agentsOf(useMesh().services);
  const names = [...agents.keys()];
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const [agent, setAgent] = useState(names[0] ?? "");
  const [input, setInput] = useState("");
  const [limits, setLimits] = useState({ steps: "", tokens: "", minutes: "" });
  // A second try with the same content must not start a second task.
  const sent = useRef({ content: "", key: "" });
  const most = agents.get(agent);

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    const wanted: Partial<TaskLimits> = {
      ...(limits.steps && { max_steps: Number(limits.steps) }),
      ...(limits.tokens && { max_tokens: Number(limits.tokens) }),
      ...(limits.minutes && { max_runtime_seconds: Math.round(Number(limits.minutes) * 60) }),
    };
    const content = JSON.stringify([agent, input, wanted]);
    if (sent.current.content !== content) sent.current = { content, key: randomKey() };
    const { key } = sent.current;
    run(async () => {
      const task = await api.startTask({ agent, input, key, limits: wanted });
      notify(`Started a task of ${task.agent}.`);
      // A closing dialog gives the focus back, so it has to be gone first.
      flushSync(onClose);
      visit(`tasks/${encodeURIComponent(task.id)}`);
    });
  };

  if (!most) {
    return (
      <Dialog title="Start a task" onClose={onClose}>
        <p>
          {names.length > 0 ? `${agent} is no longer registered as an agent.` : "No service is registered as an agent."} Add a copy on
          the overview and mark it as an agent, or set <code>agent</code> for a service in the config file.
        </p>
      </Dialog>
    );
  }
  return (
    <Dialog title="Start a task" onClose={onClose}>
      <form onSubmit={submit}>
        <SelectField label="Agent" value={agent} options={names.map((name) => [name, name] as const)} onChange={setAgent} />
        <div className="field">
          <label htmlFor="task-input">Input for the agent, as JSON</label>
          <JsonField id="task-input" rows={6} required value={input} onChange={setInput} />
        </div>
        <fieldset>
          <legend>Lower limits (optional)</legend>
          <p id="task-limits" className="hint">
            Without them the limits of {agent} apply: {formatCount(most.max_steps)} steps,{" "}
            {most.max_tokens ? `${formatCount(most.max_tokens)} tokens` : "no token limit"} and{" "}
            {formatSpan(most.max_runtime_seconds * 1000)} of running time.
          </p>
          <div className="thirds">
            <LimitField label="Steps" max={most.max_steps} value={limits.steps} onChange={(steps) => setLimits({ ...limits, steps })} />
            <LimitField label="Tokens" max={most.max_tokens} value={limits.tokens} onChange={(tokens) => setLimits({ ...limits, tokens })} />
            <LimitField
              label="Minutes"
              max={most.max_runtime_seconds / 60}
              value={limits.minutes}
              onChange={(minutes) => setLimits({ ...limits, minutes })}
            />
          </div>
        </fieldset>
        <Failure error={error} />
        <div className="buttons">
          <button type="button" onClick={onClose}>
            Cancel
          </button>
          <button type="submit" className="primary" disabled={busy}>
            {busy ? "Starting…" : "Start task"}
          </button>
        </div>
      </form>
    </Dialog>
  );
}

interface LimitProps {
  label: string;
  /** 0 means no limit. */
  max: number;
  value: string;
  onChange: (value: string) => void;
}

function LimitField({ label, max, value, onChange }: LimitProps) {
  const id = `task-limit-${label.toLowerCase()}`;
  return (
    <div className="field">
      <label htmlFor={id}>{label}</label>
      <input
        id={id}
        type="number"
        aria-describedby="task-limits"
        min={Math.min(1, max || 1)}
        max={max || undefined}
        step={label === "Minutes" ? "any" : 1}
        value={value}
        onChange={(e) => onChange(e.target.value)}
      />
    </div>
  );
}

export function CancelTask({ task, onClose }: { task: Task; onClose: () => void }) {
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const cancel = () =>
    run(async () => {
      await api.cancelTask(task.id);
      notify(`Cancelled the task of ${task.agent}.`);
      onClose();
    });
  return (
    <Dialog title={`Cancel this task of ${task.agent}`} onClose={onClose}>
      <p>
        No further step starts, and the task cannot go on later. A request that is already on its way still runs to its end. What
        finished steps have done stays done.
      </p>
      <Failure error={error} />
      <div className="buttons">
        <button type="button" onClick={onClose}>
          Keep it
        </button>
        <button type="button" className="danger" disabled={busy} onClick={cancel}>
          {busy ? "Cancelling…" : "Cancel task"}
        </button>
      </div>
    </Dialog>
  );
}
