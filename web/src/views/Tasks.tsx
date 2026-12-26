import { useState } from "react";
import { api, type Task } from "../api.ts";
import { formatAge, formatCount, formatSpan, matches, plural } from "../format.ts";
import { useAction, useNow } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { useRouteDetail } from "../router.ts";
import { agentsOf, isFinal, reasonText, runtimeOf, taskStates, totalCount, waitsForPerson } from "../tasks.ts";
import { Exact } from "../ui/Exact.tsx";
import { Go } from "../ui/Go.tsx";
import { SearchField, SelectField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { Empty, Failure } from "../ui/States.tsx";
import { Table, type Column } from "../ui/Table.tsx";
import { DecideStep } from "./DecideStep.tsx";
import { TaskPage } from "./Task.tsx";
import { StartTask } from "./TaskDialogs.tsx";

const pageSize = 25;
/** The most that the node sends at once. */
const maxTasks = 1000;
const shows = [
  ["all", "All tasks"],
  ["open", "Not ended"],
  ["ended", "Ended"],
] as const;

export function TasksView() {
  const id = useRouteDetail();
  return id ? <TaskPage key={id} id={id} /> : <TaskList />;
}

function TaskList() {
  const { tasks: live, task_counts: counts, services, feed } = useMesh();
  const now = useNow() - feed.clockSkew;
  const [older, setOlder] = useState<Task[]>([]);
  const [search, setSearch] = useState("");
  const [show, setShow] = useState<"all" | "open" | "ended">("all");
  const [starting, setStarting] = useState(false);
  const [deciding, setDeciding] = useState("");
  const more = useAction();

  const known = new Set(live.map((t) => t.id));
  const tasks = [...live, ...older.filter((t) => !known.has(t.id))];
  const total = Math.max(totalCount(counts), live.length);
  const waiting = tasks.filter(waitsForPerson);
  const others = tasks.filter((t) => !waitsForPerson(t));
  const found = others.filter(
    (t) =>
      (show === "all" || isFinal(t.state) === (show === "ended")) &&
      matches(search, t.id, t.agent, taskStates[t.state].text, t.owner_name ?? "", t.reason ?? ""),
  );
  const { rows, pager } = usePage(found, pageSize);

  const columns: Column<Task>[] = [
    {
      title: "Task",
      className: "lead",
      render: (t) => (
        <Go to={`tasks/${encodeURIComponent(t.id)}`} className="task-link">
          <strong>{t.agent}</strong> <span className="mono soft">{t.id.slice(0, 8)}</span>
        </Go>
      ),
    },
    {
      title: "State",
      className: "wide",
      render: (t) => (
        <>
          <Mark tone={taskStates[t.state].tone}>{taskStates[t.state].text}</Mark>
          {t.reason && t.state === "failed" && (
            <p className="reason soft">
              <Exact text={reasonText(t)} />
            </p>
          )}
        </>
      ),
    },
    { title: "Machine", render: (t) => t.owner_name ?? t.owner_node ?? <span className="soft">none yet</span> },
    { title: "Steps", numeric: true, render: (t) => `${formatCount(t.steps)} of ${formatCount(t.limits.max_steps)}` },
    { title: "Tokens", numeric: true, render: (t) => formatCount(t.tokens) },
    { title: "Running time", numeric: true, render: (t) => formatSpan(runtimeOf(t, now)) },
    { title: "Started", numeric: true, render: (t) => `${formatAge(now - Date.parse(t.created_at))} ago` },
  ];

  return (
    <>
      <div className="title">
        <h1>Agent tasks</h1>
        <button type="button" className="primary" onClick={() => setStarting(true)}>
          Start a task
        </button>
      </div>
      <p className="hint">
        An agent works step by step. Every finished step is saved, so another machine can go on when one stops. Tasks are
        kept for 24 hours after they end.
      </p>
      {waiting.length > 0 && (
        <section className="card waiting" aria-labelledby="waiting-title">
          <header>
            <h2 id="waiting-title">{plural(waiting.length, "task waits", "tasks wait")} for you</h2>
          </header>
          <ul>
            {waiting.map((t) => (
              <li key={t.id}>
                <Mark tone="warn">
                  <Go to={`tasks/${encodeURIComponent(t.id)}`} className="task-link">
                    <strong>{t.agent}</strong> <span className="mono soft">{t.id.slice(0, 8)}</span>
                  </Go>{" "}
                  {t.state === "waiting_approval" ? "asks for your approval" : "cannot tell whether a request ran"}
                  {t.waiting_since && <span className="soft">, for {formatAge(now - Date.parse(t.waiting_since))}</span>}
                </Mark>
                {t.state === "waiting_approval" ? (
                  <button type="button" onClick={() => setDeciding(t.id)}>
                    Review the request <span className="hidden">{`of ${t.agent} ${t.id.slice(0, 8)}`}</span>
                  </button>
                ) : (
                  <Go to="idempotency" className="button">
                    Settle the outcome <span className="hidden">{`for ${t.agent} ${t.id.slice(0, 8)}`}</span>
                  </Go>
                )}
              </li>
            ))}
          </ul>
        </section>
      )}
      {tasks.length === 0 && (
        <Empty title="No tasks yet.">
          <p>
            {agentsOf(services).size > 0
              ? "Start one here, or let a program start it through the mesh."
              : "Register a copy of a service as an agent first. You can do that on the overview or in the config file."}
          </p>
        </Empty>
      )}
      {others.length > 0 && (
        <>
          <div className="tools">
            <SearchField label="Search tasks" value={search} onChange={setSearch} />
            <SelectField label="Show" value={show} options={shows} onChange={setShow} />
            <p className="soft">
              {plural(found.length, "task")}
              {tasks.length < total && `, from the newest ${formatCount(tasks.length)} of ${formatCount(total)}`}
            </p>
          </div>
          {found.length > 0 ? (
            <Table caption="Tasks" columns={columns} rows={rows} rowKey={(t) => t.id} />
          ) : (
            <Empty title="No task matches the filters." />
          )}
          {pager}
        </>
      )}
      <Failure error={more.error} />
      {tasks.length < Math.min(total, maxTasks) && (
        <div>
          <button type="button" disabled={more.busy} onClick={() => more.run(async () => setOlder((await api.tasks(maxTasks)).tasks))}>
            {more.busy ? "Loading…" : "Load older tasks"}
          </button>
        </div>
      )}
      {starting && <StartTask onClose={() => setStarting(false)} />}
      {deciding && <DecideStep taskId={deciding} onClose={() => setDeciding("")} />}
    </>
  );
}
