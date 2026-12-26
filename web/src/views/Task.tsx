import { useId, useState, type ReactNode } from "react";
import { ApiError, type Step, type Task, type TaskDetails } from "../api.ts";
import { formatAge, formatCount, formatDateTime, formatDuration, formatSpan, plural } from "../format.ts";
import { useNow } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { isFinal, meshPath, reasonText, runtimeOf, turnsOf, useTask, type Turn } from "../tasks.ts";
import { BodyBlock, bodySize, Exact, ExactBlock } from "../ui/Exact.tsx";
import { Go } from "../ui/Go.tsx";
import { Icon } from "../ui/Icon.tsx";
import { Mark, type Tone } from "../ui/Mark.tsx";
import { Empty, Failure, Loading } from "../ui/States.tsx";
import { DecideStep } from "./DecideStep.tsx";
import { CancelTask } from "./TaskDialogs.tsx";

/** Longer content is cut until somebody asks for all of it. */
const shownCharacters = 4000;

export function TaskPage({ id }: { id: string }) {
  const { data, error, reload } = useTask(id);
  const missing = error instanceof ApiError && error.status === 404;
  return (
    <>
      <p>
        <Go to="tasks" className="quiet-link back">
          <Icon name="chevron" /> All agent tasks
        </Go>
      </p>
      {missing && !data ? (
        <Empty title="There is no such task.">
          <p>Tasks are removed 24 hours after they end. One that was just started can take a moment to appear.</p>
        </Empty>
      ) : (
        <Failure error={error} onRetry={() => void reload()} />
      )}
      {!data && !error && <Loading what="the task" />}
      {data && <TaskDetailsView data={data} reload={reload} />}
    </>
  );
}

function TaskDetailsView({ data, reload }: { data: TaskDetails; reload: () => Promise<void> }) {
  const { task, steps } = data;
  const [open, setOpen] = useState<"" | "decide" | "cancel">("");
  const { title, detail } = summaryOf(task, steps);
  const unclear = steps.findLast((s) => s.state === "started")?.request;
  const close = () => {
    setOpen("");
    void reload();
  };
  return (
    <>
      <section className="verdict" aria-label="State of the task">
        <div>
          <h1>{title}</h1>
          {detail && (
            <p>
              <Exact text={detail} />
            </p>
          )}
        </div>
        <div className="buttons">
          {!isFinal(task.state) && (
            <button type="button" onClick={() => setOpen("cancel")}>
              Cancel task
            </button>
          )}
          {task.state === "waiting_approval" && (
            <button type="button" className="primary" onClick={() => setOpen("decide")}>
              Review the request
            </button>
          )}
          {task.state === "waiting_outcome" && (
            <Go
              to={unclear ? `idempotency?find=${encodeURIComponent(`${unclear.method ?? ""} ${unclear.service ?? ""}`)}` : "idempotency"}
              className="button primary"
            >
              Settle the outcome
            </Go>
          )}
        </div>
      </section>
      <TaskReadings task={task} />
      <Steps task={task} steps={steps} />
      <section className="card contents" aria-label="Input and result">
        <Contents title="Input" value={task.input} />
        {task.result !== undefined && <Contents title="Result" value={task.result} />}
        <dl className="figures">
          <div>
            <dt>Task ID</dt>
            <dd className="mono">{task.id}</dd>
          </div>
          <div>
            <dt>Started</dt>
            <dd>{formatDateTime(task.created_at)}</dd>
          </div>
          <div>
            <dt>{isFinal(task.state) ? "Ended" : "Last change"}</dt>
            <dd>{formatDateTime(task.updated_at)}</dd>
          </div>
        </dl>
      </section>
      {open === "decide" && <DecideStep taskId={task.id} onClose={close} />}
      {open === "cancel" && <CancelTask task={task} onClose={close} />}
    </>
  );
}

function summaryOf(task: Task, steps: Step[]): { title: string; detail: string } {
  const { agent } = task;
  const reason = reasonText(task);
  const last = steps.at(-1);
  switch (task.state) {
    case "queued":
      return { title: `${agent} waits for a machine`, detail: reason || "It goes on as soon as a healthy copy of the agent can take it." };
    case "running":
      return { title: `${agent} is running on ${ownerOf(task)}`, detail: "If that machine stops, another one goes on after the last saved step." };
    case "waiting_approval":
      return {
        title: `${agent} asks for your approval`,
        detail: `Step ${last?.number ?? ""} is a request that a rule allows only with your approval. Nothing was sent, and waiting costs no running time.`,
      };
    case "waiting_outcome":
      return {
        title: `${agent} cannot tell whether a request ran`,
        detail: `Say what happened to step ${last?.number ?? ""}, then the task goes on. ${reason}`,
      };
    case "completed":
      return { title: `${agent} has finished`, detail: reason };
    case "failed":
      return { title: task.reason?.endsWith(" limit") ? `${agent} was stopped at a limit` : `${agent} has stopped with an error`, detail: reason };
    case "cancelled":
      return { title: `${agent} was cancelled`, detail: reason };
  }
}

const ownerOf = (task: Task): string => task.owner_name ?? task.owner_node ?? "no machine";

function TaskReadings({ task }: { task: Task }) {
  const now = useNow() - useMesh().feed.clockSkew;
  const { limits } = task;
  const runtime = runtimeOf(task, now);
  const allowed = limits.max_runtime_seconds * 1000;
  return (
    <dl className="card readings task-readings">
      <div>
        <dt>{task.state === "running" ? "Runs on" : "Last ran on"}</dt>
        <dd>
          <strong>{task.turn ? ownerOf(task) : "–"}</strong> {task.turn ? `turn ${formatCount(task.turn)}` : "not started yet"}
        </dd>
      </div>
      <Limit name="Steps" used={task.steps} allowed={limits.max_steps} format={formatCount} />
      <Limit name="Tokens" used={task.tokens} allowed={limits.max_tokens} format={formatCount} />
      <Limit name="Running time" used={runtime} allowed={allowed} format={formatSpan} />
      <div>
        <dt>Started</dt>
        <dd>
          <strong>{formatAge(now - Date.parse(task.created_at))}</strong> ago
        </dd>
      </div>
    </dl>
  );
}

function Limit({ name, used, allowed, format }: { name: string; used: number; allowed: number; format: (n: number) => string }) {
  const share = allowed > 0 ? Math.min(1, used / allowed) : 0;
  return (
    <div>
      <dt>{name}</dt>
      <dd>
        <strong>{format(used)}</strong> {allowed > 0 ? `of ${format(allowed)}` : "no limit"}
        {allowed > 0 && (
          <div className={`meter${share >= 1 ? " full" : ""}`} aria-hidden="true">
            <span style={{ width: `${share * 100}%` }} />
          </div>
        )}
      </dd>
    </div>
  );
}

function Steps({ task, steps }: { task: Task; steps: Step[] }) {
  const turns = turnsOf(task, steps);
  return (
    <section className="card task-steps" aria-labelledby="steps-title">
      <header>
        <h2 id="steps-title">Steps</h2>
        <p className="soft">{plural(steps.filter((s) => s.state === "done").length, "finished step is", "finished steps are")} saved</p>
      </header>
      {turns.length === 0 && <Empty title="No step yet." />}
      {turns.map((turn, i) => (
        <TurnSteps key={turn.turn} task={task} turn={turn} before={turns[i - 1]} />
      ))}
    </section>
  );
}

/**
 * The steps that one owner started. A task keeps only its latest owner, so the
 * machines of earlier turns are not known.
 */
function TurnSteps({ task, turn: { turn, steps }, before }: { task: Task; turn: Turn; before: Turn | undefined }) {
  const id = useId();
  const saved = before?.steps.at(-1)?.number ?? 0;
  const skipped = turn - (before?.turn ?? 0) - 1;
  return (
    <section aria-labelledby={id} className={turn > 1 ? "turn taken-over" : "turn"}>
      <header>
        <h3 id={id}>
          Turn {formatCount(turn)}
          {turn === task.turn ? ` on ${ownerOf(task)}` : <span className="soft">, machine not recorded</span>}
        </h3>
        {turn > 1 && (
          <p className="soft">
            {skipped > 0 && `${plural(skipped, "turn")} before this one ended without a new step. `}
            The agent was started again here, after a pause or because its machine was gone.
            {saved > 0 && ` ${saved === 1 ? "The first step was" : `The first ${formatCount(saved)} steps were`} already saved and did not run again.`}
          </p>
        )}
      </header>
      {steps.length > 0 ? (
        <ol>
          {steps.map((step) => (
            <StepRow key={step.number} task={task} step={step} />
          ))}
        </ol>
      ) : (
        <p className="soft no-step">{isFinal(task.state) ? "This turn saved no new step." : "No new step yet."}</p>
      )}
    </section>
  );
}

function stepState(task: Task, step: Step): { tone: Tone; text: string } {
  switch (step.state) {
    case "waiting_approval":
      return isFinal(task.state) ? { tone: "idle", text: "never sent" } : { tone: "warn", text: "needs approval" };
    case "started":
      if (task.state === "waiting_outcome") return { tone: "warn", text: "outcome unclear" };
      return { tone: "idle", text: isFinal(task.state) ? "no answer saved" : "waits for the answer" };
    case "refused":
      return { tone: "idle", text: "refused" };
    case "done": {
      if (!step.response) return { tone: "ok", text: "saved" };
      const { status_code: status } = step.response;
      return { tone: status < 400 ? "ok" : status < 500 ? "warn" : "bad", text: `answered ${status}` };
    }
  }
}

function StepRow({ task, step }: { task: Task; step: Step }) {
  const [open, setOpen] = useState(false);
  const id = useId();
  const { tone, text } = stepState(task, step);
  const { request, response } = step;
  const took = step.finished_at && request.kind === "call" ? Date.parse(step.finished_at) - Date.parse(step.started_at) : null;
  return (
    <li>
      <div className="step">
        <span className="step-number mono soft">{step.number}</span>
        <span className="step-request mono">
          {request.kind === "value" ? (
            <>
              Keeps <strong><Exact text={request.name ?? ""} /></strong>
            </>
          ) : (
            <>
              <strong>{request.method}</strong> <Exact text={meshPath(request)} kind="path" />
            </>
          )}
        </span>
        <Mark tone={tone}>{text}</Mark>
        <span className="number">{step.tokens > 0 && <>{formatCount(step.tokens)} <span className="soft">tokens</span></>}</span>
        <span className="number">{took !== null && formatDuration(took)}</span>
        <button type="button" className="disclose" aria-expanded={open} aria-controls={id} aria-label={`Details of step ${step.number}`} onClick={() => setOpen(!open)}>
          <Icon name="chevron" />
        </button>
      </div>
      <div id={id} hidden={!open} className="step-details">
        {open && (
          <>
            {request.kind === "call" && (
              <Part title="Request" note={`${request.content_type ?? "no content type"}, ${bodySize(request)}`}>
                <BodyBlock value={request} limit={shownCharacters} label={`Request body of step ${step.number}`} />
              </Part>
            )}
            {response && (
              <Part
                title={`Answer ${response.status_code}`}
                note={
                  response.body_omitted
                    ? "The body was too large to save. The agent was told so."
                    : `${response.header?.["Content-Type"]?.[0] ?? "no content type"}, ${bodySize(response)}`
                }
              >
                <BodyBlock value={response} limit={shownCharacters} label={`Answer body of step ${step.number}`} />
              </Part>
            )}
            {step.value !== undefined && (
              <Part title="Saved value" note="">
                <ExactBlock text={pretty(step.value)} limit={shownCharacters} label={`Value of step ${step.number}`} />
              </Part>
            )}
            {step.state === "refused" && <p className="soft">A person refused it, or nobody decided within 24 hours. It was not sent.</p>}
          </>
        )}
      </div>
    </li>
  );
}

function Part({ title, note, children }: { title: string; note: string; children: ReactNode }) {
  return (
    <div className="part-of-step">
      <p>
        <strong>{title}</strong>{" "}
        <span className="soft">
          <Exact text={note} />
        </span>
      </p>
      {children}
    </div>
  );
}

const pretty = (value: unknown): string => JSON.stringify(value, null, 2);

/** An input or a result can be private, so it opens only when asked for. */
function Contents({ title, value }: { title: string; value: unknown }) {
  const [open, setOpen] = useState(false);
  const id = useId();
  return (
    <div>
      <button type="button" className="service" aria-expanded={open} aria-controls={id} onClick={() => setOpen(!open)}>
        <Icon name="chevron" />
        {title}
      </button>
      <div id={id} hidden={!open}>
        {open && <ExactBlock text={pretty(value)} limit={shownCharacters} label={title} />}
      </div>
    </div>
  );
}
