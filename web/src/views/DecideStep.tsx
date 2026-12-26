import { useState } from "react";
import { api, ApiError, type Step, type TaskDetails } from "../api.ts";
import { formatDateTime } from "../format.ts";
import { useAction } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { reveal } from "../reveal.ts";
import { useTask } from "../tasks.ts";
import { Dialog } from "../ui/Dialog.tsx";
import { BodyBlock, bodySize, Exact } from "../ui/Exact.tsx";
import { Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Failure, Loading } from "../ui/States.tsx";

const approvalTime = 24 * 60 * 60 * 1000;

/** Shows the exact request of a waiting step in full, and takes the decision on precisely that one. */
export function DecideStep({ taskId, onClose }: { taskId: string; onClose: () => void }) {
  const { data, error, reload } = useTask(taskId);
  const step = data?.task.state === "waiting_approval" ? data.steps.find((s) => s.state === "waiting_approval") : undefined;
  return (
    <Dialog title={data ? `Allow this request of ${data.task.agent}?` : "Allow this request?"} wide onClose={onClose}>
      <Failure error={error} onRetry={() => void reload()} />
      {!data && !error && <Loading what="the request" />}
      {data && !step && (
        <>
          <p role="status">This task no longer waits for an approval. Somebody has decided, it was cancelled, or the time was over.</p>
          <div className="buttons">
            <button type="button" onClick={onClose}>
              Close
            </button>
          </div>
        </>
      )}
      {data && step && <Decision data={data} step={step} reload={reload} onClose={onClose} />}
    </Dialog>
  );
}

const identityOf = (step: Step): string => `${step.number} ${step.hash}`;

interface Props {
  data: TaskDetails;
  step: Step;
  reload: () => Promise<void>;
  onClose: () => void;
}

function Decision({ data: { task }, step, reload, onClose }: Props) {
  const { session, reloadSession } = useMesh();
  const notify = useNotice();
  const { busy, error, run, clear } = useAction();
  const [password, setPassword] = useState("");
  // The request that the person has seen. Another one can be decided only after
  // they have confirmed that they saw it.
  const [seen, setSeen] = useState(() => identityOf(step));
  const changed = seen !== identityOf(step);
  const needsLogin = session.decisions_need_login && !session.logged_in;
  const anyone = !session.login_required && !session.decisions_need_login;
  const { request } = step;

  const decide = (approve: boolean) =>
    run(async () => {
      if (needsLogin) {
        await api.login(password);
        setPassword("");
        await reloadSession();
      }
      try {
        await api.decide(task.id, step.number, step.hash, approve);
      } catch (failure) {
        if (failure instanceof ApiError && failure.status === 409) await reload();
        throw failure;
      }
      notify(approve ? "Approved. The task goes on." : "Refused. The agent can choose another way.");
      onClose();
    });

  return (
    <>
      {changed && (
        <div className="failure" role="alert">
          <p>
            <strong>The request has changed.</strong> Nothing was decided. This is the new one: read it before you decide.
          </p>
        </div>
      )}
      <p>
        {task.agent} wants to send this as step {step.number}. It is sent only if you approve, exactly as shown.
      </p>
      <section className="request" aria-label="The exact request">
        <p className="request-line mono">
          <strong>
            <Exact text={request.method ?? ""} kind="path" />
          </strong>{" "}
          <Exact text={`/${request.service ?? ""}${request.path ?? ""}`} kind="path" />
        </p>
        <dl>
          <div>
            <dt>Service</dt>
            <dd>
              <Exact text={request.service ?? ""} kind="path" />
            </dd>
          </div>
          <div>
            <dt>Content type</dt>
            <dd>{request.content_type ? <Exact text={request.content_type} /> : "none"}</dd>
          </div>
          <div>
            <dt>Body, shown in full</dt>
            <dd>{bodySize(request)}</dd>
          </div>
        </dl>
        {hasUnseen(request.body, request.path) && (
          <p>
            <Mark tone="warn">
              It has characters that are normally invisible or unusual. They are marked like <span className="unseen">U+200B</span>.
            </Mark>
          </p>
        )}
        <BodyBlock value={request} label="Body of the request" />
      </section>
      <p className="hint">
        If you refuse, the agent is told so and can choose another way.
        {task.waiting_since &&
          ` Without a decision it counts as refused after ${formatDateTime(new Date(Date.parse(task.waiting_since) + approvalTime).toISOString())}.`}
      </p>
      {anyone && (
        <p>
          <Mark tone="warn">
            No dashboard password is set, so any program on this computer could approve this request too, also the agent itself if it
            runs here. Set dashboard.password_hash in the config file to prevent that.
          </Mark>
        </p>
      )}
      {needsLogin && !changed && (
        <div className="field">
          <label htmlFor="decision-password">Dashboard password, needed to decide</label>
          <input
            id="decision-password"
            type="password"
            autoComplete="current-password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
          />
        </div>
      )}
      {!changed && <Failure error={error} />}
      <div className="buttons">
        {changed ? (
          <button
            type="button"
            disabled={busy}
            onClick={() => {
              clear();
              setSeen(identityOf(step));
            }}
          >
            I have read the new request
          </button>
        ) : (
          <>
            <button type="button" disabled={busy || (needsLogin && !password)} onClick={() => decide(false)}>
              {needsLogin ? "Log in and refuse" : "Refuse"}
            </button>
            <button type="button" className="primary" disabled={busy || (needsLogin && !password)} onClick={() => decide(true)}>
              {busy ? "Saving…" : needsLogin ? "Log in and approve" : "Approve"}
            </button>
          </>
        )}
      </div>
    </>
  );
}

const hasUnseen = (body = "", path = ""): boolean => reveal(body).some((p) => p.hidden) || reveal(path, "path").some((p) => p.hidden);
