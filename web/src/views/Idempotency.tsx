import { useState, type SubmitEvent } from "react";
import { api, type OpenRecord, type Resolution } from "../api.ts";
import { formatAge, formatCount, matches, needsOperator, plural } from "../format.ts";
import { useAction, useNow } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { Dialog } from "../ui/Dialog.tsx";
import { JsonField } from "../ui/JsonField.tsx";
import { SearchField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Empty, Failure, Loading } from "../ui/States.tsx";
import { Table, type Column } from "../ui/Table.tsx";

const pageSize = 25;
const hookPhases = { "": "", pending: "checking", notify: "notifying", finished: "no hook left" };

export function IdempotencyView() {
  const { idempotency, nodes } = useMesh();
  const { data, error, reload } = idempotency;
  // A task that waits for an outcome links to the request in question.
  const [search, setSearch] = useState(() => new URLSearchParams(location.search).get("find") ?? "");
  const [resolving, setResolving] = useState<OpenRecord | null>(null);
  const now = useNow();
  const nodeName = (id: string) => nodes.find((n) => n.id === id)?.name ?? id;

  const found = (data?.open ?? []).filter((r) =>
    matches(search, r.service, r.method, r.path, r.key, r.state, r.reason, nodeName(r.owner_node)),
  );
  const { rows, pager } = usePage(found, pageSize);
  const openCount = data ? data.counts.unknown + data.counts.in_progress : 0;

  const columns: Column<OpenRecord>[] = [
    {
      title: "Request",
      className: "lead mono",
      render: (r) => (
        <>
          <strong>{r.method}</strong> /{r.service}
          {r.path === "/" ? "" : r.path}
        </>
      ),
    },
    { title: "Key", className: "mono", render: (r) => r.key },
    { title: "State", render: (r) => <StateMark record={r} /> },
    { title: "Reason", className: "wide", render: (r) => r.reason || <span className="soft">still running</span> },
    { title: "Hooks", render: (r) => (r.retry_allowed ? "" : hookPhases[r.hook_phase]) },
    { title: "Handled by", render: (r) => nodeName(r.owner_node) },
    { title: "Age", numeric: true, render: (r) => formatAge(now - Date.parse(r.created_at)) },
    {
      title: "Actions",
      className: "actions",
      render: (r) =>
        needsOperator(r) && (
          <button type="button" onClick={() => setResolving(r)}>
            Settle <span className="hidden">{`${r.method} ${r.service} ${r.key}`}</span>
          </button>
        ),
    },
  ];

  return (
    <>
      <div className="title">
        <h1>Requests without a clear outcome</h1>
      </div>
      <Failure error={error} onRetry={() => void reload()} />
      {!data && !error && <Loading what="the records" />}
      {data && (
        <>
          <dl className="figures large">
            <div>
              <dt>May or may not have run</dt>
              <dd>{formatCount(data.counts.unknown)}</dd>
            </div>
            <div>
              <dt>Still running</dt>
              <dd>{formatCount(data.counts.in_progress)}</dd>
            </div>
            <div>
              <dt>Finished, answer kept for repeats</dt>
              <dd>{formatCount(data.counts.completed)}</dd>
            </div>
          </dl>
          <p className="hint">
            An unknown request may or may not have run. Repeats are refused with 409 until its check hook, a late answer or
            you settle it.
          </p>
          {data.open.length === 0 ? (
            <Empty title="Nothing needs you.">
              <p>Every protected request so far has a saved outcome.</p>
            </Empty>
          ) : (
            <>
              <div className="tools">
                <SearchField label="Search open records" value={search} onChange={setSearch} />
                <p className="soft">
                  {plural(found.length, "open record")}
                  {data.open.length < openCount && `, the first ${formatCount(data.open.length)} of ${formatCount(openCount)}`}
                </p>
              </div>
              {found.length > 0 ? (
                <Table caption="Open records" columns={columns} rows={rows} rowKey={(r) => r.attempt_id} />
              ) : (
                <Empty title="No record matches the search." />
              )}
              {pager}
            </>
          )}
        </>
      )}
      {resolving && (
        <Settle
          record={resolving}
          onClose={() => {
            setResolving(null);
            void reload();
          }}
        />
      )}
    </>
  );
}

function StateMark({ record }: { record: OpenRecord }) {
  if (record.state === "in_progress") return <Mark tone="idle">in progress</Mark>;
  if (record.retry_allowed) return <Mark tone="ok">one retry allowed</Mark>;
  return <Mark tone="warn">unknown</Mark>;
}

function Settle({ record, onClose }: { record: OpenRecord; onClose: () => void }) {
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const [outcome, setOutcome] = useState<"completed" | "not_done" | null>(null);
  const [response, setResponse] = useState({ status_code: "200", content_type: "application/json", body: "" });
  const [sure, setSure] = useState(false);

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    if (!outcome) return;
    const resolution: Resolution =
      outcome === "not_done"
        ? { attempt_id: record.attempt_id, outcome }
        : { attempt_id: record.attempt_id, outcome, response: { ...response, status_code: Number(response.status_code) } };
    run(async () => {
      await api.resolve(resolution);
      notify(outcome === "completed" ? "Saved. Repeats now receive this response." : "Saved. One retry with the same key is allowed.");
      onClose();
    });
  };

  const choose = (next: "completed" | "not_done") => {
    setOutcome(next);
    setSure(false);
  };

  return (
    <Dialog title="Settle an unknown request" onClose={onClose}>
      <form onSubmit={submit}>
        <p className="mono">
          <strong>{record.method}</strong> /{record.service}
          {record.path === "/" ? "" : record.path}, key {record.key}
        </p>
        <p>
          <Mark tone="warn">
            Look into {record.service} first. If you say the request did not run but it did, a retry runs it a second time.
          </Mark>
        </p>
        <fieldset>
          <legend>What happened?</legend>
          <label className="choice">
            <input type="radio" name="outcome" required checked={outcome === "completed"} onChange={() => choose("completed")} />
            <span>
              It ran<small>Repeats receive the response you enter below. It is not sent again.</small>
            </span>
          </label>
          <label className="choice">
            <input type="radio" name="outcome" required checked={outcome === "not_done"} onChange={() => choose("not_done")} />
            <span>
              It did not run, and can no longer run<small>One retry with the same key will be sent to the service.</small>
            </span>
          </label>
        </fieldset>
        {outcome === "completed" && (
          <fieldset>
            <legend>Response for repeats</legend>
            <div className="pair">
              <div className="field">
                <label htmlFor="settle-type">Content type</label>
                <input
                  id="settle-type"
                  value={response.content_type}
                  onChange={(e) => setResponse({ ...response, content_type: e.target.value })}
                />
              </div>
              <div className="field">
                <label htmlFor="settle-status">Status</label>
                <input
                  id="settle-status"
                  type="number"
                  required
                  min={200}
                  max={599}
                  value={response.status_code}
                  onChange={(e) => setResponse({ ...response, status_code: e.target.value })}
                />
              </div>
            </div>
            <div className="field">
              <label htmlFor="settle-body">Body</label>
              <JsonField id="settle-body" rows={4} value={response.body} onChange={(body) => setResponse({ ...response, body })} />
            </div>
          </fieldset>
        )}
        {outcome && (
          <label className="choice">
            <input type="checkbox" required checked={sure} onChange={(e) => setSure(e.target.checked)} />
            <span>
              {outcome === "completed"
                ? `I checked in ${record.service} that the request ran.`
                : `I checked in ${record.service} that the request did not run and is not still running.`}
            </span>
          </label>
        )}
        <Failure error={error} />
        <div className="buttons">
          <button type="button" onClick={onClose}>
            Leave it unknown
          </button>
          <button type="submit" className={outcome === "not_done" ? "danger" : "primary"} disabled={busy || !outcome || !sure}>
            {busy ? "Saving…" : outcome === "not_done" ? "Allow one retry" : "Save the outcome"}
          </button>
        </div>
      </form>
    </Dialog>
  );
}
