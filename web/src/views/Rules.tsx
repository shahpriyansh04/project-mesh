import { useState, type SubmitEvent } from "react";
import { api, type Hook, type KeyPolicy, type Rule } from "../api.ts";
import { hookText, matches, plural, ruleId } from "../format.ts";
import { useAction, useResource } from "../hooks.ts";
import { Dialog } from "../ui/Dialog.tsx";
import { HookFields, MethodSelect } from "../ui/HookFields.tsx";
import { SearchField, usePage } from "../ui/List.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { Empty, Failure, Loading } from "../ui/States.tsx";
import { Table, type Column } from "../ui/Table.tsx";

const pageSize = 25;
const refreshInterval = 5000;

type Open = { kind: "edit"; rule: Rule | null } | { kind: "remove"; rule: Rule } | null;

export function RulesView() {
  const { data, error, reload } = useResource(api.rules, refreshInterval);
  const [search, setSearch] = useState("");
  const [open, setOpen] = useState<Open>(null);
  const rules = data ?? [];
  const found = rules.filter((r) =>
    matches(search, ruleId(r), r.idempotency_key, r.check ? hookText(r.check) : "", r.notify ? hookText(r.notify) : ""),
  );
  const { rows, pager } = usePage(found, pageSize);
  const close = () => {
    setOpen(null);
    void reload();
  };

  const columns: Column<Rule>[] = [
    {
      title: "Endpoint",
      className: "lead mono",
      render: (r) => (
        <>
          <strong>{r.method}</strong> {r.path}
        </>
      ),
    },
    { title: "Idempotency key", className: "broad", render: (r) => r.idempotency_key },
    { title: "Check hook", className: "mono wide", render: (r) => <HookCell hook={r.check} /> },
    { title: "Notify hook", className: "mono wide", render: (r) => <HookCell hook={r.notify} /> },
    {
      title: "Actions",
      className: "actions",
      render: (r) => (
        <>
          <button type="button" className="quiet" onClick={() => setOpen({ kind: "edit", rule: r })}>
            Edit <span className="hidden">{ruleId(r)}</span>
          </button>
          <button type="button" className="quiet" onClick={() => setOpen({ kind: "remove", rule: r })}>
            Remove <span className="hidden">{ruleId(r)}</span>
          </button>
        </>
      ),
    },
  ];

  return (
    <>
      <div className="title">
        <h1>Rules for repeated requests</h1>
        <button type="button" className="primary" onClick={() => setOpen({ kind: "edit", rule: null })}>
          Add rule
        </button>
      </div>
      <p className="hint">
        A rule makes the idempotency key mandatory for an endpoint, or names the hooks to call when nobody knows whether a
        request ran.
      </p>
      <Failure error={error} onRetry={() => void reload()} />
      {!data && !error && <Loading what="the rules" />}
      {data?.length === 0 && (
        <Empty title="No rules yet.">
          <p>Requests that carry an Idempotency-Key are protected even without a rule.</p>
        </Empty>
      )}
      {rules.length > 0 && (
        <>
          <div className="tools">
            <SearchField label="Search rules" value={search} onChange={setSearch} />
            <p className="soft">{plural(found.length, "rule")}</p>
          </div>
          {found.length > 0 ? (
            <Table caption="Endpoint rules" columns={columns} rows={rows} rowKey={ruleId} />
          ) : (
            <Empty title="No rule matches the search." />
          )}
          {pager}
        </>
      )}
      {open?.kind === "edit" && <EditRule rule={open.rule} taken={rules.map(ruleId)} onClose={close} />}
      {open?.kind === "remove" && <RemoveRule rule={open.rule} onClose={close} />}
    </>
  );
}

function HookCell({ hook }: { hook: Hook | undefined }) {
  return hook ? hookText(hook) : <span className="soft">none</span>;
}

const withHook = (name: "check" | "notify", hook: Hook) =>
  hook.target.trim() ? { [name]: { method: hook.method, target: hook.target.trim() } } : {};

function EditRule({ rule, taken, onClose }: { rule: Rule | null; taken: string[]; onClose: () => void }) {
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const [method, setMethod] = useState(rule?.method ?? "POST");
  const [path, setPath] = useState(rule?.path ?? "");
  const [policy, setPolicy] = useState<KeyPolicy>(rule?.idempotency_key ?? "required");
  const [check, setCheck] = useState<Hook>(rule?.check ?? { method: "GET", target: "" });
  const [notifyHook, setNotifyHook] = useState<Hook>(rule?.notify ?? { method: "POST", target: "" });
  const id = `${method} ${path.trim()}`;
  const replaces = !rule && taken.includes(id);

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    run(async () => {
      await api.putRule({
        method,
        path: path.trim(),
        idempotency_key: policy,
        ...withHook("check", check),
        ...withHook("notify", notifyHook),
      });
      notify(`Saved the rule for ${id}.`);
      onClose();
    });
  };

  return (
    <Dialog title={rule ? `Edit ${ruleId(rule)}` : "Add a rule"} onClose={onClose}>
      <form onSubmit={submit}>
        {!rule && (
          <fieldset>
            <legend>Endpoint</legend>
            <p id="rule-path-hint" className="hint">
              The path starts with the service name. End it with /* to cover everything below.
            </p>
            <div className="endpoint">
              <MethodSelect label="Method" value={method} onChange={setMethod} />
              <input
                aria-label="Path"
                aria-describedby="rule-path-hint"
                required
                pattern="/.+"
                title="Starts with / and the service name"
                placeholder="/payments/charge"
                autoComplete="off"
                spellCheck={false}
                value={path}
                onChange={(e) => setPath(e.target.value)}
              />
            </div>
            {replaces && <p role="status">This replaces the existing rule for {id}.</p>}
          </fieldset>
        )}
        <fieldset>
          <legend>Idempotency key</legend>
          <label className="choice">
            <input type="radio" name="policy" checked={policy === "required"} onChange={() => setPolicy("required")} />
            <span>
              Required<small>Requests without a key are refused with 400.</small>
            </span>
          </label>
          <label className="choice">
            <input type="radio" name="policy" checked={policy === "optional"} onChange={() => setPolicy("optional")} />
            <span>
              Optional<small>Only requests that carry a key are protected.</small>
            </span>
          </label>
        </fieldset>
        <HookFields
          legend="Check hook (optional)"
          hint="Asked whether an unknown request ran. {key} is replaced by the key."
          placeholder="/payments/status?key={key}"
          hook={check}
          onChange={setCheck}
        />
        <HookFields
          legend="Notify hook (optional)"
          hint="Called when the check gives no answer, so that a person can look."
          placeholder="/alerts/payment-unknown"
          hook={notifyHook}
          onChange={setNotifyHook}
        />
        <Failure error={error} />
        <div className="buttons">
          <button type="button" onClick={onClose}>
            Cancel
          </button>
          <button type="submit" className="primary" disabled={busy}>
            {busy ? "Saving…" : "Save rule"}
          </button>
        </div>
      </form>
    </Dialog>
  );
}

function RemoveRule({ rule, onClose }: { rule: Rule; onClose: () => void }) {
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const id = ruleId(rule);
  const remove = () =>
    run(async () => {
      await api.removeRule(id);
      notify(`Removed the rule for ${id}.`);
      onClose();
    });
  return (
    <Dialog title={`Remove ${id}`} onClose={onClose}>
      <p>
        {rule.idempotency_key === "required" && "Requests without an Idempotency-Key are accepted again. "}
        {rule.check ?? rule.notify ? "Its hooks are no longer called for unknown outcomes." : ""}
      </p>
      <Failure error={error} />
      <div className="buttons">
        <button type="button" onClick={onClose}>
          Keep rule
        </button>
        <button type="button" className="danger" disabled={busy} onClick={remove}>
          {busy ? "Removing…" : "Remove rule"}
        </button>
      </div>
    </Dialog>
  );
}
