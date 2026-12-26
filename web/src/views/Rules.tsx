import { useState, type SubmitEvent } from "react";
import { api, ApiError, type Hook, type KeyPolicy, type Rule } from "../api.ts";
import { formatSpan, hookText, matches, plural, ruleId } from "../format.ts";
import { useAction, useResource } from "../hooks.ts";
import { Dialog } from "../ui/Dialog.tsx";
import { HookFields, MethodSelect } from "../ui/HookFields.tsx";
import { SearchField, usePage } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { useNotice } from "../ui/Notice.tsx";
import { usePasswordLogin } from "../ui/PasswordLogin.tsx";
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
    matches(search, ruleId(r), r.idempotency_key, r.check ? hookText(r.check) : "", r.notify ? hookText(r.notify) : "", ...optionsOf(r)),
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
    { title: "Options", className: "broad", render: (r) => <OptionTags rule={r} /> },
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
        request ran. It can also give an endpoint more time, allow the mesh to repeat it, or make agent tasks ask a person first.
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

/** What a rule changes besides the key and the hooks. */
function optionsOf(rule: Rule): string[] {
  return [
    ...(rule.approval === "required" ? ["needs approval"] : []),
    ...(rule.repeatable ? ["safe to repeat"] : []),
    ...(rule.timeout_ms ? [`up to ${rule.timeout_ms % 1000 ? `${rule.timeout_ms / 1000} s` : formatSpan(rule.timeout_ms)}`] : []),
  ];
}

function OptionTags({ rule }: { rule: Rule }) {
  const options = optionsOf(rule);
  if (options.length === 0) return <span className="soft">none</span>;
  return (
    <span className="tags">
      {options.map((option) => (
        <span key={option} className="tag">
          {option}
        </span>
      ))}
    </span>
  );
}

/** The node asks for a login when a change weakens an approval. Only it can tell. */
function useRuleLogin() {
  const [refused, setRefused] = useState(false);
  const password = usePasswordLogin(refused, "for this change", true);
  const change = async (action: () => Promise<void>) => {
    await password.login();
    try {
      await action();
    } catch (failure) {
      if (failure instanceof ApiError && failure.code === "login_required") setRefused(true);
      throw failure;
    }
  };
  return { password, change };
}

const withHook = (name: "check" | "notify", hook: Hook) =>
  hook.target.trim() ? { [name]: { method: hook.method, target: hook.target.trim() } } : {};

function EditRule({ rule, taken, onClose }: { rule: Rule | null; taken: string[]; onClose: () => void }) {
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const { password, change } = useRuleLogin();
  const [method, setMethod] = useState(rule?.method ?? "POST");
  const [path, setPath] = useState(rule?.path ?? "");
  const [policy, setPolicy] = useState<KeyPolicy>(rule?.idempotency_key ?? "required");
  const [check, setCheck] = useState<Hook>(rule?.check ?? { method: "GET", target: "" });
  const [notifyHook, setNotifyHook] = useState<Hook>(rule?.notify ?? { method: "POST", target: "" });
  const [seconds, setSeconds] = useState(rule?.timeout_ms ? String(rule.timeout_ms / 1000) : "");
  const [repeatable, setRepeatable] = useState(rule?.repeatable ?? false);
  const [approval, setApproval] = useState(rule?.approval === "required");
  const id = `${method} ${path.trim()}`;
  const replaces = !rule && taken.includes(id);

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    run(async () => {
      await change(() => api.putRule({
        method,
        path: path.trim(),
        idempotency_key: policy,
        ...withHook("check", check),
        ...withHook("notify", notifyHook),
        ...(seconds && { timeout_ms: Math.round(Number(seconds) * 1000) }),
        ...(repeatable && { repeatable }),
        ...(approval && { approval: "required" as const }),
      }));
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
        <fieldset>
          <legend>Options</legend>
          <label className="choice">
            <input type="checkbox" checked={approval} onChange={(e) => setApproval(e.target.checked)} />
            <span>
              Needs approval<small>An agent task pauses before this request until a person allows it. Other clients are not asked.</small>
            </span>
          </label>
          <label className="choice">
            <input type="checkbox" checked={repeatable} onChange={(e) => setRepeatable(e.target.checked)} />
            <span>
              Safe to repeat
              <small>If nobody knows whether a request ran, it may run again without asking a hook or a person. Choose this only if that does no harm.</small>
            </span>
          </label>
        </fieldset>
        <div className="field">
          <label htmlFor="rule-timeout">Time limit in seconds (optional)</label>
          <input
            id="rule-timeout"
            type="number"
            min={0.001}
            max={600}
            step="any"
            aria-describedby="rule-timeout-hint"
            value={seconds}
            onChange={(e) => setSeconds(e.target.value)}
          />
          <p id="rule-timeout-hint" className="hint">
            Replaces the usual time limit of a request, for example for a slow model. At most 600.
          </p>
        </div>
        <Failure error={error} />
        {password.field}
        <div className="buttons">
          <button type="button" onClick={onClose}>
            Cancel
          </button>
          <button type="submit" className="primary" disabled={busy || !password.ready}>
            {busy ? "Saving…" : password.asked ? "Log in and save" : "Save rule"}
          </button>
        </div>
      </form>
    </Dialog>
  );
}

function RemoveRule({ rule, onClose }: { rule: Rule; onClose: () => void }) {
  const notify = useNotice();
  const { busy, error, run } = useAction();
  const { password, change } = useRuleLogin();
  const id = ruleId(rule);
  const remove = () =>
    run(async () => {
      await change(() => api.removeRule(id));
      notify(`Removed the rule for ${id}.`);
      onClose();
    });
  return (
    <Dialog title={`Remove ${id}`} onClose={onClose}>
      <p>
        {rule.idempotency_key === "required" && "Requests without an Idempotency-Key are accepted again. "}
        {rule.check ?? rule.notify ? "Its hooks are no longer called for unknown outcomes. " : ""}
        {rule.timeout_ms ? "The usual time limit applies again." : ""}
      </p>
      {rule.approval === "required" && (
        <p>
          <Mark tone="warn">Agent tasks can then send this request without asking anybody.</Mark>
        </p>
      )}
      <Failure error={error} />
      {password.field}
      <div className="buttons">
        <button type="button" onClick={onClose}>
          Keep rule
        </button>
        <button type="button" className="danger" disabled={busy || !password.ready} onClick={remove}>
          {busy ? "Removing…" : password.asked ? "Log in and remove" : "Remove rule"}
        </button>
      </div>
    </Dialog>
  );
}
