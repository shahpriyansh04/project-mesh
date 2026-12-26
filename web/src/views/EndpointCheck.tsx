import { useState, type SubmitEvent } from "react";
import { api, type CheckResult } from "../api.ts";
import { routableCount } from "../format.ts";
import { useAction } from "../hooks.ts";
import { useMesh } from "../mesh.ts";
import { MethodSelect } from "../ui/HookFields.tsx";
import { JsonField } from "../ui/JsonField.tsx";
import { SelectField } from "../ui/List.tsx";
import { Mark } from "../ui/Mark.tsx";
import { Empty, Failure } from "../ui/States.tsx";

interface Step {
  id: number;
  method: string;
  path: string;
  body: string;
}

const withoutBody = new Set(["GET", "HEAD", "OPTIONS"]);
const maxSteps = 50;

export function EndpointCheckView() {
  const { services } = useMesh();
  const [service, setService] = useState("");
  const [steps, setSteps] = useState<Step[]>([
    { id: 1, method: "POST", path: "/cart", body: '{"item":"book"}' },
    { id: 2, method: "GET", path: "/cart", body: "" },
  ]);
  const [confirmed, setConfirmed] = useState(false);
  const [result, setResult] = useState<{ service: string; steps: Step[]; answer: CheckResult } | null>(null);
  const { busy, error, run } = useAction();

  const chosen = services.find((s) => s.name === service) ?? services[0];
  const change = (id: number, update: Partial<Step>) =>
    setSteps(steps.map((step) => (step.id === id ? { ...step, ...update } : step)));

  const submit = (event: SubmitEvent) => {
    event.preventDefault();
    if (!chosen) return;
    setResult(null);
    run(async () => {
      const sent = steps.map(({ method, path, body }) => ({ method, path, body: withoutBody.has(method) ? "" : body }));
      setResult({ service: chosen.name, steps, answer: await api.checkEndpoint(chosen.name, sent) });
    });
  };

  return (
    <>
      <div className="title">
        <h1>Endpoint check</h1>
      </div>
      <p className="hint">
        Finds state that lives in the memory of a single copy, such as a cart. The steps run once with every step on a
        different copy and once on one copy; the answers should be the same.
      </p>
      {chosen ? (
        <form className="sheet" onSubmit={submit}>
          <SelectField
            label="Service"
            value={chosen.name}
            options={services.map((s) => [s.name, `${s.name} (${routableCount(s)} answering)`] as const)}
            onChange={setService}
          />
          {routableCount(chosen) < 2 && (
            <p>
              <Mark tone="warn">The check needs at least two copies that answer to compare.</Mark>
            </p>
          )}
          <fieldset>
            <legend>Steps, in order</legend>
            <ol className="steps">
              {steps.map((step, i) => (
                <li key={step.id}>
                  <div className="endpoint">
                    <MethodSelect label={`Step ${i + 1}: method`} value={step.method} onChange={(method) => change(step.id, { method })} />
                    <input
                      aria-label={`Step ${i + 1}: path`}
                      required
                      pattern="/.*"
                      title="Starts with /, without the service name"
                      spellCheck={false}
                      value={step.path}
                      onChange={(e) => change(step.id, { path: e.target.value })}
                    />
                    <button
                      type="button"
                      className="quiet"
                      disabled={steps.length === 1}
                      onClick={() => setSteps(steps.filter((s) => s.id !== step.id))}
                    >
                      Remove <span className="hidden">step {i + 1}</span>
                    </button>
                  </div>
                  {!withoutBody.has(step.method) && (
                    <JsonField
                      label={`Step ${i + 1}: body`}
                      rows={2}
                      value={step.body}
                      onChange={(body) => change(step.id, { body })}
                    />
                  )}
                </li>
              ))}
            </ol>
            <button
              type="button"
              disabled={steps.length >= maxSteps}
              onClick={() => setSteps([...steps, { id: Math.max(...steps.map((s) => s.id)) + 1, method: "GET", path: "/", body: "" }])}
            >
              Add step
            </button>
          </fieldset>
          <label className="choice">
            <input type="checkbox" required checked={confirmed} onChange={(e) => setConfirmed(e.target.checked)} />
            <span>
              {chosen.name} uses test data
              <small>The check sends real requests, each of them twice.</small>
            </span>
          </label>
          <Failure error={error} />
          <div>
            <button type="submit" className="primary" disabled={busy || !confirmed}>
              {busy ? "Checking…" : "Run check"}
            </button>
          </div>
        </form>
      ) : (
        <Empty title="No services yet.">
          <p>Add a service with at least two copies to check it.</p>
        </Empty>
      )}
      <div aria-live="polite">{result && <Result {...result} />}</div>
    </>
  );
}

function Result({ service, steps, answer }: { service: string; steps: Step[]; answer: CheckResult }) {
  if (answer.consistent) {
    return (
      <section className="result">
        <h2>
          <Mark tone="ok">The copies of {service} agree</Mark>
        </h2>
        <p>No difference in {steps.length === 1 ? "the step" : `any of the ${steps.length} steps`}.</p>
      </section>
    );
  }
  return (
    <section className="result">
      <h2>
        <Mark tone="bad">The copies of {service} behave differently</Mark>
      </h2>
      <ul>
        {answer.findings.map((finding, i) => (
          <li key={i}>
            <strong className="mono">
              Step {finding.step + 1}: {steps[finding.step]?.method} {finding.path}
            </strong>
            <p>{finding.detail}</p>
          </li>
        ))}
      </ul>
    </section>
  );
}
