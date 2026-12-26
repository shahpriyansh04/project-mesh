import { useId } from "react";
import type { Hook } from "../api.ts";

export const methods = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"] as const;

export function MethodSelect({ id, label, value, onChange }: { id?: string; label?: string; value: string; onChange: (value: string) => void }) {
  return (
    <select id={id} aria-label={label} value={value} onChange={(e) => onChange(e.target.value)}>
      {methods.map((method) => (
        <option key={method}>{method}</option>
      ))}
    </select>
  );
}

interface Props {
  legend: string;
  hint: string;
  placeholder: string;
  hook: Hook;
  onChange: (hook: Hook) => void;
}

export function HookFields({ legend, hint, placeholder, hook, onChange }: Props) {
  const id = useId();
  return (
    <fieldset>
      <legend>{legend}</legend>
      <p id={`${id}-hint`} className="hint">
        {hint}
      </p>
      <div className="endpoint">
        <MethodSelect label={`${legend}: method`} value={hook.method} onChange={(method) => onChange({ ...hook, method })} />
        <input
          aria-label={`${legend}: target`}
          aria-describedby={`${id}-hint`}
          placeholder={placeholder}
          pattern="(/|https?://).*"
          title="A mesh path that starts with /, or an http(s) URL"
          autoComplete="off"
          spellCheck={false}
          value={hook.target}
          onChange={(e) => onChange({ ...hook, target: e.target.value })}
        />
      </div>
    </fieldset>
  );
}
