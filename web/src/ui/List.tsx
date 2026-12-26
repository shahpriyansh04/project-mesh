import { useId, useState, type ReactNode } from "react";
import { formatCount } from "../format.ts";

export function SearchField({
  label,
  value,
  onChange,
}: {
  label: string;
  value: string;
  onChange: (value: string) => void;
}) {
  const id = useId();
  return (
    <div className="field search">
      <label htmlFor={id}>{label}</label>
      <input id={id} type="search" value={value} autoComplete="off" spellCheck={false} onChange={(e) => onChange(e.target.value)} />
    </div>
  );
}

export function SelectField<T extends string>({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: T;
  options: readonly (readonly [T, string])[];
  onChange: (value: T) => void;
}) {
  const id = useId();
  return (
    <div className="field">
      <label htmlFor={id}>{label}</label>
      <select id={id} value={value} onChange={(e) => onChange(e.target.value as T)}>
        {options.map(([key, text]) => (
          <option key={key} value={key}>
            {text}
          </option>
        ))}
      </select>
    </div>
  );
}

export interface Page<T> {
  rows: T[];
  index: number;
  pager: ReactNode;
}

/** Cuts rows into pages. A shrinking list falls back to its last page. */
export function usePage<T>(rows: T[], size: number, onLeaveFirst?: () => void): Page<T> {
  const [wanted, setWanted] = useState(0);
  const last = Math.max(0, Math.ceil(rows.length / size) - 1);
  const index = Math.min(wanted, last);
  const start = index * size;
  const go = (to: number) => {
    if (to > 0) onLeaveFirst?.();
    setWanted(to);
  };
  const pager = rows.length > size && (
    <nav className="pager" aria-label="Pages">
      <span>
        {formatCount(start + 1)} to {formatCount(Math.min(start + size, rows.length))} of {formatCount(rows.length)}
      </span>
      <button type="button" disabled={index === 0} onClick={() => go(index - 1)}>
        Previous
      </button>
      <button type="button" disabled={index === last} onClick={() => go(index + 1)}>
        Next
      </button>
    </nav>
  );
  return { rows: rows.slice(start, start + size), index, pager };
}
