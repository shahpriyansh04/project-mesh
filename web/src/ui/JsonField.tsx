interface Props {
  id?: string;
  /** Names the field where no visible label does. */
  label?: string;
  rows: number;
  /** An empty field is an error, not a missing body. */
  required?: boolean;
  value: string;
  onChange: (value: string) => void;
}

function isJsonOrEmpty(text: string): boolean {
  if (!text.trim()) return true;
  try {
    JSON.parse(text);
    return true;
  } catch {
    return false;
  }
}

/** A text area whose form can be submitted only with valid JSON or nothing. */
export function JsonField({ id, label, rows, required, value, onChange }: Props) {
  return (
    <textarea
      id={id}
      aria-label={label}
      placeholder={required ? "JSON" : "JSON, or empty for no body"}
      required={required}
      rows={rows}
      spellCheck={false}
      value={value}
      onChange={(event) => {
        const { value: text } = event.target;
        event.target.setCustomValidity(isJsonOrEmpty(text) ? "" : "This is not valid JSON. Put quotes around plain text.");
        onChange(text);
      }}
    />
  );
}
