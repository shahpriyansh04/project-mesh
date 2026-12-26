import { useState } from "react";

/** navigator.clipboard needs HTTPS or localhost; elsewhere the text can be selected by hand. */
export function CopyButton({ text, label }: { text: string; label: string }) {
  const [result, setResult] = useState("");
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setResult("Copied");
    } catch {
      setResult("Select and copy by hand");
    }
    window.setTimeout(() => setResult(""), 2500);
  };
  return (
    <button type="button" onClick={() => void copy()} aria-label={result ? undefined : label}>
      <span aria-live="polite">{result || "Copy"}</span>
    </button>
  );
}
