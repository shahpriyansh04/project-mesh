import { useState } from "react";
import type { Body } from "../api.ts";
import { formatCount, plural } from "../format.ts";
import { cutText, reveal } from "../reveal.ts";

/** Text from an agent or a tool, as text only. Hidden characters are named. */
export function Exact({ text, kind = "text" }: { text: string; kind?: "text" | "path" }) {
  return (
    <bdi dir="ltr">
      {reveal(text, kind).map((piece, i) =>
        piece.hidden ? (
          <span key={i} className="unseen">
            {piece.text}
          </span>
        ) : (
          piece.text
        ),
      )}
    </bdi>
  );
}

/** A block of such text. With a limit it is cut, says so, and can be opened. */
export function ExactBlock({ text, limit, label }: { text: string; limit?: number; label: string }) {
  const [all, setAll] = useState(false);
  const cut = limit !== undefined && !all && text.length > limit;
  return (
    <>
      <pre className="exact" aria-label={label}>
        <Exact text={cut ? cutText(text, limit) : text} />
      </pre>
      {cut && (
        <button type="button" className="quiet" onClick={() => setAll(true)}>
          Cut here. Show all {formatCount(text.length)} characters
        </button>
      )}
    </>
  );
}

const encoder = new TextEncoder();

/** How large a body is, so that nothing in it can go unnoticed. */
export function bodySize({ body, body_base64: binary }: Body): string {
  if (binary) return `${plural(atob(binary).length, "byte")}, not text`;
  if (!body) return "empty";
  return `${plural(encoder.encode(body).length, "byte")}, ${plural(body.split("\n").length, "line")}`;
}

export function BodyBlock({ value, limit, label }: { value: Body; limit?: number; label: string }) {
  const text = value.body_base64 ?? value.body;
  if (!text) return null;
  return (
    <>
      {value.body_base64 && <p className="hint">This body is not text. You see its bytes as Base64.</p>}
      <ExactBlock text={text} label={label} {...(limit !== undefined && { limit })} />
    </>
  );
}
