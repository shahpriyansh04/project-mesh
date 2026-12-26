/** Makes characters visible that could hide or reorder text from an agent. */

export interface Piece {
  text: string;
  /** The text names characters that would not be seen, such as "U+202E". */
  hidden: boolean;
}

/**
 * Control, format (bidirectional, zero-width), private and unassigned
 * characters, spaces that are not the usual one, blank letters, and piles of
 * combining marks that cover other text.
 */
const unseen =
  /(?:(?![\n\t])[\p{Cc}\p{Cf}\p{Zl}\p{Zp}\p{Co}\p{Cn}\p{Cs}\p{Default_Ignorable_Code_Point}\u2800]|(?! )\p{Zs}|\p{M}{4,})+/gu;
/** A path is ASCII, so anything else in it is worth a look. */
const notPath = /[^\x21-\x7e]+/gu;

const codePoint = (char: string): string => `U+${(char.codePointAt(0) ?? 0).toString(16).toUpperCase().padStart(4, "0")}`;

/** Splits text at the characters that need to be named. */
export function reveal(text: string, kind: "text" | "path" = "text"): Piece[] {
  const pieces: Piece[] = [];
  let end = 0;
  for (const match of text.matchAll(kind === "path" ? notPath : unseen)) {
    if (match.index > end) pieces.push({ text: text.slice(end, match.index), hidden: false });
    pieces.push({ text: Array.from(match[0], codePoint).join(" "), hidden: true });
    end = match.index + match[0].length;
  }
  if (end < text.length) pieces.push({ text: text.slice(end), hidden: false });
  return pieces;
}

/** Shortens to a number of characters without splitting one. */
export function cutText(text: string, limit: number): string {
  if (text.length <= limit) return text;
  const code = text.charCodeAt(limit - 1);
  return text.slice(0, code >= 0xd800 && code < 0xdc00 ? limit - 1 : limit);
}
