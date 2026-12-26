import { expect, it } from "vitest";
import { cutText, reveal } from "./reveal.ts";

const shown = (text: string, kind?: "text" | "path") =>
  reveal(text, kind)
    .map((p) => (p.hidden ? `[${p.text}]` : p.text))
    .join("");

it.each([
  ["bidirectional override", "pay \u202e001\u202c", "pay [U+202E]001[U+202C]"],
  ["isolates", "\u2066a\u2069", "[U+2066]a[U+2069]"],
  ["zero width", "a\u200b\u200db", "a[U+200B U+200D]b"],
  ["control", "a\u0000\u001b[31mb\r\n", "a[U+0000 U+001B][31mb[U+000D]\n"],
  ["line separator", "a\u2028b", "a[U+2028]b"],
  ["odd spaces", "a\u00a0b\u3164c", "a[U+00A0]b[U+3164]c"],
  ["tag characters", "a\u{e0041}b", "a[U+E0041]b"],
  ["private use", "\ue000", "[U+E000]"],
  ["piled marks", "a\u0301\u0301\u0301\u0301b", "a[U+0301 U+0301 U+0301 U+0301]b"],
])("names what cannot be seen: %s", (_name, text, want) => {
  expect(shown(text)).toBe(want);
});

it("leaves readable text alone", () => {
  const text = '{\n\t"name": "Zoë Müller 東京 שלום",\n  "n": 1 }';
  expect(reveal(text)).toEqual([{ text, hidden: false }]);
  expect(reveal("")).toEqual([]);
});

it("names everything but ASCII in a path", () => {
  expect(shown("/p\u0430y?a=1 b", "path")).toBe("/p[U+0430]y?a=1[U+0020]b");
});

it("does not split a character when it cuts", () => {
  expect(cutText("ab😀", 3)).toBe("ab");
  expect(cutText("ab😀", 4)).toBe("ab😀");
});
