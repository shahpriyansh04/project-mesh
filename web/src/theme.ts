import { useState } from "react";

export type Theme = "system" | "light" | "dark";
const storageKey = "mesh-theme";

function storedTheme(): Theme {
  const value = localStorage.getItem(storageKey);
  return value === "light" || value === "system" ? value : "dark";
}

function applyTheme(theme: Theme): void {
  if (theme === "dark") delete document.documentElement.dataset.theme;
  else document.documentElement.dataset.theme = theme;
}

/** Applies the stored choice before the first paint. */
export function initTheme(): void {
  applyTheme(storedTheme());
}

export function useTheme(): [Theme, (theme: Theme) => void] {
  const [theme, setTheme] = useState(storedTheme);
  return [
    theme,
    (next) => {
      localStorage.setItem(storageKey, next);
      applyTheme(next);
      setTheme(next);
    },
  ];
}
