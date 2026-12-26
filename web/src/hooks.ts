import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from "react";

const tickers = new Set<() => void>();
let now = Date.now();
let timer = 0;

function subscribeToClock(listener: () => void): () => void {
  tickers.add(listener);
  timer ||= window.setInterval(() => {
    now = Date.now();
    for (const tick of tickers) tick();
  }, 1000);
  return () => {
    tickers.delete(listener);
    if (tickers.size === 0) {
      clearInterval(timer);
      timer = 0;
    }
  };
}

/** The current time, updated every second. */
export function useNow(): number {
  return useSyncExternalStore(subscribeToClock, () => now);
}

export interface Resource<T> {
  data: T | null;
  error: unknown;
  reload: () => Promise<void>;
}

/**
 * Loads data and, with an interval, keeps it fresh while the page is visible.
 * load must be stable. After a failure the last data stays available.
 */
export function useResource<T>(load: () => Promise<T>, intervalMs = 0): Resource<T> {
  const [state, setState] = useState<{ data: T | null; error: unknown }>({ data: null, error: null });
  const latest = useRef(0);

  const reload = useCallback(async () => {
    const call = ++latest.current;
    try {
      const data = await load();
      if (call === latest.current) setState({ data, error: null });
    } catch (error) {
      if (call === latest.current) setState((old) => ({ data: old.data, error }));
    }
  }, [load]);

  useEffect(() => {
    const refresh = () => {
      if (!document.hidden) void reload();
    };
    refresh();
    const timer = intervalMs > 0 ? window.setInterval(refresh, intervalMs) : 0;
    document.addEventListener("visibilitychange", refresh);
    return () => {
      clearInterval(timer);
      document.removeEventListener("visibilitychange", refresh);
    };
  }, [reload, intervalMs]);

  return { ...state, reload };
}

/** Runs an action once at a time and keeps its error for display. */
export function useAction(): {
  busy: boolean;
  error: unknown;
  run: (action: () => Promise<void>) => void;
  clear: () => void;
} {
  const [state, setState] = useState<{ busy: boolean; error: unknown }>({ busy: false, error: null });
  const run = (action: () => Promise<void>) => {
    if (state.busy) return;
    setState({ busy: true, error: null });
    action().then(
      () => setState({ busy: false, error: null }),
      (error: unknown) => setState({ busy: false, error }),
    );
  };
  return { ...state, run, clear: () => setState({ busy: false, error: null }) };
}
