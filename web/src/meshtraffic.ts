import { useMemo } from "react";
import { api, type MeshTraffic, type TrafficWindow } from "./api.ts";
import { useNow, useResource } from "./hooks.ts";

const pollMs = 2000;
/** Numbers older than this are no longer called current. */
const staleMs = 8000;

interface Answer {
  window: TrafficWindow;
  at: number;
  traffic: MeshTraffic;
}

export interface CurrentTraffic {
  /** Null while there are no current numbers for this window. */
  traffic: MeshTraffic | null;
  error: unknown;
  reload: () => Promise<void>;
}

/** The counted requests of the whole mesh, only while they are current. live is false when the feed is lost. */
export function useMeshTraffic(window: TrafficWindow, live: boolean): CurrentTraffic {
  const load = useMemo(() => loaderFor(window), [window]);
  const { data, error, reload } = useResource(load, pollMs);
  const now = useNow();
  const current = live && !error && data?.window === window && now - data.at < staleMs;
  return { traffic: current ? data.traffic : null, error, reload };
}

/** Polls that overlap share one request, so that slow answers still arrive. */
function loaderFor(window: TrafficWindow): () => Promise<Answer> {
  let running: { since: number; answer: Promise<Answer> } | null = null;
  return () => {
    if (running && Date.now() - running.since < staleMs) return running.answer;
    const call = { since: Date.now(), answer: api.traffic(window).then((traffic) => ({ window, at: Date.now(), traffic })) };
    running = call;
    const done = () => {
      if (running === call) running = null;
    };
    call.answer.then(done, done);
    return call.answer;
  };
}
