/** Keeps the live feed connected and holds the latest state for the views. */

import { useSyncExternalStore } from "react";
import { api, type FeedMessage, type MeshEvent, type Snapshot } from "./api.ts";

export interface FeedState {
  /** "connecting" lasts until the first snapshot; "lost" keeps showing old data. */
  connection: "connecting" | "live" | "lost";
  snapshot: Snapshot | null;
  /** When the last message arrived, in ms since the epoch. */
  updatedAt: number;
  retryAt: number;
  /** How far this browser's clock is ahead of the node's, in ms. */
  clockSkew: number;
  requests: MeshEvent[];
  events: MeshEvent[];
}

const historyLimit = 200;
const keep = 500;
const flushDelay = 250;
/** The node repeats the snapshot every 5 s, so silence means a dead connection. */
const silenceLimit = 12_000;
const retryDelays = [1000, 2000, 4000, 8000, 15_000];

/** Merges two lists into one, newest first, without repeats. */
export function mergeEvents(a: MeshEvent[], b: MeshEvent[]): MeshEvent[] {
  const bySeq = new Map([...a, ...b].map((event) => [event.seq, event]));
  return [...bySeq.values()].sort((x, y) => y.seq - x.seq).slice(0, keep);
}

export class Feed {
  #state: FeedState = {
    connection: "connecting",
    snapshot: null,
    updatedAt: 0,
    retryAt: 0,
    clockSkew: 0,
    requests: [],
    events: [],
  };
  readonly #listeners = new Set<() => void>();
  #socket: WebSocket | null = null;
  #attempts = 0;
  #pending: MeshEvent[] = [];
  /** Events of this connection, until its history has arrived. */
  #fresh: MeshEvent[] | null = null;
  #retryTimer = 0;
  #flushTimer = 0;
  #silenceTimer = 0;

  readonly getState = (): FeedState => this.#state;

  readonly subscribe = (listener: () => void): (() => void) => {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  };

  #set(change: Partial<FeedState>): void {
    this.#state = { ...this.#state, ...change };
    for (const listener of this.#listeners) listener();
  }

  readonly connect = (): void => {
    this.close();
    const socket = api.openStream();
    this.#socket = socket;
    this.#fresh = [];
    this.#watchSilence();
    socket.onopen = () => void this.#loadHistory(socket);
    socket.onmessage = (message) => {
      if (socket === this.#socket) this.#receive(JSON.parse(String(message.data)) as FeedMessage);
    };
    socket.onclose = () => {
      if (socket === this.#socket) this.#lost();
    };
  };

  /** Stops for good, until connect is called again. */
  close(): void {
    const socket = this.#socket;
    this.#socket = null;
    this.#pending = [];
    clearTimeout(this.#retryTimer);
    clearTimeout(this.#flushTimer);
    clearTimeout(this.#silenceTimer);
    this.#flushTimer = 0;
    socket?.close();
  }

  #lost(): void {
    this.close();
    const delay = retryDelays[Math.min(this.#attempts, retryDelays.length - 1)] ?? 1000;
    this.#attempts++;
    this.#retryTimer = window.setTimeout(this.connect, delay);
    this.#set({ connection: "lost", retryAt: Date.now() + delay });
    // A closed feed can mean that the session ended. The handler in api.ts
    // reacts to that; every other failure is covered by the retry.
    api.requests(1).catch(() => undefined);
  }

  #watchSilence(): void {
    clearTimeout(this.#silenceTimer);
    this.#silenceTimer = window.setTimeout(() => this.#lost(), silenceLimit);
  }

  #receive(message: FeedMessage): void {
    this.#watchSilence();
    if (message.type === "snapshot") {
      this.#attempts = 0;
      const { status, nodes, services, tasks, task_counts } = message;
      this.#set({ connection: "live", snapshot: { status, nodes, services, tasks, task_counts }, updatedAt: Date.now() });
      return;
    }
    // Events can come in bursts: show them in batches.
    this.#pending.push(message.event);
    this.#fresh?.push(message.event);
    this.#flushTimer ||= window.setTimeout(() => this.#flush(), flushDelay);
  }

  #flush(): void {
    this.#flushTimer = 0;
    const pending = this.#pending;
    this.#pending = [];
    const newest = pending.at(-1);
    this.#set({
      clockSkew: newest ? skewOf(newest, this.#state.clockSkew) : this.#state.clockSkew,
      requests: mergeEvents(pending.filter(isRequest), this.#state.requests),
      events: mergeEvents(pending.filter((event) => !isRequest(event)), this.#state.events),
      updatedAt: Date.now(),
    });
  }

  /** The node numbers events from 1 after a restart, so old ones are replaced. */
  async #loadHistory(socket: WebSocket): Promise<void> {
    try {
      const [requests, events] = await Promise.all([api.requests(historyLimit), api.events(historyLimit)]);
      if (socket !== this.#socket) return;
      const fresh = this.#fresh ?? [];
      this.#set({
        requests: mergeEvents(fresh.filter(isRequest), requests),
        events: mergeEvents(fresh.filter((event) => !isRequest(event)), events),
      });
    } catch {
      // The live feed still works without its history.
    }
    if (socket === this.#socket) this.#fresh = null;
  }
}

/** Delivery takes a moment, so only a clear change counts as a different clock. */
function skewOf(event: MeshEvent, known: number): number {
  const skew = Date.now() - Date.parse(event.time);
  return Math.abs(skew - known) > 3000 ? skew : known;
}

function isRequest(event: MeshEvent): boolean {
  return event.type === "request";
}

export function useFeed(feed: Feed): FeedState {
  return useSyncExternalStore(feed.subscribe, feed.getState);
}
