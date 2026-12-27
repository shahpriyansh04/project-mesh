/** What the tasks of agents mean in words, and the data of one of them. */

import { useCallback, useEffect, useRef } from "react";
import { api, asSentence, type Service, type Step, type StepRequest, type Task, type TaskCounts, type TaskDetails, type TaskLimits, type TaskState } from "./api.ts";
import { formatCount, formatSpan } from "./format.ts";
import { useResource, type Resource } from "./hooks.ts";
import { useMesh } from "./mesh.ts";
import type { Tone } from "./ui/Mark.tsx";

export const taskStates: Record<TaskState, { tone: Tone; text: string }> = {
  queued: { tone: "idle", text: "waits for a machine" },
  running: { tone: "ok", text: "running" },
  waiting_approval: { tone: "warn", text: "needs your approval" },
  waiting_outcome: { tone: "warn", text: "outcome unclear" },
  completed: { tone: "ok", text: "finished" },
  failed: { tone: "bad", text: "failed" },
  cancelled: { tone: "idle", text: "cancelled" },
};

export const isFinal = (state: TaskState): boolean => state === "completed" || state === "failed" || state === "cancelled";
export const waitsForPerson = (task: Task): boolean => task.state === "waiting_approval" || task.state === "waiting_outcome";
export const waitingCount = (counts: TaskCounts): number => (counts.waiting_approval ?? 0) + (counts.waiting_outcome ?? 0);
export const totalCount = (counts: TaskCounts): number => Object.values(counts).reduce((sum, n) => sum + n, 0);

/** The time an owner has worked on it, without waiting. */
export function runtimeOf(task: Task, now: number): number {
  return task.runtime_ms + (task.running_since ? Math.max(0, now - Date.parse(task.running_since)) : 0);
}

/** Why it waits or stopped. The text can come from the agent. */
export function reasonText({ reason, limits }: Task): string {
  switch (reason) {
    case undefined:
    case "":
      return "";
    case "step limit":
      return `It reached its limit of ${formatCount(limits.max_steps)} steps.`;
    case "token limit":
      return `It reached its limit of ${formatCount(limits.max_tokens)} tokens.`;
    case "time limit":
      return `It reached its limit of ${formatSpan(limits.max_runtime_seconds * 1000)} running time.`;
    case "size limit":
      return "Its saved requests and results reached the size limit.";
    default:
      return asSentence(reason);
  }
}

/** The path as a client of the mesh would write it. */
export function meshPath({ service, path }: StepRequest): string {
  return `/${service ?? ""}${path === "/" ? "" : (path ?? "")}`;
}

export interface Turn {
  turn: number;
  steps: Step[];
}

/** Groups the steps by the turn that started them. The current turn is always there. */
export function turnsOf(task: Task, steps: Step[]): Turn[] {
  const turns: Turn[] = [];
  for (const step of steps) {
    const last = turns.at(-1);
    if (last?.turn === step.turn) last.steps.push(step);
    else turns.push({ turn: step.turn, steps: [step] });
  }
  if (task.turn > (turns.at(-1)?.turn ?? 0)) turns.push({ turn: task.turn, steps: [] });
  return turns;
}

/** The limits that a new task of each agent gets: the lowest of its copies. */
export function agentsOf(services: Service[]): Map<string, TaskLimits> {
  const agents = new Map<string, TaskLimits>();
  for (const { name, copies } of services) {
    for (const { agent } of copies) {
      if (!agent?.enabled) continue;
      const known = agents.get(name) ?? agent;
      agents.set(name, {
        max_steps: Math.min(known.max_steps, agent.max_steps),
        max_tokens: Math.min(known.max_tokens || Infinity, agent.max_tokens || Infinity),
        max_runtime_seconds: Math.min(known.max_runtime_seconds, agent.max_runtime_seconds),
      });
    }
  }
  for (const limits of agents.values()) if (limits.max_tokens === Infinity) limits.max_tokens = 0;
  return agents;
}

const refreshInterval = 5000;

/** A task with its steps. It is loaded again when the live feed shows a change. */
export function useTask(id: string): Resource<TaskDetails> {
  const live = useMesh().tasks.find((t) => t.id === id);
  const settled = useRef<TaskDetails | null>(null);
  const load = useCallback(async () => {
    if (settled.current) return settled.current;
    const details = await api.task(id);
    // Nothing changes any more, and a task can be large.
    if (isFinal(details.task.state) && details.steps.every((s) => s.state !== "started")) settled.current = details;
    return details;
  }, [id]);
  // The feed does not hold every task.
  const resource = useResource(load, live ? 0 : refreshInterval);
  const { reload } = resource;
  const change = live ? `${live.updated_at} ${live.state} ${live.steps}` : "";
  const seen = useRef(change);
  useEffect(() => {
    if (seen.current === change) return;
    seen.current = change;
    void reload();
  }, [change, reload]);
  return resource;
}
