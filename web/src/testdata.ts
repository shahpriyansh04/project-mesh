/** Builders shared by the tests. */

import type { Copy, MeshEvent, MeshNode, MeshTraffic, Snapshot, Status, Step, Task } from "./api.ts";

export function makeNode(change: Partial<MeshNode>): MeshNode {
  return {
    id: "n1",
    name: "laptop-a",
    peer_addr: "10.0.0.1:7443",
    gossip_addr: "10.0.0.1:7946",
    version: "0.1.0",
    joined_at: "2027-01-01T00:00:00Z",
    draining: false,
    liveness: "alive",
    since: "2027-01-01T00:00:00Z",
    raft_role: "voter",
    self: false,
    ...change,
  };
}

export function makeCopy(change: Partial<Copy>): Copy {
  return {
    id: "n1/users/9001",
    service: "users",
    node_id: "n1",
    node_name: "laptop-a",
    address: "127.0.0.1",
    port: 9001,
    health_path: "/health",
    healthy: true,
    routable: true,
    ...change,
  };
}

export function makeStatus(change: Partial<Status>): Status {
  return {
    node_id: "n1",
    name: "laptop-a",
    version: "0.1.0",
    cluster_id: "c1",
    role: "leader",
    term: 4,
    leader_id: "n1",
    has_leader: true,
    commit_index: 1,
    applied_index: 1,
    last_index: 1,
    snapshot_index: 0,
    voters: 3,
    target_voters: 3,
    events_dropped: 0,
    faults_enabled: false,
    ...change,
  };
}

export function makeSnapshot(status: Partial<Status> = {}): Snapshot {
  return {
    status: makeStatus(status),
    nodes: [
      makeNode({ raft_role: "leader", self: true }),
      makeNode({ id: "n2", name: "laptop-b" }),
      makeNode({ id: "n3", name: "laptop-c", liveness: "dead" }),
    ],
    services: [],
    tasks: [],
    task_counts: {},
  };
}

export function makeTask(change: Partial<Task> = {}): Task {
  return {
    id: "t1",
    agent: "trip",
    state: "running",
    limits: { max_steps: 50, max_tokens: 0, max_runtime_seconds: 3600 },
    turn: 1,
    owner_node: "n1",
    owner_name: "laptop-a",
    steps: 2,
    tokens: 0,
    runtime_ms: 5000,
    created_at: "2027-01-01T00:00:00Z",
    updated_at: "2027-01-01T00:01:00Z",
    ...change,
  };
}

/** A finished call, unless changed. */
export function makeStep(number: number, change: Partial<Step> = {}): Step {
  return {
    number,
    hash: `hash-${number}`,
    request: { kind: "call", service: "bookings", method: "POST", path: "/", content_type: "application/json", body: `{"n":${number}}` },
    state: "done",
    response: { status_code: 201, header: { "Content-Type": ["application/json"] }, body: `{"ok":${number}}` },
    tokens: 0,
    turn: 1,
    started_at: "2027-01-01T00:00:00Z",
    finished_at: "2027-01-01T00:00:02Z",
    ...change,
  };
}

export function makeEvent(seq: number, type: MeshEvent["type"] = "raft"): MeshEvent {
  const event: MeshEvent = { seq, time: "2027-01-01T00:00:00Z", type, message: `event ${seq}` };
  if (type !== "request") return event;
  const request = { method: "GET", service: "a", path: "/", status: 200, duration_ms: 1, retried: false, protected: false, replayed: false };
  return { ...event, request };
}

/** Stands in for the browser's WebSocket and is driven by the test. */
export class FakeSocket {
  static all: FakeSocket[] = [];
  static get last(): FakeSocket {
    const socket = FakeSocket.all.at(-1);
    if (!socket) throw new Error("no socket was opened");
    return socket;
  }

  onopen: (() => void) | null = null;
  onmessage: ((message: { data: string }) => void) | null = null;
  onclose: (() => void) | null = null;
  closed = false;
  readonly url: string;

  constructor(url: string) {
    this.url = url;
    FakeSocket.all.push(this);
  }

  close(): void {
    this.closed = true;
  }

  send(message: unknown): void {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
}

/** All three machines report, but have counted for these seconds only. */
export function makeCovered(...seconds: [number, number, number]): Partial<MeshTraffic> {
  return { nodes: seconds.map((covered_seconds, i) => ({ node_id: `n${i + 1}`, reported: true, covered_seconds, last_report: null })) };
}

/** The counts for makeSnapshot: n3 does not report, and n1 sends to n2. */
export function makeTraffic(change: Partial<MeshTraffic> = {}): MeshTraffic {
  const counts = { requests: 40, per_second: 4, failed: 1, p50_ms: 4, p95_ms: 18 };
  return {
    window_seconds: 10,
    nodes: [
      { node_id: "n1", reported: true, covered_seconds: 10, last_report: "2027-01-01T00:00:00Z" },
      { node_id: "n2", reported: true, covered_seconds: 10, last_report: "2027-01-01T00:00:00Z" },
      { node_id: "n3", reported: false, covered_seconds: 0, last_report: "2027-01-01T00:00:00Z" },
    ],
    ingress: { ...counts, replayed: 7 },
    entries: [{ ...counts, node_id: "n1", replayed: 7 }],
    copies: [
      { ...counts, copy_id: "n1/users/9001", service: "users", node_id: "n1", requests: 10, per_second: 1, share: 0.25 },
      { ...counts, copy_id: "n2/users/9001", service: "users", node_id: "n2", requests: 30, per_second: 3, share: 0.75 },
    ],
    links: [
      { from: "n1", to: "n1", requests: 10, per_second: 1, failed: 0 },
      { from: "n1", to: "n2", requests: 30, per_second: 3, failed: 1 },
    ],
    ...change,
  };
}
