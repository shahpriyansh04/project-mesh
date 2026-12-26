/** Builders shared by the tests. */

import type { Copy, MeshEvent, MeshNode, Snapshot, Status } from "./api.ts";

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
