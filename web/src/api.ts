/** The only module that talks to the node. Types mirror docs/CONTROL_API.md. */

export type Liveness = "alive" | "suspected" | "dead";
export type RaftRole = "leader" | "voter" | "nonvoter" | "none";
export type RecordState = "in_progress" | "completed" | "unknown";
export type KeyPolicy = "optional" | "required";
export type EventType = "request" | "gossip" | "raft" | "health" | "idempotency" | "cluster";

export interface Session {
  login_required: boolean;
  authenticated: boolean;
}

export interface Status {
  node_id: string;
  name: string;
  version: string;
  cluster_id: string;
  role: string;
  term: number;
  leader_id: string;
  has_leader: boolean;
  commit_index: number;
  applied_index: number;
  last_index: number;
  snapshot_index: number;
  voters: number;
  target_voters: number;
  events_dropped: number;
  faults_enabled: boolean;
}

export interface MeshNode {
  id: string;
  name: string;
  peer_addr: string;
  gossip_addr: string;
  version: string;
  joined_at: string;
  draining: boolean;
  liveness: Liveness;
  since: string | null;
  raft_role: RaftRole;
  self: boolean;
}

export interface Copy {
  id: string;
  service: string;
  node_id: string;
  node_name: string;
  address: string;
  port: number;
  health_path: string;
  healthy: boolean;
  routable: boolean;
}

export interface Service {
  name: string;
  copies: Copy[];
}

export interface NewCopy {
  service: string;
  node_id: string;
  address: string;
  port: number;
  health_path: string;
}

export interface Hook {
  method: string;
  target: string;
}

export interface Rule {
  method: string;
  path: string;
  idempotency_key: KeyPolicy;
  check?: Hook;
  notify?: Hook;
}

export interface RequestInfo {
  method: string;
  service: string;
  path: string;
  status: number;
  duration_ms: number;
  copy?: string;
  retried: boolean;
  protected: boolean;
  replayed: boolean;
  state?: RecordState;
}

export interface MeshEvent {
  seq: number;
  time: string;
  type: EventType;
  message: string;
  request?: RequestInfo;
}

export interface JoinToken {
  token: string;
  expires_at: string;
  server: string;
  commands: { macos: string; windows: string; linux: string };
}

export interface OpenRecord {
  service: string;
  method: string;
  path: string;
  key: string;
  state: RecordState;
  attempt_id: string;
  owner_node: string;
  reason: string;
  hook_phase: "" | "pending" | "notify" | "finished";
  retry_allowed: boolean;
  created_at: string;
  updated_at: string;
}

export interface Idempotency {
  counts: Record<RecordState, number>;
  open: OpenRecord[];
}

export type Resolution =
  | { attempt_id: string; outcome: "not_done" }
  | {
      attempt_id: string;
      outcome: "completed";
      /** body is JSON text, or empty. */
      response: { status_code: number; content_type: string; body: string };
    };

export interface CheckStep {
  method: string;
  path: string;
  /** JSON text, or empty for no body. */
  body: string;
}

export interface CheckResult {
  consistent: boolean;
  findings: { step: number; path: string; detail: string }[];
}

export interface FaultRule {
  block: boolean;
  drop_rate: number;
  delay_ms: number;
}

/** Counted by the nodes, not taken from the sampled feed. */
export interface Counts {
  requests: number;
  per_second: number;
  failed: number;
  /** Null without requests. */
  p50_ms: number | null;
  p95_ms: number | null;
}

export interface EntryCounts extends Counts {
  replayed: number;
}

export interface MeshTraffic {
  window_seconds: number;
  /** The counts of a node that did not report are missing everywhere. */
  nodes: { node_id: string; reported: boolean; covered_seconds: number; last_report: string | null }[];
  ingress: EntryCounts;
  entries: (EntryCounts & { node_id: string })[];
  /** share is the part of the requests sent to that service, or null if there were none. */
  copies: (Counts & { copy_id: string; service: string; node_id: string; share: number | null })[];
  links: { from: string; to: string; requests: number; per_second: number; failed: number }[];
}

export type TrafficWindow = 10 | 60;

export interface Snapshot {
  status: Status;
  nodes: MeshNode[];
  services: Service[];
}

export type FeedMessage = ({ type: "snapshot" } & Snapshot) | { type: "event"; event: MeshEvent };

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

/** Text for any thrown value, as a sentence. */
export function errorText(error: unknown): string {
  return asSentence(error instanceof Error ? error.message : "Something went wrong.");
}

/** The node's messages are fragments, because they also end up in logs. */
export function asSentence(text: string): string {
  const sentence = text.charAt(0).toUpperCase() + text.slice(1);
  return /[.!?…]$/.test(sentence) ? sentence : `${sentence}.`;
}

let onLoginRequired: () => void = () => undefined;

/** Registers what happens when the node no longer accepts the session. */
export function setLoginRequiredHandler(handler: () => void): void {
  onLoginRequired = handler;
}

async function send(method: string, path: string, json?: string): Promise<Response> {
  let response: Response;
  try {
    response = await fetch(`/api/v1${path}`, {
      method,
      headers: json === undefined ? {} : { "Content-Type": "application/json" },
      body: json ?? null,
    });
  } catch {
    throw new ApiError(0, "unreachable", "This node does not answer. Check that the mesh process is running.");
  }
  if (response.ok) return response;
  const error = await readError(response);
  if (error.code === "login_required") onLoginRequired();
  throw error;
}

async function readError(response: Response): Promise<ApiError> {
  try {
    const { error } = (await response.json()) as { error: { code: string; message: string } };
    return new ApiError(response.status, error.code, error.message);
  } catch {
    return new ApiError(response.status, "unexpected", `The node answered with status ${response.status}.`);
  }
}

async function get<T>(path: string): Promise<T> {
  return (await (await send("GET", path)).json()) as T;
}

async function post<T>(path: string, json?: string): Promise<T> {
  return (await (await send("POST", path, json)).json()) as T;
}

async function run(method: string, path: string, json?: string): Promise<void> {
  await send(method, path, json);
}

/**
 * Encodes fields together with a body that is JSON text already. Parsing that
 * text would change it, for example large numbers.
 */
export function encodeWithBody(fields: object, body: string): string {
  const json = JSON.stringify(fields);
  return body.trim() ? `${json.slice(0, -1)},"body":${body}}` : json;
}

function encodeResolution(resolution: Resolution): string {
  if (resolution.outcome === "not_done") return JSON.stringify(resolution);
  const { response, ...rest } = resolution;
  const { body, ...head } = response;
  return `${JSON.stringify(rest).slice(0, -1)},"response":${encodeWithBody(head, body)}}`;
}

const query = encodeURIComponent;

export const api = {
  session: () => get<Session>("/session"),
  login: (password: string) => run("POST", "/login", JSON.stringify({ password })),
  logout: () => run("POST", "/logout"),
  removalCheck: (id: string) => get<{ allowed: boolean; reason: string }>(`/nodes/${query(id)}/removal-check`),
  removeNode: (id: string) => run("DELETE", `/nodes/${query(id)}`),
  createToken: () => post<JoinToken>("/join-tokens"),
  addCopy: (copy: NewCopy) => post<Copy>("/services", JSON.stringify(copy)),
  removeCopy: (id: string) => run("DELETE", `/copies?id=${query(id)}`),
  rules: async () => (await get<{ rules: Rule[] }>("/rules")).rules,
  putRule: (rule: Rule) => run("PUT", "/rules", JSON.stringify(rule)),
  removeRule: (id: string) => run("DELETE", `/rules?id=${query(id)}`),
  config: async () => (await send("GET", "/config")).text(),
  traffic: (window: TrafficWindow) => get<MeshTraffic>(`/traffic?window=${window}`),
  requests: async (limit: number) => (await get<{ events: MeshEvent[] }>(`/requests?limit=${limit}`)).events,
  events: async (limit: number) => (await get<{ events: MeshEvent[] }>(`/events?limit=${limit}`)).events,
  idempotency: () => get<Idempotency>("/idempotency"),
  resolve: (resolution: Resolution) => run("POST", "/idempotency/resolve", encodeResolution(resolution)),
  checkEndpoint: (service: string, steps: CheckStep[]) =>
    post<CheckResult>(
      "/endpoint-checks",
      `{"service":${JSON.stringify(service)},"confirm_test_data":true,"steps":[${steps
        .map(({ body, ...step }) => encodeWithBody(step, body))
        .join(",")}]}`,
    ),
  faults: async () => (await get<{ rules: Record<string, FaultRule> }>("/faults")).rules,
  putFault: (peer: string, rule: FaultRule) => run("PUT", "/faults", JSON.stringify({ peer, rule })),
  clearFaults: () => run("DELETE", "/faults"),
  openStream: () => new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/api/v1/stream`),
};
