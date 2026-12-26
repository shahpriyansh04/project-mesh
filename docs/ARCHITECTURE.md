# Architecture and contracts

[PRD.md](PRD.md) says what is built. This file fixes how the parts fit together. The shared types are in `internal/core`, the wire format is in `proto/mesh/v1`, and the browser API is in [CONTROL_API.md](CONTROL_API.md).

## Packages

| Package | Job | May import, besides `core` and `gen` |
| --- | --- | --- |
| `internal/core` | Domain types, interfaces, sentinel errors | nothing |
| `internal/config` | YAML file: load, validate, rewrite | – |
| `internal/state` | Replicated state machine and typed commands | – |
| `internal/events` | Live event feed | – |
| `internal/fault` | Fault switch | – |
| `internal/raft` | Raft, its storage and its gRPC service | – |
| `internal/identity` | CA, certificates, join-token format, identity files | – |
| `internal/rpc` | mTLS gRPC server and connection pool | `identity`, `fault` |
| `internal/membership` | Gossip: liveness and copy health | `config`, `events`, `fault` |
| `internal/cluster` | Join, removal, voter management | `identity`, `state`, `events`, `rpc` |
| `internal/health` | Health checks of this node's copies | `config`, `state`, `events` |
| `internal/proxy` | Ingress, dispatch, forwarding between nodes | `config`, `state`, `events` |
| `internal/idempotency` | Duplicate protection and failure hooks | `config`, `state`, `events` |
| `internal/endpointcheck` | F10 endpoint check | `state` |
| `internal/control` | Control API, live feed, login, embedded dashboard | all of the above through interfaces it declares |
| `internal/node` | Wires one node together | all |
| `cmd/mesh` | Command line | `node`, `config`, `cluster` |

## Request path

1. A client calls `http://<proxy>/<service>/<path>` on any node.
2. Without an `Idempotency-Key`, the proxy dispatches to a healthy copy. A failed `GET` or `HEAD` is sent once more, to another copy.
3. With a key, whatever the method, `core.Protector` takes over and uses `core.Dispatcher` for one single attempt.
4. The dispatcher picks round-robin among copies that are registered, announced healthy, and on a node that is not draining and not dead. Copies on suspected nodes are used only if no other is left.
5. A local copy is called directly. A copy on another node is reached through `ForwardService` on that node, which calls exactly that copy and never routes again.

`ErrNotSent` is the hinge of duplicate protection. It is returned only when no byte of the request can have reached the service: no copy, a failed dial, or a failure the remote node reports as `not_sent`. Everything else after the first byte is ambiguous.

## Duplicate protection

`state.Client.Begin` commits the in-progress record before anything is sent. Only `BeginAcquired` permits execution.

| Event | Record | Caller receives |
| --- | --- | --- |
| Any HTTP response from the service, including 5xx | completed | that response |
| `ErrNotSent` | aborted (deleted) | `503`; the key can be used again |
| Timeout | unknown | `504`, code `outcome_unknown` |
| Any other error after sending | unknown | `502`, code `outcome_unknown` |
| `Begin` fails with `ErrNoLeader` or `ErrCommitUnknown` | nothing is sent; abort if possibly committed | `503`, code `no_quorum` |
| Saving the response fails | saving is retried in the background | the response |

| Repeat finds | Answer |
| --- | --- |
| completed | saved response with `Mesh-Idempotent-Replay: true`; also `Mesh-Body-Omitted: true` if the body was over 1 MB |
| in progress | `409`, code `in_progress` |
| unknown | `409`, code `outcome_unknown` |
| unknown, retry allowed | becomes a new attempt |
| other fingerprint | `422`, code `key_reused` |

- The fingerprint is `hex(sha256(body))`, followed by `?` and the raw query when there is one.
- A client that disconnects does not cancel a protected request that has been sent. The attempt runs to its own timeout so that its outcome is recorded.
- The leader marks an in-progress record unknown when its owner is dead in gossip for 5 s, when the owner has a new session, or when it is older than twice the request timeout plus 30 s. A late result from the same attempt still completes it.
- The leader runs the hooks. A check that is not configured goes straight to notify; a rule without hooks goes to `finished`.
- An unknown record is kept until a hook, a late result or an operator settles it. Dropping it could run a request twice.

Check hook reply, always `200` with JSON; anything else counts as a failed attempt:

```json
{"outcome": "completed", "response": {"status_code": 201, "content_type": "application/json", "body": {"id": "p1"}}}
{"outcome": "not_done"}
{"outcome": "unsure"}
```

`not_done` promises that the attempt can no longer complete. The notify hook receives `{"service","method","path","key","reason","since"}` as JSON.

## Errors to HTTP clients

Mesh errors are JSON `{"error":{"code","message"}}` with the header `Mesh-Error: <code>`, so a client can tell them from a service's own errors.

| Code | Status |
| --- | --- |
| `unknown_service` | 404 |
| `no_healthy_copy`, `no_quorum`, `draining` | 503 |
| `upstream_error` | 502 |
| `timeout` | 504 |
| `key_required`, `bad_key` | 400 |
| `body_too_large` | 413 |
| `bad_request` | 400 |
| `upgrade_unsupported` | 501 |

## Identity and trust

- The first node (`mesh init`) creates the cluster ID, CA and gossip key. They are replicated through Raft, so any node can admit a new one.
- A certificate carries the node ID as its common name and the cluster ID as its organization, and is valid for client and server use. Peers check the chain, that the ID is not removed, and that a server is the node the caller wanted.
- A join token is `base64url(secret).base64url(sha256(CA certificate DER))`. The second part lets the new node authenticate the cluster before it sends the secret. Only the SHA-256 of the secret is stored.
- Every RPC except `ClusterService/Join` requires a verified client certificate.
- Gossip is encrypted with the shared key.

## Rules that keep it correct

- Gossip never changes Raft membership.
- Raft persists term, vote and entries (fsync) before it replies.
- State machine commands carry their own timestamps and are idempotent.
- A node ID is random, created once, and never reused after removal.

## Decisions that differ from or add to the PRD

- The PRD names both Vite and Next.js. The dashboard uses Vite only: it is a static bundle inside a Go binary, so there is no server for Next.js to run on.
- F1 to F12 are HTTP/1.1 towards services, and gRPC over HTTP/2 between nodes.
- The PRD names `httputil.ReverseProxy`. The proxy uses `http.Transport` directly, because duplicate protection needs exact control over retries and over whether anything was sent.
- Copy health is announced through gossip, because only the owning node can reach a service that listens on localhost.
