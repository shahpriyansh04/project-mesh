# Control API

Served on `listen.control` together with the dashboard. JSON everywhere, times in RFC 3339 UTC. Errors use `{"error":{"code","message"}}`.

**Access.** On a loopback address no login is needed, except, when a password is set, for decisions on agent tasks and for rule changes that weaken an approval. Otherwise every call except `POST /api/v1/login` and static files needs the session cookie. Requests whose `Host` is not the listen address, `localhost`, a loopback IP or the advertised host are refused (DNS rebinding), and state-changing or WebSocket requests with a foreign `Origin` are refused. Bodies are `application/json`, without unknown fields. Without an `Origin` header (a script, not a browser) a call is not refused for its origin.

| Method and path | Purpose |
| --- | --- |
| `POST /api/v1/login` `{"password"}` | Sets an HttpOnly, SameSite=Strict cookie. `401` on a wrong password; attempts are rate-limited |
| `POST /api/v1/logout` | Ends the session |
| `GET /api/v1/session` | `{"login_required":bool,"authenticated":bool,"decisions_need_login":bool,"logged_in":bool}`; never needs a login |
| `GET /api/v1/status` | This node and its consensus view |
| `GET /api/v1/nodes` | All registered nodes |
| `GET /api/v1/nodes/{id}/removal-check` | `{"allowed":bool,"reason":string}` |
| `DELETE /api/v1/nodes/{id}` | Drains and removes. `204` when done; `409` code `would_break_majority` |
| `POST /api/v1/join-tokens` | New single-use token with commands |
| `GET /api/v1/services` | Services with their copies |
| `POST /api/v1/services` `{"service","node_id","address","port","health_path","agent"}` | Registers a running copy. `201` with the copy. `node_id` defaults to this node, `address` to `127.0.0.1` and `health_path` to `/health`. `agent` is `core.AgentSpec` and optional; limits of 0 mean the defaults |
| `DELETE /api/v1/copies?id={copy_id}` | Unregisters a copy. `204`, also if it is already gone |
| `GET /api/v1/rules` | `{"rules":[Rule]}` |
| `PUT /api/v1/rules` `Rule` | Adds or replaces a rule. `200` with the rule. Can need a login, see below |
| `DELETE /api/v1/rules?id=POST%20/payments` | Removes a rule. `204`, also if it is already gone. Can need a login, see below |
| `GET /api/v1/config` | This node's YAML file as `text/yaml`, with secrets masked |
| `GET /api/v1/requests?limit=100` | `{"events":[Event]}`, recent requests that entered through this node, newest first |
| `GET /api/v1/mesh-requests?limit=100` | Recent requests of the whole mesh, see below. `limit` is per node, at most 1000 |
| `GET /api/v1/traffic?window=60` | Exact request counts of the whole mesh, see below. `window` is 10 or 60 seconds; 60 without it |
| `GET /api/v1/events?type=raft&limit=100` | `{"events":[Event]}`, newest first. Without `type`, all types except `request`. `limit` is at most 1000 |
| `GET /api/v1/idempotency` | `{"counts":{"in_progress":0,"completed":0,"unknown":0},"open":[OpenRecord]}` |
| `POST /api/v1/idempotency/resolve` | An operator settles an unknown record, see below |
| `GET /api/v1/tasks?limit=100` | `{"tasks":[Task],"counts":{"running":1}}`, newest first; those that wait for a person come first. Without `input` and `result`; a `reason` is cut after 300 bytes. `limit` is at most 1000, and `counts` covers all tasks |
| `POST /api/v1/tasks` `{"agent","input","key","limits"}` | Starts an agent task. `201` with the bare Task, `200` if the key repeats. Limits above the agent's are capped. `input` is required and can be `null`. A `key` has at most 255 characters |
| `GET /api/v1/tasks/{id}` | `{"task":Task,"steps":[Step]}` |
| `POST /api/v1/tasks/{id}/cancel` | `204`; `409` if it has already ended otherwise |
| `POST /api/v1/tasks/{id}/steps/{n}/decide` `{"hash","approve":bool}` | Allows or refuses a waiting step. `204`; `409` if it is not waiting or the request differs. Needs a login whenever a password is set |
| `POST /api/v1/endpoint-checks` | Runs the F10 check, see below |
| `GET`, `PUT`, `DELETE /api/v1/faults` | Fault switch. `404` unless `faults.enabled` |
| `GET /api/v1/stream` | WebSocket feed |

## Shapes

`GET /api/v1/status`

```json
{"node_id":"…","name":"laptop-a","version":"0.1.0","cluster_id":"…","role":"leader","term":4,
 "leader_id":"…","has_leader":true,"commit_index":120,"applied_index":120,"last_index":120,"snapshot_index":0,
 "voters":3,"target_voters":3,"events_dropped":0,"faults_enabled":false}
```

`GET /api/v1/nodes`

```json
{"nodes":[{"id":"…","name":"laptop-a","peer_addr":"192.168.1.10:7443","gossip_addr":"192.168.1.10:7946",
 "version":"0.1.0","joined_at":"…","draining":false,"liveness":"alive","since":"…",
 "raft_role":"leader","self":true}]}
```

`raft_role` is `leader`, `voter`, `nonvoter` or `none`. `since` is null for a node that gossip has never seen.

`POST /api/v1/join-tokens`

```json
{"token":"…","expires_at":"…","server":"192.168.1.10:7443",
 "commands":{"macos":"./mesh join --server … --token … --name NEW_NAME --advertise THIS_IP","windows":".\\mesh.exe join …","linux":"./mesh join …"}}
```

`GET /api/v1/services`

```json
{"services":[{"name":"payments","copies":[{"id":"…","service":"payments","node_id":"…","node_name":"laptop-c",
 "address":"127.0.0.1","port":9003,"health_path":"/health","healthy":true,"routable":true}]}]}
```

`routable` is true when the copy can receive traffic now.

`GET /api/v1/traffic`

```json
{"window_seconds":60,
 "nodes":[{"node_id":"…","reported":true,"covered_seconds":60,"last_report":"…"}],
 "ingress":{"requests":1200,"per_second":20,"failed":3,"replayed":8,"p50_ms":4.1,"p95_ms":18},
 "entries":[{"node_id":"…","requests":800,"per_second":13.3,"failed":3,"replayed":8,"p50_ms":4.1,"p95_ms":18}],
 "copies":[{"copy_id":"…","service":"payments","node_id":"…","requests":600,"per_second":10,"failed":1,"share":0.52,"p50_ms":3.9,"p95_ms":16}],
 "links":[{"from":"…","to":"…","requests":300,"per_second":5,"failed":0}]}
```

- Every node counts all requests, unlike the live feed, which is sampled. The node asks the others when this endpoint is called, and gathers at most once a second. Nothing goes through Raft.
- `nodes` lists every registered node. One that did not answer has `reported` false, and its counts are **left out** everywhere: old numbers are never shown as current. `last_report` is when it last answered this node, or null.
- `ingress` and `entries` count requests that entered the mesh: all together, and by the node they entered through (reported nodes only). A service that calls another one through its node is a client too. `failed` is a status of 500 or above, sent by a service or by the mesh. A client that left is counted, but not as failed. `replayed` are repeats that got the saved response, so the service did not run again.
- `copies` lists every registered copy, also those without requests. It counts requests **sent to** the copy by any node, so a retry counts for both copies, and hooks and endpoint checks count too. `failed` includes connections that failed, but not a protected request that ran out of time to start while still connecting: it is not counted at all. `share` is the part of all requests sent to that service, from 0 to 1, or null if there were none. It says nothing about CPU load. Requests to a copy that is no longer registered are left out, also from the share.
- `links` sums the same requests by sending node and by the node of the copy, including `from` = `to`. Pairs without requests are left out.
- `per_second` divides by the seconds each node covers. `p50_ms` and `p95_ms` are estimates from buckets, with an error of at most about 10 %, and null without requests. For a copy they are the time until the response starts, for `ingress` until it ends.

`GET /api/v1/mesh-requests`

```json
{"nodes":[{"node_id":"…","reported":true}],
 "events":[{"node_id":"…","seq":12,"time":"…","type":"request","message":"","request":{…}}]}
```

- Each node keeps its last 200 requests in memory, sampled under load. The node asks the others when this endpoint is called, so every node gives the same answer.
- `node_id` of an event is the node the request entered through. `seq` counts per node and starts over with its process.
- `nodes` lists every registered node. The requests of one with `reported` false are missing: it is down, did not answer within a second or runs a version without this feature. The requests of a node are gone once it stops or is removed.
- Events are newest first by the clocks of the nodes they come from. The limit is per node, so that no node hides another.

`Rule` is `core.Rule`: `{"method","path","idempotency_key","check":{"method","target"},"notify":{…},"timeout_ms","repeatable","approval"}`; all after `idempotency_key` are optional.

Whenever a decision needs a login, so does a rule change that weakens an approval: one that removes a rule with `approval`, takes `approval` from it, or leaves an endpoint that needed approval to another rule without it, such as a more specific one. Without a session the answer is `401` `login_required`. All other rule changes stay open, also setting the same rule again. A program that can edit `mesh.yaml` can still change rules, so this guards against mistakes, not against malware.

`Event` is `events.Event`.

`Task` and `Step` are `core.Task` and `core.Step`, plus `owner_name` on a task, the name of the owner's node. The turn's token and the owner's session are never shown. Of the headers of a step's response only `Content-Type` is shown. The body of a step's request and response is the text in `body`, or `body_base64` if it is not UTF-8. A step's request `path` and body and a task's `input` and `result` are shown in full: a person has to see what they approve.

`GET /api/v1/session` has `decisions_need_login` as well: true on a loopback address when a password is set. `logged_in` says whether the call carried a valid session. `POST /api/v1/login` works there too. The WebSocket snapshot has `"tasks":[Task]`, as in the list, at most 100, and `"task_counts"` like `counts`.

`OpenRecord` is `{"service","method","path","key","state","attempt_id","owner_node","reason","hook_phase","retry_allowed","created_at","updated_at"}`. The key is shown masked (its first 4 characters, but at most half of it, and `…`). `open` holds at most 1000 records, those that need an operator first; `counts` always covers all.

`POST /api/v1/idempotency/resolve` takes `{"attempt_id","outcome":"completed"|"not_done","response":{"status_code","content_type","body"}}`. `response` is required for `completed`. `body` is any JSON value (not a string that holds JSON); its bytes are saved as they are. Leave it out for an empty body. `204` when done, `409` if the record is no longer unknown.

`POST /api/v1/endpoint-checks` takes `{"service","steps":[{"method","path","body"}],"confirm_test_data":true}`. Each step is sent to a different copy in turn, then compared with a run on a single copy. `path` is within the service. `body` is any JSON value and is sent byte for byte; leave it out for a request without a body. The answer is `{"consistent":bool,"findings":[{"step":0,"path":"/cart","detail":"…"}]}`.

`PUT /api/v1/faults` takes `{"peer":"<node id>","rule":{"block":true,"drop_rate":0,"delay_ms":0}}`; `GET` returns `{"rules":{"<node id>":{…}}}`; `PUT` answers like `GET`; `DELETE` clears all with `204`.

## Error codes

| Status | Codes |
| --- | --- |
| 400 | `invalid`, `confirmation_required` |
| 401 | `login_required`, `wrong_password` |
| 403 | `forbidden_host`, `forbidden_origin` |
| 404 | `not_found`, `node_unknown`, `unknown_service` |
| 409 | `conflict`, `would_break_majority` |
| 429 | `too_many_attempts`, with `Retry-After` |
| 503 | `no_quorum` (not saved), `commit_unknown` (may have been saved), `not_ready`, `no_healthy_copy`, `too_many_streams` |
| 504 | `timeout` |

`405`, `413`, `415` and `500` carry `method_not_allowed`, `body_too_large`, `unsupported_media_type` and `internal`.

## WebSocket feed

The server sends JSON messages:

- `{"type":"snapshot","status":…,"nodes":[…],"services":[…],"tasks":[…],"task_counts":{…}}` at once, then at most twice a second when something changed, and at least every 5 s.
- `{"type":"event","event":Event}` for each sampled event.

The server closes the feed with status 1008 when the session ends and drops a client that does not keep up. The client sends nothing. It reconnects with a growing delay.
