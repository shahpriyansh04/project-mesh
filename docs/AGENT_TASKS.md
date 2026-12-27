# Agent tasks: contracts

F13 to F16 of the [PRD](PRD.md). Types are in `internal/core/task.go`.

## Who does what

| Part | Where | Job |
| --- | --- | --- |
| Commands | `internal/state` | Decide every change of a task. Refuse everything from an earlier turn |
| Scheduler | `internal/tasks`, on the leader | Gives queued tasks an owner, notices dead owners, ends turns that are over the running time, expires approvals, resumes tasks whose outcome is settled, purges |
| Runner | `internal/tasks`, on every node | Watches the state for tasks that this node owns in this session, and calls the local agent copy |
| Step API | `internal/tasks`, on every node's proxy | Takes steps from the agent and runs them through `core.Protector` |
| Control API | `internal/control` | Shows and steers tasks through `core.TaskService` |

The leader only writes the assignment. It holds no connection to an agent, so a new leader changes nothing for running agents.

## Life of a task

`queued → running → completed | failed | cancelled`, with `waiting_approval` and `waiting_outcome` in between.

1. `create`: the start key (or a random one) gives the task ID, so a repeat finds the same task. A repeat with another agent, input or limits is a conflict. At most 1000 unfinished tasks, and 256 MB saved for all tasks; beyond that a start is refused. Beyond 512 MB no further step starts either: the task that asks for one fails.
2. `assign(task, turn+1, copy, node, session, token)`: only for a queued task, and only if the copy is a registered agent copy of that service. The token is `<turn>.<random>`, new for each turn. A token whose turn is lower than the task's gets `not_owner`; any other wrong one gets `bad_token`.
3. The runner on the owner's node sends `POST /run` to the copy and keeps the connection open for the whole turn. No other time limit than the running time.
4. `begin_step`, `finish_step`, see below.
5. `end_turn(task, turn, outcome)`: `completed` with a result, `failed` with a reason, or `incomplete`. Completing with an unfinished step fails the task. `incomplete` queues the task again.

- An owner is gone when its node is dead in gossip or announces another session, each for 5 s, when it is draining or removed, or when its copy is no longer registered. The leader then ends the turn as `incomplete`.
- `fruitless_runs` counts turns that ended `incomplete` without a newly finished step. The fifth in a row fails the task. A turn that ended by a pause for a person, by draining or by removal does not count.
- A next owner is a healthy agent copy on a live node that is not draining; prefer another copy than the last one, then the one with the fewest running tasks. After a fruitless turn the task waits 1 s, doubling up to 30 s. The wait is kept in memory only.
- Running time is summed from the times in the commands; negative differences count as 0. It includes turns only, never waiting.
- When a task is no longer `running` in the runner's turn, the runner closes the connection to the agent.
- Final tasks are removed after 24 hours, together with the records of their steps. A record whose key belongs to an existing task is never purged before.

## Calls to the agent

`POST /run` on the agent's copy:

```json
{"task_id":"…","turn":2,"input":{},"token":"…","steps_url":"http://127.0.0.1:8080/_mesh/tasks/…/steps"}
```

`steps_url` is the loopback address of the local proxy, or its listen address if it does not listen on loopback.

| Answer | Meaning |
| --- | --- |
| `200` `{"result": any JSON}` | Completed |
| `200` `{"error":"text"}` | Failed for good, with that reason |
| `200` `{"paused":true}` | The agent stopped because a step told it to. Changes nothing if the task is waiting; otherwise `incomplete` |
| Anything else, or a broken connection | `incomplete` |

A result over 256 KB fails the task with a clear reason.

## Step API

On the proxy, `POST /_mesh/tasks/{id}/steps/{n}` with `Authorization: Bearer <token>` and `Content-Type: application/json`. Steps are numbered from 1 without gaps.

```json
{"call":{"service":"bookings","method":"POST","path":"/","content_type":"application/json","body":"{\"flight\":\"LH1\"}"}}
{"value":{"name":"departure","value":{"any":"JSON"}}}
```

`body` is a string; `body_base64` replaces it for binary data. `path` is percent-encoded and is sent as it is written; a character that would need an escape is refused. `content_type` defaults to `application/json` when there is a body.

| Status | Answer | The agent should |
| --- | --- | --- |
| 200 | `{"status":"done","replayed":false,"response":{"status_code":201,"content_type":"…","body":"…"}}` | go on. `body_base64` instead of `body` if it is not UTF-8. `"body_omitted":true` if it was too large. For a value step `{"status":"done","replayed":false,"value":…}`, which is the value saved first |
| 200 | `{"status":"refused"}` | choose another way |
| 409 | `Mesh-Error: task_paused` | end the run with `{"paused":true}` |
| 409 | `Mesh-Error: task_stopped` | end the run: cancelled, at a limit, failed or completed |
| 409 | `Mesh-Error: not_owner` | end the run: its turn is over |
| 422 | `Mesh-Error: step_mismatch` | nothing; the task has failed |
| 400, 404, 413 | `bad_request` (also for a gap in the numbers), `unknown_service`, `not_found`, `body_too_large` | fix the call. Nothing was saved, the number is free |
| 503 | `no_quorum`, `no_healthy_copy`, `draining` | send the same step again with a growing delay |

An answer can take as long as the call. If the connection breaks, sending the same step again is always safe. A wrong token gives `401` `bad_token`.

`POST /_mesh/tasks` with `{"agent","input","limits":{}}` and an optional `Idempotency-Key` starts a task: `201` with the bare Task, `200` for a repeat. Limits above the agent's are capped to them, not refused. `GET /_mesh/tasks/{id}` returns `{"task":Task}` without the token. Both need no token, like any service call; `POST` needs the JSON content type. Approving is possible only through the control API.

## What a step does

1. `begin_step(task, turn, n, request, hash)`. In the state machine, in this order:
   - task unknown → not found; earlier turn → not owner; not running → stopped, or paused if it waits.
   - Step `n` exists: another hash → fail the task, mismatch. Done or refused → return it, replayed. Started → return it, so that the caller continues with 2.
   - `n` is not the next number, or the step before is unfinished → invalid.
   - A limit is reached → fail the task with the reason `step limit`, `token limit`, `time limit` or `size limit`.
   - The matching rule asks for approval → save the step as waiting and the task as `waiting_approval`; the turn ends. The rule is read from the replicated state, so all nodes agree. A `HEAD` also needs approval if the rule for `GET` asks for it.
   - Otherwise save the step as started. A value step is saved as done with its value at once.
2. The request goes to `core.Protector` with the key `core.StepKey(task, n)`. If another attempt is in progress, wait for its record.
3. The answer is committed by `finish_step(task, turn, n, response, tokens)`, and only then returned. It is accepted from the current turn also when the task was cancelled or failed meanwhile. A second finish changes nothing.
4. `ErrNotSent` leaves the step started and returns `503`; the agent repeats it.
5. Unknown outcome: a repeatable endpoint becomes a new attempt as soon as the leader allows it. Otherwise wait while the check hook is still being tried, and commit `pause_outcome(task, turn, n)` once it has given up: the task is `waiting_outcome`. The leader queues the task again when the record is completed or a retry is allowed. Settling is done with the existing `POST /api/v1/idempotency/resolve`.

- `hash` is the SHA-256 of a canonical encoding of the `StepRequest`; of a value step, without the value.
- Tokens are `usage.total_tokens`, or else `prompt_tokens` + `completion_tokens` or `input_tokens` + `output_tokens`, of a JSON response with a 2xx status. Counted once, when the step finishes.
- Service errors such as `500` are results, not failures. The agent decides.

## Approval

`decide_step(task, n, hash, approve)`: only for a waiting step with that hash. Approve makes the step `started`, refuse makes it `refused`; both queue the task. An approved step is not asked for again. A repeated equal decision succeeds, a different one is a conflict. After 24 hours the leader refuses.

## Changes to existing parts

- `core.Rule`: `timeout_ms` replaces the request timeout, for protected and unprotected requests, on every hop. YAML: `timeout: 5m`, `repeatable: true`, `approval: required`.
- `core.Record.TimeoutMS` is set by `Begin`. The leader's "too old" limit uses it instead of its own request timeout.
- `repeatable`: when a record becomes unknown and the rule is repeatable, the leader calls no hook and allows a retry, not earlier than it would call a check hook. `GET` and `HEAD` steps of tasks are always repeatable.
- The proxy hands paths below `/_mesh/` to the handler in `proxy.HandlerOptions.Internal`, before anything else but the draining check, and answers `404` without one. A client's `Idempotency-Key` that starts with `core.TaskKeyPrefix` is refused with `bad_key`.
- YAML of a service: `agent: {max_steps: 30, max_tokens: 20000, max_runtime: 1h}`; `agent: {}` uses the defaults. The API takes `"agent":{"enabled":true,…}` with zero fields as defaults.
- With `dashboard.password_hash` set, `decide` needs a login on loopback as well. `GET /api/v1/session` then reports `decisions_need_login`.
- The snapshot format becomes version 3. Version 2 can still be read. All nodes must be upgraded before the first task: an older node does not know the commands.
