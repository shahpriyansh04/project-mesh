# PRD: Project Mesh

@Priyansh Shah · Dec 25, 2026

## Summary

Project Mesh (placeholder name) is a small, language-agnostic service mesh that runs on a few ordinary machines, without Kubernetes. It routes HTTP calls between services, survives the loss of one node in three, and stops marked retries from running twice.

It also runs **agent tasks**: long jobs in which an AI agent calls models and tools step by step. The mesh saves each finished step on a majority of nodes, so another machine can continue a task when one dies.

It is a hobby and resume project. Success means a working, measured demo on three home laptops: two running macOS and one running Windows.

**Problem:** running several services and copies across machines raises questions that are easy to get wrong. Where is each service? What happens when a machine dies? Did the retried request already run?

Agents make this worse. A task takes minutes and many calls, so a crash in the middle loses the work, and starting over can book or pay twice.

## Goals, non-goals and users

**Goals**

- Run any number of services, in any mix of languages, on as many nodes as are added. The limit is the hardware, not the design.
- Keep serving requests when any one node fails.
- Prevent a second execution of requests that carry an `Idempotency-Key`.
- Finish an agent task after the machine that ran it dies, without repeating its finished steps.
- Keep a person in control of what agents may do, spend and repeat.
- Let a developer add, remove and watch nodes from a browser.
- Publish measured results, including where the tool is slower than Nginx.

**Non-goals for version 1**

- Production use or paying customers
- Replicating application databases or in-memory state
- Undoing half-finished work on its own, beyond calling hooks the developer configures
- gRPC, WebSockets, sharding, rate limits, caching and async queues
- Creating cloud machines from the GUI

**Non-goals for agent tasks**

- An agent framework: prompts, planning and memory stay in the agent’s own code
- Running or choosing AI models; a model server is a service like any other
- Steps that run in parallel, and tasks that start other tasks
- Stopping a malicious agent; the features guard against crashes and mistakes

**Future scope:** the tool starting service containers itself. Version 1 only registers services that are already running.

**Users:** students, hobbyists and small-team developers who want to try a multi-machine setup and see how it fails.

## Architecture

![Diagram: Any node can take a request; all three share state (three-node cluster with services)](images/chart-b732c512c659e0f0.png)

+ Client or test script
+ Laptop A · users (Python) · orders (Node)
  + Mesh node
+ Laptop B · orders (Node) · payments (Java)
  + Mesh node
+ Laptop C · payments (Java) · users (Python)
  + Mesh node
+ Between nodes: gossip for liveness, Raft for config and idempotency records
+ Client or test script → Laptop B
+ Client or test script → Laptop A
+ Client or test script → Laptop C
+ Laptop A ↔ Laptop B
+ Laptop B ↔ Laptop C

Each laptop runs one Go binary. Services call each other through their local node, which forwards to a healthy copy.

- **Membership:** SWIM-style gossip (for example `hashicorp/memberlist`)
- **Consensus:** our own full Raft implementation (leader election, log replication, persistence, snapshots and membership changes) for config, service list and idempotency records
- **Dashboard:** React, served by the binary, on localhost by default
- **Scale:** 3 or 5 nodes vote in Raft; further nodes join as non-voting members
- **Config:** one YAML file; the GUI reads and writes the same settings
- **Agent tasks:** an agent is a registered service. Raft holds its tasks and their steps, and the agent calls models and tools through its local node

## Tech stack

| Area | Choice | Notes |
| --- | --- | --- |
| Language | Go | One binary for macOS and Windows |
| Proxy | `net/http` and `httputil.ReverseProxy` | HTTP/1.1 only in version 1 |
| Membership | `hashicorp/memberlist` | SWIM-style gossip over TCP and UDP |
| Consensus | Our own Raft | No consensus library |
| Storage | `bbolt` | Raft log, term, vote and snapshots on disk |
| Node-to-node calls | gRPC with mutual TLS | Raft messages and forwarding between nodes |
| Config | YAML | Validated at load |
| Dashboard | React, TypeScript, Vite, Nextjs | Built files embedded in the binary |
| Live updates | WebSockets | Sampled events |
| Sample services | Python, Node, Java | `users`, `orders`, `payments` |
| Sample agent | Node | `trip` books a trip with the sample tools `flights` and `bookings`; a scripted `model` replaces a real one, so tests need no GPU or paid account |
| Testing | `go test -race`, k6, Toxiproxy, Porcupine | Toxiproxy covers TCP only; use a built-in fault switch for gossip |
| CI | GitHub Actions | macOS, Linux and Windows runners |

## Functional requirements

P0 is built first and P1 next. Both ship together as one finished project. F13 to F16 add agent tasks to the finished mesh and ship together after it.

| ID | Requirement | Done when | Priority |
| --- | --- | --- | --- |
| F1 | Join a node with a one-time command from the GUI | A second laptop appears in the node list | P0 |
| F2 | Detect node failure with gossip membership | A stopped node is marked dead on the other two | P0 |
| F3 | Keep the service list and rules in Raft | All nodes agree after a leader restart | P0 |
| F4 | Register services from a config file and health-check them | An unhealthy copy stops receiving traffic | P0 |
| F5 | Route calls by service name from any node | `orders` reaches `payments` on another laptop | P0 |
| F6 | Replicate idempotency records | A repeat sent to another node does not run again | P0 |
| F13 | Save the steps of an agent task and continue it on another machine | The agent’s machine is killed mid-task; another one finishes the task without repeating a finished step | P0 |
| F14 | Give each task one owner at a time | An owner that was cut off and returns can no longer start or save a step | P0 |
| F7 | Show nodes, leader, services and recent requests | The view updates without a page reload | P1 |
| F8 | Remove a node safely | The GUI blocks a removal that would break majority | P1 |
| F9 | Encrypt and authenticate traffic between nodes | A node without a valid token is rejected | P1 |
| F11 | Call developer-configured hooks when an outcome is unknown | A crashed payment is resolved through its check endpoint | P1 |
| F12 | Accept any number of services and nodes | A test with 20 services routes correctly | P1 |
| F15 | Pause a task before a risky step until a person approves it | A booking is sent only after approval in the GUI, also if the leader dies while the task waits | P1 |
| F16 | Stop a task at its limits, or when a person cancels it | An agent that loops forever is stopped at its step limit | P1 |
| F10 | Flag endpoints that behave differently across copies | A planted in-memory cart bug is reported | Stretch |

## Feature details

Numbers here are proposed defaults and can be changed in config.

### F1 Node join

- The GUI creates a single-use token that expires after 10 minutes, and shows a join command for macOS or Windows.
- The new node presents the token, receives its certificate and enters gossip.
- It joins Raft as a non-voter, catches up, then becomes a voter if fewer than the target 3 or 5 exist.
- Errors shown: expired token, unreachable address, version mismatch.

### F2 Failure detection

- Nodes are shown as alive, suspected or dead.
- A suspected node gets time to respond before it is declared dead.
- A dead node’s service copies are removed from routing.
- Gossip decides routing only. It never changes Raft membership by itself.

### F3 Raft

- Randomized election timeouts, starting at 300 to 600 ms, with heartbeats every 100 ms. Tune on home Wi-Fi.
- Term, vote and log are written to disk before a node replies.
- An entry is applied only after it is committed on a majority.
- Snapshots compact the log; a lagging node receives a snapshot.
- Membership changes one node at a time.
- Writes go to the leader; other nodes forward them.

### F4 Service registration and health checks

- Each entry has a service name, address, port and health path.
- A check runs every 2 s. Three failures remove the copy; two successes restore it.
- The tool registers running services. It does not start them.

### F5 Routing

- A service calls `http://localhost:<port>/<service>/<path>` on its local node.
- Healthy copies are chosen round-robin.
- Safe methods (`GET`, `HEAD`) are retried once on another copy. Writes are not.
- No healthy copy returns `503`; a timeout returns `504`.

### F6 Duplicate protection

- A record is identified by service, method, path and key, with a SHA-256 hash of the body.
- States: in progress, completed, unknown.
- The in-progress record is committed before the request is forwarded.
- Saved responses are limited to 1 MB and kept for 24 hours. A larger response is recorded as completed without its body.

### F7 Live view

- Shows nodes, leader, term, services, copy health and recent requests.
- Shows gossip and Raft events, sampled so the display does not slow traffic.
- Request bodies and secrets are never shown.

### F8 Node removal

- The node stops taking new requests and finishes current ones, for up to 30 s.
- Leadership moves first if the node is leader.
- Removal is blocked if the remaining voters could not form a majority.

### F9 Security

- Mutual TLS between nodes.
- The dashboard listens on localhost by default; remote access needs a login.
- Hook addresses must be registered services or listed in config.

### F10 Endpoint check (stretch)

- Sends marked test sequences to different copies and compares responses.
- Runs only against test data, since it sends real requests.

### F11 Failure hooks

- The check hook runs when an outcome is unknown, with up to 5 attempts and growing delays.
- The notify hook fires if the answer is still unsure.
- See Failure hooks below for the answers and actions.

### F12 Any number of services and nodes

- No fixed limits in code or layout; lists in the GUI are searchable and paged.
- 3 or 5 voters; all other nodes are non-voters.
- Scale is measured and published, not assumed.

### F13 Saved steps and takeover

- A client or the GUI starts a task with the name of an agent and an input. A repeat with the same `Idempotency-Key` returns the same task.
- A step is either a call to a registered service, such as a model or a tool, or a value that the agent wants to keep. Steps run one after another.
- The step is committed on a majority before the call is sent, and its result before the agent receives it.
- Each call carries an `Idempotency-Key` made from the task and the step number, so F6 protects it. A new owner uses the same key.
- After a takeover the agent runs from the start. Finished steps return their saved result at once and call nothing.
- An agent must therefore take the same steps in the same order. Anything that can differ, such as a model’s answer, the time or a random number, must come from a step. A step that differs from the saved one stops the task with an error.
- The idempotency record of a step is kept as long as its task, not only for 24 hours.
- An endpoint rule can raise the time limit of a call to up to 10 minutes, because a model can need longer than the usual 30 seconds.
- An endpoint rule can mark an endpoint as safe to repeat, such as a model without side effects. `GET` steps always count as safe. If the outcome of a step is unknown there, the mesh sends the call again instead of asking hooks or a person.
- Results are limited to 256 KB per step, also the final one, and 8 MB per task. A larger result is recorded as done without its content, and the agent is told so.
- Finished tasks are kept for 24 hours.

### F14 One owner per task

- The leader gives a task to one healthy copy of the agent, together with a turn number that grows with every new owner.
- A task gets a new owner when the owner’s node is dead, has restarted or is being removed, or when the agent’s run ends without a result.
- Every step carries the turn number. The state machine refuses a step or a result from an earlier turn.
- A call that the previous owner has already sent cannot be taken back. Its key is the same, so the new owner receives its result instead of sending it again.
- After 5 owners in a row without a newly finished step, the task fails instead of moving on. A pause for a person does not count.

### F15 Approval of risky steps

- An endpoint rule can demand approval. It applies to steps of agent tasks, not to other clients.
- The task is saved as waiting and the agent’s run ends, so nothing has to stay running. After the decision the task gets an owner again.
- The GUI shows the exact request to the person who decides. A task’s input and final result can be opened too. These are the only exceptions to the rule in F7 that bodies are never shown.
- An approval is valid for one step and one exact request, and is used once.
- A refusal is returned to the agent as the result of the step, so it can choose another way. Without a decision within 24 hours the step counts as refused.
- If a dashboard password is set, decisions need a login on localhost too. Without a password, any program on that machine could approve its own request; the GUI says so. A rule change that weakens an approval needs the same login. A program that can edit `mesh.yaml` can still change rules, so this guards against mistakes, not against malware.

### F16 Limits and cancelling

- Defaults per task: 50 steps, 1 hour of running time, and no token limit. An agent’s entry in the config can change them, and a start request can only lower them. If the copies of an agent have different limits, the lowest apply.
- Limits are fixed when the task starts and count across all its owners. A saved step that is returned again does not count twice.
- Time spent waiting for a person does not count.
- Tokens are counted from the `usage` field that OpenAI-compatible model servers return. The count is known only after an answer, so the last call can exceed the limit.
- At a limit no further step starts. A call that is already running finishes, and its result is saved.
- A person can cancel a task in the GUI, with the same effect.
- The GUI shows each task with its owner, steps, limits used and the reason it stopped.

## Guarantees and failure behavior

The node records a protected request as **in progress** on a majority of nodes before forwarding it. The record then decides what a repeat receives.

| Situation | What the tool does |
| --- | --- |
| Repeat of a completed request | Returns the saved response |
| Repeat while the first is still running | Returns `409 Conflict` |
| Same key with a different request body | Rejects it with `422` |
| Node or service fails before the result is saved | Marks the outcome **unknown** and runs the check hook, if configured |
| One of three nodes is down | Continues with the remaining two |
| Two of three nodes are down or cut off | Refuses protected requests and config changes |
| Request has no key | Forwards it normally; writes are not retried |

The tool does **not** promise exactly-once execution. A service can act, such as charging a card, and crash before replying.

### Agent tasks

| Situation | What the tool does |
| --- | --- |
| The agent or its node dies between two steps | Gives the task to another copy, which continues after the last finished step |
| The agent dies while its call is running | The new owner asks for the same step; it waits for the first call and receives its result |
| The node that sent the call dies, so the outcome is unknown | Repeats the call if the endpoint is marked as safe to repeat. Otherwise runs the check hook; if that does not settle it, the task waits for a person |
| The previous owner returns | Refuses its steps; its turn is over |
| No other healthy copy of the agent exists | The task waits until there is one |
| The leader dies | A new leader takes over the assignment; running agents continue |
| Two of three nodes are down or cut off | No step starts and no task moves; tasks continue when the majority is back |

Only calls made as steps are protected. An agent that calls a tool directly bypasses all of this.

### Failure hooks

A developer can point an endpoint rule at hooks. The service’s code stays unchanged if it already has a suitable endpoint; otherwise it needs a small one.

```yaml
POST /payments:
  idempotency_key: required
  on_unknown:
    check: GET /payments/status?key={key}
    notify: POST /alerts/payment-unknown
```

| Check hook answers | What the tool does |
| --- | --- |
| Completed | Saves the result and returns it to repeats |
| Not done, and can no longer complete | Allows one retry with the same key |
| Unsure, or the hook fails | Keeps the outcome unknown and calls the notify hook |

The check can only answer if the service or payment provider records the key. A refund or undo endpoint is run by a person, not automatically.

### Agent entry and rules

```yaml
services:
  - name: trip
    port: 9401
    agent:
      max_steps: 30
      max_tokens: 20000
rules:
  POST /bookings:
    idempotency_key: required
    approval: required
    on_unknown:
      check: GET /bookings/status?key={key}
  POST /model/*:
    timeout: 5m
    repeatable: true
```

## Metrics and testing

Targets are starting guesses. Revise them after the first benchmark.

| Metric | Target | How to measure |
| --- | --- | --- |
| Recovery after one node fails | Under 5 s | k6 load while stopping a node |
| Duplicate executions of keyed requests | 0 in 100 fault runs | Count side effects in a test service |
| Added p99 latency, unprotected request | Under 10 ms | Compare with a direct call |
| Added p99 latency, protected request | Report it | Compare with protection off |
| Throughput and latency | Report it | Compare with Nginx on the same laptops |
| CPU and memory per node | Report it | Sample during load tests |
| Services and nodes handled | Report it | Add services and nodes until latency or memory degrades |
| Takeover after an agent’s machine dies | Under 10 s | Kill it between two steps; time until the next step starts |
| Repeated side effects of agent steps | 0 in 100 fault runs | Count bookings in a test tool |
| Added p99 latency per step | Report it | Compare with a protected request |

**Fault tests:** stop a node, stop the leader, partition the network, add delay with Toxiproxy, and crash a service mid-request. Record each operation and check the idempotency history with Porcupine.

**Fault tests for agent tasks:** kill the agent, its node and the leader at every point of a step, and cut off an owner that keeps running. Every task must finish or wait for a person, with each finished step executed once.

## Milestones

This is a proposed pace for full-time work from December 28. The milestones are internal checkpoints; the project is released once, complete.

| Milestone | Target | Exit test |
| --- | --- | --- |
| M1: one proxy, two services | January 3, 2027 | `orders` calls `payments` through the proxy |
| M2: three nodes with gossip and Raft | February 7, 2027 | Leader stops and another takes over |
| M3: replicated duplicate protection | February 21, 2027 | A repeat on another node does not run again |
| M4: fault tests and benchmarks | March 7, 2027 | Results table filled with measured numbers |
| M5: live view, README and demo video | March 21, 2027 | A 2-minute video shows a laptop failing |
| M6: saved steps and takeover | After M5 | A trip is booked once although its agent’s machine is killed |
| M7: approval, limits and task view | After M6 | A booking waits for approval in the GUI, and a looping agent is stopped |

### Week-by-week timeline

| Week | Dates | Work | Milestone |
| --- | --- | --- | --- |
| 1 | Dec 28 – Jan 3 | Repo, CI, interfaces, proxy, two sample services | M1 |
| 2 | Jan 4 – 10 | Gossip membership, node identity, fault switch |  |
| 3 | Jan 11 – 17 | Raft leader election |  |
| 4 | Jan 18 – 24 | Raft log replication |  |
| 5 | Jan 25 – 31 | Raft persistence and recovery |  |
| 6 | Feb 1 – 7 | Service list in Raft, health checks, routing across nodes | M2 |
| 7 | Feb 8 – 14 | Duplicate protection |  |
| 8 | Feb 15 – 21 | Failure hooks, mutual TLS | M3 |
| 9 | Feb 22 – 28 | Snapshots, membership changes, join and remove |  |
| 10 | Mar 1 – 7 | Fault tests, Porcupine, benchmarks, 20-service test | M4 |
| 11 | Mar 8 – 14 | Dashboard and live view |  |
| 12 | Mar 15 – 21 | Fixes, README, demo video | M5 |

## Implementation with subagents

Coding subagents build separate packages in parallel. The owner sets the design, reviews every merge and must be able to explain all of it.

| Subagent | Owns | Depends on | Done when |
| --- | --- | --- | --- |
| Proxy | Routing, health checks, sample services | Interfaces | F4 and F5 tests pass |
| Membership | Gossip, node identity, join, TLS | Interfaces | F1, F2 and F9 tests pass |
| Raft | Election, replication, storage, snapshots, membership | Interfaces | Fault tests pass repeatedly |
| Idempotency | Records, states, failure hooks | Raft, Proxy | F6 and F11 tests pass |
| Dashboard | GUI and live events | Control API | F7 and F8 work in a browser |
| Test | Fault injection, Porcupine, benchmarks | Interfaces | Results reproduce from one command |
| Tasks | Task state, steps, ownership, limits | Raft, Idempotency | F13, F14 and F16 tests pass |
| Agent samples | Agent helper for Node, `trip`, its tools and the scripted model | Task API | The trip demo runs from one command |
| Task view | Task list, steps, approval and cancelling in the GUI | Control API | F15 and F16 work in a browser |
| Reviewer | Reviews changes; writes none of them | Each change | Findings are fixed or recorded |

**Working rules**

- Agree the interfaces and control API before parallel work starts.
- Each subagent works on its own branch or worktree and edits only its own packages.
- One subagent owns Raft, so its design stays consistent.
- The test subagent writes tests from this PRD, not from the implementation.
- Merge only with passing CI and owner review.

## Risks and open questions

| Risk | Response |
| --- | --- |
| Scope grows toward a full service mesh | Hold the non-goals until M4 passes |
| Raft takes too long | Build election and replication first, snapshots and membership changes after; test each with injected faults |
| Home Wi-Fi makes results noisy | Repeat runs; also benchmark on one machine |
| Laptops run different operating systems | Build for macOS and Windows; run services in Docker |
| Agents do not repeat the same steps | Compare each step with the saved one and stop with a clear error |
| Large model answers fill the Raft log | Limit results per step and per task, and measure memory with many tasks |

**Open questions**

- [ ] Choose the final name. Project Mesh is a placeholder.
