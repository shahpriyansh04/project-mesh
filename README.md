# Project Mesh

Run your apps and AI agents as one system, on the machines you already have. Project Mesh is a small service mesh without Kubernetes: one Go program for macOS, Windows and Linux, with its own Raft implementation and a dashboard built in.

`Go` `Raft` `gRPC` `Protobuf` `Mutual TLS` `bbolt` `memberlist` `WebSocket` `React` `TypeScript` `Vite` `Bubble Tea` `Toxiproxy` `Porcupine`

It is a learning project, not production software.

[![An AI agent works on machine B, the machine dies, and machine C continues after the last finished step](docs/media/agent-takeover.webp)](docs/media/project-mesh.mp4)

**[Watch the video](docs/media/project-mesh.mp4)** (under 3 minutes, no sound): the idea in 3D, then a live recording in which machines are killed.

[Why](#why) · [What it does](#what-it-does) · [How it works](#how-it-works) · [Tech stack](#tech-stack-and-why) · [Try it](#try-it-on-one-machine) · [AI agents](#run-ai-agents) · [Results](#results) · [What I learnt](#what-i-learnt) · [Limits](#limits)

## Why

Running a few services on more than one machine raises questions that are easy to get wrong. Where is each service? What happens when a machine dies? Did the request that I am about to repeat already run?

AI agents make this worse. A task takes minutes and many calls. A crash in the middle loses the work, and starting over can do the same thing twice.

The usual answers need a cluster platform, a workflow engine and a database. I wanted to see how much of that fits into one program that runs on ordinary laptops, and to build the hard parts myself, consensus included, instead of only reading about them.

## What it does

| | |
| --- | --- |
| **Connects** | Every service is behind one local address. The mesh finds a healthy copy on any machine and spreads the load |
| **Survives** | With three machines, any one can die, the leader included. Traffic moves away within seconds |
| **Runs once** | A repeated request with an `Idempotency-Key` gets the saved answer. If an answer is lost, the mesh asks the service what happened and does not guess |
| **Continues agents** | Every finished step of an agent is saved on most machines, so another one goes on with the next step |
| **Asks first** | Steps that you name wait for a person. Steps, tokens and running time have limits, and a task can be cancelled |
| **Secures** | Traffic between machines is encrypted, each has its own certificate, and a token to join works once |
| **Shows** | Live map, requests, tasks, rules and events in the browser, and a live view in the terminal |
| **Checks** | A test finds services whose copies give different answers |

It works with any service that speaks HTTP/1.1, in any language and without changes to its code. An agent can have any goal, and any of your services can be its tools.

## How it works

![Three machines run the same program. A request enters at one gateway and goes to a service on another machine. An agent sends its steps through its gateway, which calls the tool and saves the finished step in a record that all machines share](docs/architecture/architecture.svg)

- **Gateway:** the local address that apps call. It picks a healthy copy, here or on another machine.
- **Shared record:** services, rules, saved answers and agent steps. An entry counts once most machines have it. This is Raft.
- **Gossip:** the machines keep asking each other whether they are alive.

There is also a [3D model](docs/architecture/index.html) that plays four scenarios. GitHub shows only its source: clone the repository and open the file in a browser. [ARCHITECTURE.md](docs/ARCHITECTURE.md) has the details.

## Tech stack and why

| Technology | What it does here | Why |
| --- | --- | --- |
| **Go** | The whole program | It builds one file for macOS, Windows and Linux with nothing to install, and goroutines suit a program that waits on many connections at once |
| **Raft, written here** | Keeps the shared record the same on every machine | Consensus is the part I most wanted to understand, so there is no library |
| **bbolt** | Raft log, term, vote and snapshots on disk | An embedded store: no database to install, and a write is safe on disk before a node answers |
| **memberlist** | Notices machines that join, leave or die | Gossip is a solved problem and wasn't the part to learn, so a proven library does it |
| **gRPC with mutual TLS** | Calls between machines | Typed messages, one connection for many calls, and both sides prove who they are |
| **`net/http`** | The gateway | It uses `http.Transport` directly instead of the ready-made reverse proxy, because duplicate protection must know whether anything was sent |
| **React, TypeScript, Vite** | Dashboard | It becomes static files inside the Go program. Next.js would need a server of its own |
| **Bubble Tea** | Live view in the terminal | A machine without a screen can be watched over SSH |
| **Porcupine, Toxiproxy** | Fault tests | Toxiproxy breaks the network. Porcupine checks the recorded history for a repeat that no test had predicted |

## Try it on one machine

You need Go, Python 3, Node.js 22 and Java 21, on macOS or Linux.

```sh
make demo
```

This starts three nodes and the [sample services](services/README.md), and prints a request to send and a node to kill. The dashboards are on ports 8181 to 8183.

On a Mac without Go, use the package that `make macos` builds. It holds the program and the [example services](examples/README.md) for Node.js, which register themselves.

## Run it on three laptops

1. Build the binaries with `make release`, or `go build ./cmd/mesh` on each machine.

2. On the first machine, create the cluster and start it:

   ```sh
   ./mesh
   ```

   It asks for a name and an address, then shows the cluster live in the terminal. The dashboard is at <http://localhost:8081>.

3. Press `a` there, or choose **Add a machine** in the dashboard, and run the command it shows on the next machine. A token works once and expires after 10 minutes. On Windows:

   ```powershell
   .\mesh.exe join --server 192.168.1.10:7443 --token TOKEN --name laptop-b --advertise 192.168.1.11
   ```

   Without `--name` and `--advertise`, it asks for them. Later, start that node with `mesh` or `mesh run`.

4. Start your services as usual and list them in that machine's `mesh.yaml`, or add them in the dashboard. Edits to the file are picked up while the node runs.

The machines must reach each other on port 7443 (TCP) and 7946 (TCP and UDP). Allow the binary in the macOS or Windows firewall.

## Use it

Call `http://localhost:8080/<service>/<path>` on any node.

- `GET` and `HEAD` are tried once more on another copy if the first one fails. Other methods are sent once.
- A request with an `Idempotency-Key` is recorded on a majority of nodes before it is sent. A repeat, on any node, gets the saved response and the header `Mesh-Idempotent-Replay: true`.
- Errors made by the mesh carry the header `Mesh-Error`.

## Use the terminal

| Command | Does |
| --- | --- |
| `mesh` | Sets the machine up if needed, starts its node and shows the live view. If the node already runs, it only shows the view |
| `mesh watch` | Shows the live view of a node that runs |
| `mesh status` | Prints health, machines and services once |
| `mesh run` | Runs the node and logs to the terminal, for services and scripts |

A node that `mesh` starts stops when you quit, and logs to `mesh.log` in its data directory. `mesh help` lists all commands. Questions appear only in a terminal, so scripts pass flags as before.

## Run AI agents

An agent is a service that you write, for example in Node.js. It calls models and tools as numbered steps through its node, and the mesh saves each step on a majority of nodes.

- **Takeover:** when the agent or its machine dies, another copy gets the finished steps back and goes on. Finished steps do not run again.
- **Approval:** a rule with `approval: required` holds a step until a person allows it on the Tasks page of the dashboard.
- **Limits:** a task stops at its limit of steps, tokens or running time, or when you cancel it.

An agent is a function whose calls go through the mesh. This is a whole one in Node.js:

```js
import { runAgent } from './agent.js';

await runAgent('my-agent', 9901, async (task) => {
  const found = await task.call('search', 'GET', '/?q=release');
  const saved = await task.call('documents', 'POST', '/', { text: found.body });
  return { status: saved.status };
});
```

The [`assistant`](examples/assistant/server.js) example needs no code at all: a task brings the goal and the list of services to use as tools, and a model decides what to do next.

```json
{
  "agent": "assistant",
  "input": {
    "goal": "Compare our options and save a summary",
    "tools": [
      { "name": "search", "description": "Finds information", "call": "GET /search/", "input": { "q": "What to find" } },
      { "name": "save", "description": "Saves a text", "call": "POST /documents/", "input": { "text": "The text" } }
    ]
  }
}
```

To see a takeover, run `scripts/agent-demo.sh`. It starts three nodes and an agent, kills the machine of the agent and shows that nothing ran twice. It needs Node.js 20 and Go, but no account with an AI provider: the model is a script. [examples/README.md](examples/README.md) shows how to do it by hand and how to connect a real model, and [AGENT_TASKS.md](docs/AGENT_TASKS.md) describes the interface for other languages.

## Configure it

```yaml
node:
  name: laptop-a
  advertise: 192.168.1.10
services:
  - name: reports
    port: 9003
    health_path: /health
rules:
  POST /reports:
    idempotency_key: required
    approval: required # agents must ask a person first
    on_unknown:
      check: GET /reports/status?key={key}
      notify: POST /alerts/report-unknown
```

Everything else has a default, see [`internal/config/config.go`](internal/config/config.go). `mesh check-config` validates a file. The dashboard writes services and rules back into it.

The dashboard and the proxy listen on localhost. To open the dashboard to other machines, set `listen.control` and a password hash from `mesh hash-password`. It is served over plain HTTP, so do this only on a network you trust.

## What it guarantees

| Situation | Result |
| --- | --- |
| Repeat of a completed request | The saved response |
| Repeat while the first is running | `409` |
| Same key, different body | `422` |
| The node or service fails before the result is saved | Outcome *unknown*; the check hook decides, and until then a repeat gets `409` |
| One of three nodes is down | Everything continues |
| Two of three nodes are down | Protected requests and changes are refused; other requests still reach healthy copies |

It does **not** promise exactly-once execution. A service can do the work and crash before it answers. The mesh then does not guess: it asks your check hook, and allows a retry only if the hook says that the first attempt did not happen and no longer can.

## Results

Measured with three nodes on one 4-core Linux machine, with no real network between them:

| | Target | Measured |
|---|---|---|
| Recovery after the leader is killed | under 5 s | 1.5 s at worst; unprotected GETs did not fail at all |
| Duplicate executions in 100 randomized fault runs | 0 | 0 in 14,984 executions |
| Repeated side effects in 100 fault runs with agent tasks | 0 | 0 in 800 tasks with 5,426 finished steps |
| Takeover after the machine of an agent is killed | under 10 s | 7.5 s at worst |
| Added p99 latency, unprotected | under 10 ms | 0.4 ms on the same node, 1.0 ms through another |
| Added p99 latency, protected | report it | 3.8 ms (median of 3 rounds) |
| Added p99 latency per agent step | report it | 3.3 ms over a protected request |

### Two hundred nodes

The largest cluster that took the full stress test had 200 nodes. In the middle of the load, 20 of them were killed at once, the leader and 19 that do not vote, and started again later:

| | Result |
|---|---|
| Reads answered while the nodes were down and came back | 3,367 of 3,367 |
| New leader | after 4.0 s |
| Jobs that must run once, each requested three times | 1,274, none lost and none run twice |
| Agents that finished | 100 of 100 |
| Nodes that rejoined by themselves | 20 of 20 |

All 200 nodes shared one 4-core Linux machine with 16 GB of memory, with slower Raft, gossip and health timings than the defaults, which are made for a few laptops.

### Cutting off a machine

On two hosts with separate network stacks, the [stress test](examples/README.md) cut the connection of one while everything ran. None of 2,416 jobs was lost or ran twice, all 18 agents finished, all 1,884 reads were answered, and the machine that was alone refused protected jobs instead of risking a duplicate. The same test also passed on two MacBook Airs over home Wi-Fi: none of 1,147 jobs was lost or ran twice, and all 24 agents finished. You can run it on two machines of your own.

Expect higher latency on a home network. [docs/RESULTS.md](docs/RESULTS.md) holds the measurements, including the comparison with Nginx.

## What I learnt

- **"It failed" and "I don't know" are different answers.** If a connection breaks after the first byte was sent, nobody knows whether the work was done. Most of the duplicate protection follows from treating *unknown* as a state of its own.
- **Exactly once is a promise the network cannot keep.** What works is an agreement: the mesh remembers keys and answers, and the service can say what happened.
- **Alive and agreed are two problems.** Gossip notices a dead machine quickly but can be wrong. Raft is never allowed to be wrong, so it needs a majority. Each decision has to use the right one.
- **A dead machine may only be slow.** When an agent moves, the old copy may still be running. Every takeover gets a higher turn number, and steps from an older turn are refused.
- **Saved steps need repeatable code.** Another machine can only continue an agent if the agent takes the same steps again. Time, random numbers and model answers have to be saved steps too.
- **A restart is a failure as well.** A node that had just started answered "unknown service", because it had not loaded the shared state yet. Now it says that it is not ready.
- **Safety rules are attacked at the edges.** An approval for `GET` could be avoided with `HEAD`, and the path that was approved could differ from the path that was sent. A person must approve exactly the bytes that leave.
- **Random failures find what planned tests miss.** Killing nodes and cutting connections at random, then checking the whole history, gave me more confidence than any single test.
- **Safety has a price, so measure it.** Asking a majority before each protected request costs a few milliseconds. That is why it is a choice per request.

## Limits

- HTTP/1.1 only, without WebSockets, trailers or gRPC towards services.
- The mesh registers running services. It does not start them, and it does not replicate their data.
- Requests are buffered to be hashed if they carry a key (10 MB at most). Saved responses are limited to 1 MB each and 256 MB in total, and kept for 24 hours.
- Every member holds the cluster's CA key, so that any of them can admit a node. Treat each data directory as a secret, and create a new cluster if a machine is stolen: removing a node does not take the key away from it.
- Gossip keys and certificates are not rotated.
- An agent must take the same steps in the same order when it runs again. A tool must accept an `Idempotency-Key` or offer a check, or a lost answer waits for a person.
- Approval guards against mistakes, not against malware: a program that can edit `mesh.yaml` can change the rules.
- Upgrade all nodes before you start the first agent task.

## Development

| Command | Does |
| --- | --- |
| `make check` | Lint and race tests |
| `make e2e` | End-to-end tests with real processes, one or more per requirement |
| `make fault` | 200 randomized fault runs: 100 with keyed requests, checked with Porcupine, and 100 with agent tasks |
| `make bench` | Measures and writes `docs/RESULTS.md` (needs k6 and Nginx) |
| `make web` | Rebuilds the dashboard |

Read [ARCHITECTURE.md](docs/ARCHITECTURE.md) for how the parts fit, [CONTROL_API.md](docs/CONTROL_API.md) for the API, [STANDARDS.md](docs/STANDARDS.md) for the code rules, and `go doc ./internal/raft` for the Raft design.
