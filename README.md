# Project Mesh

A small service mesh that runs on a few ordinary machines, without Kubernetes. Services in any language call each other through a local node. The mesh finds a healthy copy, keeps working when a machine dies, and stops retries that carry an `Idempotency-Key` from running twice. It also runs AI agents whose work survives a crash: when the machine of an agent dies, another one continues after the last finished step.

It is one Go binary for macOS, Windows and Linux, with its own Raft implementation and a dashboard built in. It is a learning project, not production software.

```text
            client or service
                   │  http://localhost:8080/payments/charge
        ┌──────────▼─────────┐        ┌────────────────────┐
        │ node A             │  mTLS  │ node B             │
        │ proxy · dashboard  ◄────────► proxy · dashboard  │
        │ Raft · gossip      │        │ Raft · gossip      │
        └──────────┬─────────┘        └──────────┬─────────┘
              users, orders                   payments
```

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

- **Takeover:** when the agent or its machine dies, another copy gets the finished steps back and goes on. A finished booking is not made again.
- **Approval:** a rule with `approval: required` holds a step until a person allows it on the Tasks page of the dashboard.
- **Limits:** a task stops at its limit of steps, tokens or running time, or when you cancel it.

```sh
scripts/agent-demo.sh
```

This starts three nodes, lets an agent book a trip, kills its machine and shows that there is exactly one booking. It needs Node.js 20 and Go, but no account with an AI provider: the model is a script. [examples/README.md](examples/README.md) shows how to do it by hand and with a real model, and [AGENT_TASKS.md](docs/AGENT_TASKS.md) describes the interface.

## Configure it

```yaml
node:
  name: laptop-a
  advertise: 192.168.1.10
services:
  - name: payments
    port: 9003
    health_path: /health
rules:
  POST /payments:
    idempotency_key: required
    on_unknown:
      check: GET /payments/status?key={key}
      notify: POST /alerts/payment-unknown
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

It does **not** promise exactly-once execution. A service can charge a card and crash before it answers. The mesh then does not guess: it asks your check hook, and allows a retry only if the hook says that the first attempt did not happen and no longer can.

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

Expect higher latency on a home network. [docs/RESULTS.md](docs/RESULTS.md) holds the measurements, including the comparison with Nginx.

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
