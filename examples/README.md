# Example services

Small HTTP services and an agent in Node.js 20 or newer, to try the mesh with. They have no packages to install, and each folder stands alone. A service registers itself with the mesh node on the same machine when it starts, and leaves when it is stopped with Ctrl-C.

| Service | Port | What it shows |
| --- | --- | --- |
| `hello` | 9101 | Requests are spread over the copies, and move on if one dies |
| `notes` | 9201 | Notes are kept in memory, a planted bug that the endpoint check finds |
| `pay` | 9301 | A repeated payment is not charged twice, even if the reply was lost |
| `trip` | 9401 | An agent that books a flight, and goes on elsewhere if its machine dies |
| `flights`, `bookings` | 9501, 9601 | Its tools. A person must approve each booking |
| `model` | 9701 | A scripted stand-in for a language model, so that no real one is needed |
| `assistant` | 9851 | An agent for any goal, with any services as its tools |
| `loop` | 9801 | An agent that never ends, until the mesh stops it |

## Start

If you downloaded the macOS package, open Terminal in its folder and allow the program once. macOS blocks it otherwise, because it is not signed by a registered developer:

```sh
xattr -dr com.apple.quarantine .
```

Create the cluster once, then run the node. If more machines will join, use this machine's address in your network instead of `127.0.0.1`:

```sh
./mesh init --name my-mac --advertise 127.0.0.1
./mesh run
```

Or run `./mesh` alone: it asks for the same details and shows the cluster in the terminal.

Open <http://localhost:8081> for the dashboard. Start each service in a Terminal tab of its own, before or after the node:

```sh
node hello/server.js
node notes/server.js
node pay/server.js
```

Always start `server.js`. The files `join.js` and `agent.js` are parts of it and only say so if you start them.

## Try

**Load balancing.** Run `node hello/server.js` in one more tab. It takes the next free port. Then repeat this, and see `copy` change; stop one copy, and it goes on with the other:

```sh
curl http://localhost:8080/hello/
```

**A repeat is not charged twice.** Run this twice. The second answer is the saved one, with the header `Mesh-Idempotent-Replay: true`:

```sh
curl -i -X POST http://localhost:8080/pay/ -H 'Idempotency-Key: order-1' -d '{"amount":1250}'
```

**The reply is lost after the charge.** The first answer is `outcome_unknown`. The mesh then asks `pay` what happened, which takes some seconds. Run it again after 10 seconds to get the original charge:

```sh
curl -i -X POST 'http://localhost:8080/pay/?lose=reply' -H 'Idempotency-Key: order-2' -d '{"amount":900}'
```

There are still only two charges:

```sh
curl http://localhost:8080/pay/
```

Run a single copy of `pay`: each copy knows only its own charges.

**Find the bug in `notes`.** Start a second copy of `notes`, then open **Protection**, **Endpoint check** in the dashboard and check `notes` with `POST /` and `{"text":"milk"}`, followed by `GET /`.

## Run an agent

An agent is a program that works on a task in steps: it asks a model what to do, and calls tools. The mesh saves every step, so another copy of the agent can go on where the first one stopped.

Start these in four more tabs:

```sh
node flights/server.js
node bookings/server.js
node model/server.js
node trip/server.js
```

Start a task:

```sh
curl http://localhost:8080/_mesh/tasks -H 'Content-Type: application/json' -d '{"agent":"trip","input":{"from":"Berlin","to":"Lisbon","passenger":"Ada"}}'
```

The tab of `trip` shows each step. At the booking the task waits for you:

1. Open the tasks in the dashboard at <http://localhost:8081>, and the task that waits.
2. Read the exact request, then approve or refuse it.

`trip` then runs again from the start. The steps marked `(replayed)` come from the mesh and call nothing. See the result in the dashboard, or with the task's `id` from the first answer:

```sh
curl http://localhost:8080/_mesh/tasks/ID
curl http://localhost:8080/bookings/
```

If you refuse, the agent hears about it and ends without a booking. To make a repeated start return the same task, add `-H 'Idempotency-Key: my-trip-1'`.

**An agent that never ends.** Start `node loop/server.js` in a tab (it needs `model`), and a task. It fails with `step limit` after 10 steps:

```sh
curl http://localhost:8080/_mesh/tasks -H 'Content-Type: application/json' -d '{"agent":"loop","input":{}}'
```

## Give an agent any goal

`assistant` has no topic of its own. The task brings the goal and the tools, and a tool can be any service of the mesh. Start `node assistant/server.js` in a tab. It needs `model`, `hello` and `notes` here:

```sh
curl -X PUT http://localhost:8081/api/v1/rules -H 'Content-Type: application/json' -d '{"method":"POST","path":"/notes","idempotency_key":"optional","approval":"required"}'
curl http://localhost:8080/_mesh/tasks -H 'Content-Type: application/json' -d '{"agent":"assistant","input":{"goal":"Greet the team","tools":[
  {"name":"greet","description":"Greets someone.","call":"GET /hello/","input":{"name":"Whom to greet"}},
  {"name":"save_note","description":"Saves a note.","call":"POST /notes/","input":{"text":"The note"}}]}}'
```

The first command makes the note wait for your approval. `call` is the method and the path of a service, and `input` names the arguments: a query for `GET`, a JSON body otherwise. The scripted model only uses each tool once, so connect a [real model](#use-a-real-model) for real goals.

## Kill the machine that runs the agent

One command shows it all: it starts three nodes, approves the booking, kills the node of the agent right after it, and checks that there is exactly one booking. It uses its own ports and cleans up:

```sh
./agent-demo.sh             # in the macOS package
scripts/agent-demo.sh       # in the source code
```

By hand, with three nodes on one Mac, go on from the steps above. Your first node keeps running with `flights`, `bookings` and `model`. Stop `trip` with Ctrl-C.

1. Start a second node in a new tab, in the same folder:

   ```sh
   cat > node2.yaml <<'YAML'
   node: {name: mac-2, data_dir: ./data2, advertise: 127.0.0.1}
   listen: {proxy: "127.0.0.1:8082", control: "127.0.0.1:8092", peer: "127.0.0.1:7452", gossip: "127.0.0.1:7952"}
   YAML
   TOKEN=$(curl -s -X POST http://localhost:8081/api/v1/join-tokens -H 'Content-Type: application/json' -d '{}' | sed 's/.*"token":"\([^"]*\)".*/\1/')
   ./mesh join --server 127.0.0.1:7443 --token "$TOKEN" --config node2.yaml
   ```

2. Start a third node in one more tab:

   ```sh
   cat > node3.yaml <<'YAML'
   node: {name: mac-3, data_dir: ./data3, advertise: 127.0.0.1}
   listen: {proxy: "127.0.0.1:8083", control: "127.0.0.1:8093", peer: "127.0.0.1:7453", gossip: "127.0.0.1:7953"}
   YAML
   TOKEN=$(curl -s -X POST http://localhost:8081/api/v1/join-tokens -H 'Content-Type: application/json' -d '{}' | sed 's/.*"token":"\([^"]*\)".*/\1/')
   ./mesh join --server 127.0.0.1:7443 --token "$TOKEN" --config node3.yaml
   ```

3. Start a copy of `trip` on each of the two, in two tabs. The longer pause leaves you time:

   ```sh
   STEP_DELAY_MS=8000 MESH_CONTROL=http://127.0.0.1:8092 node trip/server.js
   ```

   ```sh
   STEP_DELAY_MS=8000 MESH_CONTROL=http://127.0.0.1:8093 node trip/server.js
   ```

4. Start a task with the first `curl` command above. One of the two `trip` tabs shows its steps.
5. When it shows `step 3`, kill the node of that copy, from any other tab. For the first `trip` tab that is node 2:

   ```sh
   pkill -9 -f 'config node2.yaml'
   ```

   For the second it is node 3:

   ```sh
   pkill -9 -f 'config node3.yaml'
   ```

6. Within about 10 seconds the other `trip` tab shows steps 1 to 3 as `(replayed)` and goes on with step 4. Approve the booking in the dashboard. There is one booking:

   ```sh
   curl http://localhost:8080/bookings/
   ```

To bring the node back, run `./mesh run --config node2.yaml`. To end the demo for good, remove both nodes in the dashboard while they run, stop them, and delete `node2.yaml`, `node3.yaml`, `data2` and `data3`.

## Stress test two machines

`stress.mjs` is one file that starts its own services, sends load, has you turn off the Wi-Fi of one machine, and checks that nothing was lost or done twice. Both machines must be in the same mesh, with a running node. On the other machine:

```sh
node stress.mjs
```

On the machine that leads the test, in the folder that holds `mesh`:

```sh
node stress.mjs start
```

With only two nodes it starts a third one on the leading machine, so that the other one can fail. Ctrl-C on both machines removes everything it added. The result is saved as `stress-report.txt`.

### The long version

`stress-long.mjs` takes about 15 minutes and is harder. It starts a second mesh with three nodes on each machine, next to yours, and crashes those again and again, the leader included. It also has you cut the Wi-Fi three times: twice on the other machine, and once on the leading one, after most votes have moved away from it. Your own nodes only connect the two halves of the test. Several nodes on one Mac lose each other when its Wi-Fi is off, because the Mac then has no address. So they help when another machine fails, not when their own loses the network. On the other machine, and then on the one that leads:

```sh
node stress-long.mjs
```

```sh
node stress-long.mjs start
```

With `start --last-cut` it runs only the last of these cuts, in about 3 minutes. The result is saved as `stress-long-report.txt`. The nodes use the ports 18001 to 18033, or others with `STRESS_PORTS=19000`.

## Use a real model

`trip` and `assistant` work with every server that has the OpenAI-compatible `POST /v1/chat/completions` and supports tools. This has not been tested with a real model yet. With [Ollama](https://ollama.com), for example:

```sh
ollama pull qwen3
curl http://localhost:8081/api/v1/services -H 'Content-Type: application/json' -d '{"service":"ollama","port":11434,"health_path":"/api/version"}'
curl -X PUT http://localhost:8081/api/v1/rules -H 'Content-Type: application/json' -d '{"method":"POST","path":"/ollama/*","idempotency_key":"optional","timeout_ms":300000,"repeatable":true}'
MODEL_SERVICE=ollama MODEL_NAME=qwen3 node trip/server.js
```

The rule gives the model 5 minutes for an answer, and lets the mesh ask again if an answer was lost. Every copy of the agent needs the same variables, as another model name is another step. `MODEL_PATH` changes the path, `/v1/chat/completions` by default.

## Write your own agent

Copy `trip/agent.js` and `trip/join.js` next to your own `server.js`:

```js
import { RefusedError, runAgent } from './agent.js';

await runAgent('my-agent', 9901, async (task) => {
  const now = await task.value('now', () => new Date().toISOString());
  const res = await task.call('hello', 'GET', '/?name=Ada');
  return { now, status: res.status, answer: res.body };
});
```

- The function runs again from the start after a takeover or an approval, so it must take the same steps in the same order. Take the time, random numbers and everything else that can differ from `task.value` or `task.call`.
- Reach other services only through `task.call`. The mesh does not know about other requests, and a new run repeats them.
- A tool can be stopped and started again meanwhile: a step waits up to 60 seconds for a service that is not registered.
- A status such as `500` is a result. A refused step throws `RefusedError`, which you can catch. Any other error that leaves the function fails the task for good.
- The mesh repeats a lost `GET` by itself. For any other call, give the tool a rule: with `repeatable` if a repeat does no harm, as `model` does, or else with a check hook, as `bookings` does. Otherwise a person has to settle a call whose outcome was lost.

## Settings

`PORT` sets a fixed port. `MESH_CONTROL` is the address of the node's control API, `http://127.0.0.1:8081` by default. A node whose dashboard needs a password refuses the registration; list the services in its `mesh.yaml` instead.

`STEP_DELAY_MS` is the pause of `trip` and `assistant` (2000) and `loop` (500) after each new call. `bookings` keeps its data in `bookings/bookings.jsonl`, or in the file that `BOOKINGS_FILE` names; delete the file to start over. All copies of `bookings` must use the same file, so run them on one machine.
