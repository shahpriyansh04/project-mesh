# Example services

Three small HTTP services in Node.js 20 or newer, to try the mesh with. They have no packages to install, and each folder stands alone. A service registers itself with the mesh node on the same machine when it starts, and leaves when it is stopped with Ctrl-C.

| Service | Port | What it shows |
| --- | --- | --- |
| `hello` | 9101 | Requests are spread over the copies, and move on if one dies |
| `notes` | 9201 | Notes are kept in memory, a planted bug that the endpoint check finds |
| `pay` | 9301 | A repeated payment is not charged twice, even if the reply was lost |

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

## Settings

`PORT` sets a fixed port. `MESH_CONTROL` is the address of the node's control API, `http://127.0.0.1:8081` by default. A node whose dashboard needs a password refuses the registration; list the services in its `mesh.yaml` instead.
