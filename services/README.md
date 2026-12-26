# Sample services

Four small services without dependencies, to try the mesh with. Each has `GET /health`, finishes running requests when it is stopped, and logs one JSON line per request to stderr.

| Service | Language | Port | Endpoints |
| --- | --- | --- | --- |
| `users` | Python 3.10+ | 9001 | `GET /`, `GET /{id}`, `POST /` `{"name"}`, `POST /cart/items` `{"sku","quantity"}`, `GET /cart` |
| `orders` | Node.js 22+ | 9002 | `POST /` `{"user_id","amount"}`, `GET /`, `GET /{id}` |
| `payments` | Java 21+ | 9003 | `POST /` `{"order_id","amount"}`, `GET /?key=`, `GET /{id}`, `GET /status?key=` |
| `alerts` | Python 3.10+ | 9004 | `POST /payment-unknown`, `GET /` |

- `orders` pays through the mesh, with an `Idempotency-Key` that follows from the key it received.
- `users` keeps the cart in memory, per `X-Session-Id`. This is a planted bug: two copies disagree about the cart, and the endpoint check reports it.
- `payments` does not recognize repeats itself. Two executions are two charges, and `GET /payments/?key=…` counts both charges and attempts. This makes the effect of the mesh measurable.

## Settings

| Variable | Service | Default | Meaning |
| --- | --- | --- | --- |
| `HOST`, `PORT` | all | `0.0.0.0`, see above | Listen address. Use `HOST=127.0.0.1` if the services run without Docker |
| `MESH_URL` | `orders` | `http://localhost:8080` | The local mesh node |
| `PAYMENT_TIMEOUT_MS` | `orders` | `25000` | How long to wait for a payment |
| `LEDGER_PATH` | `payments` | none | A file that **all** copies of `payments` share, see below |
| `ENABLE_TEST_FAULTS` | `payments` | off | `1` enables the faults below. For tests only |

## Run with Docker

From the repository root, on macOS, Windows or Linux:

```sh
docker compose -f services/compose.yaml up --build
```

This starts two copies of `users` (9001, 9011) and `payments` (9003, 9013), and one each of `orders` and `alerts`. Ports are published on `127.0.0.1` only. To start some of them, add their names.

On Linux a container cannot reach a mesh node that listens on `127.0.0.1`. Set `listen.proxy` to the address of the Docker bridge, often `172.17.0.1:8080`, and run Compose with `MESH_URL=http://172.17.0.1:8080`. Docker Desktop on macOS and Windows needs no change.

## Run without Docker

macOS and Linux, one terminal each:

```sh
HOST=127.0.0.1 python3 services/users/app.py
HOST=127.0.0.1 node services/orders/server.js
HOST=127.0.0.1 LEDGER_PATH=ledger.tsv java services/payments/Payments.java
HOST=127.0.0.1 python3 services/alerts/app.py
```

Windows (PowerShell), one window each:

```powershell
$env:HOST = "127.0.0.1"; py services\users\app.py
$env:HOST = "127.0.0.1"; node services\orders\server.js
$env:HOST = "127.0.0.1"; $env:LEDGER_PATH = "ledger.tsv"; java services\payments\Payments.java
$env:HOST = "127.0.0.1"; py services\alerts\app.py
```

For a second copy, set another `PORT`.

## Register them with a node

```yaml
services:
  - { name: users, port: 9001 }
  - { name: orders, port: 9002 }
  - { name: payments, port: 9003 }
  - { name: alerts, port: 9004 }
rules:
  POST /payments:
    idempotency_key: required
    on_unknown:
      check: GET /payments/status?key={key}
      notify: POST /alerts/payment-unknown
```

Then, through any node:

```sh
curl -X POST http://localhost:8080/orders/ -H 'Idempotency-Key: demo-1' -d '{"user_id":"1","amount":1250}'
```

## The payment ledger

The check hook `GET /status?key=` may answer `not_done` only if an earlier attempt can no longer charge, because the mesh then allows a retry. Seeing no charge is not enough: the attempt may still be running, or waiting in the network. So `payments` does the following in one step, under a file lock:

1. If the ledger has a charge for the key, the answer is `completed` with the original response.
2. Otherwise it writes a fence for the key and answers `not_done`. An attempt that started before the fence is refused with `409` when it tries to charge. After a fence the key is charged at most once, so an attempt that arrives late and the retry cannot both charge.

Consequences:

- Asking for the status of a payment that is still running cancels it.
- This works only if all copies use the same file, so `LEDGER_PATH` must name one that they share: on one machine, or in one Docker volume. Do not use a network share; file locks are unreliable there. Without `LEDGER_PATH` a copy knows only its own charges and answers `unsure` instead of `not_done`.
- Copies on different laptops therefore end in `unsure`, unless the check reaches the copy that charged. The mesh then calls the notify hook.
- The file survives a crash of the service, but not a power failure. Delete it to start over, while no copy is running.

## Test faults

With `ENABLE_TEST_FAULTS=1`, a `POST` to `payments` can carry the header `X-Test-Fault`, or the body field `fault`:

| Fault | Effect |
| --- | --- |
| `crash-before-charge` | The process exits with code 137. Nothing is charged |
| `crash-after-charge` | It charges, then exits without a reply |
| `slow-before-charge` | It waits, then charges |
| `slow-after-charge` | It charges, then waits before it replies |

The wait is `X-Test-Delay-Ms` (or `delay_ms` in the body), 5000 by default. Prefer the header with a key: a repeat must have the same body, so a fault in the body would happen again.

## Tests

From the repository root:

```sh
python3 -m unittest discover -s services/users
python3 -m unittest discover -s services/alerts
node --test services/orders/orders.test.js
javac -d bin/payments-test services/payments/Payments.java services/payments/PaymentsTest.java
java -cp bin/payments-test PaymentsTest
```
