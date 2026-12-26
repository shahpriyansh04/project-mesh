#!/usr/bin/env bash
# Runs a three-node cluster with the sample services on this machine (macOS or
# Linux). Needs Go, Python 3, Node.js and Java. Ctrl-C stops everything.
set -euo pipefail
cd "$(dirname "$0")/.."

dir=data/demo
root=$PWD
mesh=$root/bin/mesh
rm -rf "$dir"
mkdir -p "$dir"
go build -o bin/ ./cmd/mesh

pids=()
cleanup() {
  trap - EXIT INT TERM
  kill "${pids[@]}" 2>/dev/null || true
  wait
}
trap cleanup EXIT INT TERM

# start NAME COMMAND... runs a command in the background with a log file.
start() {
  local name=$1
  shift
  "$@" >"$dir/$name.log" 2>&1 &
  pids+=($!)
  echo $! >"$dir/$name.pid"
}

node_config() {
  cat <<YAML
node: {name: laptop-$1, data_dir: $root/$dir/node$1, advertise: 127.0.0.1}
listen:
  proxy: 127.0.0.1:808$1
  control: 127.0.0.1:818$1
  peer: 127.0.0.1:744$1
  gossip: 127.0.0.1:794$1
YAML
}

{ node_config 1; cat <<'YAML'; } >"$dir/node1.yaml"
services:
  - {name: users, port: 9001}
  - {name: orders, port: 9002}
  - {name: alerts, port: 9004}
rules:
  POST /payments:
    idempotency_key: required
    on_unknown:
      check: GET /payments/status?key={key}
      notify: POST /alerts/payment-unknown
YAML
{ node_config 2; echo 'services: [{name: payments, port: 9003}]'; } >"$dir/node2.yaml"
{ node_config 3; echo 'services: [{name: users, port: 9011}, {name: payments, port: 9013}]'; } >"$dir/node3.yaml"

export HOST=127.0.0.1 LEDGER_PATH=$root/$dir/ledger.tsv ENABLE_TEST_FAULTS=1
export MESH_URL=http://127.0.0.1:8081
start users-1 env PORT=9001 python3 services/users/app.py
start users-2 env PORT=9011 python3 services/users/app.py
start orders env PORT=9002 node services/orders/server.js
start payments-1 env PORT=9003 java services/payments/Payments.java
start payments-2 env PORT=9013 java services/payments/Payments.java
start alerts env PORT=9004 python3 services/alerts/app.py

"$mesh" init --config "$dir/node1.yaml" >"$dir/init.log" 2>&1
start node1 "$mesh" run --config "$dir/node1.yaml"
for i in 2 3; do
  token=
  for _ in $(seq 50); do
    token=$(curl -fsS -X POST -H 'Content-Type: application/json' -d '{}' \
      http://127.0.0.1:8181/api/v1/join-tokens 2>/dev/null | sed -n 's/.*"token":"\([^"]*\)".*/\1/p') || true
    [ -n "$token" ] && break
    sleep 0.2
  done
  start "node$i" "$mesh" join --server 127.0.0.1:7441 --token "$token" --config "$dir/node$i.yaml"
done

cat <<TEXT
Three nodes are starting. Logs and process IDs are in $dir.

  Dashboards  http://localhost:8181  http://localhost:8182  http://localhost:8183
  An order    curl -X POST http://localhost:8082/orders/ -H 'Idempotency-Key: demo-1' -d '{"user_id":"1","amount":1250}'
  A failure   kill -9 \$(cat $dir/node1.pid)

Press Ctrl-C to stop.
TEXT
wait
