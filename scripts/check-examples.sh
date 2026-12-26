#!/usr/bin/env bash
# Runs a node with the example services, and checks what examples/README.md
# promises. Usage: check-examples.sh DIR, where DIR holds mesh and the services.
set -euo pipefail
dir=$(cd "$1" && pwd)
work=$(mktemp -d)
pids=()
cleanup() {
  status=$?
  trap - EXIT
  kill -9 "${pids[@]}" 2>/dev/null || true
  [ $status -eq 0 ] || tail -n 20 "$work"/*.log
  rm -rf "$work"
  exit $status
}
trap cleanup EXIT

start() { # NAME COMMAND...
  "${@:2}" >"$work/$1.log" 2>&1 &
  pids+=($!)
}

# want TEXT CURL-ARGUMENTS... tries for up to 20 s until the answer has TEXT.
want() {
  local text=$1 answer=
  shift
  for _ in $(seq 40); do
    answer=$(curl -s -i --max-time 5 "$@" || true)
    case $answer in *"$text"*) echo "ok: $text"; return ;; esac
    sleep 0.5
  done
  echo "wanted $text from $*, got: $answer" >&2
  return 1
}

cd "$work"
start hello1 node "$dir/hello/server.js" # services may start before the node
"$dir/mesh" init --name my-mac --advertise 127.0.0.1
start mesh "$dir/mesh" run
start notes node "$dir/notes/server.js"
start pay node "$dir/pay/server.js"
start hello2 env PORT=9102 node "$dir/hello/server.js"
hello2=${pids[4]}

mesh=http://localhost:8080
want '"message":"Hello, Ada!"' "$mesh/hello/?name=Ada"
want "\"copy\":$hello2" "$mesh/hello/"
want "\"copy\":${pids[0]}" "$mesh/hello/"
want '201 Created' -X POST -d '{"text":"milk"}' "$mesh/notes/"
want '{"text":"milk"}' "$mesh/notes/"
want 'Mesh-Error: key_required' -X POST -d '{"amount":1250}' "$mesh/pay/"
want '"id":"charge-1"' -X POST -H 'Idempotency-Key: a-1' -d '{"amount":1250}' "$mesh/pay/"
want 'Mesh-Idempotent-Replay: true' -X POST -H 'Idempotency-Key: a-1' -d '{"amount":1250}' "$mesh/pay/"
want 'outcome_unknown' -X POST -H 'Idempotency-Key: b-1' -d '{"amount":900}' "$mesh/pay/?lose=reply"
want '"id":"charge-2"' -X POST -H 'Idempotency-Key: b-1' -d '{"amount":900}' "$mesh/pay/?lose=reply"
want '"count":2' "$mesh/pay/"

kill -INT "$hello2"
wait "$hello2"
curl -fsS http://localhost:8081/api/v1/services | grep -q '"port":9102' && { echo "hello did not leave" >&2; exit 1; }
want "\"copy\":${pids[0]}" "$mesh/hello/"

# A copy that died comes back under the same address.
kill -9 "${pids[0]}"
start hello3 node "$dir/hello/server.js"
want "\"copy\":${pids[5]}" "$mesh/hello/"

start notes2 node "$dir/notes/server.js"
want '"port":9202,"health_path":"/health","healthy":true,"routable":true' http://localhost:8081/api/v1/services
want '"consistent":false' -H 'Content-Type: application/json' http://localhost:8081/api/v1/endpoint-checks -d '{
  "service": "notes", "confirm_test_data": true,
  "steps": [{"method":"POST","path":"/","body":{"text":"milk"}}, {"method":"GET","path":"/"}]}'
echo "all examples work"
