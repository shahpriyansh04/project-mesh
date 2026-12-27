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
services=$(curl -fsS http://localhost:8081/api/v1/services)
case $services in *'"port":9102'*) echo "hello did not leave" >&2; exit 1 ;; esac
want "\"copy\":${pids[0]}" "$mesh/hello/"

# A copy that died comes back under the same address.
kill -9 "${pids[0]}"
start hello3 node "$dir/hello/server.js"
want "\"copy\":${pids[5]}" "$mesh/hello/"

start notes2 node "$dir/notes/server.js"
want '"consistent":false' -H 'Content-Type: application/json' http://localhost:8081/api/v1/endpoint-checks -d '{
  "service": "notes", "confirm_test_data": true,
  "steps": [{"method":"POST","path":"/","body":{"text":"milk"}}, {"method":"GET","path":"/"}]}'

# The agent and its tools.
control=http://localhost:8081
export BOOKINGS_FILE=$work/bookings.jsonl STEP_DELAY_MS=100
for name in flights bookings model trip loop assistant; do
  start "$name" node "$dir/$name/server.js"
done
for name in flights bookings model trip loop assistant; do
  want "HTTP/1.1 200" "$mesh/$name/health"
done

# json EXPRESSION prints its value for the JSON text d on stdin.
json() {
  # shellcheck disable=SC2016 # JavaScript, not for the shell
  node -e '
    const d = JSON.parse(require("fs").readFileSync(0, "utf8"));
    process.stdout.write(String(new Function("d", `return ${process.argv[1]}`)(d) ?? ""));' "$1"
}
# start_task KEY JSON prints the ID of the task.
start_task() {
  curl -fsS --max-time 10 -H 'Content-Type: application/json' -H "Idempotency-Key: $1" -d "$2" "$mesh/_mesh/tasks" |
    json d.id
}
# decide TASK true|false answers for the person whom the booking waits for.
decide() {
  want '"state":"waiting_approval"' "$mesh/_mesh/tasks/$1"
  local step
  step=$(curl -fsS "$control/api/v1/tasks/$1" | json 'd.steps.at(-1).number + " " + d.steps.at(-1).hash')
  curl -fsS -H 'Content-Type: application/json' -d "{\"hash\":\"${step#* }\",\"approve\":$2}" \
    "$control/api/v1/tasks/$1/steps/${step% *}/decide"
}

rome='{"agent":"trip","input":{"from":"Rome","to":"Oslo","passenger":"Grace"}}'
task=$(start_task trip-1 "$rome")
[ "$(start_task trip-1 "$rome")" = "$task" ] || { echo "the same key started a second task" >&2; exit 1; }
want '"count":0' "$mesh/bookings/"
decide "$task" true
want 'from Rome to Oslo' "$mesh/_mesh/tasks/$task"
want '"state":"completed"' "$mesh/_mesh/tasks/$task"
want '"count":1,"repeats":0' "$mesh/bookings/"

task=$(start_task trip-2 '{"agent":"trip","input":{}}')
decide "$task" false
want 'a person refused this booking' "$mesh/_mesh/tasks/$task"
want '"count":1,"repeats":0' "$mesh/bookings/"

# Any goal with any services as tools. The rule makes one of them wait for a person.
curl -fsS -X PUT "$control/api/v1/rules" -H 'Content-Type: application/json' \
  -d '{"method":"POST","path":"/notes","idempotency_key":"optional","approval":"required"}'
task=$(start_task assistant-1 '{"agent":"assistant","input":{"goal":"Greet the team","tools":[
  {"name":"greet","description":"Greets.","call":"GET /hello/","input":{"name":"Whom to greet"}},
  {"name":"save_note","description":"Saves a note.","call":"POST /notes/","input":{"text":"The note"}}]}}')
decide "$task" true
want 'Tools used: greet, save_note.' "$mesh/_mesh/tasks/$task"
want '"state":"completed"' "$mesh/_mesh/tasks/$task"

task=$(start_task loop-1 '{"agent":"loop","input":{}}')
want 'step limit' "$mesh/_mesh/tasks/$task"
want '"state":"failed"' "$mesh/_mesh/tasks/$task"

# The files that are not programs say so.
for file in "$dir"/*/join.js "$dir"/*/agent.js; do
  if message=$(node "$file" 2>&1); then echo "$file started" >&2; exit 1; fi
  case $message in *"Start the service with: node "*) ;; *) echo "$file: $message" >&2; exit 1 ;; esac
done
echo "all examples work"
