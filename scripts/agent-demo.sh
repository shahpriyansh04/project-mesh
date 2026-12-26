#!/usr/bin/env bash
# Shows a takeover: three nodes on this machine, two copies of the agent trip,
# and a kill -9 of the node that runs it, right after the booking. Fails unless
# the task still finishes with exactly one booking. Needs Node.js 20 or newer,
# and Go if it runs from the source. Uses its own ports and leaves nothing behind.
# shellcheck disable=SC2016 # the JavaScript in single quotes is not for the shell
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
if [ -n "${MESH_BIN:-}" ]; then
  mesh=$MESH_BIN
elif [ -x "$here/mesh" ]; then # in the macOS package
  mesh=$here/mesh
else
  mesh=$here/../bin/mesh
  (cd "$here/.." && go build -o bin/ ./cmd/mesh)
fi
examples=$here
[ -d "$examples/trip" ] || examples=$here/../examples
examples=$(cd "$examples" && pwd)

work=$(mktemp -d)
pids=() # what this script has started and not yet stopped

stop() { # PID...
  kill -9 "$@" 2>/dev/null || true
  { wait "$@" || true; } 2>/dev/null
}

cleanup() {
  status=$?
  trap - EXIT INT TERM
  # bash 3.2 calls an empty list unset.
  if [ ${#pids[@]} -gt 0 ]; then stop "${pids[@]}"; fi
  if [ $status -ne 0 ] && [ $status -lt 128 ] && [ -f "$work/init.log" ]; then tail -n 15 "$work"/*.log >&2; fi
  rm -rf "$work"
  exit $status
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
  echo "failed: $*" >&2
  exit 1
}

start() { # NAME COMMAND...
  "${@:2}" >"$work/$1.log" 2>&1 &
  started=$!
  pids+=("$started")
}

api() { # NODE PATH CURL-ARGUMENTS...
  local url=http://127.0.0.1:2818$1$2
  shift 2
  curl -sS --fail --max-time 10 -H 'Content-Type: application/json' "$url" "$@"
}

# Prints the value of a JavaScript expression about the JSON text d on stdin.
json() {
  node -e '
    const d = JSON.parse(require("fs").readFileSync(0, "utf8"));
    process.stdout.write(String(new Function("d", `return ${process.argv[1]}`)(d) ?? ""));' "$1"
}

# until_true SECONDS WHAT PATH EXPRESSION waits until EXPRESSION is true for the
# answer of node 1, which survives the demo. The answer is then in $answer.
until_true() {
  local end=$((SECONDS + $1))
  while [ $SECONDS -lt $end ]; do
    if answer=$(api 1 "$3" 2>/dev/null) && [ "$(json "$4" <<<"$answer")" = true ]; then return; fi
    sleep 0.1
  done
  fail "$2 took more than $1 s. Last answer: $answer"
}

command -v node >/dev/null || fail "Node.js is missing: https://nodejs.org"
node -e '
  const ports = process.argv.slice(1).map(Number);
  const taken = (port) => new Promise((done) => {
    const s = require("net").createServer().once("error", () => done(port));
    s.listen(port, "127.0.0.1", () => s.close(() => done()));
  });
  Promise.all(ports.map(taken)).then((found) => {
    const used = found.filter(Boolean);
    if (used.length) { console.error(`failed: these ports are in use: ${used.join(", ")}`); process.exit(1); }
  });' 2808{1..3} 2818{1..3} 2744{1..3} 2794{1..3} 29402 29403 29501 29601 29701

cd "$work"
echo "1. Starting three nodes, the tools on laptop-1, and the agent on laptop-2 and laptop-3"
for i in 1 2 3; do
  cat >"node$i.yaml" <<YAML
node: {name: laptop-$i, data_dir: ./node$i, advertise: 127.0.0.1}
listen:
  proxy: 127.0.0.1:2808$i
  control: 127.0.0.1:2818$i
  peer: 127.0.0.1:2744$i
  gossip: 127.0.0.1:2794$i
YAML
done
"$mesh" init --config node1.yaml >init.log 2>&1
start node1 "$mesh" run --config node1.yaml
node_pids=("$started")
until_true 30 "the first node" /api/v1/status 'd.voters === 1'
for i in 2 3; do
  token=$(api 1 /api/v1/join-tokens -d '{}' | json d.token)
  start "node$i" "$mesh" join --server 127.0.0.1:27441 --token "$token" --config "node$i.yaml"
  node_pids+=("$started")
  until_true 30 "joining laptop-$i" /api/v1/status "d.voters === $i"
done

export BOOKINGS_FILE=$work/bookings.jsonl STEP_DELAY_MS=3000
service() { # NAME NODE PORT
  start "$1-$2" env "PORT=$3" "MESH_CONTROL=http://127.0.0.1:2818$2" node "$examples/$1/server.js"
}
service flights 1 29501
service bookings 1 29601
service model 1 29701
service trip 2 29402
trip_pids=("" "$started")
service trip 3 29403
trip_pids+=("$started")
until_true 60 "starting the services" /api/v1/services \
  'd.services.flatMap((s) => s.copies).filter((c) => c.routable).length === 5'

echo "2. Starting a task"
task=$(curl -sS --fail --max-time 10 http://127.0.0.1:28081/_mesh/tasks -H 'Content-Type: application/json' \
  -d '{"agent":"trip","input":{"from":"Berlin","to":"Lisbon","passenger":"Ada"}}' | json '(d.task ?? d).id')
path=/api/v1/tasks/$task
until_true 60 "the way to the booking" "$path" \
  'd.task.state === "waiting_approval" || ["failed", "completed"].includes(d.task.state)'
[ "$(json d.task.state <<<"$answer")" = waiting_approval ] || fail "the task did not wait for approval: $answer"

echo "3. It waits for a person to allow: $(json 'd.steps.at(-1).request.body' <<<"$answer")"
echo "   Approving it, like the button in the dashboard"
step=$(json 'd.steps.at(-1).number' <<<"$answer")
hash=$(json 'd.steps.at(-1).hash' <<<"$answer")
api 1 "$path/steps/$step/decide" -d "{\"hash\":\"$hash\",\"approve\":true}"

until_true 60 "the booking" "$path" "d.steps[$step - 1].state === 'done'"
[ "$(json d.task.state <<<"$answer")" = running ] || fail "the task ended before its node could be killed"
owner=$(json d.task.owner_name <<<"$answer")
turn=$(json d.task.turn <<<"$answer")
case $owner in laptop-2 | laptop-3) i=${owner#laptop-} ;; *) fail "unexpected owner: $owner" ;; esac

echo "4. Booked. Killing $owner and its copy of the agent, before the last step"
stop "${node_pids[i - 1]}" "${trip_pids[i - 1]}"
left=()
for pid in "${pids[@]}"; do
  case $pid in "${node_pids[i - 1]}" | "${trip_pids[i - 1]}") ;; *) left+=("$pid") ;; esac
done
pids=("${left[@]}")
killed=$SECONDS

until_true 60 "the takeover" "$path" "d.task.turn > $turn && d.task.state === 'running' || d.task.state === 'completed'"
echo "5. $(json d.task.owner_name <<<"$answer") took over after about $((SECONDS - killed)) s"
until_true 60 "the rest of the task" "$path" '["completed", "failed", "cancelled"].includes(d.task.state)'
[ "$(json d.task.state <<<"$answer")" = completed ] || fail "the task did not finish: $answer"
[ "$(json d.task.owner_name <<<"$answer")" != "$owner" ] || fail "the killed node still owns the task"
sed 's/^/   /' "$work/trip-$((5 - i)).log" | grep '\[task'
echo "   $(json d.task.result.summary <<<"$answer")"

bookings=$(curl -sS --fail --max-time 10 http://127.0.0.1:28081/bookings/)
[ "$(json d.count <<<"$bookings")" = 1 ] || fail "wanted exactly one booking: $bookings"
[ "$(json d.repeats <<<"$bookings")" = 0 ] || fail "the finished booking was sent again: $bookings"
echo "Done: exactly one booking, although $owner died."
