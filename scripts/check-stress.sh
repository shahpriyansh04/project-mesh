#!/usr/bin/env bash
# Runs examples/stress.mjs and a short form of stress-long.mjs with two nodes on
# this machine. Nothing is cut off.
# Usage: check-stress.sh DIR, where DIR holds mesh and both files.
set -euo pipefail
dir=$(cd "$1" && pwd)
work=$(mktemp -d)
pids=()
cleanup() {
  status=$?
  trap - EXIT
  [ $status -eq 0 ] || tail -n 30 "$work"/*.log "$work"/stress-helper/mesh.log || true
  kill -9 "${pids[@]}" 2>/dev/null || true
  pkill -9 -f "$work/.*stress-(helper|long-nodes)" || true
  rm -rf "$work"
  exit $status
}
trap cleanup EXIT

start() { # NAME COMMAND...
  "${@:2}" >"$work/$1.log" 2>&1 &
  pids+=($!)
}
wait_for() { # SECONDS COMMAND...
  for _ in $(seq $(($1 * 2))); do
    if "${@:2}" >/dev/null 2>&1; then return; fi
    sleep 0.5
  done
  echo "timeout: ${*:2}" >&2
  return 1
}
voters() { curl -fsS http://127.0.0.1:8081/api/v1/status | grep -q "\"voters\":$1"; }

cd "$work"
cp "$dir/mesh" .
./mesh init --name one --advertise 127.0.0.1
start one ./mesh run
wait_for 20 voters 1
cat >two.yaml <<'YAML'
node: {name: two, data_dir: ./two, advertise: 127.0.0.1}
listen: {proxy: "127.0.0.1:8082", control: "127.0.0.1:8092", peer: "127.0.0.1:7453", gossip: "127.0.0.1:7956"}
YAML
token=$(curl -fsS -X POST http://127.0.0.1:8081/api/v1/join-tokens -H 'Content-Type: application/json' -d '{}' |
  sed 's/.*"token":"\([^"]*\)".*/\1/')
start two ./mesh join --server 127.0.0.1:7443 --token "$token" --config two.yaml
wait_for 20 voters 2

start lead node "$dir/stress.mjs" start --no-cut
wait_for 20 grep -q 'Waiting for the other machine' lead.log
start other env MESH_CONTROL=http://127.0.0.1:8092 MESH_PROXY=http://127.0.0.1:8082 node "$dir/stress.mjs"
wait_for 240 grep -q 'Saved as\|Stopped:' lead.log
cat lead.log
grep -q 'All checks passed' lead.log

# Both leave without a trace.
for pid in "${pids[3]}" "${pids[2]}"; do
  kill -INT "$pid"
  wait "$pid"
done
wait_for 10 voters 2
[ ! -e stress-helper ]
if curl -fsS http://127.0.0.1:8081/api/v1/services | grep stress-; then exit 1; fi
if curl -fsS http://127.0.0.1:8081/api/v1/rules | grep stress-; then exit 1; fi
echo "the stress test works"

mkdir other
start long node "$dir/stress-long.mjs" start --quick --no-cut
cd other
STRESS_PORTS=18500 MESH_CONTROL=http://127.0.0.1:8092 MESH_PROXY=http://127.0.0.1:8082 start long-other node "$dir/stress-long.mjs"
cd ..
wait_for 400 grep -q 'Saved as\|Stopped:' long.log
cat long.log
grep -q 'All checks passed' long.log
for pid in "${pids[5]}" "${pids[4]}"; do
  kill -INT "$pid"
  wait "$pid"
done
[ ! -e stress-long-nodes ] && [ ! -e other/stress-long-nodes ]
if curl -fsS http://127.0.0.1:8081/api/v1/services | grep stress-; then exit 1; fi
echo "the long stress test works"
