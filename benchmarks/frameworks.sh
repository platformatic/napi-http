#!/bin/bash
# Express and Fastify on node:http vs the compat server (compat/register.js)
# on the thread and LocalEventLoop transports, one JSON route each.
#
# Usage: benchmarks/frameworks.sh [rounds] [server-cpus] [client-cpus]
#   defaults: 3 rounds, server on CPU 0, wrk on CPUs 1-3,5-7 (an
#   i7-7700 with HT: CPU 4 is CPU 0's sibling and stays idle).
#   For a 4-core run: benchmarks/frameworks.sh 2 0-3 4-7
# Needs wrk and taskset. Prints req/s and p99 per run, then the averages.
set -euo pipefail
# Absolute path, and no CDPATH lookup
CDPATH= cd "$(dirname "$(realpath "$0")")/.."

ROUNDS=${1:-3}
SERVER_CPUS=${2:-0}
CLIENT_CPUS=${3:-1-3,5-7}
PORT=3012
OUT=$(mktemp -d)
trap 'rm -rf "$OUT"' EXIT

run() { # framework transport
  local framework=$1 transport=$2 log="$OUT/$1-$2.log"
  if ss -ltn | grep -q ":$PORT "; then
    echo "port $PORT is busy" >&2
    exit 1
  fi
  local preload=()
  [ "$transport" != node ] && preload=(-r ./compat/register.js)
  FRAMEWORK=$framework PORT=$PORT NAPI_HTTP_TRANSPORT=$transport \
    taskset -c "$SERVER_CPUS" node "${preload[@]}" benchmarks/frameworks.mjs > "$log" 2>&1 &
  local server=$!
  for _ in $(seq 50); do grep -q ready "$log" && break; sleep 0.1; done
  if ! grep -q ready "$log"; then
    cat "$log" >&2
    kill $server
    exit 1
  fi
  # Warm up, then measure
  taskset -c "$CLIENT_CPUS" wrk -t4 -c256 -d3s "http://127.0.0.1:$PORT/" > /dev/null
  local result
  result=$(taskset -c "$CLIENT_CPUS" wrk -t4 -c256 -d10s --latency "http://127.0.0.1:$PORT/")
  kill $server
  wait $server 2> /dev/null || true
  local rps p99
  rps=$(awk '/Requests\/sec/ {print $2}' <<< "$result")
  p99=$(awk '$1 == "99%" {print $2}' <<< "$result")
  echo "$framework $transport $rps $p99" | tee -a "$OUT/results"
}

for round in $(seq "$ROUNDS"); do
  for framework in express fastify; do
    for transport in node thread local; do
      run $framework $transport
    done
  done
done

echo
echo "average req/s over $ROUNDS rounds (server CPUs $SERVER_CPUS)"
awk '{ sum[$1 " " $2] += $3; n[$1 " " $2]++ }
  END { for (k in sum) printf "%-16s %8.0f\n", k, sum[k] / n[k] }' "$OUT/results" | sort
