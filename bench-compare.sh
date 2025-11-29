#!/bin/bash
# Benchmark comparison script for napi-http vs Node.js HTTP
#
# Usage: ./bench-compare.sh
# Environment variables:
#   DURATION    - Test duration in seconds (default: 15)
#   CONNECTIONS - Number of concurrent connections (default: 100)
#   PIPELINING  - Number of pipelined requests (default: 10)

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCHMARK_DIR="$SCRIPT_DIR/benchmarks"
DURATION="${DURATION:-15}"
CONNECTIONS="${CONNECTIONS:-100}"
PIPELINING="${PIPELINING:-10}"

# Ports
NODE_HTTP_PORT=3000
NAPI_HTTP_PORT=3002

echo "=== napi-http vs Node.js HTTP Benchmark ==="
echo "Duration: ${DURATION}s"
echo "Connections: $CONNECTIONS"
echo "Pipelining: $PIPELINING"
echo ""

# Clean up any existing servers
pkill -9 node 2>/dev/null || true
sleep 1

# Run Node.js HTTP baseline
echo "----------------------------------------"
echo "1. Node.js HTTP Baseline (port $NODE_HTTP_PORT)"
echo "----------------------------------------"
node "$BENCHMARK_DIR/node-http.js" &
NODE_PID=$!
sleep 2

# Verify server is running
if ! kill -0 $NODE_PID 2>/dev/null; then
    echo "ERROR: Node.js HTTP server failed to start"
    exit 1
fi

# Quick sanity check
echo "Sanity check: $(curl -s http://127.0.0.1:$NODE_HTTP_PORT/)"
echo ""

# Run benchmark
NODE_RESULT=$(npx autocannon -c $CONNECTIONS -p $PIPELINING -d $DURATION -j "http://127.0.0.1:$NODE_HTTP_PORT/")
NODE_REQ_SEC=$(echo "$NODE_RESULT" | node -e "const d=require('fs').readFileSync(0,'utf8');const j=JSON.parse(d);console.log(j.requests.average)")

echo "Node.js HTTP: $NODE_REQ_SEC req/sec"

# Stop Node.js server
kill $NODE_PID 2>/dev/null || true
wait $NODE_PID 2>/dev/null || true
sleep 2

# Run napi-http batched
echo ""
echo "----------------------------------------"
echo "2. napi-http Batched (port $NAPI_HTTP_PORT)"
echo "----------------------------------------"
node "$BENCHMARK_DIR/napi-http-batched.js" &
NAPI_PID=$!
sleep 2

# Verify server is running
if ! kill -0 $NAPI_PID 2>/dev/null; then
    echo "ERROR: napi-http server failed to start"
    exit 1
fi

# Quick sanity check
echo "Sanity check: $(curl -s http://127.0.0.1:$NAPI_HTTP_PORT/)"
echo ""

# Run benchmark
NAPI_RESULT=$(npx autocannon -c $CONNECTIONS -p $PIPELINING -d $DURATION -j "http://127.0.0.1:$NAPI_HTTP_PORT/")
NAPI_REQ_SEC=$(echo "$NAPI_RESULT" | node -e "const d=require('fs').readFileSync(0,'utf8');const j=JSON.parse(d);console.log(j.requests.average)")

echo "napi-http Batched: $NAPI_REQ_SEC req/sec"

# Stop napi-http server
kill $NAPI_PID 2>/dev/null || true
wait $NAPI_PID 2>/dev/null || true

# Calculate comparison
echo ""
echo "========================================"
echo "RESULTS"
echo "========================================"
echo "Node.js HTTP:    $NODE_REQ_SEC req/sec"
echo "napi-http:       $NAPI_REQ_SEC req/sec"

# Calculate ratio
RATIO=$(node -e "console.log(($NAPI_REQ_SEC / $NODE_REQ_SEC).toFixed(2))")
echo ""
echo "napi-http is ${RATIO}x vs Node.js HTTP"
echo ""

if (( $(echo "$RATIO >= 2.0" | bc -l) )); then
    echo "✓ TARGET MET: napi-http is 2x+ faster than Node.js!"
elif (( $(echo "$RATIO >= 1.5" | bc -l) )); then
    echo "○ PROGRESS: napi-http is 1.5x+ faster, need more optimization for 2x target"
elif (( $(echo "$RATIO >= 1.0" | bc -l) )); then
    echo "△ napi-http is faster but below target"
else
    echo "✗ napi-http is slower than Node.js!"
fi
