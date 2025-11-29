#!/bin/bash

# HTTP Server Benchmark Comparison using wrk
# wrk is a C-based HTTP benchmarking tool (much faster than autocannon)

set -eu

echo "🚀 Starting HTTP Server Benchmark Comparison (wrk)"
echo ""
echo "Configuration:"
echo "  - Threads: 4"
echo "  - Connections: 100"
echo "  - Duration: 10s"
echo ""

# Start Node.js HTTP server
echo "Starting Node.js HTTP server..."
PORT=3000 node benchmarks/node-http.js > /dev/null 2>&1 &
NODE_PID=$!
sleep 2

# Benchmark Node.js
echo ""
echo "📊 Benchmarking Node.js HTTP..."
NODE_RESULT=$(wrk -t4 -c100 -d10s http://127.0.0.1:3000 2>/dev/null)
echo "$NODE_RESULT"

# Extract req/sec for Node.js
NODE_RPS=$(echo "$NODE_RESULT" | grep "Requests/sec" | awk '{print $2}')
NODE_LATENCY=$(echo "$NODE_RESULT" | grep "Latency" | awk '{print $2}')

# Cleanup Node.js
kill $NODE_PID
wait $NODE_PID 2>/dev/null || true
sleep 1

# Start napi-http server
echo ""
echo "Starting napi-http server..."
PORT=3001 node benchmarks/napi-http.js > /dev/null 2>&1 &
NAPI_PID=$!
sleep 2

# Benchmark napi-http
echo ""
echo "📊 Benchmarking napi-http..."
NAPI_RESULT=$(wrk -t4 -c100 -d10s http://127.0.0.1:3001 2>/dev/null)
echo "$NAPI_RESULT"

# Extract req/sec for napi-http
NAPI_RPS=$(echo "$NAPI_RESULT" | grep "Requests/sec" | awk '{print $2}')
NAPI_LATENCY=$(echo "$NAPI_RESULT" | grep "Latency" | awk '{print $2}')

# Cleanup napi-http
kill $NAPI_PID
wait $NAPI_PID 2>/dev/null || true

# Calculate improvement
echo ""
echo "================================================================================"
echo "📈 BENCHMARK RESULTS"
echo "================================================================================"
echo ""
echo "🔵 Node.js HTTP:"
echo "  Requests/sec: $NODE_RPS"
echo "  Latency (avg): $NODE_LATENCY"
echo ""
echo "🟢 napi-http:"
echo "  Requests/sec: $NAPI_RPS"
echo "  Latency (avg): $NAPI_LATENCY"
echo ""

# Calculate multiplier using bc if available, otherwise awk
if command -v bc > /dev/null; then
  MULTIPLIER=$(echo "scale=2; $NAPI_RPS / $NODE_RPS" | bc)
else
  MULTIPLIER=$(awk "BEGIN {printf \"%.2f\", $NAPI_RPS / $NODE_RPS}")
fi

echo "📊 Performance:"
echo "  napi-http is ${MULTIPLIER}x FASTER than Node.js"
echo ""

# Check performance gate
if awk "BEGIN {exit !($MULTIPLIER >= 2.0)}"; then
  echo "✅ PERFORMANCE GATE PASSED: ${MULTIPLIER}x is >= 2x requirement"
  echo ""
  echo "================================================================================"
  exit 0
else
  echo "❌ PERFORMANCE GATE FAILED: ${MULTIPLIER}x is below 2x requirement"
  echo "   Further optimization needed!"
  echo ""
  echo "================================================================================"
  exit 1
fi
