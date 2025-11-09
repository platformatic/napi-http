#!/bin/bash

# HTTP Server Benchmark Comparison using wrk
# Compares Node.js HTTP, uWebSockets.js, and napi-http

set -e

echo "🚀 HTTP Server Benchmark Comparison (wrk)"
echo ""
echo "Configuration:"
echo "  - Threads: 4"
echo "  - Connections: 100"
echo "  - Duration: 10s"
echo ""

# Start Node.js HTTP server
echo "Starting Node.js HTTP server..."
node benchmarks/node-http.js > /dev/null 2>&1 &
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

# Start uWebSockets.js server
echo ""
echo "Starting uWebSockets.js server..."
node benchmarks/uwebsockets.js > /dev/null 2>&1 &
UWS_PID=$!
sleep 2

# Benchmark uWebSockets.js
echo ""
echo "📊 Benchmarking uWebSockets.js..."
UWS_RESULT=$(wrk -t4 -c100 -d10s http://127.0.0.1:3002 2>/dev/null)
echo "$UWS_RESULT"

# Extract req/sec for uWebSockets.js
UWS_RPS=$(echo "$UWS_RESULT" | grep "Requests/sec" | awk '{print $2}')
UWS_LATENCY=$(echo "$UWS_RESULT" | grep "Latency" | awk '{print $2}')

# Cleanup uWebSockets.js
kill $UWS_PID
wait $UWS_PID 2>/dev/null || true
sleep 1

# Start napi-http server
echo ""
echo "Starting napi-http server..."
node benchmarks/napi-http.js > /dev/null 2>&1 &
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

# Calculate improvements
echo ""
echo "================================================================================"
echo "📈 BENCHMARK RESULTS"
echo "================================================================================"
echo ""
echo "🔵 Node.js HTTP:"
echo "  Requests/sec: $NODE_RPS"
echo "  Latency (avg): $NODE_LATENCY"
echo ""
echo "🟠 uWebSockets.js:"
echo "  Requests/sec: $UWS_RPS"
echo "  Latency (avg): $UWS_LATENCY"
echo ""
echo "🟢 napi-http:"
echo "  Requests/sec: $NAPI_RPS"
echo "  Latency (avg): $NAPI_LATENCY"
echo ""

# Calculate multipliers using bc if available, otherwise awk
if command -v bc > /dev/null; then
  UWS_MULT=$(echo "scale=2; $UWS_RPS / $NODE_RPS" | bc)
  NAPI_MULT=$(echo "scale=2; $NAPI_RPS / $NODE_RPS" | bc)
  NAPI_VS_UWS=$(echo "scale=2; $NAPI_RPS / $UWS_RPS" | bc)
else
  UWS_MULT=$(awk "BEGIN {printf \"%.2f\", $UWS_RPS / $NODE_RPS}")
  NAPI_MULT=$(awk "BEGIN {printf \"%.2f\", $NAPI_RPS / $NODE_RPS}")
  NAPI_VS_UWS=$(awk "BEGIN {printf \"%.2f\", $NAPI_RPS / $UWS_RPS}")
fi

echo "📊 Comparison vs Node.js HTTP:"
echo "  uWebSockets.js: ${UWS_MULT}x faster"
echo "  napi-http:      ${NAPI_MULT}x faster"
echo ""
echo "📊 napi-http vs uWebSockets.js:"
echo "  ${NAPI_VS_UWS}x relative performance"
echo ""

# Check performance gate
if awk "BEGIN {exit !($NAPI_MULT >= 2.0)}"; then
  echo "✅ PERFORMANCE GATE PASSED: ${NAPI_MULT}x is >= 2x requirement"
  echo ""
  echo "================================================================================"
  exit 0
else
  echo "❌ PERFORMANCE GATE FAILED: ${NAPI_MULT}x is below 2x requirement"
  echo "   Further optimization needed!"
  echo ""
  echo "================================================================================"
  exit 1
fi
