#!/bin/bash
# Simple V8 CPU profiling script for napi-http batched server
# Uses V8's built-in --cpu-prof flag for minimal overhead profiling
#
# Usage: ./profile-batched.sh
# Environment variables:
#   PORT        - Server port (default: 3002)
#   DURATION    - Load test duration in seconds (default: 15)
#   CONNECTIONS - Number of concurrent connections (default: 100)
#   BENCHMARK   - Benchmark to use: "streaming" (default) or "simple"

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCHMARK_DIR="$SCRIPT_DIR/benchmarks"
PORT="${PORT:-3002}"
DURATION="${DURATION:-15}"
CONNECTIONS="${CONNECTIONS:-100}"
BENCHMARK="${BENCHMARK:-simple}"

# Select benchmark file
if [ "$BENCHMARK" = "streaming" ]; then
    BENCHMARK_FILE="$BENCHMARK_DIR/napi-http-batched-streaming.js"
else
    BENCHMARK_FILE="$BENCHMARK_DIR/napi-http-batched.js"
fi

# Output directory for profiles
PROFILE_DIR="$BENCHMARK_DIR"

echo "=== napi-http V8 CPU Profiling ==="
echo "Benchmark: $BENCHMARK_FILE"
echo "Port: $PORT"
echo "Duration: ${DURATION}s"
echo "Connections: $CONNECTIONS"
echo ""

# Clean up any existing node processes and old profiles
pkill -9 node 2>/dev/null || true
rm -f "$SCRIPT_DIR"/CPU.*.cpuprofile 2>/dev/null || true
sleep 1

# Start server with V8's built-in CPU profiler
# --cpu-prof: Enable CPU profiling
# --cpu-prof-dir: Directory to write profile (defaults to cwd)
# --cpu-prof-name: Custom name for the profile file
echo "Starting server with V8 CPU profiler..."
cd "$SCRIPT_DIR"
PORT=$PORT node --cpu-prof --cpu-prof-dir="$PROFILE_DIR" "$BENCHMARK_FILE" &
SERVER_PID=$!

# Wait for server to be ready
sleep 2

# Verify server is running
if ! kill -0 $SERVER_PID 2>/dev/null; then
    echo "ERROR: Server failed to start"
    exit 1
fi

echo "Server running with PID: $SERVER_PID"
echo ""

# Run load test
echo "Running load test with autocannon..."
echo ""
npx autocannon -c $CONNECTIONS -p 10 -d $DURATION "http://127.0.0.1:$PORT/" 2>&1 | tail -30

echo ""
echo "Load test complete. Stopping server to generate profile..."

# Stop the server gracefully to trigger profile write
kill -INT $SERVER_PID 2>/dev/null || true

# Wait for server to finish and write profile
sleep 2

# Find the generated profile
PROFILE_FILE=$(ls -t "$PROFILE_DIR"/CPU.*.cpuprofile 2>/dev/null | head -1)

echo ""
echo "=== Profiling Complete ==="
echo ""

if [ -n "$PROFILE_FILE" ] && [ -f "$PROFILE_FILE" ]; then
    # Copy to a consistent name for easy access
    cp "$PROFILE_FILE" "$PROFILE_DIR/cpu-profile-latest.cpuprofile"
    echo "Profile saved to: $PROFILE_DIR/cpu-profile-latest.cpuprofile"
    echo ""
    echo "To view:"
    echo "  1. Open Chrome DevTools (F12)"
    echo "  2. Go to Performance tab"
    echo "  3. Click 'Load profile...' and select the file"
    echo ""
    echo "Or process with node --prof-process (for V8 tick profiles)"
    echo ""

    # Show a quick summary using node's prof-process if possible
    echo "=== Quick Profile Summary ==="
    # V8 cpuprofile is JSON, we can extract top functions
    if command -v jq &> /dev/null; then
        echo "Top functions by self time:"
        jq -r '.nodes | sort_by(-.hitCount) | .[0:20] | .[] | "\(.hitCount) hits: \(.callFrame.functionName) (\(.callFrame.url):\(.callFrame.lineNumber))"' "$PROFILE_FILE" 2>/dev/null | head -20 || echo "(Install jq for detailed analysis)"
    else
        echo "(Install jq for quick analysis: brew install jq)"
    fi
else
    echo "WARNING: No profile file found. The server may have crashed."
    echo "Check for files matching: $PROFILE_DIR/CPU.*.cpuprofile"
fi
