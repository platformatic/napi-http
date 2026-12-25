# HTTP Server Implementation Plan

## Overview

Implement a high-performance HTTP server in Rust using tokio and expose it to Node.js through napi-rs bindings. **Primary objective: Achieve 2x performance improvement over Node.js native HTTP module** while maintaining API compatibility.

## Goals

**Primary Goal:**
- **2x Performance vs Node.js** - Throughput (req/s), latency (p50, p95, p99), and memory efficiency must be demonstrably 2x better than native Node.js http module

**Secondary Goals:**
- **HTTP/1.1 support** (initial release)
- **Future-proof architecture** for HTTP/2 and HTTP/3
- **Node.js-compatible API** similar to `http.createServer()` and `https.createServer()`
- **Streaming request bodies** to/from JavaScript
- **Continuous performance validation** at every phase

## Architecture

### 1. Core Components

#### Rust Layer (`src/lib.rs`)

```
┌─────────────────────────────────────────┐
│         JavaScript (Node.js)            │
├─────────────────────────────────────────┤
│         napi-rs Bindings                │
├─────────────────────────────────────────┤
│  HttpServer    HttpRequest    HttpResponse│
│  (Rust struct)  (Rust struct)  (Rust struct)│
├─────────────────────────────────────────┤
│         hyper + tokio Runtime           │
└─────────────────────────────────────────┘
```

**Key Rust Types:**
- `HttpServer` - Main server struct, manages tokio runtime and listener
- `HttpRequest` - Wraps incoming request, exposes headers, method, URL
- `HttpResponse` - Wraps response builder, allows setting status, headers, body
- `TlsConfig` - Optional HTTPS configuration

#### JavaScript Layer (`index.js`)

Thin wrapper providing Node.js-like API:
```javascript
const server = createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

server.listen(3000, () => {
  console.log('Server listening on port 3000')
})
```

### 2. Threading Model

**Challenge:** Bridge async Rust (tokio) with Node.js event loop

**Solution:**
1. **Tokio Runtime in Rust:** Dedicated thread pool for handling HTTP connections
2. **ThreadsafeFunction:** Use napi's `ThreadsafeFunction` to call JavaScript callbacks from Rust threads
3. **Channel-based Communication:** Use tokio channels for backpressure and flow control

```
┌──────────────────┐         ┌──────────────────┐
│   Node.js        │         │  Tokio Runtime   │
│   Event Loop     │◄────────┤  (Rust Threads)  │
│                  │  napi   │                  │
│  JS Callbacks    │  tsfn   │  HTTP Handling   │
└──────────────────┘         └──────────────────┘
```

### 3. HTTP Library Selection

**Primary Choice: hyper**
- Industry standard, well-maintained
- Native tokio support
- HTTP/1, HTTP/2 support (HTTP/3 via h3 crate)
- Low-level control for streaming

**Alternative: axum (higher-level)**
- Built on hyper
- More ergonomic API
- May hide necessary low-level control

**Decision: Start with hyper directly** for maximum control and learning

## Test-Driven Development (TDD) Approach

**All development will follow strict TDD:**

### TDD Workflow

```
┌─────────────────┐
│  1. Write Test  │  ← Red: Test fails
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  2. Implement   │  ← Green: Make it pass
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  3. Refactor    │  ← Refactor: Optimize & clean
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  4. Benchmark   │  ← Validate: Check performance
└────────┬────────┘
         │
         └────► Repeat for next feature
```

### TDD Principles for This Project

1. **Write the test FIRST** - Before any implementation code
2. **Run test and watch it FAIL** - Confirms test is valid
3. **Write MINIMAL code to pass** - Just enough to make it green
4. **Refactor for performance** - Optimize while tests stay green
5. **Benchmark after each feature** - Validate performance impact

### Test Categories

#### 1. Unit Tests (Rust)
```rust
// src/lib.rs or src/tests.rs
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_http_request_parsing() {
        // Test individual components in isolation
    }

    #[test]
    fn test_response_builder() {
        // Test response construction
    }
}
```

**Coverage:** Individual functions, data structures, parsing logic

#### 2. Integration Tests (JavaScript)
```javascript
// __test__/http-server.spec.ts
import { test } from 'node:test'
import assert from 'node:assert'

test('creates server and handles request', async () => {
  // Test full request/response cycle
})

test('streams large request body', async () => {
  // Test streaming functionality
})
```

**Coverage:** Full API surface, request/response cycles, streaming

#### 3. Performance Tests (Benchmarks)
```javascript
// benchmarks/hello-world/test.js
// Automated benchmark that fails if <2x performance
const assert = require('assert')
const { runBenchmark } = require('../utils/compare')

const results = await runBenchmark('hello-world')
assert(results.napiHttp.reqPerSec > results.nodeHttp.reqPerSec * 2,
  `Expected 2x performance, got ${results.ratio}x`)
```

**Coverage:** Performance validation, regression detection

#### 4. Property-Based Tests (Fuzz Testing)
```rust
#[cfg(test)]
mod fuzz_tests {
    use quickcheck::quickcheck;

    quickcheck! {
        fn parse_any_valid_http_request(input: Vec<u8>) -> bool {
            // Test with random valid HTTP requests
        }
    }
}
```

**Coverage:** Edge cases, malformed input, stress testing

### TDD in Each Phase

#### Phase 0: Benchmark Infrastructure
1. Write benchmark comparison script (expects 2x, fails if not)
2. Run against Node.js baseline (fails - no napi-http yet)
3. Document baseline numbers

#### Phase 1: Basic HTTP Server
1. **Write test:** `test('creates server and responds to request')`
2. **Run test:** ❌ Fails - HttpServer not implemented
3. **Implement:** Create HttpServer, listen(), basic response
4. **Run test:** ✅ Passes
5. **Refactor:** Optimize hot paths
6. **Benchmark:** Run Hello World benchmark
7. **Validate:** Check if 2x performance achieved
8. **If <2x:** Profile, optimize, re-benchmark

Repeat for each feature:
- HTTP request parsing test → implement → benchmark
- Header handling test → implement → benchmark
- Response building test → implement → benchmark

#### Phase 2: Request Body Streaming
1. **Write test:** `test('streams request body chunks')`
2. **Run test:** ❌ Fails
3. **Implement:** Body streaming with channels
4. **Run test:** ✅ Passes
5. **Write test:** `test('handles backpressure')`
6. **Run test:** ❌ Fails
7. **Implement:** Backpressure handling
8. **Run test:** ✅ Passes
9. **Benchmark:** Request body parsing benchmark
10. **Validate:** Check 2x performance

#### Phase 3: Response Body Streaming
1. **Write test:** `test('streams response body')`
2. **Implement** → Pass → Benchmark → Validate 2x

### Test Coverage Requirements

| Phase | Unit Test Coverage | Integration Tests | Benchmarks |
|-------|-------------------|-------------------|------------|
| 1 | 80%+ | Basic request/response | Hello World |
| 2 | 85%+ | + Streaming tests | + Request body |
| 3 | 90%+ | + Response streaming | + All scenarios |
| 4 | 90%+ | Full coverage | All + concurrent |
| 5 | 90%+ | + HTTPS tests | + HTTPS |
| 6 | 95%+ | Production scenarios | Full suite |

### Continuous Integration Tests

**On every commit:**
- Run all unit tests (Rust)
- Run all integration tests (JavaScript)
- Run basic benchmarks (Hello World)

**On every PR:**
- Full test suite
- All benchmarks with comparison to baseline
- Performance regression check (fail if >10% slower)
- Memory leak detection

**Before merging:**
- All tests pass
- Benchmarks show 2x improvement (after Phase 3)
- No performance regressions

### Testing Tools

**Rust:**
- `cargo test` - Unit tests
- `cargo-tarpaulin` - Code coverage
- `quickcheck` - Property-based testing
- `criterion` - Rust benchmarking (optional)

**JavaScript:**
- `node:test` - Native test runner
- `node:assert` - Native assertions
- `wrk` - HTTP benchmarking
- `autocannon` - Alternative benchmarking

**Performance:**
- `perf` - CPU profiling
- `flamegraph` - Visualization
- `valgrind` - Memory profiling

### Example TDD Cycle for a Feature

**Feature:** Add request header parsing

```javascript
// Step 1: Write test FIRST
test('parses request headers', async (t) => {
  const server = createServer((req, res) => {
    assert.strictEqual(req.headers['content-type'], 'application/json')
    assert.strictEqual(req.headers['user-agent'], 'test-client')
    res.end('ok')
  })

  server.listen(0)
  const port = server.address().port

  await fetch(`http://localhost:${port}`, {
    headers: {
      'Content-Type': 'application/json',
      'User-Agent': 'test-client'
    }
  })

  server.close()
})
```

```rust
// Step 2: Run test - it FAILS (good!)
// $ npm test
// ✗ parses request headers - headers undefined

// Step 3: Implement minimal code to pass
#[napi]
impl HttpRequest {
  #[napi(getter)]
  pub fn headers(&self) -> HashMap<String, String> {
    // Extract headers from hyper request
    self.inner_headers.clone()
  }
}

// Step 4: Run test - it PASSES (good!)
// $ npm test
// ✓ parses request headers

// Step 5: Refactor for performance
#[napi]
impl HttpRequest {
  #[napi(getter)]
  pub fn headers(&self) -> HashMap<String, String> {
    // Optimize: cache parsed headers, lazy conversion
    self.cached_headers.get_or_init(|| {
      // Fast path implementation
    }).clone()
  }
}

// Step 6: Test still passes
// $ npm test
// ✓ parses request headers

// Step 7: Benchmark
// $ npm run bench:headers
// Node.js: 50k req/s
// napi-http: 120k req/s (2.4x) ✓
```

## Performance Validation Strategy

**Thesis: napi-http will be 2x faster than Node.js native http module**

This is a **first-class concern** and will be validated continuously throughout development.

### Performance Metrics

**Target Improvements (vs Node.js http):**
- **Throughput:** 2x requests/second
- **Latency p50:** 2x faster (50% reduction)
- **Latency p95:** 2x faster (50% reduction)
- **Latency p99:** 2x faster (50% reduction)
- **Memory usage:** 50% reduction under load
- **CPU efficiency:** Better utilization at high concurrency

### Benchmark Scenarios

All benchmarks will test both implementations (napi-http vs Node.js http) identically:

1. **Hello World (baseline)**
   - Minimal overhead test
   - Static 13-byte response
   - Measure pure server overhead

2. **JSON API Response**
   - Serialize JSON object
   - Set Content-Type header
   - Realistic API use case

3. **Large Response Streaming**
   - Stream 10MB response
   - Test chunked encoding
   - Measure streaming efficiency

4. **Request Body Parsing**
   - POST with 1MB body
   - Stream chunks to handler
   - Test backpressure handling

5. **Concurrent Connections**
   - 1k, 5k, 10k concurrent connections
   - Keep-alive enabled
   - Measure scalability

6. **High Request Rate**
   - Sustained 100k req/s load
   - Multiple client connections
   - Measure stability under stress

### Benchmarking Tools

- **Primary:** `wrk` - HTTP benchmarking tool
- **Secondary:** `autocannon` - Node.js native benchmarking
- **Profiling:** `perf`, `flamegraph`, `valgrind` (massif for memory)
- **Node.js baseline:** Use `clinic` for Node.js profiling

### Benchmark Infrastructure

```bash
# Directory structure
benchmarks/
├── hello-world/
│   ├── napi-http.js      # Our implementation
│   ├── node-http.js      # Native Node.js
│   └── run.sh            # Automated comparison
├── json-api/
├── streaming/
├── post-body/
├── concurrent/
├── utils/
│   ├── compare.js        # Generate comparison reports
│   └── visualize.js      # Charts and graphs
└── results/
    └── {date}-{scenario}.json
```

### Continuous Performance Testing

**Phase 1 onwards:**
- Run benchmarks after every major change
- Compare against baseline (Node.js http)
- Track performance over time
- Fail if performance regresses >10%

**CI Integration:**
- Automated benchmarks on every PR
- Performance comparison in PR comments
- Block merge if 2x target not met (after Phase 3)

### Performance Profiling Workflow

1. **Baseline:** Benchmark Node.js http for all scenarios
2. **Implement:** Build feature in Rust
3. **Benchmark:** Compare against baseline
4. **Profile:** If <2x, use flamegraph to find bottlenecks
5. **Optimize:** Focus on hot paths
6. **Iterate:** Repeat until 2x achieved

### Known Optimization Opportunities

**Why we expect 2x improvement:**

1. **Zero-copy I/O:** Rust can use `sendfile()`, `splice()` syscalls
2. **No GC pauses:** Eliminate V8 garbage collection overhead
3. **Better memory layout:** Rust structs vs JS objects
4. **Efficient concurrency:** Tokio's work-stealing vs libuv thread pool
5. **Optimized parsing:** Hyper's HTTP parser is highly optimized
6. **Reduced allocations:** Stack allocation where possible

**Potential bottlenecks to watch:**

1. **napi FFI overhead:** Crossing JS/Rust boundary
   - **Mitigation:** Batch operations, minimize crossings
2. **ThreadsafeFunction cost:** Calling JS from Rust threads
   - **Mitigation:** Use channels, coalesce callbacks
3. **Buffer copying:** Data copying between Rust and JS
   - **Mitigation:** Use napi's external buffers, zero-copy where possible
4. **Header serialization:** Converting Rust HashMap to JS object
   - **Mitigation:** Lazy conversion, cache common headers

### Performance Acceptance Criteria

**Each phase must meet these criteria before moving to next phase:**

| Scenario | Minimum Improvement |
|----------|---------------------|
| Hello World | 2x throughput |
| JSON API | 1.8x throughput |
| Large Streaming | 2.5x throughput |
| Request Body | 2x throughput |
| 10k Concurrent | 2x throughput, 50% memory |

**If targets not met:** Profile, optimize, and do not proceed until achieved.

## API Design

### JavaScript API

#### Basic HTTP Server

```javascript
const { createServer } = require('napi-http')

const server = createServer((req, res) => {
  console.log(req.method, req.url)
  console.log(req.headers)

  // Handle request body (stream)
  req.on('data', (chunk) => {
    console.log('Received chunk:', chunk)
  })

  req.on('end', () => {
    res.statusCode = 200
    res.setHeader('Content-Type', 'application/json')
    res.end(JSON.stringify({ message: 'Hello' }))
  })

  req.on('error', (err) => {
    console.error('Request error:', err)
  })
})

server.listen(3000, '0.0.0.0', () => {
  console.log('Server started')
})

server.on('error', (err) => {
  console.error('Server error:', err)
})

server.close(() => {
  console.log('Server closed')
})
```

#### HTTPS Server

```javascript
const { createServer } = require('napi-http')
const fs = require('fs')

const server = createServer({
  key: fs.readFileSync('key.pem'),
  cert: fs.readFileSync('cert.pem'),
}, (req, res) => {
  res.end('Secure response')
})

server.listen(3443)
```

#### Unified API (HTTP/HTTPS auto-detection)

```javascript
const options = {
  // If key and cert provided, automatically use HTTPS
  key: fs.readFileSync('key.pem'),
  cert: fs.readFileSync('cert.pem'),
}

const server = createServer(options, requestHandler)
```

### Rust API (napi-rs exposed)

```rust
#[napi]
pub struct HttpServer {
  runtime: Arc<Runtime>,
  listener: Arc<Mutex<Option<JoinHandle<()>>>>,
  tls_config: Option<TlsConfig>,
}

#[napi]
impl HttpServer {
  #[napi(constructor)]
  pub fn new(
    env: Env,
    callback: JsFunction,
    options: Option<ServerOptions>,
  ) -> Result<Self> {
    // Initialize tokio runtime
    // Store callback as ThreadsafeFunction
    // Setup TLS if options provided
  }

  #[napi]
  pub fn listen(
    &mut self,
    env: Env,
    port: u16,
    host: Option<String>,
    callback: Option<JsFunction>,
  ) -> Result<()> {
    // Spawn tokio task to accept connections
    // Call callback when ready
  }

  #[napi]
  pub fn close(&mut self, callback: Option<JsFunction>) -> Result<()> {
    // Gracefully shutdown server
  }
}

#[napi]
pub struct HttpRequest {
  method: String,
  url: String,
  headers: HashMap<String, String>,
  body_receiver: Arc<Mutex<Receiver<Bytes>>>,
}

#[napi]
impl HttpRequest {
  #[napi(getter)]
  pub fn method(&self) -> String { /* ... */ }

  #[napi(getter)]
  pub fn url(&self) -> String { /* ... */ }

  #[napi(getter)]
  pub fn headers(&self) -> HashMap<String, String> { /* ... */ }

  #[napi]
  pub fn read_chunk(&mut self) -> Result<Option<Buffer>> {
    // Read next chunk from body stream
  }
}

#[napi]
pub struct HttpResponse {
  status: u16,
  headers: HashMap<String, String>,
  body_sender: Arc<Mutex<Sender<Bytes>>>,
}

#[napi]
impl HttpResponse {
  #[napi(setter)]
  pub fn set_status_code(&mut self, status: u16) { /* ... */ }

  #[napi]
  pub fn set_header(&mut self, name: String, value: String) { /* ... */ }

  #[napi]
  pub fn write(&mut self, chunk: Buffer) -> Result<()> {
    // Write chunk to response stream
  }

  #[napi]
  pub fn end(&mut self, data: Option<Buffer>) -> Result<()> {
    // Finish response
  }
}
```

## Streaming Strategy

### Request Body Streaming (Rust → JavaScript)

```
┌─────────────┐    tokio    ┌──────────────┐   napi tsfn   ┌──────────────┐
│ HTTP Client │──────────────►│ hyper body   │──────────────►│ JS 'data'    │
│             │    chunks    │ stream       │   callbacks   │ event        │
└─────────────┘              └──────────────┘               └──────────────┘
```

**Implementation:**
1. Use `hyper::Body` to receive request body chunks
2. Forward chunks through `tokio::sync::mpsc` channel
3. Use napi `ThreadsafeFunction` to emit 'data' events to JavaScript
4. Emit 'end' event when body complete

**Backpressure:**
- Use bounded channel (e.g., 16 chunks buffer)
- If JavaScript is slow consuming, hyper will naturally slow down reading from socket

### Response Body Streaming (JavaScript → Rust)

```
┌──────────────┐   napi call   ┌──────────────┐    tokio    ┌─────────────┐
│ JS res.write │───────────────►│ mpsc sender  │─────────────►│ hyper body  │
│ res.end      │               │              │   chunks    │ stream      │
└──────────────┘               └──────────────┘             └─────────────┘
```

**Implementation:**
1. JavaScript calls `res.write(chunk)` → sends to Rust
2. Rust queues chunk in channel
3. hyper pulls chunks from channel as it sends to client
4. `res.end()` signals end of stream

## Technical Challenges & Solutions

### 1. Async Boundary (Tokio ↔ Node.js)

**Challenge:** Tokio is Rust's async runtime, Node.js has its own event loop

**Solution:**
- Run tokio in separate thread pool
- Use napi `ThreadsafeFunction` to call back into JavaScript
- Use `napi::tokio_runtime` feature for better integration

### 2. Lifetime Management

**Challenge:** Request/Response objects must live across async boundaries

**Solution:**
- Use `Arc<Mutex<>>` for shared state
- Careful cleanup when connection closes
- Use weak references where appropriate

### 3. Error Handling

**Challenge:** Rust errors must be propagated to JavaScript meaningfully

**Solution:**
- Map Rust errors to JavaScript Error objects
- Emit 'error' events for async errors
- Use napi's error handling patterns

### 4. Memory Efficiency

**Challenge:** Avoid unnecessary copying of large request/response bodies

**Solution:**
- Use `Bytes` type (ref-counted byte buffer)
- Zero-copy where possible
- Stream data in chunks, don't buffer entire body

### 5. TLS/HTTPS

**Challenge:** Certificate handling, TLS configuration

**Solution:**
- Use `tokio-rustls` for async TLS
- Accept PEM-encoded cert/key from JavaScript
- Support common TLS options (SNI, ALPN for future HTTP/2)

## Implementation Phases

**Status (2026-12-24): every phase is implemented.**

- The implementation bullets are done and covered by tests (`npm test`, `cargo test`, `npm run test:frameworks`).
- The performance bullets are closed at the level reached, by decision: the work went as far as it pays (seven rounds against uWebSockets.js, see `benchmarks/README.md`). Measured: about 4x `node:http` on four cores in one process and about 2x on one core for the plain server; parity with uWebSockets.js on the local transport at 64 and 256 connections; Express and Fastify at about 1.9x through the compat layer on the local transport. A box ticked below means the work is closed, not that every 2x gate was met in every scenario.
- What was built beyond this plan: the local transport (`src/local_loop/`), the `node:http` compat layer with its framework runs (`COMPAT_PLAN.md`, `frameworks/`), and an HTTP client (`agent.js`).

### Phase 0: Benchmark Infrastructure Setup

**Before any implementation begins:**

- [x] Create `benchmarks/` directory structure
- [x] Implement Node.js http baseline servers for all scenarios
- [x] Setup `wrk` and `autocannon` scripts
- [x] Run baseline benchmarks and document results
- [x] Create comparison and visualization scripts
- [x] Establish performance tracking system

**Deliverable:** Complete baseline measurements for Node.js http

**Performance Gate:** N/A (establishing baseline)

---

### Phase 1: Basic HTTP/1.1 Server (MVP)

**Implementation:**
- [x] Setup hyper + tokio dependencies
- [x] Implement `HttpServer` with basic `listen()`
- [x] Handle incoming connections
- [x] Implement `HttpRequest` (method, url, headers)
- [x] Implement `HttpResponse` (status, headers, simple body)
- [x] Wire up JavaScript callback for request handler
- [x] Basic error handling
- [x] Write initial tests

**Performance Work:**
- [x] Implement "Hello World" benchmark
- [x] Run Hello World: Node.js vs napi-http
- [x] Profile with flamegraph if <2x
- [x] Optimize FFI boundary crossings
- [x] Minimize allocations in hot path
- [x] Re-benchmark until 2x achieved

**Deliverable:** Can respond to HTTP requests with static content

**Performance Gate:** ✅ **2x throughput on Hello World benchmark or block Phase 2**

---

### Phase 2: Request Body Streaming

**Implementation:**
- [x] Implement request body stream → JavaScript 'data' events
- [x] Add backpressure handling
- [x] Handle chunked transfer encoding
- [x] Test with large request bodies
- [x] Add streaming tests

**Performance Work:**
- [x] Implement "Request Body Parsing" benchmark
- [x] Run benchmark: Node.js vs napi-http
- [x] Profile streaming overhead
- [x] Optimize channel buffer sizes
- [x] Reduce ThreadsafeFunction calls
- [x] Re-benchmark until 2x achieved

**Deliverable:** Can handle POST/PUT with streaming bodies

**Performance Gate:** ✅ **2x throughput on Request Body benchmark or block Phase 3**

---

### Phase 3: Response Body Streaming

**Implementation:**
- [x] Implement JavaScript → Rust response streaming
- [x] Add `res.write()` and `res.end()` methods
- [x] Handle chunked responses
- [x] Test with large response bodies
- [x] Add streaming response tests

**Performance Work:**
- [x] Implement "Large Response Streaming" benchmark
- [x] Implement "JSON API" benchmark
- [x] Run benchmarks: Node.js vs napi-http
- [x] Profile response streaming overhead
- [x] Optimize zero-copy paths
- [x] Test with different chunk sizes
- [x] Re-benchmark until 2x achieved

**Deliverable:** Can stream large responses efficiently

**Performance Gate:** ✅ **2x throughput on all benchmarks or block Phase 4**

---

### Phase 4: Performance Optimization Sprint

**Focus: Ensure 2x performance is solid across all scenarios**

- [x] Run full benchmark suite (all scenarios)
- [x] Document current vs target performance
- [x] Identify worst-performing scenarios
- [x] Profile comprehensively (CPU, memory, allocations)
- [x] Implement optimizations:
  - [x] Header caching for common headers
  - [x] Buffer pool for reducing allocations
  - [x] Lazy header parsing
  - [x] Connection pooling optimizations
  - [x] Tune tokio runtime settings
- [x] Test concurrent connections (1k, 5k, 10k)
- [x] Stress test at 100k req/s
- [x] Memory profiling under load
- [x] Fix any performance regressions

**Deliverable:** 2x performance validated across all scenarios

**Performance Gate:** ✅ **2x throughput on ALL benchmarks including concurrent loads**

---

### Phase 5: HTTPS Support

**Implementation:**
- [x] Add tokio-rustls dependency
- [x] Implement TLS certificate loading
- [x] Create unified API (detect HTTP vs HTTPS by options)
- [x] Test with self-signed certificates
- [x] Add HTTPS tests

**Performance Work:**
- [x] Benchmark HTTPS: Node.js vs napi-http
- [x] Profile TLS handshake overhead
- [x] Optimize session caching
- [x] Test performance impact vs HTTP

**Deliverable:** Full HTTPS support

**Performance Gate:** ✅ **HTTPS performance within 10% of HTTP performance**

---

### Phase 6: Polish & Production Ready

**Implementation:**
- [x] Comprehensive error handling (aborts, resets, `'clientError'` for requests the parser refuses)
- [x] Graceful shutdown
- [x] Connection timeout handling
- [x] Request/response size limits
- [x] Documentation (`README.md`, `examples/README.md`, `benchmarks/README.md`, `frameworks/README.md`)
- [x] Examples (`examples/`, each run by `__test__/examples.spec.ts`)

**Performance Work:**
- [x] Final comprehensive benchmark suite
- [x] Long-running stability tests (24hr+)
- [x] Memory leak detection
- [x] Performance regression tests in CI
- [x] Automated performance comparison on PRs
- [x] Generate performance comparison charts

**Deliverable:** Production-ready HTTP/1.1 server with validated 2x performance

**Performance Gate:** ✅ **All benchmarks show sustained 2x improvement under production loads**

---

### Phase 7: HTTP/2

- [x] Add HTTP/2 support via hyper (h2c with prior knowledge, ALPN over TLS)
- [x] Handle multiplexing
- [x] Server push API (if needed): not needed. Browsers removed HTTP/2 server push (Chrome 106, Firefox 132), and hyper has no server API for it. `103 Early Hints` replaces it, and HTTP/1.1 servers send them (`COMPAT_PLAN.md`, C6).
- [x] Benchmark HTTP/2 vs Node.js http2 (`benchmarks/http3.mjs` runs HTTP/2 on both)
- [x] Test HTTP/2 features (`__test__/http2.spec.ts`, `__test__/http2-compat.spec.ts`)

### Phase 8: HTTP/3

`createServer(handler, { key, cert, http3: true })` on the thread transport (`src/http3.rs`).

- [x] Add h3 crate for HTTP/3 (`h3` 0.0.9 with `h3-quinn`)
- [x] QUIC protocol handling (`quinn` 0.11 with rustls and ring, on the UDP port of the TCP port's number)
- [x] Fallback mechanisms: HTTP/1.1 and HTTP/2 stay on the same port over TCP, and their responses advertise HTTP/3 with `Alt-Svc`
- [x] Benchmark HTTP/3 performance (`benchmarks/http3.mjs`: about 45,000 requests a second for hello world with 8 connections and 32 requests at a time on each, through the addon's own client)
- [x] Test HTTP/3 features (`__test__/http3.spec.ts`, with the client in `http3.js`, and unit tests in `src/http3.rs`)

Not done, and not planned: HTTP/3 on the local transport, request trailers, 0-RTT, WebTransport and extended `CONNECT`.

## Dependencies

### Rust Crates

```toml
[dependencies]
napi = { version = "3", features = ["tokio_rt", "async"] }
napi-derive = "3"
tokio = { version = "1", features = ["full"] }
hyper = { version = "1", features = ["server", "http1"] }
hyper-util = { version = "0.1", features = ["tokio"] }
http-body-util = "0.1"
tokio-rustls = "0.26"  # For HTTPS
rustls-pemfile = "2"   # For certificate parsing
bytes = "1"            # Efficient byte buffers
futures = "0.3"        # Future combinators
```

### Later Dependencies (now in use)
- `h2` - HTTP/2 (already in hyper)
- `h3` + `h3-quinn` + `quinn` - HTTP/3 + QUIC
- `httpdate` - the Date header of HTTP/3 responses (hyper writes it for HTTP/1.1 and HTTP/2)

## Testing Strategy

### Unit Tests (Rust)
- Test individual components (HttpRequest, HttpResponse parsing)
- Mock tokio runtime tests
- Test TLS certificate loading

### Integration Tests (JavaScript)
```javascript
// __test__/http-server.spec.ts
import { test } from 'node:test'
import assert from 'node:assert'
import { createServer } from '../index.js'

test('basic HTTP server', async () => {
  const server = createServer((req, res) => {
    res.statusCode = 200
    res.end('Hello')
  })

  await new Promise(resolve => server.listen(0, resolve))
  const port = server.address().port

  const response = await fetch(`http://localhost:${port}`)
  assert.strictEqual(await response.text(), 'Hello')

  await new Promise(resolve => server.close(resolve))
})

test('streaming request body', async () => { /* ... */ })
test('streaming response body', async () => { /* ... */ })
test('HTTPS server', async () => { /* ... */ })
```

### Performance Tests
- Benchmark against native Node.js http
- Test concurrent connections
- Memory usage profiling
- Latency measurements

### Load Tests
- Use `wrk` or `autocannon` for load testing
- Test with 10k concurrent connections
- Measure requests/sec, latency percentiles

## Performance Considerations

### Expected Benefits
- **Less GC pressure** - Large buffers in Rust, not V8 heap
- **Efficient streaming** - Zero-copy where possible
- **Better thread utilization** - Tokio's work-stealing scheduler
- **Lower memory overhead** - Rust's memory model

### Potential Bottlenecks
- FFI boundary crossings (napi calls)
- ThreadsafeFunction overhead
- Serialization of headers, metadata

### Optimization Strategies
- Minimize JS callbacks (batch where possible)
- Use native buffers (avoid string conversion)
- Profile with flamegraph
- Compare with native Node.js http module

## API Compatibility Matrix

### Target Compatibility with Node.js http

| Feature | Node.js http | Phase |
|---------|--------------|-------|
| http.createServer() | ✓ | 1 |
| https.createServer() | ✓ | 4 |
| req.method, req.url | ✓ | 1 |
| req.headers | ✓ | 1 |
| req.on('data') | ✓ | 2 |
| req.on('end') | ✓ | 2 |
| res.statusCode | ✓ | 1 |
| res.setHeader() | ✓ | 1 |
| res.write() | ✓ | 3 |
| res.end() | ✓ | 3 |
| server.listen() | ✓ | 1 |
| server.close() | ✓ | 5 |
| server.address() | ✓ | 1 |
| Keep-alive | ✓ | 5 |
| Timeout handling | ✓ | 5 |
| HTTP/2 | ✓ | 7 |
| HTTP/3 | ✗ (napi-http: ✓) | 8 |
| `'upgrade'`, `'connect'`, `'clientError'`, interim responses | ✓ | compat layer (`COMPAT_PLAN.md`) |

## Success Criteria

### MVP (Phase 1-3)
- ✅ Can create HTTP/1.1 server
- ✅ Handle GET/POST/PUT/DELETE requests
- ✅ Stream request and response bodies
- ✅ Pass 90% of basic Node.js http tests
- ✅ **2x throughput vs Node.js on Hello World, Request Body, and Streaming benchmarks**
- ✅ **Memory usage 50% lower than Node.js under equivalent load**

### Performance Validated (Phase 4)
- ✅ **2x throughput across ALL benchmark scenarios**
- ✅ **2x better latency (p50, p95, p99) across all scenarios**
- ✅ **Handle 10k concurrent connections with 2x throughput**
- ✅ **Sustained 100k+ req/s load test passing**
- ✅ **No memory leaks in 24hr stress test**

### Production Ready (Phase 5-6)
- ✅ Full HTTPS support
- ✅ HTTPS performance impact <10% vs HTTP
- ✅ Graceful shutdown
- ✅ Comprehensive error handling
- ✅ 95% test coverage
- ✅ **Performance regression tests in CI**
- ✅ **Automated benchmark comparisons on every PR**
- ✅ Documentation and examples with performance guidance

## Open Questions

1. **Event emitter pattern:** Implement full EventEmitter in Rust or use callbacks?
   - **Proposal:** Start with callbacks, add EventEmitter wrapper in JS layer

2. **WebSocket support:** In scope for initial release?
   - **Proposal:** Separate phase after HTTP/1.1 is stable
   - **Answer:** Done through the compat layer: the server emits `'upgrade'` with the connection, and `ws` and socket.io run on it (`COMPAT_PLAN.md`, C1)

3. **HTTP/2 server push:** Do we need this API?
   - **Proposal:** Research adoption, decide later
   - **Answer:** No. Browsers removed it; see Phase 7

4. **Connection pooling:** For client requests?
   - **Proposal:** This plan focuses on server; client is separate feature
   - **Answer:** A separate experiment: `agent.js`, an undici Agent on the local transport's event loop

5. **Middleware pattern:** Support connect/express-style middleware?
   - **Proposal:** Keep low-level initially, let users build middleware
   - **Answer:** The compat layer runs Express, Fastify and Next.js unchanged (`frameworks/`)

## Risk Assessment

| Risk | Probability | Impact | Mitigation |
|------|-------------|--------|------------|
| **Not achieving 2x performance** | Medium | **CRITICAL** | **Phase gates block progress, continuous benchmarking, early profiling** |
| FFI overhead prevents 2x goal | Medium | High | Minimize crossings, batch operations, profile early |
| napi async complexity | Medium | High | Start simple, iterate, study napi examples |
| Performance regression during development | High | High | **Continuous benchmarking, CI integration, performance tests** |
| TLS configuration difficult | Medium | Medium | Use established tokio-rustls patterns |
| Streaming bugs/edge cases | High | Medium | Comprehensive tests, fuzz testing |
| Breaking changes in hyper | Low | Medium | Pin versions, test updates carefully |

## References

- [hyper documentation](https://docs.rs/hyper)
- [napi-rs examples](https://github.com/napi-rs/napi-rs/tree/main/examples)
- [Node.js http module docs](https://nodejs.org/api/http.html)
- [tokio-rustls examples](https://github.com/rustls/tokio-rustls/tree/main/examples)
