# HTTP Server Implementation Plan

## Overview

Implement a high-performance HTTP server in Rust using tokio and expose it to Node.js through napi-rs bindings. The API should be familiar to Node.js developers (similar to `http.createServer`) while leveraging Rust's performance and safety guarantees.

## Goals

- **HTTP/1.1 support** (initial release)
- **Future-proof architecture** for HTTP/2 and HTTP/3
- **Node.js-compatible API** similar to `http.createServer()` and `https.createServer()`
- **Streaming request bodies** to/from JavaScript
- **Performance** competitive with or better than native Node.js HTTP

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

### Phase 1: Basic HTTP/1.1 Server (MVP)

- [ ] Setup hyper + tokio dependencies
- [ ] Implement `HttpServer` with basic `listen()`
- [ ] Handle incoming connections
- [ ] Implement `HttpRequest` (method, url, headers)
- [ ] Implement `HttpResponse` (status, headers, simple body)
- [ ] Wire up JavaScript callback for request handler
- [ ] Basic error handling
- [ ] Write initial tests

**Deliverable:** Can respond to HTTP requests with static content

### Phase 2: Request Body Streaming

- [ ] Implement request body stream → JavaScript 'data' events
- [ ] Add backpressure handling
- [ ] Handle chunked transfer encoding
- [ ] Test with large request bodies
- [ ] Add streaming tests

**Deliverable:** Can handle POST/PUT with streaming bodies

### Phase 3: Response Body Streaming

- [ ] Implement JavaScript → Rust response streaming
- [ ] Add `res.write()` and `res.end()` methods
- [ ] Handle chunked responses
- [ ] Test with large response bodies
- [ ] Add streaming response tests

**Deliverable:** Can stream large responses efficiently

### Phase 4: HTTPS Support

- [ ] Add tokio-rustls dependency
- [ ] Implement TLS certificate loading
- [ ] Create unified API (detect HTTP vs HTTPS by options)
- [ ] Test with self-signed certificates
- [ ] Add HTTPS tests

**Deliverable:** Full HTTPS support

### Phase 5: Polish & Production Ready

- [ ] Comprehensive error handling
- [ ] Graceful shutdown
- [ ] Connection timeout handling
- [ ] Request/response size limits
- [ ] Performance benchmarking vs Node.js http
- [ ] Documentation
- [ ] Examples

**Deliverable:** Production-ready HTTP/1.1 server

### Phase 6: Future - HTTP/2

- [ ] Add HTTP/2 support via hyper
- [ ] Handle multiplexing
- [ ] Server push API (if needed)
- [ ] Test HTTP/2 features

### Phase 7: Future - HTTP/3

- [ ] Add h3 crate for HTTP/3
- [ ] QUIC protocol handling
- [ ] Fallback mechanisms
- [ ] Test HTTP/3 features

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

### Future Dependencies
- `h2` - HTTP/2 (already in hyper)
- `h3` + `quinn` - HTTP/3 + QUIC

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
| HTTP/2 | ✓ | 6 |
| HTTP/3 | ✗ | 7 |

## Success Criteria

### MVP (Phase 1-3)
- ✅ Can create HTTP/1.1 server
- ✅ Handle GET/POST/PUT/DELETE requests
- ✅ Stream request and response bodies
- ✅ Pass 90% of basic Node.js http tests
- ✅ Performance within 80% of Node.js http

### Production Ready (Phase 4-5)
- ✅ Full HTTPS support
- ✅ Graceful shutdown
- ✅ Comprehensive error handling
- ✅ 95% test coverage
- ✅ Performance matches or exceeds Node.js http
- ✅ Documentation and examples

## Open Questions

1. **Event emitter pattern:** Implement full EventEmitter in Rust or use callbacks?
   - **Proposal:** Start with callbacks, add EventEmitter wrapper in JS layer

2. **WebSocket support:** In scope for initial release?
   - **Proposal:** Separate phase after HTTP/1.1 is stable

3. **HTTP/2 server push:** Do we need this API?
   - **Proposal:** Research adoption, decide later

4. **Connection pooling:** For client requests?
   - **Proposal:** This plan focuses on server; client is separate feature

5. **Middleware pattern:** Support connect/express-style middleware?
   - **Proposal:** Keep low-level initially, let users build middleware

## Risk Assessment

| Risk | Probability | Impact | Mitigation |
|------|-------------|--------|------------|
| napi async complexity | Medium | High | Start simple, iterate, study napi examples |
| Performance worse than Node.js | Low | High | Benchmark early, optimize hot paths |
| TLS configuration difficult | Medium | Medium | Use established tokio-rustls patterns |
| Streaming bugs/edge cases | High | Medium | Comprehensive tests, fuzz testing |
| Breaking changes in hyper | Low | Medium | Pin versions, test updates carefully |

## References

- [hyper documentation](https://docs.rs/hyper)
- [napi-rs examples](https://github.com/napi-rs/napi-rs/tree/main/examples)
- [Node.js http module docs](https://nodejs.org/api/http.html)
- [tokio-rustls examples](https://github.com/rustls/tokio-rustls/tree/main/examples)
