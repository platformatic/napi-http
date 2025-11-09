# napi-http Optimization Plan

**Goal:** Close the 27% performance gap with uWebSockets.js (86k → 117k req/s)

**Current Performance:**
- uWebSockets.js: 116,973 req/s @ 0.85ms latency
- napi-http: 86,542 req/s @ 1.40ms latency (73% of uWS)
- Gap: ~30,000 req/s (35% improvement needed)

## Bottleneck Analysis

### Critical Path (per request):

```rust
// Line 221-229: String allocations (HOT!)
let method = req.method().to_string();  // ❌ Allocation
let uri = req.uri().to_string();        // ❌ Allocation

let mut headers = HashMap::new();       // ❌ Allocation
for (name, value) in req.headers() {
  headers.insert(name.to_string(), value_str.to_string()); // ❌ 2x allocations per header
}

// Line 237-238: Response allocation + clone
let http_response = HttpResponse::new();
let response_clone = http_response.clone(); // ❌ Arc clone (cheap but unnecessary)

// Line 241: Channel allocation
let (done_tx, done_rx) = oneshot::channel(); // ❌ Per-request allocation

// Line 245-247: Async mutex lock
let mut done_tx_lock = http_response.done_tx.lock().await; // ❌ Lock acquisition
*done_tx_lock = Some(done_tx);

// Line 250: ThreadsafeFunction call
(*handler)(http_request, http_response); // ❌ FFI + napi overhead

// Line 253: Await channel
let _ = done_rx.await; // ❌ Synchronization overhead

// Line 255: Build response with multiple locks
response_clone.build().await // ❌ 3 mutex locks inside
```

### HttpResponse::build() overhead (line 116-129):

```rust
async fn build(&self) -> Response<Full<Bytes>> {
  let status_code = *self.status_code.lock().await;     // ❌ Lock 1
  let headers = self.headers.lock().await.clone();      // ❌ Lock 2 + clone HashMap
  let body = self.body.lock().await.clone();            // ❌ Lock 3 + clone String

  let mut response = Response::builder().status(status_code);

  for (name, value) in headers {                        // ❌ Iterate all headers
    response = response.header(name, value);
  }

  let body_bytes = body.unwrap_or_default();
  response.body(Full::new(Bytes::from(body_bytes))).unwrap()
}
```

## Optimization Strategies (Priority Order)

### 🔥 **High Impact** (20-30% gains each)

#### 1. Eliminate Response Clone (`response_clone`)
**Problem:** Lines 237-238, 255
```rust
let http_response = HttpResponse::new();
let response_clone = http_response.clone(); // Unnecessary!
// ...
Ok::<_, hyper::Error>(response_clone.build().await)
```

**Solution:** Use single response reference
```rust
let http_response = Arc::new(HttpResponse::new());
let response_ref = http_response.clone();
// Pass response_ref to handler, use http_response.build()
```

**Expected gain:** ~5% (reduces Arc reference counting)

---

#### 2. Batch Mutex Locks in build()
**Problem:** 3 separate async mutex locks (lines 117-119)

**Solution:** Single lock with combined state
```rust
struct ResponseState {
  status_code: u16,
  headers: HashMap<String, String>,
  body: Option<String>,
}

pub struct HttpResponse {
  state: Arc<Mutex<ResponseState>>,
  done_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

async fn build(&self) -> Response<Full<Bytes>> {
  let state = self.state.lock().await;  // Single lock!
  // Build response from state
}
```

**Expected gain:** 10-15% (fewer lock acquisitions, better cache locality)

---

#### 3. Reduce String Allocations
**Problem:** Lines 221-228 allocate strings unnecessarily

**Current:**
```rust
let method = req.method().to_string();  // Always allocates
let uri = req.uri().to_string();        // Always allocates
```

**Solution A:** Stack-allocated small strings
```rust
use smallvec::SmallString;

// Most methods fit in 8 bytes ("GET", "POST", etc)
let method = SmallString::<[u8; 8]>::from_str(req.method().as_str());

// Most URIs under 128 bytes
let uri = SmallString::<[u8; 128]>::from_str(req.uri().to_string());
```

**Solution B:** Static string interning for methods
```rust
fn intern_method(method: &Method) -> &'static str {
  match method {
    &Method::GET => "GET",
    &Method::POST => "POST",
    &Method::PUT => "PUT",
    &Method::DELETE => "DELETE",
    // ... etc
    _ => method.as_str(), // Fallback
  }
}
```

**Expected gain:** 15-20% (massive reduction in allocations)

---

#### 4. Lazy Header Parsing
**Problem:** Lines 224-229 parse ALL headers into HashMap

**Solution:** Only parse headers when accessed
```rust
pub struct HttpRequest {
  method: String,
  url: String,
  raw_headers: HeaderMap,  // Store hyper's HeaderMap directly
  parsed_headers: Arc<Mutex<Option<HashMap<String, String>>>>,
}

#[napi(getter)]
pub fn headers(&self) -> HashMap<String, String> {
  // Lazy parse only when JavaScript accesses .headers
  let mut cache = self.parsed_headers.blocking_lock();
  cache.get_or_insert_with(|| {
    self.raw_headers.iter()
      .filter_map(|(name, value)| {
        value.to_str().ok()
          .map(|v| (name.to_string(), v.to_string()))
      })
      .collect()
  }).clone()
}
```

**Expected gain:** 20-25% (most requests don't access headers)

---

### ⚡ **Medium Impact** (5-10% gains each)

#### 5. Use NonBlocking ThreadsafeFunction Mode
**Problem:** Line 351 uses `Blocking` mode

**Current:**
```rust
tsfn.call(data, ThreadsafeFunctionCallMode::Blocking);
```

**Solution:**
```rust
tsfn.call(data, ThreadsafeFunctionCallMode::NonBlocking);
```

**Expected gain:** 5-8% (avoids blocking Rust thread while JS executes)

---

#### 6. Pool Oneshot Channels
**Problem:** Line 241 allocates new channel per request

**Solution:** Channel pool with pre-allocated channels
```rust
use tokio::sync::mpsc;

// Use bounded channel pool
struct ChannelPool {
  tx: mpsc::Sender<oneshot::Sender<()>>,
  rx: Mutex<mpsc::Receiver<oneshot::Sender<()>>>,
}

impl ChannelPool {
  fn new(size: usize) -> Self {
    let (tx, rx) = mpsc::channel(size);
    // Pre-allocate channels
    for _ in 0..size {
      let (done_tx, _) = oneshot::channel();
      tx.try_send(done_tx).ok();
    }
    Self { tx, rx: Mutex::new(rx) }
  }

  async fn get(&self) -> oneshot::Sender<()> {
    self.rx.lock().await.recv().await.unwrap_or_else(|| {
      let (tx, _) = oneshot::channel();
      tx
    })
  }

  async fn return_sender(&self, tx: oneshot::Sender<()>) {
    self.tx.send(tx).await.ok();
  }
}
```

**Expected gain:** 5-7% (reduces allocations)

---

#### 7. Optimize Response Building
**Problem:** Lines 107-114 iterate headers and build response dynamically

**Solution:** Pre-build response parts
```rust
// For simple responses (no custom headers, 200 status)
if status_code == 200 && headers.is_empty() {
  // Fast path: pre-built response
  return Response::builder()
    .status(200)
    .body(Full::new(Bytes::from(body_bytes)))
    .unwrap();
}

// Slow path: custom response
// ... existing code
```

**Expected gain:** 8-12% (most responses are simple)

---

#### 8. Use `Bytes` Directly Instead of String
**Problem:** Line 106, 114 converts String → Bytes

**Solution:** Store body as `Bytes` from the start
```rust
pub struct ResponseState {
  status_code: u16,
  headers: HashMap<String, String>,
  body: Option<Bytes>,  // Changed from String
}

#[napi]
pub fn end(&self, data: Option<String>) {
  let bytes = data.map(Bytes::from);
  let mut state = self.state.blocking_lock();
  state.body = bytes;
  // Signal done...
}
```

**Expected gain:** 3-5% (avoids one allocation + copy)

---

### 🎯 **Low Impact / Complex** (2-5% gains, higher effort)

#### 9. Use `parking_lot` Mutexes
**Problem:** std/tokio mutexes have overhead

**Solution:**
```toml
[dependencies]
parking_lot = "0.12"
```

```rust
use parking_lot::Mutex;  // Drop-in replacement, faster
```

**Expected gain:** 2-4% (faster mutex operations)

---

#### 10. Profile-Guided Optimization (PGO)
**Solution:**
```toml
[profile.release]
lto = "fat"
codegen-units = 1
```

**Expected gain:** 3-7% (better inlining, optimization)

---

## Implementation Roadmap

### Phase 1: Quick Wins (Week 1) - Target: +20-25%
- [ ] Remove response_clone (Strategy #1)
- [ ] Batch mutex locks (Strategy #2)
- [ ] Use NonBlocking mode (Strategy #5)
- [ ] Optimize simple responses (Strategy #7)

**Target:** 86k → 106k req/s

---

### Phase 2: Allocation Reduction (Week 2) - Target: +15-20%
- [ ] Reduce string allocations (Strategy #3)
- [ ] Lazy header parsing (Strategy #4)
- [ ] Use Bytes directly (Strategy #8)

**Target:** 106k → 122k req/s (exceeds uWS!)

---

### Phase 3: Advanced (Week 3) - Target: +5-10%
- [ ] Channel pooling (Strategy #6)
- [ ] parking_lot mutexes (Strategy #9)
- [ ] PGO compilation (Strategy #10)

**Target:** 122k → 130k+ req/s

---

## Measurement Strategy

After each optimization:
1. Run `./benchmarks/compare-all.sh` 3 times
2. Take median result
3. Compare to baseline (86,542 req/s)
4. Ensure all tests still pass (`npm test`)
5. Check for regressions in latency

---

## Expected Final Result

**Conservative estimate:** 115-125k req/s (on par with uWebSockets.js)
**Optimistic estimate:** 130-140k req/s (exceeds uWebSockets.js)

The key insight: **We're calling JavaScript on every request** yet can still match a pure-Rust implementation like uWS by optimizing the FFI boundary and reducing allocations.
