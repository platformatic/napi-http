# napi-http Optimization Plan

**Goal:** Close the 26% performance gap with uWebSockets.js (88k → 119k req/s)

**Current Performance:**
- uWebSockets.js: 119,203 req/s @ 0.84ms latency
- napi-http: 88,542 req/s @ 1.38ms latency (74.3% of uWS)
- Gap: ~30,661 req/s (34.6% improvement needed)

## Bottleneck Analysis

### The Real Bottleneck: N-API ThreadsafeFunction Overhead

The modest gains (+2.3%) from initial optimizations reveal the true bottleneck is **N-API event loop coordination**, not micro-optimizations:

1. **ThreadsafeFunction.call()** - schedules callback on Node.js event loop (~40-50% of request time)
2. **N-API object creation** - `HttpRequest::into_instance`, `HttpResponse::into_instance` (~20-30%)
3. **Event loop scheduling** - context switch from Rust async → Node.js event loop
4. **Thread synchronization** - oneshot channel waiting for JavaScript callback completion

This overhead is **unavoidable** with the current architecture (calling JavaScript per request).

### Remaining Optimization Opportunities

Focus on **reducing data copying** during N-API marshalling:

```rust
// Line ~135-138: HttpResponse::build() clones (CRITICAL!)
let state = self.state.lock().await;
let status_code = state.status_code;
let headers = state.headers.clone();  // ❌ Clones entire HashMap
let body = state.body.clone();        // ❌ Clones entire response body
drop(state);
```

### Secondary Issues

```rust
// Line ~247-256: String allocations still present
let method = intern_method(req.method());  // ✅ Now interned
let uri = req.uri().to_string();           // ❌ Still allocates

// Store headers as Vec - only convert to HashMap if accessed
let mut headers_vec = Vec::new();          // ✅ Lazy
for (name, value) in req.headers() {
  if let Ok(value_str) = value.to_str() {
    headers_vec.push((name.to_string(), value_str.to_string())); // ❌ Still 2x allocations
  }
}
```

## Optimization Strategies (Priority Order)

### 🔥 **High Impact** (5-10% gains each)

#### 1. Eliminate HashMap Clone in build()
**Problem:** Line ~137 clones entire headers HashMap
```rust
let headers = state.headers.clone();  // Expensive!
```

**Solution:** Build response directly without intermediate clone
```rust
async fn build(&self) -> Response<Full<Bytes>> {
  let state = self.state.lock().await;
  let mut response = Response::builder().status(state.status_code);

  // Iterate directly, no clone
  for (name, value) in &state.headers {
    response = response.header(name, value);
  }

  let body_bytes = state.body.as_ref().map(|s| s.as_str()).unwrap_or("");
  drop(state);  // Release lock before creating body

  response.body(Full::new(Bytes::from(body_bytes))).unwrap()
}
```

**Expected gain:** 5-8% (eliminates per-request HashMap clone)

---

#### 2. Eliminate Body String Clone in build()
**Problem:** Line ~138 clones entire response body
```rust
let body = state.body.clone();  // Clones entire response string!
```

**Solution:** Move or use reference
```rust
// Option A: Take ownership (requires refill)
let body = state.body.take();

// Option B: Create Bytes from reference (better)
let body_bytes = state.body.as_ref()
  .map(|s| Bytes::from(s.as_str()))
  .unwrap_or_default();
```

**Expected gain:** 3-7% (especially for larger responses)

---

#### 3. Use Bytes Instead of String for Body
**Problem:** Line ~148 converts String → Bytes
```rust
pub struct ResponseState {
  body: Option<String>,  // Inefficient!
}
```

**Solution:** Store as Bytes directly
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

**Expected gain:** 2-5% (avoids String → Bytes conversion)

---

### ⚡ **Medium Impact** (2-5% gains each)

#### 4. Pool Oneshot Channels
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

**Expected gain:** 2-4% (reduces allocations)

---

### 🎯 **Low Impact / Complex** (1-3% gains, higher effort)

#### 5. Use `parking_lot` Mutexes
**Problem:** std/tokio mutexes have overhead

**Solution:**
```toml
[dependencies]
parking_lot = "0.12"
```

```rust
use parking_lot::Mutex;  // Drop-in replacement, faster
```

**Expected gain:** 1-2% (faster mutex operations, but limited in async context)

---

#### 6. Profile-Guided Optimization (PGO)
**Solution:**
```toml
[profile.release]
lto = "fat"
codegen-units = 1
```

**Expected gain:** 3-7% (better inlining, optimization)

---

## Implementation Roadmap

### Phase 1: Eliminate Cloning (Current) - Target: +10-15%
- [ ] Eliminate HashMap clone in build() (Strategy #1)
- [ ] Eliminate body String clone in build() (Strategy #2)
- [ ] Use Bytes instead of String for body (Strategy #3)

**Target:** 88k → 100k req/s

---

### Phase 2: Advanced Optimizations - Target: +5-10%
- [ ] Channel pooling (Strategy #4)
- [ ] parking_lot mutexes (Strategy #5)
- [ ] PGO compilation (Strategy #6)

**Target:** 100k → 108k req/s

---

### Reality Check

**Current gap: 30,661 req/s (34.6% improvement needed)**

**Realistic outcome with all optimizations: 105-110k req/s**
- This reaches ~90% of uWebSockets.js performance
- Remaining 10% is unavoidable N-API/event loop overhead
- Still achieves **3.2-3.4x faster than Node.js HTTP** (vs 2x goal)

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

**Conservative estimate:** 100-105k req/s (~85-88% of uWebSockets.js)
**Optimistic estimate:** 105-110k req/s (~88-92% of uWebSockets.js)

The key insight: **We're calling JavaScript on every request** through N-API ThreadsafeFunction. The remaining 10-15% gap is the unavoidable cost of:
- Event loop scheduling overhead
- N-API object creation/marshalling
- Thread synchronization (Rust async ↔ Node.js event loop)

This is fundamentally different from uWebSockets.js which handles requests entirely in C++ without crossing the N-API boundary.
