# Batch Processing Plan

## Goal

Amortize N-API boundary crossing overhead by processing multiple requests per JavaScript callback.

## Current Bottleneck

**Per-request costs:**
- ThreadsafeFunction.call() schedules callback on event loop
- Create 2 N-API objects (HttpRequest, HttpResponse)
- JavaScript execution
- oneshot channel synchronization

**Result:** ~40-50% of request time is N-API overhead

## Solution: Batch Processing

Instead of calling JavaScript once per request, accumulate requests and call JavaScript once per batch.

### Architecture

```rust
struct RequestBatch {
  requests: Vec<PendingRequest>,  // Up to N requests
  response_txs: Vec<oneshot::Sender<ResponseData>>,
}

// Accumulate requests until:
// - Batch size reached (e.g., 10 requests)
// - Timeout expired (e.g., 1ms)
// Then call JavaScript ONCE with entire batch

tsfn.call(batch, ThreadsafeFunctionCallMode::NonBlocking);
```

### JavaScript API

```javascript
createServer((batch) => {
  // batch is array of requests
  for (const req of batch) {
    req.respond(200, 'Hello World')
  }
})
```

### Performance Estimation

**Current**: 88k req/s with 1 JS call per request = 88k JS calls/sec

**With batching (batch size 10)**:
- 10 requests per JS call = 8.8k JS calls/sec
- Reduces N-API overhead by 90%
- If N-API is 40% of time: 40% × 0.9 = 36% time saved

**Expected performance**: 88k / (1 - 0.36) = **138k req/s**

This would exceed uWebSockets.js (120-130k req/s)!

## Implementation Plan

### Phase 1: Basic Batching

1. **Accumulator**
   ```rust
   struct BatchAccumulator {
     pending: Vec<PendingRequest>,
     max_size: usize,  // e.g., 10
     timer: Option<Instant>,
     max_wait: Duration,  // e.g., 1ms
   }
   ```

2. **Batching Logic**
   ```rust
   // On each request:
   accumulator.push(request);

   if accumulator.len() >= max_size || accumulator.elapsed() >= max_wait {
     let batch = accumulator.take();
     tsfn.call(batch, NonBlocking);
   }
   ```

3. **JavaScript Interface**
   ```javascript
   const server = createServer((requests) => {
     // requests is array
     for (const req of requests) {
       req.respond(200, 'Hello')
     }
   })
   ```

### Phase 2: Adaptive Batching

Dynamically adjust batch size based on load:
- **Low load**: Small batches (1-5), minimize latency
- **High load**: Large batches (50-100), maximize throughput

```rust
fn adaptive_batch_size(current_load: f64) -> usize {
  if current_load < 0.3 {
    1  // Low load, minimize latency
  } else if current_load < 0.7 {
    10  // Medium load
  } else {
    50  // High load, maximize throughput
  }
}
```

### Phase 3: Parallel Batch Processing

JavaScript can process batches in parallel:
```javascript
const server = createServer(async (requests) => {
  // Process all requests in parallel
  await Promise.all(
    requests.map(req =>
      handleRequest(req).then(res => req.respond(res.status, res.body))
    )
  )
})
```

## Trade-offs

### Advantages
- **Massive N-API overhead reduction** (90% with batch size 10)
- **Higher throughput** under load
- **JavaScript can optimize** (connection pooling, caching)
- **Maintains flexibility** (still calling JavaScript)

### Disadvantages
- **Increased latency** for first request in batch (waiting for batch to fill)
- **More complex API** (batch instead of single request)
- **Backpressure complexity** (what if JavaScript is slow?)
- **Memory usage** (buffering requests)

## Latency Analysis

**Worst case latency**:
- Batch size: 10
- Max wait: 1ms
- First request waits up to 1ms for batch to fill

**Under load**:
- Batches fill immediately
- No additional latency

**Adaptive solution**:
- Low load → batch size 1 → zero batching latency
- High load → large batches → amortize cost

## Risk Assessment

**Low risk:**
- Can implement alongside existing API
- Benchmark before committing
- Fallback to current approach if problematic

**Medium risk:**
- API complexity for users
- Need comprehensive testing

**High risk:**
- None - worst case is no improvement

## Success Criteria

- **Throughput**: Exceed 120k req/s (match or beat uWebSockets.js)
- **Latency**: p99 latency < 2ms under normal load
- **Adaptive**: Automatically adjust batch size based on load
- **Stability**: All tests pass, no regressions

## Benchmarking Strategy

1. **Baseline**: Current ThreadsafeFunction (88k req/s)
2. **Fixed batch size 10**: Measure throughput improvement
3. **Various batch sizes**: Find optimal (1, 5, 10, 20, 50)
4. **Adaptive batching**: Compare to fixed sizes
5. **Latency testing**: Ensure p99 acceptable

## Next Steps

1. Implement BatchAccumulator
2. Add batch mode to createServer()
3. Update tests for batch API
4. Benchmark fixed batch sizes
5. Implement adaptive batching
6. Compare to uWebSockets.js

Expected timeline: 1-2 days for full implementation and benchmarking.
