# Architecture V2: Channel-Based Approach

## Problem with Current Architecture

ThreadsafeFunction overhead (~40-50% of request time):
- Queues callback to Node.js event loop
- Creates N-API objects per request (HttpRequest, HttpResponse)
- Thread synchronization via oneshot channels
- **Cannot be optimized further without architectural changes**

## Proposed Architecture: Channel-Based

Instead of calling JavaScript per request, use async channels to coordinate:

```rust
// Single async fn that JavaScript calls once
#[napi]
pub async fn start_server(
  port: u32,
  handler: JsFunction, // Called once to get handler
) -> Result<()> {
  // Create channel for passing requests
  let (req_tx, mut req_rx) = mpsc::unbounded_channel();

  // Spawn Tokio task to accept connections
  tokio::spawn(async move {
    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;

    loop {
      let (stream, _) = listener.accept().await?;
      let tx = req_tx.clone();

      tokio::spawn(async move {
        // Handle connection, send request data through channel
        // Receive response data back through channel
      });
    }
  });

  // Process requests on Node.js event loop thread
  while let Some(request_data) = req_rx.recv().await {
    // Call JavaScript handler directly (we're on event loop thread now)
    // No ThreadsafeFunction needed!
  }

  Ok(())
}
```

### Advantages
1. **No ThreadsafeFunction** - Direct JavaScript calls on event loop thread
2. **Single N-API boundary crossing** - Not per-request
3. **Better streaming** - Can stream request/response bodies through channels
4. **Simpler synchronization** - Use async channels instead of oneshot

### Challenges
1. **Channel passing** - How to efficiently pass request/response data
2. **Backpressure** - Need to handle slow JavaScript handlers
3. **API design** - Different from Node.js http API

## Alternative: Dedicate Event Loop Thread

Run entire HTTP server on Node.js event loop thread:

```rust
#[napi]
pub fn create_server(callback: JsFunction) -> Result<HttpServer> {
  // Return server handle
  // listen() method starts Tokio runtime on CURRENT thread
}

#[napi]
impl HttpServer {
  #[napi]
  pub async fn listen(&self, port: u32) -> Result<()> {
    // This runs on Node.js event loop
    // Use tokio::runtime::Builder::new_current_thread()
    // Handle connections without spawning to other threads
  }
}
```

### Trade-offs
- **Pro**: No thread coordination overhead
- **Con**: Limits concurrency to single thread
- **Question**: Does uWebSockets.js use single-threaded or multi-threaded model?

## Next Steps

1. Research uWebSockets.js architecture
2. Prototype channel-based approach
3. Benchmark vs current ThreadsafeFunction approach
4. Consider hybrid: channels for metadata, ThreadsafeFunction for callbacks

The goal: Eliminate ThreadsafeFunction overhead while maintaining concurrency.
