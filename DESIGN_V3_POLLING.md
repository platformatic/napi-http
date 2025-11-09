# Design V3: Polling/Queue-Based Architecture

## Core Idea

Instead of calling JavaScript per request, JavaScript **polls** for pending requests:

```javascript
const server = createServer()
server.listen(3000)

// JavaScript controls the loop
while (true) {
  const request = await server.nextRequest()  // Blocks until request arrives
  if (!request) break  // Server closed

  // Handle request
  request.respond(200, 'Hello World')
}
```

## Architecture

### Rust Side

```rust
// Queue of pending requests
struct PendingRequest {
  method: String,
  url: String,
  headers: Vec<(String, String)>,
  response_tx: oneshot::Sender<ResponseData>,
}

pub struct HttpServer {
  request_queue: Arc<Mutex<VecDeque<PendingRequest>>>,
  notify: Arc<Notify>,  // tokio::sync::Notify
  // ... other fields
}

#[napi]
impl HttpServer {
  // JavaScript calls this to get next request
  #[napi]
  pub async fn next_request(&self) -> Result<Option<HttpRequest>> {
    loop {
      // Check queue
      {
        let mut queue = self.request_queue.lock().await;
        if let Some(pending) = queue.pop_front() {
          return Ok(Some(HttpRequest::from_pending(pending)));
        }
      }

      // Wait for notification
      self.notify.notified().await;
    }
  }
}

// Hyper service pushes to queue instead of calling callback
async fn handle_request(req: Request<Incoming>) -> Result<Response<Full<Bytes>>> {
  let (tx, rx) = oneshot::channel();

  // Push to queue
  {
    let mut queue = server.request_queue.lock().await;
    queue.push_back(PendingRequest {
      method: req.method().to_string(),
      url: req.uri().to_string(),
      headers: extract_headers(req.headers()),
      response_tx: tx,
    });
  }

  // Notify JavaScript
  server.notify.notify_one();

  // Wait for response
  let response_data = rx.await?;
  Ok(build_response(response_data))
}
```

### JavaScript Side

```javascript
#[napi]
pub struct HttpRequest {
  inner: Arc<Mutex<PendingRequest>>,
}

#[napi]
impl HttpRequest {
  #[napi]
  pub fn respond(&self, status: u32, body: String) -> Result<()> {
    let mut inner = self.inner.blocking_lock();
    let response_data = ResponseData {
      status_code: status as u16,
      body: body.into(),
      headers: HashMap::new(),
    };

    // Send response back to waiting Hyper handler
    inner.response_tx.send(response_data)
      .map_err(|_| Error::from_reason("Failed to send response"))?;

    Ok(())
  }
}
```

## Advantages

1. **No ThreadsafeFunction**: JavaScript explicitly polls, no cross-thread callbacks
2. **JavaScript controls flow**: Can implement custom scheduling, load shedding
3. **Backpressure handling**: Queue size limits, can reject requests
4. **Batch processing**: JavaScript can poll multiple requests at once
5. **Simpler synchronization**: Just queues and channels

## Disadvantages

1. **Different API**: Not compatible with Node.js http API
2. **JavaScript must manage loop**: More boilerplate
3. **Latency**: Polling introduces slight delay
4. **Concurrency**: JavaScript must handle multiple requests (or use worker threads)

## Enhanced Version: Batch Polling

```javascript
const server = createServer()
server.listen(3000)

while (true) {
  // Get up to 100 requests at once
  const requests = await server.nextBatch(100, { timeout: 10 })

  // Process batch
  await Promise.all(requests.map(async (req) => {
    req.respond(200, 'Hello World')
  }))
}
```

## Performance Expectations

- **Eliminates**: ThreadsafeFunction overhead entirely
- **Adds**: Queue push/pop overhead (minimal)
- **Adds**: Notify wakeup overhead (minimal)
- **Removes**: N-API object creation per request (reuse objects)

**Expected improvement: 20-40% vs ThreadsafeFunction approach**

This could potentially match or exceed uWebSockets.js performance because:
- No cross-thread synchronization per request
- Batch processing amortizes costs
- JavaScript controls when to process (can optimize scheduling)

## Next Steps

1. Implement prototype
2. Benchmark vs current ThreadsafeFunction approach
3. Add batch polling support
4. Consider hybrid: poll for high-volume, callback for low-volume
