#![deny(clippy::all)]

// libuv metrics bindings (for debugging event loop behavior).
// Not available on Windows: the uv_* symbols resolve from the node binary at
// load time on Unix, but a Windows DLL must resolve them at link time.
#[cfg(not(target_os = "windows"))]
mod metrics;
#[cfg(not(target_os = "windows"))]
pub use metrics::*;

// EXPERIMENT: hyper on tokio's LocalEventLoop, driven by libuv
#[cfg(not(target_os = "windows"))]
mod local_loop;

// Multi-producer byte stream for lock-free request writers
mod mpsc_byte_stream;
use mpsc_byte_stream::{mpsc_byte_stream, MpscReader, MpscWriter};

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use ahash::RandomState as AhashRandomState;
use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use futures::stream::StreamExt;
use http_body_util::{combinators::BoxBody, BodyExt, StreamBody};
use hyper::body::{Body as HttpBody, Frame, Incoming};
use hyper::header::{HeaderName, HeaderValue};

use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use once_cell::sync::OnceCell;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{watch, Mutex};
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::ServerConfig as TlsServerConfig;
use tokio_rustls::TlsAcceptor;

// Global tokio runtime handle - initialized when first async function runs
static TOKIO_HANDLE: OnceCell<Handle> = OnceCell::new();

// ============================================================================
// Server Options
// ============================================================================

/// Options for configuring the HTTP server
/// All fields are required - defaults are applied in JavaScript
#[napi(object)]
#[derive(Clone)]
pub struct ServerOptions {
  // Request Headers stream (Rust → JS)
  /// Buffer size for request headers stream
  pub request_headers_buffer_size: u32,
  /// Minimum bytes before flushing request headers
  pub request_headers_batch_min_bytes: u32,
  /// Maximum wait time in microseconds for request headers
  pub request_headers_batch_max_wait_us: u32,

  // Request Bodies stream (Rust → JS)
  /// Buffer size for request bodies stream
  pub request_bodies_buffer_size: u32,
  /// Minimum bytes before flushing request bodies
  pub request_bodies_batch_min_bytes: u32,
  /// Maximum wait time in microseconds for request bodies
  pub request_bodies_batch_max_wait_us: u32,

  // Response Headers stream (JS → Rust)
  /// Buffer size for response headers stream
  pub response_headers_buffer_size: u32,
  /// Minimum bytes before flushing response headers
  pub response_headers_batch_min_bytes: u32,
  /// Maximum wait time in microseconds for response headers
  pub response_headers_batch_max_wait_us: u32,

  // Response Bodies stream (JS → Rust)
  /// Buffer size for response bodies stream
  pub response_bodies_buffer_size: u32,
  /// Minimum bytes before flushing response bodies
  pub response_bodies_batch_min_bytes: u32,
  /// Maximum wait time in microseconds for response bodies
  pub response_bodies_batch_max_wait_us: u32,

  /// Unused: streamed response bodies go through unbounded channels. Still
  /// accepted so existing option objects keep working
  pub body_buffer_size: u32,

  /// Number of independent request stream pairs (Rust → JS). Connections are
  /// assigned round-robin, letting multiple native read round trips overlap.
  pub shards: u32,

  /// PEM-encoded private key. When both key and cert are set the server
  /// speaks HTTPS.
  pub tls_key: Option<String>,
  /// PEM-encoded certificate chain
  pub tls_cert: Option<String>,

  /// Milliseconds a handler may take to produce a response before the server
  /// answers 503 and closes the connection. 0 disables the timeout.
  pub request_timeout_ms: u32,
  /// Milliseconds allowed for request headers to arrive (also bounds idle
  /// keep-alive connections). 0 disables.
  pub headers_timeout_ms: u32,
  /// Maximum total size of the request head in bytes (minimum 8192)
  pub max_header_size: u32,
  /// Maximum request body size in bytes; bodies over this get 413. 0 disables.
  pub max_body_bytes: f64,
}

// ============================================================================
// Type Aliases
// ============================================================================

/// Unique identifier for each request
type RequestId = u64;

/// Status code + parsed header name/value pairs for a response.
/// Parsed directly to hyper types: standard header names resolve to statics
/// (no allocation) and values skip the String round trip entirely.
type ResponseHead = (u16, Vec<(HeaderName, HeaderValue)>);

/// Message from JS to a waiting hyper task. `Complete` is the fast path: the
/// whole response arrived in one exchange call, so hyper serves a plain Bytes
/// body and the per-request body channel is never used.
pub enum ResponseMsg {
  Complete(ResponseHead, Bytes),
  Head(ResponseHead, UnboundedReceiver<Bytes>),
}

/// Pending response state - waiting for headers, then streaming body
pub struct PendingResponse {
  /// Response slot: JS-apply stores the message here and wakes the hyper
  /// task. Replaces a per-request oneshot channel (one Arc allocation each).
  response: Option<ResponseMsg>,
  /// Waker of the hyper task awaiting the response
  waker: Option<std::task::Waker>,
  /// Whether the head has been delivered (guards double-send and cleanup)
  head_sent: bool,
  /// Body chunk sender. Chunks are sent synchronously while the native call
  /// that carries them runs, so they reach hyper in JS order even when
  /// several calls with chunks of one response overlap. Dropped at the end
  /// of the body, which ends the stream.
  body_tx: Option<UnboundedSender<Bytes>>,
  /// Body chunk receiver - held until the head is sent to the hyper task
  body_rx: Option<UnboundedReceiver<Bytes>>,
  /// Whether the channel has been created (it is lazy: fast-path responses
  /// never allocate one)
  channel_created: bool,
  /// Whether body stream has completed (len=0 received)
  body_complete: bool,
}

/// Store a response message in the entry's slot and wake the hyper task.
/// The waker is taken out and woken after the DashMap guard is released.
fn deliver_response(context: &ServerContext, request_id: RequestId, msg: ResponseMsg) {
  let waker = if let Some(mut pending) = context.pending_responses.get_mut(&request_id) {
    pending.response = Some(msg);
    pending.head_sent = true;
    pending.waker.take()
  } else {
    return;
  };
  if let Some(waker) = waker {
    waker.wake();
  }
}

/// Remove a finished entry ONLY if the hyper task has already taken the
/// response out of the slot. If the message is still in the slot, removing
/// the entry would destroy it - the hyper task removes the entry itself
/// after taking a response whose body is complete.
fn maybe_cleanup_entry(context: &ServerContext, request_id: RequestId) {
  context
    .pending_responses
    .remove_if(&request_id, |_, pending| pending.response.is_none());
}

/// Future that waits for the response slot of one request to be filled.
/// Polling is a map lookup; no channel allocation per request.
struct AwaitResponse<'a> {
  context: &'a ServerContext,
  request_id: RequestId,
}

impl Future for AwaitResponse<'_> {
  type Output = Option<ResponseMsg>;

  fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
    if let Some(mut pending) = self.context.pending_responses.get_mut(&self.request_id) {
      if let Some(msg) = pending.response.take() {
        return Poll::Ready(Some(msg));
      }
      match &mut pending.waker {
        Some(waker) => waker.clone_from(cx.waker()),
        none => *none = Some(cx.waker().clone()),
      }
      Poll::Pending
    } else {
      // Entry removed without a response (server shutdown)
      Poll::Ready(None)
    }
  }
}

/// Create the per-request body channel on first streaming use
fn ensure_channel(pending: &mut PendingResponse) {
  if !pending.channel_created {
    let (tx, rx) = unbounded_channel();
    pending.body_tx = Some(tx);
    pending.body_rx = Some(rx);
    pending.channel_created = true;
  }
}

// ============================================================================
// Per-Server State with Simplex Streams
// ============================================================================

/// Per-server isolated state for simplex streaming mode
/// Each HttpServer instance gets its own ServerContext
/// This enables running multiple servers (and worker threads) without conflicts
/// One independent pair of Rust → JS streams (headers + bodies).
/// Writers are lock-free MpscWriter (Clone + Send + Sync).
/// Readers use UnsafeCell: each shard's reader is only accessed by that
/// shard's single JS read loop, one in-flight read at a time.
pub struct ShardStreams {
  pub headers_writer: MpscWriter,
  pub headers_reader: std::cell::UnsafeCell<MpscReader>,
  pub bodies_writer: MpscWriter,
  pub bodies_reader: std::cell::UnsafeCell<MpscReader>,
}

pub struct ServerContext {
  pub shutdown_flag: AtomicBool,

  // Request streams: Rust → JS, one pair per shard. Connections are assigned
  // round-robin so multiple native read round trips can overlap.
  pub shards: Vec<ShardStreams>,
  pub next_shard: AtomicU64,
  pub request_headers_batch_min_bytes: usize,
  pub request_headers_batch_max_wait_us: u64,
  pub request_bodies_batch_min_bytes: usize,
  pub request_bodies_batch_max_wait_us: u64,

  // Pending responses: maps request_id to the response slot and the
  // per-request body channel
  // Using ahash instead of SipHash for ~3x faster hashing of u64 keys
  pub pending_responses: DashMap<RequestId, PendingResponse, AhashRandomState>,
  pub next_request_id: AtomicU64,

  // Configuration
  /// Handler response timeout (ZERO = disabled)
  pub request_timeout: Duration,
  /// Request body size limit in bytes (0 = unlimited)
  pub max_body_bytes: u64,
}

// SAFETY: The UnsafeCell fields are only accessed from single-threaded JavaScript
// via NAPI async functions. The tokio runtime may poll on different threads,
// but the actual access is serialized by JS's single-threaded nature.
unsafe impl Sync for ServerContext {}

impl ServerContext {
  pub fn new(options: &ServerOptions) -> Arc<Self> {
    // One independent stream pair per shard, each using lock-free MPSC byte
    // streams. Headers flush fast for low TTFB; bodies are throughput
    // optimized with len=0 signaling end.
    let shard_count = options.shards.max(1) as usize;
    let shards = (0..shard_count)
      .map(|_| {
        let (headers_writer, headers_reader) =
          mpsc_byte_stream(options.request_headers_buffer_size as usize);
        let (bodies_writer, bodies_reader) =
          mpsc_byte_stream(options.request_bodies_buffer_size as usize);
        ShardStreams {
          headers_writer,
          headers_reader: std::cell::UnsafeCell::new(headers_reader),
          bodies_writer,
          bodies_reader: std::cell::UnsafeCell::new(bodies_reader),
        }
      })
      .collect();

    Arc::new(Self {
      shutdown_flag: AtomicBool::new(false),

      shards,
      next_shard: AtomicU64::new(0),
      request_headers_batch_min_bytes: options.request_headers_batch_min_bytes as usize,
      request_headers_batch_max_wait_us: options.request_headers_batch_max_wait_us as u64,
      request_bodies_batch_min_bytes: options.request_bodies_batch_min_bytes as usize,
      request_bodies_batch_max_wait_us: options.request_bodies_batch_max_wait_us as u64,

      pending_responses: DashMap::with_hasher(AhashRandomState::new()),
      next_request_id: AtomicU64::new(1),
      request_timeout: Duration::from_millis(options.request_timeout_ms as u64),
      max_body_bytes: options.max_body_bytes.max(0.0) as u64,
    })
  }
}

// ============================================================================
// Binary Protocol Constants (no magic bytes needed)
// ============================================================================
// Each stream only carries one event type and events are self-delimiting
// (length-prefixed), so we parse until buffer exhausted without magic/count.

// ============================================================================
// Request Buffer Serialization (Rust → JS)
// ============================================================================

/// Serialize a single request header event to binary
/// Format: [request_id: u64] [method_len: u8] [method] [url_len: u16] [url] [header_count: u16] [headers...]
/// No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
/// Serialize the request-header event straight from hyper's request parts
/// into the connection's scratch buffer - no intermediate String or Vec
/// allocations. The scratch is split-and-frozen by the caller, so buffer
/// allocation amortizes across many requests per connection.
fn serialize_request_header_into(
  buf: &mut BytesMut,
  request_id: u64,
  has_body: bool,
  req: &Request<Incoming>,
) {
  buf.reserve(64 + req.headers().len() * 48);

  // Request ID (no magic or count needed)
  buf.put_u64_le(request_id);

  // Flags byte: bit 0 = request has a body (bodyless requests get no bodies
  // stream traffic at all - JS emits 'end' itself right after the handler);
  // bit 1 = HTTP/2
  let is_h2 = req.version() == hyper::Version::HTTP_2;
  buf.put_u8(u8::from(has_body) | (u8::from(is_h2) << 1));

  // Method
  let method = req.method().as_str().as_bytes();
  let method_len = method.len().min(255);
  buf.put_u8(method_len as u8);
  buf.put_slice(&method[..method_len]);

  // URL: path + query covers origin-form requests without allocating;
  // fall back to Display for the rare absolute/authority forms
  match req.uri().path_and_query() {
    Some(pq) => {
      let url = pq.as_str().as_bytes();
      let url_len = url.len().min(65535);
      buf.put_u16_le(url_len as u16);
      buf.put_slice(&url[..url_len]);
    }
    None => {
      let url = req.uri().to_string();
      let url = url.as_bytes();
      let url_len = url.len().min(65535);
      buf.put_u16_le(url_len as u16);
      buf.put_slice(&url[..url_len]);
    }
  }

  // Header count is patched in after writing entries (invalid-UTF-8 values
  // are skipped, matching the previous behavior)
  let count_pos = buf.len();
  buf.put_u16_le(0);
  let mut header_count: u16 = 0;

  for (name, value) in req.headers() {
    if header_count == u16::MAX {
      break;
    }
    if value.to_str().is_err() {
      continue;
    }
    let name_bytes = name.as_str().as_bytes();
    let name_len = name_bytes.len().min(255);
    buf.put_u8(name_len as u8);
    buf.put_slice(&name_bytes[..name_len]);

    let value_bytes = value.as_bytes();
    let value_len = value_bytes.len().min(65535);
    buf.put_u16_le(value_len as u16);
    buf.put_slice(&value_bytes[..value_len]);
    header_count += 1;
  }

  buf[count_pos..count_pos + 2].copy_from_slice(&header_count.to_le_bytes());
}

/// Serialize one request-body event (len == 0 signals end) into scratch
fn serialize_request_body_into(buf: &mut BytesMut, request_id: u64, data: &[u8]) {
  buf.reserve(12 + data.len());
  buf.put_u64_le(request_id);
  buf.put_u32_le(data.len() as u32);
  buf.put_slice(data);
}

// ============================================================================
// Response Buffer Parsing (JS → Rust)
// ============================================================================

/// Helper to read headers from buffer
fn read_headers(
  buffer: &[u8],
  mut offset: usize,
) -> Result<(Vec<(HeaderName, HeaderValue)>, usize)> {
  if offset + 2 > buffer.len() {
    return Err(Error::from_reason(
      "Unexpected end of buffer at header count",
    ));
  }
  let header_count = u16::from_le_bytes([buffer[offset], buffer[offset + 1]]) as usize;
  offset += 2;

  let mut headers = Vec::with_capacity(header_count);
  for _ in 0..header_count {
    // Read header name length
    if offset >= buffer.len() {
      return Err(Error::from_reason(
        "Unexpected end of buffer at header name length",
      ));
    }
    let name_len = buffer[offset] as usize;
    offset += 1;

    // Read header name - OPTIMIZED: skip UTF-8 validation (HTTP headers are ASCII)
    if offset + name_len > buffer.len() {
      return Err(Error::from_reason(
        "Unexpected end of buffer at header name",
      ));
    }
    let name = HeaderName::from_bytes(&buffer[offset..offset + name_len]).ok();
    offset += name_len;

    // Read header value length
    if offset + 2 > buffer.len() {
      return Err(Error::from_reason(
        "Unexpected end of buffer at header value length",
      ));
    }
    let value_len = u16::from_le_bytes([buffer[offset], buffer[offset + 1]]) as usize;
    offset += 2;

    // Read header value - OPTIMIZED: skip UTF-8 validation (HTTP headers are ASCII)
    if offset + value_len > buffer.len() {
      return Err(Error::from_reason(
        "Unexpected end of buffer at header value",
      ));
    }
    let value = HeaderValue::from_bytes(&buffer[offset..offset + value_len]).ok();
    offset += value_len;

    if let (Some(name), Some(value)) = (name, value) {
      headers.push((name, value));
    }
  }

  Ok((headers, offset))
}

// ============================================================================
// Split Buffer Response Parsing (JS → Rust)
// ============================================================================

/// Parse response headers from split buffer
/// Format: [request_id: u64, status: u16, header_count: u16, headers...]...
/// No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
fn parse_response_headers_buffer(buffer: &[u8]) -> Result<Vec<(u64, ResponseHead)>> {
  if buffer.is_empty() {
    return Ok(vec![]);
  }

  let mut offset = 0;
  let mut results = Vec::new();

  // Parse until buffer exhausted - no magic or count needed
  while offset < buffer.len() {
    // Request ID (8 bytes)
    if offset + 8 > buffer.len() {
      return Err(Error::from_reason("Unexpected end at request_id"));
    }
    let request_id = u64::from_le_bytes([
      buffer[offset],
      buffer[offset + 1],
      buffer[offset + 2],
      buffer[offset + 3],
      buffer[offset + 4],
      buffer[offset + 5],
      buffer[offset + 6],
      buffer[offset + 7],
    ]);
    offset += 8;

    // Status code (2 bytes)
    if offset + 2 > buffer.len() {
      return Err(Error::from_reason("Unexpected end at status"));
    }
    let status = u16::from_le_bytes([buffer[offset], buffer[offset + 1]]);
    offset += 2;

    // Parse headers
    let (headers, new_offset) = read_headers(buffer, offset)?;
    offset = new_offset;

    results.push((request_id, (status, headers)));
  }

  Ok(results)
}

/// Parse response bodies from split buffer
/// Format: [request_id: u64, len: u32, data]...
/// len == 0 signals end-of-stream for that request
/// No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
fn parse_response_bodies_buffer(buffer: &[u8]) -> Result<Vec<(u64, u32, Bytes)>> {
  if buffer.is_empty() {
    return Ok(vec![]);
  }
  parse_response_bodies_bytes(Bytes::copy_from_slice(buffer))
}

/// parse_response_bodies_buffer for data already copied out of JS: the
/// chunks are slices of `buffer_bytes`
fn parse_response_bodies_bytes(buffer_bytes: Bytes) -> Result<Vec<(u64, u32, Bytes)>> {
  let buffer = buffer_bytes.as_ref();
  let mut offset = 0;
  let mut results = Vec::new();

  // Parse until buffer exhausted - no magic or count needed
  while offset < buffer.len() {
    // Request ID (8 bytes)
    if offset + 8 > buffer.len() {
      return Err(Error::from_reason("Unexpected end at request_id"));
    }
    let request_id = u64::from_le_bytes([
      buffer[offset],
      buffer[offset + 1],
      buffer[offset + 2],
      buffer[offset + 3],
      buffer[offset + 4],
      buffer[offset + 5],
      buffer[offset + 6],
      buffer[offset + 7],
    ]);
    offset += 8;

    // Length (4 bytes)
    if offset + 4 > buffer.len() {
      return Err(Error::from_reason("Unexpected end at body length"));
    }
    let len = u32::from_le_bytes([
      buffer[offset],
      buffer[offset + 1],
      buffer[offset + 2],
      buffer[offset + 3],
    ]);
    offset += 4;

    // Data (if len > 0)
    let data = if len > 0 {
      if offset + len as usize > buffer.len() {
        return Err(Error::from_reason("Unexpected end at body data"));
      }
      let data = buffer_bytes.slice(offset..offset + len as usize);
      offset += len as usize;
      data
    } else {
      Bytes::new()
    };

    results.push((request_id, len, data));
  }

  Ok(results)
}

// ============================================================================
// Utility Functions
// ============================================================================

// ServerAddress represents the address information of a listening server
#[napi(object)]
pub struct ServerAddress {
  pub port: u32,
  pub address: String,
  pub family: String,
}

// ============================================================================
// Request Handler
// ============================================================================

/// Handle incoming HTTP request in simplex streaming mode
/// Creates per-request body simplex for true streaming responses
async fn handle_request_simplex(
  req: Request<Incoming>,
  context: Arc<ServerContext>,
  shard: usize,
  scratch: Arc<std::sync::Mutex<BytesMut>>,
) -> std::result::Result<Response<BoxBody<Bytes, std::convert::Infallible>>, hyper::Error> {
  // Generate unique request ID from context
  let request_id = context.next_request_id.fetch_add(1, Ordering::SeqCst);

  // Protocol-agnostic body detection: h1 bodyless requests report end_stream
  // immediately, and h2 streamed POSTs carry no content-length at all
  let has_body = !HttpBody::is_end_stream(req.body());

  // Register pending response. The body simplex is created lazily on first
  // streaming use; the response arrives via the slot + waker, no channel.
  context.pending_responses.insert(
    request_id,
    PendingResponse {
      response: None,
      waker: None,
      head_sent: false,
      body_tx: None,
      body_rx: None,
      channel_created: false,
      body_complete: false,
    },
  );

  // Serialize straight from the request into the connection scratch buffer
  // (no String/Vec per request), then hand the frozen slice to the stream
  // without copying. The lock is uncontended: requests on one connection are
  // handled sequentially and the guard never crosses an await.
  let header_bytes = {
    let mut scratch = scratch.lock().unwrap();
    serialize_request_header_into(&mut scratch, request_id, has_body, &req);
    scratch.split().freeze()
  };
  let _ = context.shards[shard]
    .headers_writer
    .write_bytes(header_bytes)
    .await;

  // connection-level headers are illegal in HTTP/2 - gate them by version
  let is_h1 = req.version() != hyper::Version::HTTP_2;

  // Split request into parts for inline body handling (no spawn!)
  let (_parts, mut incoming_body) = req.into_parts();
  let mut body_complete = !has_body;

  // Bodyless requests send nothing on the bodies stream - the flags byte in
  // the header event lets JS emit 'end' synchronously after the handler runs.

  // Pin futures for select! compatibility
  let mut await_response = std::pin::pin!(AwaitResponse {
    context: &context,
    request_id,
  });
  let mut response_received: Option<ResponseMsg> = None;

  let timeout_duration = if context.request_timeout.is_zero() {
    // Effectively disabled - a year outlives any real request
    Duration::from_secs(365 * 24 * 3600)
  } else {
    context.request_timeout
  };
  let timeout = tokio::time::sleep(timeout_duration);
  tokio::pin!(timeout);

  // Running total of request body bytes for the maxBodyBytes limit
  let mut body_bytes_received: u64 = 0;

  // Select loop: read body AND wait for response concurrently (no task spawn!)
  // This eliminates ~74k task spawns/sec that caused lock contention
  loop {
    tokio::select! {
        biased;  // Prioritize response to minimize latency

        // Wait for headers response from JS
        result = &mut await_response, if response_received.is_none() => {
            match result {
                Some(msg) => {
                    response_received = Some(msg);
                    if body_complete {
                        break;
                    }
                }
                None => {
                    // Channel dropped - clean up and return error
                    context.pending_responses.remove(&request_id);
                    let error_stream = futures::stream::once(async {
                        Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from("Internal Server Error")))
                    });
                    return Ok(Response::builder()
                        .status(500)
                        .body(BodyExt::boxed(StreamBody::new(error_stream)))
                        .unwrap());
                }
            }
        }

        // Read body frames inline (no spawn!)
        // Clone writer (lock-free) - no mutex contention!
        frame = incoming_body.frame(), if !body_complete => {
            match frame {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        body_bytes_received += data.len() as u64;
                        if context.max_body_bytes > 0 && body_bytes_received > context.max_body_bytes {
                            // Payload too large: respond 413 and close. The JS
                            // side's sweeper reclaims the dangling request.
                            context.pending_responses.remove(&request_id);
                            let mut builder = Response::builder()
                                .status(413)
                                .header("content-type", "text/plain");
                            if is_h1 {
                                builder = builder.header("connection", "close");
                            }
                            return Ok(builder
                                .body(BodyExt::boxed(http_body_util::Full::new(Bytes::from_static(b"Payload Too Large"))))
                                .unwrap());
                        }
                        if !data.is_empty() {
                            let body_bytes = {
                                let mut scratch = scratch.lock().unwrap();
                                serialize_request_body_into(&mut scratch, request_id, data);
                                scratch.split().freeze()
                            };
                            let _ = context.shards[shard].bodies_writer.write_bytes(body_bytes).await;
                        }
                    }
                }
                Some(Err(_)) | None => {
                    // Body complete - send end signal
                    let end_bytes = {
                        let mut scratch = scratch.lock().unwrap();
                        serialize_request_body_into(&mut scratch, request_id, &[]);
                        scratch.split().freeze()
                    };
                    let _ = context.shards[shard].bodies_writer.write_bytes(end_bytes).await;
                    body_complete = true;

                    if response_received.is_some() {
                        break;
                    }
                }
            }
        }

        // Handler response timeout: 503 and drop the connection so a stuck
        // handler cannot pin a keep-alive socket
        _ = &mut timeout, if response_received.is_none() => {
            context.pending_responses.remove(&request_id);
            let mut builder = Response::builder()
                .status(503)
                .header("content-type", "text/plain");
            if is_h1 {
                builder = builder.header("connection", "close");
            }
            return Ok(builder
                .body(BodyExt::boxed(http_body_util::Full::new(Bytes::from_static(b"Service Unavailable"))))
                .unwrap());
        }
    }
  }

  // Extract response (guaranteed Some here due to loop exit conditions)
  let (status, response_headers, body) = match response_received.unwrap() {
    // Fast path: complete response in hand - plain Bytes body, no body
    // channel
    ResponseMsg::Complete((status, headers), bytes) => {
      // Entry is no longer needed - the whole response is in hand
      context.pending_responses.remove(&request_id);
      let body = BodyExt::boxed(http_body_util::Full::new(bytes));
      (status, headers, body)
    }
    // Streaming path: body arrives through the per-request channel
    ResponseMsg::Head((status, headers), mut body_rx) => {
      // If the body already completed, the entry has nothing left to do -
      // apply-side cleanup skipped it while the message was in the slot
      let body_done = context
        .pending_responses
        .get(&request_id)
        .map(|p| p.body_complete)
        .unwrap_or(false);
      if body_done {
        context.pending_responses.remove(&request_id);
      }
      let body_stream = futures::stream::poll_fn(move |cx| body_rx.poll_recv(cx));
      let body = BodyExt::boxed(StreamBody::new(
        body_stream.map(|bytes| Ok::<_, std::convert::Infallible>(Frame::data(bytes))),
      ));
      (status, headers, body)
    }
  };

  let mut response =
    Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::OK));
  for (name, value) in response_headers {
    response = response.header(name, value);
  }

  Ok(response.body(body).unwrap())
}

// ============================================================================
// HttpServer with NAPI Constructor
// ============================================================================

// Global server registry - keeps servers alive even if JS object is GCed
// This is critical for preventing the accept loop from exiting prematurely
// The shutdown_tx is stored here and only removed when close() is explicitly called
type ServerRegistry = Arc<std::sync::Mutex<HashMap<u64, watch::Sender<bool>>>>;

static SERVER_REGISTRY: once_cell::sync::Lazy<ServerRegistry> =
  once_cell::sync::Lazy::new(|| Arc::new(std::sync::Mutex::new(HashMap::new())));

// Global server ID counter
static NEXT_SERVER_ID: once_cell::sync::Lazy<Arc<AtomicU64>> =
  once_cell::sync::Lazy::new(|| Arc::new(AtomicU64::new(1)));

/// Build a rustls acceptor from PEM key/cert strings
fn build_tls_acceptor(key_pem: &str, cert_pem: &str) -> Result<TlsAcceptor> {
  // Negotiate HTTP/2 when the client supports it, HTTP/1.1 otherwise
  tls_acceptor_for(key_pem, cert_pem, &[b"h2", b"http/1.1"])
}

/// TLS acceptor for a PEM key and certificate chain, offering the given
/// ALPN protocols. Shared with the LocalEventLoop transport (HTTP/1.1 only).
fn tls_acceptor_for(key_pem: &str, cert_pem: &str, alpn: &[&[u8]]) -> Result<TlsAcceptor> {
  let certs: Vec<_> = rustls_pemfile::certs(&mut cert_pem.as_bytes())
    .collect::<std::result::Result<_, _>>()
    .map_err(|e| Error::from_reason(format!("Invalid TLS certificate: {}", e)))?;
  if certs.is_empty() {
    return Err(Error::from_reason("No certificates found in tlsCert"));
  }

  let key: PrivateKeyDer = rustls_pemfile::private_key(&mut key_pem.as_bytes())
    .map_err(|e| Error::from_reason(format!("Invalid TLS key: {}", e)))?
    .ok_or_else(|| Error::from_reason("No private key found in tlsKey"))?;

  let mut config = TlsServerConfig::builder()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {}", e)))?;

  config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();

  Ok(TlsAcceptor::from(Arc::new(config)))
}

/// HTTP Server with simplex stream architecture
#[napi]
pub struct HttpServer {
  listener: Arc<Mutex<Option<TcpListener>>>,
  address: Arc<Mutex<Option<SocketAddr>>>,
  server_id: u64,
  context: Arc<ServerContext>,
  tls_acceptor: Option<TlsAcceptor>,
  headers_timeout: Duration,
  max_header_size: usize,
  /// Response data from JS, applied in call order by run_applier
  apply_tx: UnboundedSender<ApplyJob>,
}

/// Response data handed over by one native call
enum ApplyJob {
  Headers(Bytes),
  Bodies(Bytes),
  Joint(Bytes, Bytes),
}

/// Applies the response data from JS off the JS thread, one call at a time
/// in the order the calls were made. Overlapping calls must not reorder:
/// the chunks of a streamed response span several calls. Ends when the
/// server object is dropped.
async fn run_applier(context: Arc<ServerContext>, mut jobs: UnboundedReceiver<ApplyJob>) {
  while let Some(job) = jobs.recv().await {
    let _ = match job {
      ApplyJob::Headers(headers) => apply_response_headers(&context, &headers).map(drop),
      ApplyJob::Bodies(bodies) => apply_response_bodies(&context, bodies).map(drop),
      ApplyJob::Joint(headers, bodies) => apply_responses_joint(&context, &headers, bodies),
    };
  }
}

#[napi]
impl HttpServer {
  /// Constructor - creates a new HTTP server instance with required configuration
  /// Uses napi's tokio_rt feature - no separate runtime needed
  /// All options are required - defaults are applied in JavaScript
  #[napi(constructor)]
  pub fn new(options: ServerOptions) -> Result<Self> {
    let server_id = NEXT_SERVER_ID.fetch_add(1, Ordering::SeqCst);

    // Invalid PEM fails construction, matching node:https behavior
    let tls_acceptor = match (&options.tls_key, &options.tls_cert) {
      (Some(key), Some(cert)) => Some(build_tls_acceptor(key, cert)?),
      (None, None) => None,
      _ => {
        return Err(Error::from_reason(
          "tlsKey and tlsCert must be provided together",
        ))
      }
    };

    let context = ServerContext::new(&options);
    let (apply_tx, apply_rx) = unbounded_channel();
    napi::bindgen_prelude::spawn(run_applier(context.clone(), apply_rx));

    Ok(HttpServer {
      headers_timeout: Duration::from_millis(options.headers_timeout_ms as u64),
      // hyper's http1 minimum buffer size is 8192
      max_header_size: (options.max_header_size as usize).max(8192),
      context,
      apply_tx,
      listener: Arc::new(Mutex::new(None)),
      address: Arc::new(Mutex::new(None)),
      server_id,
      tls_acceptor,
    })
  }

  /// Start listening on the specified port and host
  #[napi]
  pub async fn listen(&self, port: u32, host: Option<String>) -> Result<()> {
    // Store the tokio runtime handle for later use by sync functions
    // This is called from async context so Handle::current() works
    let _ = TOKIO_HANDLE.get_or_init(Handle::current);

    let host = host.unwrap_or_else(|| "127.0.0.1".to_string());
    let addr = format!("{}:{}", host, port);

    // Create shutdown channel and store in global registry
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    {
      let mut registry = SERVER_REGISTRY.lock().unwrap();
      registry.insert(self.server_id, shutdown_tx);
    }

    // Bind using tokio's TcpListener directly (we're already in napi-rs tokio runtime)
    let listener = TcpListener::bind(&addr)
      .await
      .map_err(|e| Error::from_reason(format!("Failed to bind: {}", e)))?;

    let local_addr = listener
      .local_addr()
      .map_err(|e| Error::from_reason(format!("Failed to get local address: {}", e)))?;

    // Store bound address immediately
    {
      let mut address_lock = self.address.lock().await;
      *address_lock = Some(local_addr);
    }

    // Clone context for request handling
    let context = self.context.clone();
    let tls_acceptor = self.tls_acceptor.clone();

    // One configured connection builder cloned per connection. The auto
    // builder sniffs the client preface: HTTP/2 (h2c prior knowledge or TLS
    // ALPN) and HTTP/1.1 are both served. h1 gets bounded header read time
    // (also caps idle keep-alive) and bounded request head size.
    let mut http_builder = AutoBuilder::new(TokioExecutor::new());
    http_builder
      .http1()
      .timer(TokioTimer::new())
      .max_buf_size(self.max_header_size);
    if !self.headers_timeout.is_zero() {
      http_builder
        .http1()
        .header_read_timeout(self.headers_timeout);
    }
    http_builder.http2().timer(TokioTimer::new());

    // Spawn the accept loop on the SAME napi-rs tokio runtime
    tokio::spawn(async move {
      loop {
        let accept_result = tokio::select! {
            result = listener.accept() => result,
            _ = shutdown_rx.changed() => {
                break;
            }
        };

        match accept_result {
          Ok((stream, _addr)) => {
            let ctx = context.clone();
            let tls = tls_acceptor.clone();
            let http_builder = http_builder.clone();

            // Round-robin connections across shards so their request streams
            // (and the JS read loops draining them) work in parallel
            let shard =
              (ctx.next_shard.fetch_add(1, Ordering::Relaxed) as usize) % ctx.shards.len();

            tokio::spawn(async move {
              // Per-connection scratch: serialization reuses one growable
              // buffer across all of this connection's requests
              let scratch = Arc::new(std::sync::Mutex::new(BytesMut::with_capacity(8192)));
              let service = service_fn(move |req: Request<Incoming>| {
                let ctx = ctx.clone();
                let scratch = scratch.clone();
                async move { handle_request_simplex(req, ctx, shard, scratch).await }
              });

              match tls {
                Some(acceptor) => match acceptor.accept(stream).await {
                  Ok(tls_stream) => {
                    let io = TokioIo::new(tls_stream);
                    let _ = http_builder.serve_connection(io, service).await;
                  }
                  Err(_) => {
                    // TLS handshake failed - drop the connection
                  }
                },
                None => {
                  let io = TokioIo::new(stream);
                  let _ = http_builder.serve_connection(io, service).await;
                }
              }
            });
          }
          Err(_e) => {
            break;
          }
        }
      }
    });

    Ok(())
  }

  /// Get the server's address
  #[napi]
  pub async fn address(&self) -> Result<ServerAddress> {
    let address_lock = self.address.lock().await;
    match *address_lock {
      Some(addr) => Ok(ServerAddress {
        port: addr.port() as u32,
        address: addr.ip().to_string(),
        family: if addr.is_ipv4() {
          "IPv4".to_string()
        } else {
          "IPv6".to_string()
        },
      }),
      None => Err(Error::from_reason("Server is not listening")),
    }
  }

  /// Close the server
  #[napi]
  pub async fn close(&self) -> Result<()> {
    // Signal shutdown to context
    self.context.shutdown_flag.store(true, Ordering::SeqCst);

    // Send shutdown signal and remove from registry
    {
      let mut registry = SERVER_REGISTRY.lock().unwrap();
      if let Some(tx) = registry.remove(&self.server_id) {
        let _ = tx.send(true);
      }
    }

    // Close readers first to unblock any pending reads in JS
    // This causes reader.read() to return 0 bytes (EOF)
    // SAFETY: Only accessed from single-threaded JS via NAPI
    unsafe {
      for shard in &self.context.shards {
        (*shard.headers_reader.get()).close();
        (*shard.bodies_reader.get()).close();
      }
    }

    // Then close writers (closes semaphore, prevents new writes)
    for shard in &self.context.shards {
      shard.headers_writer.close();
      shard.bodies_writer.close();
    }

    // Give the accept loop a moment to exit
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    {
      let mut listener_lock = self.listener.lock().await;
      *listener_lock = None;
    }

    {
      let mut address_lock = self.address.lock().await;
      *address_lock = None;
    }

    Ok(())
  }

  /// Read request headers into caller-provided buffer
  /// Batching behavior: waits indefinitely for first byte, then batches until
  /// min_bytes accumulated OR max_wait_us elapsed.
  /// Returns bytes read as a Promise. Only returns 0 on EOF (shutdown).
  ///
  /// SAFETY: This uses UnsafeCell because it's only called from single-threaded JS.
  /// The reader is never accessed concurrently - only one read_headers call is active at a time.
  #[napi]
  pub async fn read_headers(&self, shard: u32, mut buffer: Buffer) -> Result<u32> {
    // Check shutdown first - return 0 immediately
    if self.context.shutdown_flag.load(Ordering::SeqCst) {
      return Ok(0);
    }

    let min_bytes = self.context.request_headers_batch_min_bytes;
    let max_wait = Duration::from_micros(self.context.request_headers_batch_max_wait_us);

    let shard = self
      .context
      .shards
      .get(shard as usize)
      .ok_or_else(|| Error::from_reason("Invalid shard index"))?;
    // SAFETY: Each shard's reader is only used by that shard's JS read loop,
    // one in-flight read at a time
    let reader = unsafe { &mut *shard.headers_reader.get() };

    let buf = buffer.as_mut();

    // Wait indefinitely for the first byte (no timeout)
    // This prevents returning 0 when there's no data yet
    let first_read = match reader.read(buf).await {
      Ok(0) => return Ok(0), // EOF - stream closed
      Ok(n) => n,
      Err(_) => return Ok(0), // Error - treat as EOF
    };

    // Check if we already have enough or shutdown requested
    if first_read >= min_bytes || self.context.shutdown_flag.load(Ordering::SeqCst) {
      return Ok(first_read as u32);
    }

    let mut total_read = first_read;
    let start = Instant::now();

    // Apply batching timeout for subsequent reads - NO LOCK OVERHEAD
    loop {
      let elapsed = start.elapsed();
      let remaining = max_wait.saturating_sub(elapsed);

      if remaining.is_zero() {
        break;
      }

      match tokio::time::timeout(remaining, reader.read(&mut buf[total_read..])).await {
        Ok(Ok(0)) => break, // EOF
        Ok(Ok(n)) => {
          total_read += n;
          if total_read >= min_bytes || start.elapsed() >= max_wait {
            break;
          }
        }
        Ok(Err(_)) | Err(_) => break, // Error or timeout
      }
    }

    Ok(total_read as u32)
  }

  /// Read request bodies into caller-provided buffer
  /// Body events with len=0 signal end-of-stream for that request
  /// Batching behavior: waits indefinitely for first byte, then batches until
  /// min_bytes accumulated OR max_wait_us elapsed.
  /// Returns bytes read as a Promise. Only returns 0 on EOF (shutdown).
  ///
  /// SAFETY: This uses UnsafeCell because it's only called from single-threaded JS.
  /// The reader is never accessed concurrently - only one read_bodies call is active at a time.
  #[napi]
  pub async fn read_bodies(&self, shard: u32, mut buffer: Buffer) -> Result<u32> {
    // Check shutdown first - return 0 immediately
    if self.context.shutdown_flag.load(Ordering::SeqCst) {
      return Ok(0);
    }

    let min_bytes = self.context.request_bodies_batch_min_bytes;
    let max_wait = Duration::from_micros(self.context.request_bodies_batch_max_wait_us);

    let shard = self
      .context
      .shards
      .get(shard as usize)
      .ok_or_else(|| Error::from_reason("Invalid shard index"))?;
    // SAFETY: Each shard's reader is only used by that shard's JS read loop,
    // one in-flight read at a time
    let reader = unsafe { &mut *shard.bodies_reader.get() };

    let buf = buffer.as_mut();

    // Wait indefinitely for the first byte (no timeout)
    // This prevents returning 0 when there's no data yet
    let first_read = match reader.read(buf).await {
      Ok(0) => return Ok(0), // EOF - stream closed
      Ok(n) => n,
      Err(_) => return Ok(0), // Error - treat as EOF
    };

    // Check if we already have enough or shutdown requested
    if first_read >= min_bytes || self.context.shutdown_flag.load(Ordering::SeqCst) {
      return Ok(first_read as u32);
    }

    let mut total_read = first_read;
    let start = Instant::now();

    // Apply batching timeout for subsequent reads - NO LOCK OVERHEAD
    loop {
      let elapsed = start.elapsed();
      let remaining = max_wait.saturating_sub(elapsed);

      if remaining.is_zero() {
        break;
      }

      match tokio::time::timeout(remaining, reader.read(&mut buf[total_read..])).await {
        Ok(Ok(0)) => break, // EOF
        Ok(Ok(n)) => {
          total_read += n;
          if total_read >= min_bytes || start.elapsed() >= max_wait {
            break;
          }
        }
        Ok(Err(_)) | Err(_) => break, // Error or timeout
      }
    }

    Ok(total_read as u32)
  }

  /// Write response headers - dispatches headers to pending requests
  /// Format: [request_id: u64, status: u16, header_count: u16, headers...]...
  /// The buffer is copied and queued before returning (so it can be reused
  /// right away), and applied off the JS thread in call order.
  #[napi]
  pub fn write_headers(&self, buffer: Buffer) {
    if !buffer.is_empty() {
      let _ = self
        .apply_tx
        .send(ApplyJob::Headers(Bytes::copy_from_slice(&buffer)));
    }
  }

  /// Write response bodies - dispatches body data to pending requests
  /// Format: [request_id: u64, len: u32, data]...
  /// len == 0 signals end-of-stream for that request
  /// Queued like write_headers: chunks of one response that span several
  /// calls reach hyper in call order.
  #[napi]
  pub fn write_bodies(&self, buffer: Buffer) {
    if !buffer.is_empty() {
      let _ = self
        .apply_tx
        .send(ApplyJob::Bodies(Bytes::copy_from_slice(&buffer)));
    }
  }

  /// Combined response-delivery + headers-read call (fast path).
  /// Applies any piggybacked response headers/bodies first, then performs the
  /// same batched read as read_headers. A handler that responds synchronously
  /// during batch processing therefore costs no extra native round trip.
  ///
  /// The responses are queued before the call returns, like with
  /// write_headers/write_bodies, so all three apply in call order.
  #[napi(ts_return_type = "Promise<number>")]
  pub fn exchange<'env>(
    &self,
    env: &'env Env,
    shard: u32,
    response_headers: Buffer,
    response_bodies: Buffer,
    buffer: Buffer,
  ) -> Result<PromiseRaw<'env, u32>> {
    if !response_headers.is_empty() || !response_bodies.is_empty() {
      let _ = self.apply_tx.send(ApplyJob::Joint(
        Bytes::copy_from_slice(&response_headers),
        Bytes::copy_from_slice(&response_bodies),
      ));
    }

    let context = self.context.clone();
    env.spawn_future(async move { read_headers_batch(&context, shard, buffer).await })
  }
}

/// The read half of exchange: waits for the next batch of request headers
async fn read_headers_batch(
  context: &ServerContext,
  shard: u32,
  mut buffer: Buffer,
) -> Result<u32> {
  // Check shutdown after applying responses - return 0 signals EOF
  if context.shutdown_flag.load(Ordering::SeqCst) {
    return Ok(0);
  }

  let min_bytes = context.request_headers_batch_min_bytes;
  let max_wait = Duration::from_micros(context.request_headers_batch_max_wait_us);

  let shard = context
    .shards
    .get(shard as usize)
    .ok_or_else(|| Error::from_reason("Invalid shard index"))?;
  // SAFETY: Each shard's headers reader is only used by that shard's JS
  // exchange loop, one in-flight call at a time
  let reader = unsafe { &mut *shard.headers_reader.get() };

  let buf = buffer.as_mut();

  let first_read = match reader.read(buf).await {
    Ok(0) => return Ok(0),
    Ok(n) => n,
    Err(_) => return Ok(0),
  };

  if first_read >= min_bytes || context.shutdown_flag.load(Ordering::SeqCst) {
    return Ok(first_read as u32);
  }

  let mut total_read = first_read;
  let start = Instant::now();

  loop {
    let elapsed = start.elapsed();
    let remaining = max_wait.saturating_sub(elapsed);

    if remaining.is_zero() {
      break;
    }

    match tokio::time::timeout(remaining, reader.read(&mut buf[total_read..])).await {
      Ok(Ok(0)) => break,
      Ok(Ok(n)) => {
        total_read += n;
        if total_read >= min_bytes || start.elapsed() >= max_wait {
          break;
        }
      }
      Ok(Err(_)) | Err(_) => break,
    }
  }

  Ok(total_read as u32)
}

/// Dispatch parsed response headers to their pending hyper tasks.
fn apply_response_headers(context: &ServerContext, data: &[u8]) -> Result<u32> {
  if data.is_empty() {
    return Ok(0);
  }

  let headers_list = parse_response_headers_buffer(data)?;
  let count = headers_list.len();

  // Track which request_ids need cleanup after we release the mutable borrow
  let mut to_cleanup = Vec::new();

  for (request_id, (status, headers)) in headers_list {
    let reader = {
      if let Some(mut pending) = context.pending_responses.get_mut(&request_id) {
        if pending.head_sent {
          None
        } else {
          ensure_channel(&mut pending);
          if pending.body_complete {
            to_cleanup.push(request_id);
          }
          Some(
            pending
              .body_rx
              .take()
              .expect("receiver present when head unsent"),
          )
        }
      } else {
        None
      }
    };
    // Guard released - deliver via the slot and wake the hyper task
    if let Some(reader) = reader {
      deliver_response(
        context,
        request_id,
        ResponseMsg::Head((status, headers), reader),
      );
    }
  }

  // Clean up entries where both head delivered AND body complete - but only
  // once the hyper task has taken the response out of the slot
  for request_id in to_cleanup {
    maybe_cleanup_entry(context, request_id);
  }

  Ok(count as u32)
}

/// Send parsed response body chunks into their per-request channels.
fn apply_response_bodies(context: &ServerContext, data: Bytes) -> Result<u32> {
  if data.is_empty() {
    return Ok(0);
  }

  // Parse response bodies from split buffer
  let bodies_list = match parse_response_bodies_bytes(data) {
    Ok(list) => list,
    Err(_) => return Ok(0),
  };
  let count = bodies_list.len() as u32;

  // Group by request_id for serial writes within each request
  let mut grouped: HashMap<RequestId, Vec<(u32, Bytes)>> = HashMap::new();
  for (request_id, len, data) in bodies_list {
    grouped.entry(request_id).or_default().push((len, data));
  }

  // Process each request - NO TASK SPAWNING
  for (request_id, chunks) in grouped {
    let ended = chunks.iter().any(|(len, _)| *len == 0);
    let data: Vec<Bytes> = chunks
      .into_iter()
      .filter(|(len, _)| *len != 0)
      .map(|(_, d)| d)
      .collect();
    apply_body_chunks(context, request_id, data, ended);
  }

  Ok(count)
}

/// Send body chunks into one request's channel, handling the end signal and
/// cleanup. Shared by write_bodies and the exchange joint path. Synchronous:
/// the sender never leaves the entry, so overlapping calls cannot lose
/// chunks, and chunks are queued in the order the calls are made.
fn apply_body_chunks(
  context: &ServerContext,
  request_id: RequestId,
  chunks: Vec<Bytes>,
  ended: bool,
) {
  let should_remove = {
    let Some(mut pending) = context.pending_responses.get_mut(&request_id) else {
      return;
    };
    ensure_channel(&mut pending);
    if let Some(tx) = &pending.body_tx {
      for data in chunks {
        // Fails only once hyper dropped the body (client gone): nothing to do
        let _ = tx.send(data);
      }
    }
    if !ended {
      return;
    }
    // Dropping the sender ends the body stream
    pending.body_tx = None;
    pending.body_complete = true;
    // Remove only if the head was delivered AND taken - an untaken message
    // still lives in the entry's slot
    pending.head_sent && pending.response.is_none()
  };
  if should_remove {
    context.pending_responses.remove(&request_id);
  }
}

/// Joint response processing for exchange calls. When a request's head AND
/// its complete body arrive together, the whole response is sent through the
/// oneshot as ResponseMsg::Complete and hyper serves a plain Bytes body -
/// the per-request simplex stream is never touched (direct-call fast path).
fn apply_responses_joint(context: &ServerContext, h_data: &[u8], b_data: Bytes) -> Result<()> {
  if h_data.is_empty() && b_data.is_empty() {
    return Ok(());
  }

  let heads = if h_data.is_empty() {
    Vec::new()
  } else {
    parse_response_headers_buffer(h_data)?
  };
  let bodies = if b_data.is_empty() {
    Vec::new()
  } else {
    parse_response_bodies_bytes(b_data).unwrap_or_default()
  };

  // Group body chunks per request
  let mut body_map: HashMap<RequestId, (Vec<Bytes>, bool)> = HashMap::new();
  for (request_id, len, data) in bodies {
    let entry = body_map.entry(request_id).or_default();
    if len == 0 {
      entry.1 = true;
    } else {
      entry.0.push(data);
    }
  }

  let mut to_cleanup = Vec::new();
  for (request_id, head) in heads {
    match body_map.remove(&request_id) {
      Some((chunks, true)) => {
        // Fast path: complete response in this exchange. Delivered via the
        // slot; the hyper task removes the entry after taking the message.
        let mut chunks = chunks;
        let body = match chunks.len() {
          0 => Bytes::new(),
          1 => chunks.pop().unwrap(),
          _ => {
            let mut buf = Vec::with_capacity(chunks.iter().map(|c| c.len()).sum());
            for c in &chunks {
              buf.extend_from_slice(c);
            }
            Bytes::from(buf)
          }
        };
        deliver_response(context, request_id, ResponseMsg::Complete(head, body));
      }
      other => {
        // Head only (or with partial chunks): send head, stream the rest
        let reader = {
          if let Some(mut pending) = context.pending_responses.get_mut(&request_id) {
            if pending.head_sent {
              None
            } else {
              ensure_channel(&mut pending);
              if pending.body_complete {
                to_cleanup.push(request_id);
              }
              Some(
                pending
                  .body_rx
                  .take()
                  .expect("receiver present when head unsent"),
              )
            }
          } else {
            None
          }
        };
        // Guard released - deliver via the slot and wake the hyper task
        if let Some(reader) = reader {
          deliver_response(context, request_id, ResponseMsg::Head(head, reader));
        }
        if let Some(entry) = other {
          body_map.insert(request_id, entry);
        }
      }
    }
  }

  for request_id in to_cleanup {
    maybe_cleanup_entry(context, request_id);
  }

  // Remaining chunks: streaming continuations or bodies whose head was sent
  // in an earlier call
  for (request_id, (chunks, ended)) in body_map {
    apply_body_chunks(context, request_id, chunks, ended);
  }

  Ok(())
}
