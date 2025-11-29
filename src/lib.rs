#![deny(clippy::all)]

// libuv metrics bindings (for debugging event loop behavior)
mod metrics;
pub use metrics::*;

// Multi-producer byte stream for lock-free request writers
mod mpsc_byte_stream;
use mpsc_byte_stream::{mpsc_byte_stream, MpscWriter, MpscReader};

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use ahash::RandomState as AhashRandomState;
use dashmap::DashMap;
use http_body_util::{StreamBody, BodyExt, combinators::BoxBody};
use hyper::body::{Incoming, Frame};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper::header::{HeaderName, HeaderValue};
use hyper_util::rt::TokioIo;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use once_cell::sync::OnceCell;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch, oneshot};
use tokio::io::{simplex, SimplexStream, WriteHalf, AsyncReadExt, AsyncWriteExt};
use tokio::runtime::Handle;
use tokio_util::io::ReaderStream;
use futures::stream::StreamExt;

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

    /// Per-request body buffer size in bytes (for streaming responses)
    pub body_buffer_size: u32,
}

// ============================================================================
// Type Aliases
// ============================================================================

/// Unique identifier for each request
type RequestId = u64;

/// Pending response state - waiting for headers, then streaming body
pub struct PendingResponse {
    /// Send headers (status + headers) - consumed once
    headers_tx: Option<oneshot::Sender<(u16, Vec<(String, String)>)>>,
    /// Body stream writer - Option allows .take() to avoid holding DashMap guard across await
    body_writer: Option<WriteHalf<SimplexStream>>,
    /// Whether body stream has completed (len=0 received)
    body_complete: bool,
}

// ============================================================================
// Per-Server State with Simplex Streams
// ============================================================================

/// Per-server isolated state for simplex streaming mode
/// Each HttpServer instance gets its own ServerContext
/// This enables running multiple servers (and worker threads) without conflicts
pub struct ServerContext {
    pub shutdown_flag: AtomicBool,

    // Request Headers stream: Rust → JS (headers only, fast flush)
    // Writer is lock-free MpscWriter (Clone + Send + Sync)
    // Reader uses UnsafeCell: only accessed from single-threaded JS via NAPI
    pub request_headers_writer: MpscWriter,
    pub request_headers_reader: std::cell::UnsafeCell<MpscReader>,
    pub request_headers_batch_min_bytes: usize,
    pub request_headers_batch_max_wait_us: u64,

    // Request Bodies stream: Rust → JS (body data + end signals via len=0)
    // Writer is lock-free MpscWriter (Clone + Send + Sync)
    // Reader uses UnsafeCell: only accessed from single-threaded JS via NAPI
    pub request_bodies_writer: MpscWriter,
    pub request_bodies_reader: std::cell::UnsafeCell<MpscReader>,
    pub request_bodies_batch_min_bytes: usize,
    pub request_bodies_batch_max_wait_us: u64,

    // Pending responses: maps request_id to per-request body simplex
    // write_responses() writes directly to each request's body stream
    // Using ahash instead of SipHash for ~3x faster hashing of u64 keys
    pub pending_responses: DashMap<RequestId, PendingResponse, AhashRandomState>,
    pub next_request_id: AtomicU64,

    // Configuration
    pub body_buffer_size: usize,
}

// SAFETY: The UnsafeCell fields are only accessed from single-threaded JavaScript
// via NAPI async functions. The tokio runtime may poll on different threads,
// but the actual access is serialized by JS's single-threaded nature.
unsafe impl Sync for ServerContext {}

impl ServerContext {
    pub fn new(options: &ServerOptions) -> Arc<Self> {
        // Request Headers stream: Rust → JS (fast flush for low TTFB)
        // Using lock-free MPSC byte stream instead of SimplexStream + Mutex
        let (request_headers_writer, request_headers_reader) =
            mpsc_byte_stream(options.request_headers_buffer_size as usize);

        // Request Bodies stream: Rust → JS (throughput optimized, len=0 signals end)
        // Using lock-free MPSC byte stream instead of SimplexStream + Mutex
        let (request_bodies_writer, request_bodies_reader) =
            mpsc_byte_stream(options.request_bodies_buffer_size as usize);

        Arc::new(Self {
            shutdown_flag: AtomicBool::new(false),

            // Request Headers - writer is lock-free (Clone + Send + Sync), reader uses UnsafeCell (single-threaded JS)
            request_headers_writer,
            request_headers_reader: std::cell::UnsafeCell::new(request_headers_reader),
            request_headers_batch_min_bytes: options.request_headers_batch_min_bytes as usize,
            request_headers_batch_max_wait_us: options.request_headers_batch_max_wait_us as u64,

            // Request Bodies - writer is lock-free (Clone + Send + Sync), reader uses UnsafeCell (single-threaded JS)
            request_bodies_writer,
            request_bodies_reader: std::cell::UnsafeCell::new(request_bodies_reader),
            request_bodies_batch_min_bytes: options.request_bodies_batch_min_bytes as usize,
            request_bodies_batch_max_wait_us: options.request_bodies_batch_max_wait_us as u64,

            pending_responses: DashMap::with_hasher(AhashRandomState::new()),
            next_request_id: AtomicU64::new(1),
            body_buffer_size: options.body_buffer_size as usize,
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
fn serialize_request_header(
    request_id: u64,
    method: &str,
    url: &str,
    headers: &[(String, String)],
) -> Vec<u8> {
    // Pre-allocate buffer
    let mut buf = Vec::with_capacity(256 + headers.len() * 64);

    // Write request ID (no magic or count needed)
    buf.extend_from_slice(&request_id.to_le_bytes());

    // Write method
    let method_bytes = method.as_bytes();
    buf.push(method_bytes.len().min(255) as u8);
    buf.extend_from_slice(&method_bytes[..method_bytes.len().min(255)]);

    // Write URL
    let url_bytes = url.as_bytes();
    let url_len = url_bytes.len().min(65535) as u16;
    buf.extend_from_slice(&url_len.to_le_bytes());
    buf.extend_from_slice(&url_bytes[..url_len as usize]);

    // Write headers
    let header_count = headers.len().min(65535) as u16;
    buf.extend_from_slice(&header_count.to_le_bytes());

    for (name, value) in headers.iter().take(header_count as usize) {
        let name_bytes = name.as_bytes();
        buf.push(name_bytes.len().min(255) as u8);
        buf.extend_from_slice(&name_bytes[..name_bytes.len().min(255)]);

        let value_bytes = value.as_bytes();
        let value_len = value_bytes.len().min(65535) as u16;
        buf.extend_from_slice(&value_len.to_le_bytes());
        buf.extend_from_slice(&value_bytes[..value_len as usize]);
    }

    buf
}

/// Serialize a request body event to binary
/// Format: [request_id: u64] [len: u32] [data]
/// When len == 0, this signals end-of-stream for this request
/// No magic bytes or count - each event is self-delimiting
fn serialize_request_body(request_id: u64, data: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(12 + data.len()); // 8 + 4 = 12

    // Write request ID and data (no magic or count needed)
    buf.extend_from_slice(&request_id.to_le_bytes());
    buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
    buf.extend_from_slice(data);

    buf
}

/// Serialize a request end signal (zero-length body)
fn serialize_request_end(request_id: u64) -> Vec<u8> {
    serialize_request_body(request_id, &[])
}

// ============================================================================
// Response Buffer Parsing (JS → Rust)
// ============================================================================

/// Helper to read headers from buffer
fn read_headers(buffer: &[u8], mut offset: usize) -> Result<(Vec<(String, String)>, usize)> {
    if offset + 2 > buffer.len() {
        return Err(Error::from_reason("Unexpected end of buffer at header count"));
    }
    let header_count = u16::from_le_bytes([buffer[offset], buffer[offset + 1]]) as usize;
    offset += 2;

    let mut headers = Vec::with_capacity(header_count);
    for _ in 0..header_count {
        // Read header name length
        if offset >= buffer.len() {
            return Err(Error::from_reason("Unexpected end of buffer at header name length"));
        }
        let name_len = buffer[offset] as usize;
        offset += 1;

        // Read header name - OPTIMIZED: skip UTF-8 validation (HTTP headers are ASCII)
        if offset + name_len > buffer.len() {
            return Err(Error::from_reason("Unexpected end of buffer at header name"));
        }
        let name = unsafe {
            String::from_utf8_unchecked(buffer[offset..offset + name_len].to_vec())
        };
        offset += name_len;

        // Read header value length
        if offset + 2 > buffer.len() {
            return Err(Error::from_reason("Unexpected end of buffer at header value length"));
        }
        let value_len = u16::from_le_bytes([buffer[offset], buffer[offset + 1]]) as usize;
        offset += 2;

        // Read header value - OPTIMIZED: skip UTF-8 validation (HTTP headers are ASCII)
        if offset + value_len > buffer.len() {
            return Err(Error::from_reason("Unexpected end of buffer at header value"));
        }
        let value = unsafe {
            String::from_utf8_unchecked(buffer[offset..offset + value_len].to_vec())
        };
        offset += value_len;

        headers.push((name, value));
    }

    Ok((headers, offset))
}

// ============================================================================
// Split Buffer Response Parsing (JS → Rust)
// ============================================================================

/// Parse response headers from split buffer
/// Format: [request_id: u64, status: u16, header_count: u16, headers...]...
/// No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
fn parse_response_headers_buffer(buffer: &[u8]) -> Result<Vec<(u64, u16, Vec<(String, String)>)>> {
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

        results.push((request_id, status, headers));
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

    let buffer_bytes = Bytes::copy_from_slice(buffer);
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
) -> std::result::Result<Response<BoxBody<Bytes, std::convert::Infallible>>, hyper::Error> {
    // Generate unique request ID from context
    let request_id = context.next_request_id.fetch_add(1, Ordering::SeqCst);

    // Parse request details (headers, not body yet)
    let method = req.method().as_str().to_string();
    let url = req.uri().to_string();

    // Check if request has a body by looking for Content-Length or Transfer-Encoding
    // This avoids spawning a task for GET/HEAD requests without bodies
    let has_body = req.headers().contains_key("content-length")
        || req.headers().contains_key("transfer-encoding");

    let mut headers = Vec::new();
    for (name, value) in req.headers() {
        if let Ok(value_str) = value.to_str() {
            headers.push((name.to_string(), value_str.to_string()));
        }
    }

    // Create per-request body simplex (proper byte stream, not channel)
    let (body_reader, body_writer) = simplex(context.body_buffer_size);
    let (headers_tx, headers_rx) = oneshot::channel();

    // Register pending response
    context.pending_responses.insert(request_id, PendingResponse {
        headers_tx: Some(headers_tx),
        body_writer: Some(body_writer),
        body_complete: false,
    });

    // Serialize and send request header to headers stream
    // Clone writer (lock-free) for this request - no mutex contention!
    let header_bytes = serialize_request_header(request_id, &method, &url, &headers);
    {
        let mut writer = context.request_headers_writer.clone();
        let _ = writer.write_all(&header_bytes).await;
    }

    // Split request into parts for inline body handling (no spawn!)
    let (_parts, mut incoming_body) = req.into_parts();
    let mut body_complete = !has_body;

    // If no body, send end signal immediately
    // Clone writer (lock-free) - no mutex contention!
    if !has_body {
        let end_bytes = serialize_request_end(request_id);
        let mut writer = context.request_bodies_writer.clone();
        let _ = writer.write_all(&end_bytes).await;
    }

    // Pin futures for select! compatibility
    let mut headers_rx = std::pin::pin!(headers_rx);
    let mut response_received: Option<(u16, Vec<(String, String)>)> = None;

    let timeout = tokio::time::sleep(tokio::time::Duration::from_secs(60));
    tokio::pin!(timeout);

    // Select loop: read body AND wait for response concurrently (no task spawn!)
    // This eliminates ~74k task spawns/sec that caused lock contention
    loop {
        tokio::select! {
            biased;  // Prioritize response to minimize latency

            // Wait for headers response from JS
            result = &mut headers_rx, if response_received.is_none() => {
                match result {
                    Ok((status, headers)) => {
                        response_received = Some((status, headers));
                        if body_complete {
                            break;
                        }
                    }
                    Err(_) => {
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
                            if !data.is_empty() {
                                let body_bytes = serialize_request_body(request_id, data);
                                let mut writer = context.request_bodies_writer.clone();
                                let _ = writer.write_all(&body_bytes).await;
                            }
                        }
                    }
                    Some(Err(_)) | None => {
                        // Body complete - send end signal
                        let end_bytes = serialize_request_end(request_id);
                        let mut writer = context.request_bodies_writer.clone();
                        let _ = writer.write_all(&end_bytes).await;
                        body_complete = true;

                        if response_received.is_some() {
                            break;
                        }
                    }
                }
            }

            // Timeout
            _ = &mut timeout, if response_received.is_none() => {
                context.pending_responses.remove(&request_id);
                let error_stream = futures::stream::once(async {
                    Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from("Request timeout")))
                });
                return Ok(Response::builder()
                    .status(500)
                    .body(BodyExt::boxed(StreamBody::new(error_stream)))
                    .unwrap());
            }
        }
    }

    // Extract response (guaranteed Some here due to loop exit conditions)
    let (status, response_headers) = response_received.unwrap();

    // Build response with streaming body from simplex
    // ReaderStream converts AsyncRead to Stream<Item=Result<Bytes>>
    let body_stream = ReaderStream::new(body_reader);
    let body = BodyExt::boxed(StreamBody::new(body_stream.filter_map(|r| async move {
        r.ok().filter(|b| !b.is_empty()).map(|bytes| Ok::<_, std::convert::Infallible>(Frame::data(bytes)))
    })));

    let mut response = Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::OK));
    for (name, value) in response_headers {
        if let (Ok(header_name), Ok(header_value)) = (
            HeaderName::try_from(name.as_str()),
            HeaderValue::try_from(value.as_str())
        ) {
            response = response.header(header_name, header_value);
        }
    }

    Ok(response.body(body).unwrap())
}

// ============================================================================
// HttpServer with NAPI Constructor
// ============================================================================

// Global server registry - keeps servers alive even if JS object is GCed
// This is critical for preventing the accept loop from exiting prematurely
// The shutdown_tx is stored here and only removed when close() is explicitly called
static SERVER_REGISTRY: once_cell::sync::Lazy<Arc<std::sync::Mutex<HashMap<u64, watch::Sender<bool>>>>> =
    once_cell::sync::Lazy::new(|| Arc::new(std::sync::Mutex::new(HashMap::new())));

// Global server ID counter
static NEXT_SERVER_ID: once_cell::sync::Lazy<Arc<AtomicU64>> =
    once_cell::sync::Lazy::new(|| Arc::new(AtomicU64::new(1)));

/// HTTP Server with simplex stream architecture
#[napi]
pub struct HttpServer {
    listener: Arc<Mutex<Option<TcpListener>>>,
    address: Arc<Mutex<Option<SocketAddr>>>,
    server_id: u64,
    context: Arc<ServerContext>,
}

#[napi]
impl HttpServer {
    /// Constructor - creates a new HTTP server instance with required configuration
    /// Uses napi's tokio_rt feature - no separate runtime needed
    /// All options are required - defaults are applied in JavaScript
    #[napi(constructor)]
    pub fn new(options: ServerOptions) -> Self {
        let server_id = NEXT_SERVER_ID.fetch_add(1, Ordering::SeqCst);

        HttpServer {
            context: ServerContext::new(&options),
            listener: Arc::new(Mutex::new(None)),
            address: Arc::new(Mutex::new(None)),
            server_id,
        }
    }

    /// Start listening on the specified port and host
    #[napi]
    pub async fn listen(
        &self,
        port: u32,
        host: Option<String>,
    ) -> Result<()> {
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
        let listener = TcpListener::bind(&addr).await
            .map_err(|e| Error::from_reason(format!("Failed to bind: {}", e)))?;

        let local_addr = listener.local_addr()
            .map_err(|e| Error::from_reason(format!("Failed to get local address: {}", e)))?;

        // Store bound address immediately
        {
            let mut address_lock = self.address.lock().await;
            *address_lock = Some(local_addr);
        }

        // Clone context for request handling
        let context = self.context.clone();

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
                        let io = TokioIo::new(stream);
                        let ctx = context.clone();

                        tokio::spawn(async move {
                            let service = service_fn(move |req: Request<Incoming>| {
                                let ctx = ctx.clone();
                                async move {
                                    handle_request_simplex(req, ctx).await
                                }
                            });

                            if let Err(_err) = http1::Builder::new()
                                .serve_connection(io, service)
                                .await
                            {
                                // Connection error - ignore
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
            (*self.context.request_headers_reader.get()).close();
            (*self.context.request_bodies_reader.get()).close();
        }

        // Then close writers (closes semaphore, prevents new writes)
        self.context.request_headers_writer.close();
        self.context.request_bodies_writer.close();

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
    pub async fn read_headers(&self, mut buffer: Buffer) -> Result<u32> {
        // Check shutdown first - return 0 immediately
        if self.context.shutdown_flag.load(Ordering::SeqCst) {
            return Ok(0);
        }

        let min_bytes = self.context.request_headers_batch_min_bytes;
        let max_wait = Duration::from_micros(self.context.request_headers_batch_max_wait_us);

        // SAFETY: Only accessed from single-threaded JS via NAPI
        let reader = unsafe { &mut *self.context.request_headers_reader.get() };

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
    pub async fn read_bodies(&self, mut buffer: Buffer) -> Result<u32> {
        // Check shutdown first - return 0 immediately
        if self.context.shutdown_flag.load(Ordering::SeqCst) {
            return Ok(0);
        }

        let min_bytes = self.context.request_bodies_batch_min_bytes;
        let max_wait = Duration::from_micros(self.context.request_bodies_batch_max_wait_us);

        // SAFETY: Only accessed from single-threaded JS via NAPI
        let reader = unsafe { &mut *self.context.request_bodies_reader.get() };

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
    /// Returns count of headers processed as a Promise.
    #[napi]
    pub async fn write_headers(&self, buffer: Buffer) -> Result<u32> {
        let data = buffer.as_ref();
        if data.is_empty() {
            return Ok(0);
        }

        // Parse response headers from split buffer
        let headers_list = parse_response_headers_buffer(data)?;
        let count = headers_list.len();

        // Send headers to each pending response
        // Track which request_ids need cleanup after we release the mutable borrow
        let mut to_cleanup = Vec::new();

        for (request_id, status, headers) in headers_list {
            if let Some(mut pending) = self.context.pending_responses.get_mut(&request_id) {
                if let Some(tx) = pending.headers_tx.take() {
                    let _ = tx.send((status, headers));
                }
                // If body is already complete, we need to clean up after loop
                if pending.body_complete {
                    to_cleanup.push(request_id);
                }
            }
        }

        // Clean up entries where both headers sent AND body complete
        for request_id in to_cleanup {
            if let Some((_, pending)) = self.context.pending_responses.remove(&request_id) {
                if let Some(mut writer) = pending.body_writer {
                    let _ = writer.shutdown().await;
                }
            }
        }

        Ok(count as u32)
    }

    /// Write response bodies - dispatches body data to pending requests
    /// Format: [request_id: u64, len: u32, data]...
    /// len == 0 signals end-of-stream for that request
    /// Returns count of body events processed as a Promise.
    #[napi]
    pub async fn write_bodies(&self, buffer: Buffer) -> Result<u32> {
        let data = buffer.as_ref();
        if data.is_empty() {
            return Ok(0);
        }

        // Parse response bodies from split buffer
        let bodies_list = match parse_response_bodies_buffer(data) {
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
        // Use .take() pattern to avoid holding DashMap guard across await
        for (request_id, chunks) in grouped {
            // Take the writer out of DashMap (sync operation, releases guard immediately)
            let writer_opt = {
                if let Some(mut pending) = self.context.pending_responses.get_mut(&request_id) {
                    pending.body_writer.take()
                } else {
                    None
                }
            };
            // DashMap guard released here - safe to await

            if let Some(mut writer) = writer_opt {
                let mut should_complete = false;

                for (len, data) in chunks {
                    if len == 0 {
                        should_complete = true;
                    } else {
                        let _ = writer.write_all(&data).await;
                    }
                }

                if should_complete {
                    // End signal - shutdown writer and cleanup
                    let _ = writer.shutdown().await;

                    let should_remove = {
                        if let Some(mut pending) = self.context.pending_responses.get_mut(&request_id) {
                            pending.body_complete = true;
                            pending.headers_tx.is_none() // Remove if headers already sent
                        } else {
                            false
                        }
                    };

                    if should_remove {
                        self.context.pending_responses.remove(&request_id);
                    }
                } else {
                    // Not complete - put the writer back
                    if let Some(mut pending) = self.context.pending_responses.get_mut(&request_id) {
                        pending.body_writer = Some(writer);
                    }
                }
            }
        }

        Ok(count)
    }
}
