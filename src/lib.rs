#![deny(clippy::all)]
// Under `cargo test` nothing registers the #[napi] functions with Node, so
// most of the crate looks unused to rustc
#![cfg_attr(test, allow(dead_code))]

// One write per small response instead of a vectored one
mod flat_write;
mod linger;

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
mod http3;
mod lend;
mod mpsc_byte_stream;
mod outlined;
mod raw;
use mpsc_byte_stream::{mpsc_byte_stream, MpscReader, MpscWriter};

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use ahash::RandomState as AhashRandomState;
use bytes::{BufMut, Bytes, BytesMut};
use dashmap::DashMap;
use http_body_util::{combinators::BoxBody, BodyExt, StreamBody};
use hyper::body::{Body as HttpBody, Frame, Incoming};
use hyper::header::{HeaderMap, HeaderName, HeaderValue};

use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::watch;
use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::ServerConfig as TlsServerConfig;
use tokio_rustls::TlsAcceptor;

// Global tokio runtime handle - initialized when first async function runs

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
  /// The longest a batch of request headers is gathered for, in
  /// microseconds. A batch leaves as soon as nothing more is ready: this
  /// only bounds one that keeps growing
  pub request_headers_batch_max_wait_us: u32,

  // Request Bodies stream (Rust → JS)
  /// Buffer size for request bodies stream
  pub request_bodies_buffer_size: u32,
  /// Minimum bytes before flushing request bodies
  pub request_bodies_batch_min_bytes: u32,
  /// The longest a batch of request body events is gathered for, in
  /// microseconds (see request_headers_batch_max_wait_us)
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
  /// node:http2 servers: HTTP/2 connections (ALPN h2 or h2c prior
  /// knowledge) are sessions JS hears of and controls
  pub http2_sessions: Option<bool>,
  /// HTTP/1.1 only: HTTP/2 is not offered over ALPN, and a connection
  /// that starts with its preface is not one of HTTP/2. What node:http's
  /// own servers do, and so the compat layer's http.createServer().
  pub http1_only: Option<bool>,
  /// HTTP/3 too, on the UDP port of the same number (needs key and cert)
  pub http3: Option<bool>,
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
pub(crate) enum ResponseMsg {
  Complete(ResponseHead, Bytes),
  /// Complete, with a large body in several chunks that are sent as they
  /// are: joining them would copy them
  Parts(ResponseHead, Vec<Bytes>),
  Head(ResponseHead, UnboundedReceiver<BodyItem>),
}

/// What JS asks of a request before it answers it: interim responses to
/// write (102, 103), and the body to be read ('checkContinue')
#[derive(Default)]
pub(crate) struct Control {
  pub(crate) interim: Vec<u8>,
  pub(crate) read_body: bool,
}

/// What a waiting request hears from JS
enum Awaited {
  Response(ResponseMsg),
  Control(Box<Control>),
}

/// What a server's listeners ask of its connections (set_features).
/// 'checkContinue': the body of a request with `Expect: 100-continue` is
/// not read, and so hyper sends no `100 Continue`, until JS says so.
pub(crate) const FEATURE_CHECK_CONTINUE: u8 = 1;

/// 'upgrade': a request that asks for another protocol is not answered,
/// its connection goes to JS as it is
pub(crate) const FEATURE_UPGRADE: u8 = 2;
/// 'connect': the same for CONNECT requests
pub(crate) const FEATURE_CONNECT: u8 = 4;

/// 'clientError': what hyper refuses as a request is told to JS, which
/// answers on the connection (as node:http does, with or without a
/// listener), instead of hyper's own answer
pub(crate) const FEATURE_CLIENT_ERROR: u8 = 8;

/// How hyper's own answer to what it refuses starts (400, 414, 431)
pub(crate) const REFUSAL_START: &[u8] = b"HTTP/1.1 4";

/// Why hyper ended a connection, as node:http's parser would say it (the
/// CLIENT_ERROR_* codes), if it is the client's doing: what it sent is no
/// request, or the connection ended inside a request head
pub(crate) fn client_error_code(error: &hyper::Error) -> Option<u32> {
  if error.is_incomplete_message() {
    return Some(CLIENT_ERROR_EOF);
  }
  if !error.is_parse() {
    return None;
  }
  if error.is_parse_too_large() {
    return Some(CLIENT_ERROR_OVERFLOW);
  }
  // hyper does not say more of a parse error than its message
  let message = error.to_string();
  let code = if message.contains("method") {
    CLIENT_ERROR_METHOD
  } else if message.contains("content-length") {
    CLIENT_ERROR_CONTENT_LENGTH
  } else if message.contains("transfer-encoding") {
    CLIENT_ERROR_TRANSFER_ENCODING
  } else if message.contains("version") {
    CLIENT_ERROR_VERSION
  } else if message.contains("URI too long") {
    CLIENT_ERROR_OVERFLOW
  } else if message.contains("URI") {
    CLIENT_ERROR_URL
  } else if message.contains("header") {
    CLIENT_ERROR_HEADER
  } else {
    CLIENT_ERROR_INTERNAL
  };
  Some(code)
}

/// Request-head flag (see serialize_request_header_into): the body waits
/// for JS to ask for it
pub(crate) const SPECIAL_BODY_WAITS: u8 = 1 << 4;
/// Request-head flag: the request's connection is JS's to take (raw_take),
/// under the id of the request
pub(crate) const SPECIAL_UPGRADE: u8 = 1 << 5;
/// Request-head flag: the head is larger than the server allows (set where
/// hyper does not refuse it itself: the local transport)
pub(crate) const SPECIAL_OVERFLOW: u8 = 1 << 6;
/// The request arrived after http.Server.close(), on a connection that
/// close() left open for the response it had under way. JS drops the other
/// requests it first reads after close(): the ones that were on their way
/// to it, which node:http would not have read (see `close_idle`).
pub(crate) const SPECIAL_AFTER_CLOSE: u8 = 1 << 7;
/// Where the flags are in a request head (after the request's id)
pub(crate) const HEAD_FLAGS_AT: usize = 8;

/// Whether the connection of a request goes to JS instead of an answer:
/// a CONNECT, or a request to switch protocols, on a server that listens
/// for them (`features`).
///
/// hyper prepares an upgrade for exactly these requests, which is what is
/// looked at first: nearly no request has one.
pub(crate) fn wants_takeover<B>(req: &Request<B>, features: impl FnOnce() -> u8) -> bool {
  if req
    .extensions()
    .get::<hyper::upgrade::OnUpgrade>()
    .is_none()
  {
    return false;
  }
  let features = features();
  if req.method() == hyper::Method::CONNECT {
    return features & FEATURE_CONNECT != 0;
  }
  // Like node:http's parser: `Connection: upgrade` with an Upgrade header
  features & FEATURE_UPGRADE != 0
    && req.version() == hyper::Version::HTTP_11
    && req.headers().contains_key(hyper::header::UPGRADE)
    && req
      .headers()
      .get_all(hyper::header::CONNECTION)
      .iter()
      .any(|value| {
        value
          .as_bytes()
          .split(|byte| *byte == b',')
          .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
      })
}

/// A connection hyper handed over for an 'upgrade' or 'connect' request
struct RawPending {
  io: Box<dyn ConnectionIo>,
  /// What hyper had read past the request head
  head: Bytes,
  addr: Option<SocketAddr>,
  shard: usize,
  /// The server waits for the connection to end, like for any other
  active: ActiveConnection,
}

/// What a raw connection receives goes to JS on a shard's body stream,
/// under the connection's id
struct ShardSink {
  context: Arc<ServerContext>,
  shard: usize,
  /// The server waits for the connection, until its client ended
  active: std::sync::Mutex<Option<ActiveConnection>>,
}

impl raw::RawSink for ShardSink {
  async fn data(&self, id: u64, data: Bytes) {
    let mut event = BytesMut::with_capacity(12 + data.len());
    serialize_request_body_into(&mut event, id, &data);
    let _ = self.context.shards[self.shard]
      .bodies_writer
      .write_bytes(event.freeze())
      .await;
  }

  async fn end(&self, id: u64) {
    let mut event = BytesMut::with_capacity(12);
    serialize_request_body_into(&mut event, id, &[]);
    let _ = self.context.shards[self.shard]
      .bodies_writer
      .write_bytes(event.freeze())
      .await;
    self.active.lock().unwrap().take();
  }

  async fn drained(&self, id: u64) {
    notify_js(&self.context, self.shard, id, RAW_DRAINED).await;
  }

  async fn closed(&self, id: u64) {
    notify_js(&self.context, self.shard, id, RAW_CLOSED).await;
  }
}

/// Whether a request asks for `100 Continue` before it sends its body
pub(crate) fn expects_continue<B>(req: &Request<B>) -> bool {
  req.version() == hyper::Version::HTTP_11
    && req
      .headers()
      .get(hyper::header::EXPECT)
      .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"100-continue"))
}

/// Pending response state - waiting for headers, then streaming body
pub struct PendingResponse {
  /// Interim responses and the like, which the hyper task takes before the
  /// response (None: nothing, as for nearly every request)
  control: Option<Box<Control>>,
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
  body_tx: Option<UnboundedSender<BodyItem>>,
  /// Body chunk receiver - held until the head is sent to the hyper task
  body_rx: Option<UnboundedReceiver<BodyItem>>,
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
  type Output = Option<Awaited>;

  fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
    if let Some(mut pending) = self.context.pending_responses.get_mut(&self.request_id) {
      // What JS asked before the response comes first
      if let Some(control) = pending.control.take() {
        return Poll::Ready(Some(Awaited::Control(control)));
      }
      if let Some(msg) = pending.response.take() {
        return Poll::Ready(Some(Awaited::Response(msg)));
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
  /// Something on the bodies stream is waited for by JS (notify_js): the
  /// read that carries it does not wait for more to fill its batch
  pub bodies_urgent: AtomicBool,
}

pub struct ServerContext {
  pub shutdown_flag: AtomicBool,

  /// Open client connections, and the signal close() waits on for the last
  /// one to end
  pub active_connections: AtomicUsize,
  pub connections_idle: tokio::sync::Notify,
  /// Set by close(): connections opened from now on close when idle
  pub closing: AtomicBool,
  /// Tells open connections to close: CLOSE_IDLE (finish in-flight
  /// requests) or CLOSE_ALL (drop them)
  pub connection_shutdown: watch::Sender<u8>,
  /// closeAllConnections() was called after close(), whose own signal
  /// (CLOSE_IDLE) may still be on its way and must not undo it
  pub close_all_pending: AtomicBool,
  /// How many times closeAllConnections() was called. Each call drops the
  /// connections open then, also when a close() right after it replaces
  /// its signal before they looked.
  pub dropped: std::sync::atomic::AtomicU32,
  /// Requests whose response JS had not finished when close() was called
  /// (None: every request in flight counts)
  pub close_busy: std::sync::Mutex<Option<std::collections::HashSet<RequestId>>>,
  /// close_idle() was called: close() leaves the closing of the idle
  /// connections to it
  pub close_begun: AtomicBool,
  /// http.Server maxRequestsPerSocket (0: unlimited)
  pub max_requests_per_socket: std::sync::atomic::AtomicU32,
  /// What the server's listeners ask of its connections (FEATURE_*)
  pub features: std::sync::atomic::AtomicU8,
  /// node:http2 servers: HTTP/2 connections are sessions JS controls
  pub http2_sessions: bool,
  sessions: DashMap<RequestId, SessionHandle, AhashRandomState>,
  /// Connections taken from hyper, which JS writes to (and reads from):
  /// after a timeout, and for 'upgrade' and 'connect'
  raw_connections: DashMap<RequestId, raw::RawHandle, AhashRandomState>,
  /// The request bodies JS asked not to read for now (pause_body), and
  /// who reads them again when JS asks for that
  paused_bodies: DashMap<RequestId, Option<std::task::Waker>, AhashRandomState>,
  /// How many there are: all a body looks at before each of its reads
  paused_count: std::sync::atomic::AtomicU32,
  /// The connections of 'upgrade' and 'connect' requests, until JS takes
  /// them (raw_take)
  raw_pending: DashMap<RequestId, RawPending, AhashRandomState>,
  /// Time base of the connections' request timestamps
  epoch: Instant,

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
  /// Client address of each request, for JS to look up lazily. An entry
  /// lives until the next request on its connection or the connection's
  /// end, so it outlasts the response.
  pub peers: DashMap<RequestId, SocketAddr, AhashRandomState>,

  // Configuration
  /// Handler response timeout (ZERO = disabled)
  pub request_timeout: Duration,
  /// Request body size limit in bytes (0 = unlimited)
  pub max_body_bytes: u64,
  /// The most bytes of an HTTP/1 request head (see REQUEST_READ_MAX)
  pub max_header_size: usize,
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
          bodies_urgent: AtomicBool::new(false),
        }
      })
      .collect();

    Arc::new(Self {
      shutdown_flag: AtomicBool::new(false),
      active_connections: AtomicUsize::new(0),
      connections_idle: tokio::sync::Notify::new(),
      closing: AtomicBool::new(false),
      connection_shutdown: watch::channel(0).0,
      close_all_pending: AtomicBool::new(false),
      dropped: std::sync::atomic::AtomicU32::new(0),
      max_requests_per_socket: std::sync::atomic::AtomicU32::new(0),
      features: std::sync::atomic::AtomicU8::new(0),
      raw_connections: DashMap::with_hasher(AhashRandomState::new()),
      paused_bodies: DashMap::with_hasher(AhashRandomState::new()),
      paused_count: std::sync::atomic::AtomicU32::new(0),
      raw_pending: DashMap::with_hasher(AhashRandomState::new()),
      http2_sessions: options.http2_sessions.unwrap_or(false),
      sessions: DashMap::with_hasher(AhashRandomState::new()),
      epoch: Instant::now(),
      close_busy: std::sync::Mutex::new(None),
      close_begun: AtomicBool::new(false),

      shards,
      next_shard: AtomicU64::new(0),
      request_headers_batch_min_bytes: options.request_headers_batch_min_bytes as usize,
      request_headers_batch_max_wait_us: options.request_headers_batch_max_wait_us as u64,
      request_bodies_batch_min_bytes: options.request_bodies_batch_min_bytes as usize,
      request_bodies_batch_max_wait_us: options.request_bodies_batch_max_wait_us as u64,

      pending_responses: DashMap::with_hasher(AhashRandomState::new()),
      peers: DashMap::with_hasher(AhashRandomState::new()),
      next_request_id: AtomicU64::new(1),
      request_timeout: Duration::from_millis(options.request_timeout_ms as u64),
      max_body_bytes: options.max_body_bytes.max(0.0) as u64,
      max_header_size: (options.max_header_size as usize).max(8192),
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
///
/// `session` is the HTTP/2 session of the request on servers that expose
/// node:http2's API: its id follows the flags, and the head carries the
/// :method, :path, :scheme and :authority pseudo-headers like node:http2.
fn serialize_request_header_into<B>(
  buf: &mut BytesMut,
  request_id: u64,
  has_body: bool,
  req: &Request<B>,
  session: Option<u64>,
  special: u8,
) -> usize {
  buf.reserve(96 + req.headers().len() * 48);
  // What is left out of the head: the format has 16 bits for a length
  let mut cut = 0;

  // Request ID (no magic or count needed)
  buf.put_u64_le(request_id);

  // Flags byte: bit 0 = request has a body (bodyless requests get no bodies
  // stream traffic at all - JS emits 'end' itself right after the handler);
  // bit 1 = HTTP/2; bit 2 = HTTP/1.0; both = HTTP/3, which JS treats as
  // HTTP/2 but for its name; bit 3 = an HTTP/2 session id follows;
  // bits 4 and up = `special` (SPECIAL_*), zero for nearly every request
  let is_h3 = req.version() == hyper::Version::HTTP_3;
  let is_h2 = req.version() == hyper::Version::HTTP_2;
  let is_http10 = req.version() == hyper::Version::HTTP_10;
  let session = session.filter(|_| is_h2);
  buf.put_u8(
    u8::from(has_body)
      | (u8::from(is_h2 || is_h3) << 1)
      | (u8::from(is_http10 || is_h3) << 2)
      | (u8::from(session.is_some()) << 3)
      | special,
  );
  if let Some(session) = session {
    buf.put_u64_le(session);
  }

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
      cut += url.len() - url_len;
      buf.put_u16_le(url_len as u16);
      buf.put_slice(&url[..url_len]);
    }
    None => {
      let url = req.uri().to_string();
      let url = url.as_bytes();
      let url_len = url.len().min(65535);
      cut += url.len() - url_len;
      buf.put_u16_le(url_len as u16);
      buf.put_slice(&url[..url_len]);
    }
  }

  // Header count is patched in after writing entries. Values go as the
  // bytes they are: JS decodes them (UTF-8, or latin1 for node:http compat)
  let count_pos = buf.len();
  buf.put_u16_le(0);
  let mut header_count: u16 = 0;

  if session.is_some() {
    let uri = req.uri();
    let path = uri.path_and_query().map_or("/", |pq| pq.as_str());
    let scheme = uri.scheme_str().unwrap_or("http");
    let authority = uri.authority().map_or("", |a| a.as_str());
    for (name, value) in [
      (":method", req.method().as_str()),
      (":path", path),
      (":scheme", scheme),
      (":authority", authority),
    ] {
      buf.put_u8(name.len() as u8);
      buf.put_slice(name.as_bytes());
      let value = &value.as_bytes()[..value.len().min(65535)];
      buf.put_u16_le(value.len() as u16);
      buf.put_slice(value);
      header_count += 1;
    }
  }

  for (name, value) in req.headers() {
    if header_count == u16::MAX {
      break;
    }
    let name_bytes = name.as_str().as_bytes();
    let name_len = name_bytes.len().min(255);
    buf.put_u8(name_len as u8);
    buf.put_slice(&name_bytes[..name_len]);

    let value_bytes = value.as_bytes();
    let value_len = value_bytes.len().min(65535);
    cut += (name_bytes.len() - name_len) + (value_bytes.len() - value_len);
    buf.put_u16_le(value_len as u16);
    buf.put_slice(&value_bytes[..value_len]);
    header_count += 1;
  }

  // HTTP/2 and HTTP/3 carry the host in the :authority pseudo-header: give
  // HTTP/1 style code its Host header (node:http2 style heads have
  // :authority)
  if (is_h2 || is_h3)
    && session.is_none()
    && header_count < u16::MAX
    && !req.headers().contains_key(hyper::header::HOST)
  {
    if let Some(authority) = req.uri().authority() {
      let authority = authority.as_str().as_bytes();
      let len = authority.len().min(65535);
      buf.put_u8(4);
      buf.put_slice(b"host");
      buf.put_u16_le(len as u16);
      buf.put_slice(&authority[..len]);
      header_count += 1;
    }
  }

  buf[count_pos..count_pos + 2].copy_from_slice(&header_count.to_le_bytes());
  cut
}

/// Serialize one request-body event (len == 0 signals end) into scratch
fn serialize_request_body_into(buf: &mut BytesMut, request_id: u64, data: &[u8]) {
  buf.reserve(12 + data.len());
  buf.put_u64_le(request_id);
  buf.put_u32_le(data.len() as u32);
  buf.put_slice(data);
}

/// A chunk of a request body of this size or more reaches JS as the memory
/// hyper read it into, wrapped in a Buffer of its own; a smaller one is
/// copied into the batch, which costs less than a Buffer does.
///
/// An upload read 64 KiB at a time was copied twice on its way, into the
/// batch and from there into the Buffer JS gets, each time to memory as
/// large as every body of the batch together: far more than the CPU caches
/// hold, so at the speed of main memory.
pub(crate) const REQUEST_APART_MIN: usize = 8 * 1024;

/// Some of the body of request `id`, not empty, to JS on a shard's bodies
/// stream: copied into the stream, or beside it as it is (see
/// REQUEST_APART_MIN)
async fn send_request_data(
  context: &ServerContext,
  shard: usize,
  scratch: &std::sync::Mutex<BytesMut>,
  request_id: RequestId,
  data: &Bytes,
) {
  let writer = &context.shards[shard].bodies_writer;
  if data.len() >= REQUEST_APART_MIN {
    let event = {
      let mut scratch = scratch.lock().unwrap();
      scratch.reserve(12);
      scratch.put_u64_le(request_id);
      scratch.put_u32_le(REQUEST_CHUNK_APART);
      scratch.split().freeze()
    };
    let _ = writer.write_apart(event, data.clone()).await;
  } else {
    let event = {
      let mut scratch = scratch.lock().unwrap();
      serialize_request_body_into(&mut scratch, request_id, data);
      scratch.split().freeze()
    };
    let _ = writer.write_bytes(event).await;
  }
}

/// Error of a request handler, or of a response body, that drops its
/// connection: JS destroyed the response (like destroying the socket on
/// node:http)
#[derive(Debug)]
struct ConnectionReset;

/// Response bodies: a ConnectionReset error makes hyper drop the connection
type ResponseBody = BoxBody<Bytes, ConnectionReset>;

/// Boxes a body that cannot fail as a ResponseBody
fn response_body<B>(body: B) -> ResponseBody
where
  B: HttpBody<Data = Bytes, Error = std::convert::Infallible> + Send + Sync + 'static,
{
  BodyExt::boxed(body.map_err(|never| match never {}))
}

/// Chunks that add up to more than this are not joined into one body
pub(crate) const JOINED_MAX: usize = 64 * 1024;

/// A whole body in several chunks, sent one by one, with its length
struct PartsBody {
  parts: std::vec::IntoIter<Bytes>,
  left: u64,
}

impl PartsBody {
  fn new(parts: Vec<Bytes>) -> Self {
    let left = parts.iter().map(|part| part.len() as u64).sum();
    PartsBody {
      parts: parts.into_iter(),
      left,
    }
  }
}

impl HttpBody for PartsBody {
  type Data = Bytes;
  type Error = std::convert::Infallible;

  fn poll_frame(
    self: Pin<&mut Self>,
    _cx: &mut std::task::Context<'_>,
  ) -> Poll<Option<std::result::Result<Frame<Bytes>, Self::Error>>> {
    let this = self.get_mut();
    Poll::Ready(this.parts.next().map(|part| {
      this.left -= part.len() as u64;
      Ok(Frame::data(part))
    }))
  }

  fn is_end_stream(&self) -> bool {
    self.parts.len() == 0
  }

  fn size_hint(&self) -> hyper::body::SizeHint {
    hyper::body::SizeHint::with_exact(self.left)
  }
}

/// Response-body length that resets the connection mid-body (JS destroyed
/// a response whose head was already sent)
const RESPONSE_RESET: u32 = u32::MAX;
/// Response-body length announcing trailers: a u32 length and a header
/// block (header count, then entries) follow
const RESPONSE_TRAILERS: u32 = u32::MAX - 1;
/// Response-body length of a chunk that is not in the batch: it is the
/// next of the Buffers that came with it, which Rust sends as they are
/// (large chunks, by reference instead of two copies)
pub(crate) const RESPONSE_CHUNK_APART: u32 = u32::MAX - 2;
/// Response-body length that asks to be told (RESPONSE_DRAINED) once the
/// chunks before it were taken to be sent: res.write() returned false and
/// JS waits for it before it emits 'drain'
pub(crate) const RESPONSE_WANT_DRAIN: u32 = u32::MAX - 3;

/// What a streamed response body is made of
pub(crate) enum BodyItem {
  Frame(Frame<Bytes>),
  /// JS destroyed the response: hyper drops the connection
  Reset,
  /// RESPONSE_WANT_DRAIN: JS is told when hyper comes to it, which it
  /// does when it has room for more of the body
  Mark,
}

/// The next frame of a streamed body. `drained` is called for each mark
/// on the way to it.
pub(crate) fn poll_body_item(
  items: &mut UnboundedReceiver<BodyItem>,
  cx: &mut std::task::Context<'_>,
  mut drained: impl FnMut(),
) -> Poll<Option<std::result::Result<Frame<Bytes>, ConnectionReset>>> {
  loop {
    return Poll::Ready(match std::task::ready!(items.poll_recv(cx)) {
      Some(BodyItem::Frame(frame)) => Some(Ok(frame)),
      Some(BodyItem::Reset) => Some(Err(ConnectionReset)),
      Some(BodyItem::Mark) => {
        drained();
        continue;
      }
      None => None,
    });
  }
}

/// How a batch of body chunks ends a response body
#[derive(Default, Clone, Copy, PartialEq)]
enum BodyEnd {
  #[default]
  Open,
  End,
  Reset,
}

/// Body chunks of one request in one native call
#[derive(Default)]
struct BodyChunks {
  chunks: Vec<Bytes>,
  end: BodyEnd,
  /// res.addTrailers(), sent after the last chunk
  trailers: Option<HeaderMap>,
  /// RESPONSE_WANT_DRAIN came with them
  want_drain: bool,
}

impl BodyChunks {
  fn push(&mut self, len: u32, data: Bytes) {
    match len {
      // A reset is final: the end marker that follows it does not undo it
      0 if self.end != BodyEnd::Reset => self.end = BodyEnd::End,
      0 => {}
      RESPONSE_RESET => self.end = BodyEnd::Reset,
      RESPONSE_WANT_DRAIN => self.want_drain = true,
      RESPONSE_TRAILERS => {
        if let Ok((headers, _)) = read_headers(&data, 0) {
          self.trailers = Some(headers.into_iter().collect());
        }
      }
      _ => self.chunks.push(data),
    }
  }

  /// Sends the chunks (and trailers) to a streamed body; a reset makes
  /// hyper drop the connection
  fn send(self, tx: &UnboundedSender<BodyItem>) {
    // Sends fail only once hyper dropped the body (client gone)
    for data in self.chunks {
      let _ = tx.send(BodyItem::Frame(Frame::data(data)));
    }
    // After all the chunks of the call, whichever it came after: JS counts
    // as sent what it wrote before it asked. A body that ends is not
    // waited for.
    if self.want_drain && self.end == BodyEnd::Open {
      let _ = tx.send(BodyItem::Mark);
    }
    if let Some(trailers) = self.trailers {
      let _ = tx.send(BodyItem::Frame(Frame::trailers(trailers)));
    }
    if self.end == BodyEnd::Reset {
      let _ = tx.send(BodyItem::Reset);
    }
  }
}

impl std::fmt::Display for ConnectionReset {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("response destroyed before its head was sent")
  }
}

impl std::error::Error for ConnectionReset {}

/// connection_shutdown values
const CLOSE_IDLE: u8 = 1;
const CLOSE_ALL: u8 = 2;

/// A client connection, plain TCP or TLS
trait ConnectionIo: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> ConnectionIo for T {}

/// How many connections wait in a listening socket's queue for the server
/// to accept them: node:http's number (libuv's default). Rust's is 128, and
/// a server that is busy for a moment (a handler that computes, a garbage
/// collection) while a few hundred clients connect has the system drop the
/// ones past it: each tries again a second later.
const LISTEN_BACKLOG: i32 = 511;

/// Whether the system spreads new connections over the sockets that
/// listen on one port with SO_REUSEPORT. Linux does (3.9). macOS takes the
/// option and gives every connection to one of the sockets, and Windows
/// has no such option: `reusePort` is refused there, as node:net does.
const REUSE_PORT: bool = cfg!(target_os = "linux");

/// std's TcpListener::bind(), with a queue of LISTEN_BACKLOG. With
/// `reuse_port` the port is shared with the other sockets that were bound
/// to it the same way (SO_REUSEPORT), in this process or another of the
/// same user: the system gives each new connection to one of them.
fn bind_tcp(
  addr: impl std::net::ToSocketAddrs,
  reuse_port: bool,
) -> std::io::Result<std::net::TcpListener> {
  use socket2::{Domain, Protocol, Socket, Type};

  let bind = |addr: SocketAddr| -> std::io::Result<std::net::TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    // As std does: a port whose last connections are still closing can
    // be bound again. Not on Windows, where the option lets two servers
    // share a port.
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    #[cfg(target_os = "linux")]
    if reuse_port {
      socket.set_reuse_port(true)?;
    }
    // (bind_tcp_and_udp refuses it elsewhere)
    #[cfg(not(target_os = "linux"))]
    let _ = reuse_port;
    socket.bind(&addr.into())?;
    socket.listen(LISTEN_BACKLOG)?;
    Ok(socket.into())
  };
  // Every address the name stands for, until one binds
  let mut last = None;
  for addr in addr.to_socket_addrs()? {
    match bind(addr) {
      Ok(listener) => return Ok(listener),
      Err(e) => last = Some(e),
    }
  }
  Err(last.unwrap_or_else(|| {
    std::io::Error::new(
      std::io::ErrorKind::InvalidInput,
      "could not resolve to any addresses",
    )
  }))
}

/// std's UnixListener::bind(), with a queue of LISTEN_BACKLOG
#[cfg(unix)]
pub(crate) fn bind_unix(path: &str) -> std::io::Result<std::os::unix::net::UnixListener> {
  let listener = std::os::unix::net::UnixListener::bind(path)?;
  // A socket that listens already takes a new length for its queue
  socket2::SockRef::from(&listener).listen(LISTEN_BACKLOG)?;
  Ok(listener)
}

/// The TCP listener of `host:port` and, for HTTP/3, the UDP socket of the
/// same port number. `bind_udp` is UdpSocket::bind (a test has it fail).
/// `reuse_port`: see bind_tcp.
fn bind_tcp_and_udp(
  host: &str,
  port: u16,
  http3: bool,
  reuse_port: bool,
  bind_udp: impl Fn(SocketAddr) -> std::io::Result<std::net::UdpSocket>,
) -> Result<(std::net::TcpListener, Option<std::net::UdpSocket>)> {
  use std::io::ErrorKind::{AddrInUse, PermissionDenied};

  if reuse_port && !REUSE_PORT {
    return Err(Error::from_reason(
      "reusePort is not supported on this platform: only Linux spreads the connections of a shared port",
    ));
  }
  // The UDP port would be shared as well, and the system picks the socket
  // of a datagram by the address it comes from: a QUIC connection whose
  // client changes address would go on at a server that never saw it
  if reuse_port && http3 {
    return Err(Error::from_reason(
      "reusePort is not available with http3: a QUIC connection belongs to one server",
    ));
  }

  let udp_error =
    |e: std::io::Error| Error::from_reason(format!("Failed to bind the UDP port for HTTP/3: {e}"));
  let tcp_error = |e: std::io::Error| Error::from_reason(format!("Failed to bind: {}", e));
  let mut attempts = 0;
  // Port 0, and the twin of the port the system picked could not be had:
  // taken (AddrInUse), or in a range of ports Windows keeps to itself
  // (WSAEACCES, PermissionDenied). Another one is picked, up to 16 times.
  let mut again = |e: &std::io::Error| {
    attempts += 1;
    port == 0 && attempts <= 16 && matches!(e.kind(), AddrInUse | PermissionDenied)
  };

  let listener = bind_tcp((host, port), reuse_port).map_err(tcp_error)?;
  if !http3 {
    return Ok((listener, None));
  }
  let local_addr = listener
    .local_addr()
    .map_err(|e| Error::from_reason(format!("Failed to get local address: {}", e)))?;
  match bind_udp(local_addr) {
    Ok(socket) => return Ok((listener, Some(socket))),
    Err(e) if again(&e) => {}
    Err(e) => return Err(udp_error(e)),
  }
  drop(listener);
  // From here the UDP socket picks: the TCP ports the system hands out
  // can all be in one range that is closed to UDP, and it knows which
  // UDP ports it allows
  loop {
    let socket = bind_udp(SocketAddr::new(local_addr.ip(), 0)).map_err(udp_error)?;
    let addr = socket.local_addr().map_err(udp_error)?;
    match bind_tcp(addr, reuse_port) {
      Ok(listener) => return Ok((listener, Some(socket))),
      Err(e) if again(&e) => {}
      Err(e) => return Err(tcp_error(e)),
    }
  }
}

/// The listening socket of a server
enum Listener {
  Tcp(TcpListener),
  #[cfg(unix)]
  Unix(tokio::net::UnixListener),
}

/// An accepted connection, before TLS
pub(crate) enum Accepted {
  Tcp(tokio::net::TcpStream),
  #[cfg(unix)]
  Unix(tokio::net::UnixStream),
}

impl Accepted {
  /// The connection as hyper or TLS gets it. One the server ends can be
  /// closed in two steps (linger.rs).
  fn lingering(self, tls: bool, peer: &Arc<ConnectionPeer>) -> Box<dyn ConnectionIo> {
    use linger::Lingering;
    match self {
      Accepted::Tcp(stream) => Box::new(Lingering::new(
        flat_write::FlatWrite(stream),
        tls,
        peer.clone(),
      )),
      #[cfg(unix)]
      Accepted::Unix(stream) => Box::new(Lingering::new(
        flat_write::FlatWrite(stream),
        tls,
        peer.clone(),
      )),
    }
  }

  /// Whether a plain TCP client starts with the HTTP/2 connection preface
  /// (h2c with prior knowledge); waits for its first bytes
  pub(crate) async fn starts_http2(&self) -> bool {
    let Accepted::Tcp(stream) = self else {
      return false;
    };
    let mut preface = [0u8; 3];
    for _ in 0..100 {
      match stream.peek(&mut preface).await {
        Ok(n) if n >= 3 => return &preface == b"PRI",
        Ok(n) if n > 0 && b"PRI".starts_with(&preface[..n]) => {
          tokio::time::sleep(Duration::from_millis(1)).await
        }
        _ => return false,
      }
    }
    false
  }
}

impl Listener {
  /// Accepts a connection, with its client address (TCP only)
  fn poll_accept(
    &self,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<std::io::Result<(Accepted, Option<SocketAddr>)>> {
    match self {
      Listener::Tcp(listener) => listener.poll_accept(cx).map_ok(|(stream, addr)| {
        // Like node:http (noDelay) and the local transport. hyper writes
        // a response in as few calls as it takes, and what is left of
        // one, the last bytes of a chunk that the handler waits to hear
        // about ('drain'), must not wait for the client's delayed ACK.
        let _ = stream.set_nodelay(true);
        (Accepted::Tcp(stream), Some(addr))
      }),
      #[cfg(unix)]
      Listener::Unix(listener) => listener
        .poll_accept(cx)
        .map_ok(|(stream, _)| (Accepted::Unix(stream), None)),
    }
  }
}

/// How long a connection may owe the server what it has to send next when
/// that is no HTTP/1 request head: the rest of its TLS handshake, the
/// first bytes that say what it speaks, a request on an HTTP/2 connection
/// without one. It is the headers timeout, or without one the timeout of
/// an idle HTTP/1 connection. Zero: no bound.
pub(crate) fn patience(headers_timeout: Duration, keep_alive: Duration) -> Duration {
  if headers_timeout.is_zero() {
    keep_alive
  } else {
    headers_timeout
  }
}

/// The most a client has to answer the ping of an HTTP/2 connection
pub(crate) const HTTP2_PING_TIMEOUT: Duration = Duration::from_secs(20);

/// Whether an HTTP/2 connection is idle: looked at every `patience()`, it
/// is when it has no response under way, had none at the last look, and
/// got no request since. So a connection is closed (GOAWAY, see
/// graceful_shutdown) once it did nothing for a whole timeout, and before
/// it did nothing for two, and what that costs is a timer per connection,
/// not a clock per request.
#[derive(Default)]
pub(crate) struct IdleCheck {
  /// The last request of the connection at the last look
  seen: Option<u64>,
  /// Whether a response was under way then
  busy: bool,
}

impl IdleCheck {
  /// A look: `busy` with a response under way, `last` the connection's
  /// last request
  pub(crate) fn idle(&mut self, busy: bool, last: Option<u64>) -> bool {
    let idle = !busy && !self.busy && last == self.seen;
    self.seen = last;
    self.busy = busy;
    idle
  }
}

/// What an accept loop does about the errors of accept(): none of them
/// ends it, only close() does (it takes the listener). A server that
/// stopped accepting for one of them would be down until its process is
/// started again, for what any client can bring about (connections enough
/// to use up the file descriptors).
#[derive(Default)]
pub(crate) struct AcceptErrors {
  /// The wait after the last error, zero after a connection
  delay: Duration,
}

impl AcceptErrors {
  const FIRST_DELAY: Duration = Duration::from_millis(1);
  const LONGEST_DELAY: Duration = Duration::from_millis(100);

  /// A connection was accepted
  #[inline]
  pub(crate) fn accepted(&mut self) {
    self.delay = Duration::ZERO;
  }

  /// How long to wait before the next accept() after `error`, if at all.
  ///
  /// An error of the connection that was first in the queue (the client
  /// left it before it was accepted, the network did) took that connection
  /// out of it: the next one is accepted right away. Any other error says
  /// the process, or the system, cannot take a connection now (EMFILE,
  /// ENFILE, ENOBUFS, ENOMEM): the listener stays ready, so the next
  /// accept() waits, a millisecond at first and longer every time, for
  /// what holds descriptors or memory to let go of them.
  pub(crate) fn after(&mut self, error: &std::io::Error) -> Option<Duration> {
    use std::io::ErrorKind::*;
    match error.kind() {
      ConnectionAborted | ConnectionReset | ConnectionRefused | Interrupted | TimedOut
      | NetworkDown | NetworkUnreachable | HostUnreachable => None,
      _ => {
        self.delay = (self.delay * 2).clamp(Self::FIRST_DELAY, Self::LONGEST_DELAY);
        Some(self.delay)
      }
    }
  }
}

/// A listening socket where both its accept loop and close() reach it: the
/// loop polls it there, and close() takes it on the JS thread, so that the
/// port is free when close() returns (see HttpServer::stop_accepting).
/// Every listen() has its own: the loop of an earlier one never sees the
/// socket of the next.
type ListenerSlot = Arc<std::sync::Mutex<Option<Listener>>>;

/// A listening socket bound on the JS thread
enum StdListener {
  Tcp(std::net::TcpListener),
  #[cfg(unix)]
  Unix(std::os::unix::net::UnixListener),
}

/// Counts a connection in ServerContext::active_connections while alive
struct ActiveConnection(Arc<ServerContext>);

impl ActiveConnection {
  fn new(context: &Arc<ServerContext>) -> Self {
    context.active_connections.fetch_add(1, Ordering::SeqCst);
    ActiveConnection(context.clone())
  }
}

impl Drop for ActiveConnection {
  fn drop(&mut self) {
    if self.0.active_connections.fetch_sub(1, Ordering::SeqCst) == 1 {
      self.0.connections_idle.notify_waiters();
    }
  }
}

/// Waits until no client connection is open
async fn wait_for_connections(context: &ServerContext) {
  loop {
    let idle = context.connections_idle.notified();
    tokio::pin!(idle);
    idle.as_mut().enable();
    if context.active_connections.load(Ordering::SeqCst) == 0 {
      return;
    }
    idle.await;
  }
}

/// Body-stream length that marks an aborted request: the client went away
/// (or the server gave up on it) before its response was handed to hyper
const REQUEST_ABORTED: u32 = u32::MAX;

/// The client connection of a request: its address, and the last request
/// whose address is registered in `ServerContext::peers`
struct ConnectionPeer {
  /// None on unix sockets
  addr: Option<SocketAddr>,
  last_request: std::sync::Mutex<Option<RequestId>>,
  /// Requests received on the connection, for maxRequestsPerSocket
  requests: std::sync::atomic::AtomicU32,
  /// Requests whose response is not done yet: close() only closes
  /// connections without any, like http.Server.closeIdleConnections()
  in_flight: std::sync::atomic::AtomicU32,
  /// For the request timeouts: when the current request started arriving
  /// (milliseconds since ServerContext::epoch, 0: none), whether its head
  /// reached the handler, and its id
  started_ms: AtomicU64,
  head_received: AtomicBool,
  receiving_request: AtomicU64,
  /// The connection had a response under way when close() was called, so
  /// it stays open and serves the requests that follow
  kept: AtomicBool,
  /// HTTP/2 session id of the connection (0: none)
  session: AtomicU64,
  /// session.close() was called: new streams are refused. Set where
  /// close() is called (SessionHandle), read by the tasks of the streams.
  session_closing: AtomicBool,
  /// What the connection's writer (Http1Io) has to do that it rarely
  /// does (RARE_*). Only the connection's task reads and writes it.
  rare: std::sync::atomic::AtomicU8,
  /// Interim responses to write ahead of the response (RARE_INTERIM)
  interim: std::sync::Mutex<Vec<u8>>,
  /// What hyper wrote that looks like its answer to what it refuses, kept
  /// from the client until the connection says whether it is
  /// (RARE_REFUSAL)
  refusal: std::sync::Mutex<Vec<u8>>,
  /// Who answers a request head over maxHeaderSize that hyper took, and
  /// whether there was one (HEAD_*)
  head_overflow: std::sync::atomic::AtomicU8,
  /// The connection ended: a body of it that JS paused is read, to find
  /// that out
  ended: AtomicBool,
}

impl linger::Client for Arc<ConnectionPeer> {
  fn sending(&self) -> bool {
    self.head_received.load(Ordering::Relaxed)
  }
}

/// Resolves when the body of a request may be read: at once, unless JS
/// paused it (pause_body). Then what the client sends of it stays with
/// the client, as on node:http when nobody reads a request, until JS reads
/// again or the connection ended, which only a read finds out.
///
/// One load for the bodies that are read as they come, which is all of
/// them when no handler is behind on its reading.
struct BodyWanted<'a> {
  context: &'a ServerContext,
  peer: &'a ConnectionPeer,
  request_id: RequestId,
}

impl std::future::Future for BodyWanted<'_> {
  type Output = ();

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<()> {
    if self.context.paused_count.load(Ordering::Relaxed) == 0 {
      return Poll::Ready(());
    }
    self.poll_paused(cx)
  }
}

impl BodyWanted<'_> {
  #[cold]
  #[inline(never)]
  fn poll_paused(&self, cx: &mut std::task::Context<'_>) -> Poll<()> {
    match self.context.paused_bodies.get_mut(&self.request_id) {
      Some(mut waker) => *waker = Some(cx.waker().clone()),
      None => return Poll::Ready(()),
    }
    // After the waker is where close() finds it
    if self.peer.ended.load(Ordering::SeqCst) {
      return Poll::Ready(());
    }
    Poll::Pending
  }
}

/// The next frame of a request body, once JS reads it (see BodyWanted)
async fn read_frame<B: HttpBody<Data = Bytes> + Unpin>(
  context: &ServerContext,
  peer: &ConnectionPeer,
  request_id: RequestId,
  body: &mut B,
) -> Option<std::result::Result<Frame<Bytes>, B::Error>> {
  BodyWanted {
    context,
    peer,
    request_id,
  }
  .await;
  body.frame().await
}

/// The server answers a head over maxHeaderSize itself, with a 431
const HEAD_ANSWERED: u8 = 0;
/// JS does ('clientError'): the connection can be taken back from hyper
const HEAD_TOLD: u8 = 1;
/// And there was one: the connection ended over it
const HEAD_OVERFLOWED: u8 = 2;

/// What hyper reads of an HTTP/1 connection at a time, at most: of a
/// request body too, which is why it is more than a request head may have
/// by default (maxHeaderSize; with a larger one, that). An upload read
/// 16 KiB at a time costs four reads and four chunks where one does.
///
/// This is also hyper's only limit on a request head, and a loose one: it
/// refuses a head that is not complete in a full buffer, so one of up to
/// twice this can pass. The handler holds heads to maxHeaderSize
/// (refuse_head); hyper's limit bounds what a connection can make the
/// server buffer before that.
const REQUEST_READ_MAX: usize = 128 * 1024;

/// The request with the handler is HTTP/1.0: its answer's status line is
/// to say HTTP/1.1
const RARE_HTTP10: u8 = 1;
/// Interim responses wait in `ConnectionPeer::interim`
const RARE_INTERIM: u8 = 2;
/// The service waits to hear that hyper has nothing left to write
const RARE_WANT_FLUSH: u8 = 4;
/// It has not: the writer was flushed since RARE_WANT_FLUSH
const RARE_FLUSHED: u8 = 8;
/// What hyper writes is dropped: the response it is given so that it hands
/// the connection over ('upgrade', 'connect'). JS writes the real one.
const RARE_SWALLOW: u8 = 16;
/// Bytes wait in `ConnectionPeer::refusal`
const RARE_REFUSAL: u8 = 32;
/// They were no refusal: the next flush writes them
const RARE_RELEASE: u8 = 64;
/// hyper gave the connection away ('upgrade', 'connect'): what is written
/// is JS's, and goes as it is
const RARE_RAW: u8 = 128;

impl ConnectionPeer {
  fn new(addr: Option<SocketAddr>) -> Arc<Self> {
    Arc::new(ConnectionPeer {
      rare: std::sync::atomic::AtomicU8::new(0),
      interim: std::sync::Mutex::new(Vec::new()),
      refusal: std::sync::Mutex::new(Vec::new()),
      head_overflow: std::sync::atomic::AtomicU8::new(HEAD_ANSWERED),
      ended: AtomicBool::new(false),
      addr,
      last_request: std::sync::Mutex::new(None),
      requests: std::sync::atomic::AtomicU32::new(0),
      in_flight: std::sync::atomic::AtomicU32::new(0),
      started_ms: AtomicU64::new(0),
      head_received: AtomicBool::new(false),
      receiving_request: AtomicU64::new(0),
      kept: AtomicBool::new(false),
      session: AtomicU64::new(0),
      session_closing: AtomicBool::new(false),
    })
  }

  fn rare(&self) -> u8 {
    self.rare.load(Ordering::Relaxed)
  }

  /// Not an atomic update: the connection's task alone changes `rare`
  fn set_rare(&self, flags: u8) {
    self.rare.store(self.rare() | flags, Ordering::Relaxed);
  }

  fn clear_rare(&self, flags: u8) {
    self.rare.store(self.rare() & !flags, Ordering::Relaxed);
  }

  /// Registers the address of a new request, retiring the previous one,
  /// which it returns
  fn track(&self, context: &ServerContext, request_id: RequestId) -> Option<RequestId> {
    let previous = self.last_request.lock().unwrap().replace(request_id);
    if let Some(previous) = previous {
      context.peers.remove(&previous);
    }
    if let Some(addr) = self.addr {
      context.peers.insert(request_id, addr);
    }
    previous
  }

  fn session(&self) -> Option<u64> {
    Some(self.session.load(Ordering::Relaxed)).filter(|id| *id != 0)
  }

  /// Bytes of a request arrived: the first ones start its clock
  fn receiving(&self, context: &ServerContext) {
    if self.started_ms.load(Ordering::Relaxed) == 0 && !self.head_received.load(Ordering::Relaxed) {
      let now = context.epoch.elapsed().as_millis() as u64 + 1;
      self.started_ms.store(now, Ordering::Relaxed);
    }
  }

  /// The handler got the request head
  fn head(&self, request_id: RequestId) {
    self.receiving_request.store(request_id, Ordering::Relaxed);
    self.head_received.store(true, Ordering::Relaxed);
  }

  /// Whether a request head is arriving: bytes of it came, and it did not
  /// reach the handler
  fn arriving(&self) -> bool {
    self.started_ms.load(Ordering::Relaxed) != 0 && !self.head_received.load(Ordering::Relaxed)
  }

  /// The whole request arrived: its clock stops
  fn received(&self) {
    self.started_ms.store(0, Ordering::Relaxed);
    self.head_received.store(false, Ordering::Relaxed);
    self.receiving_request.store(0, Ordering::Relaxed);
  }

  /// Like checkConnections() in node:http
  fn expired(&self, context: &ServerContext, timeouts: &ClientTimeouts) -> Option<Expired> {
    let started = self.started_ms.load(Ordering::Relaxed);
    if started == 0 {
      return None;
    }
    let elapsed = (context.epoch.elapsed().as_millis() as u64 + 1).saturating_sub(started);
    let head_received = self.head_received.load(Ordering::Relaxed);
    if !head_received
      && ((timeouts.headers > 0 && elapsed > timeouts.headers)
        || (timeouts.request > 0 && elapsed > timeouts.request))
    {
      return Some(Expired::Head);
    }
    if head_received && timeouts.request > 0 && elapsed > timeouts.request {
      return Some(Expired::Request(
        self.receiving_request.load(Ordering::Relaxed),
      ));
    }
    None
  }

  /// Whether close() leaves this connection open: like node:http's
  /// closeIdleConnections(), a connection is busy while its current
  /// response is not finished
  fn busy(&self, context: &ServerContext) -> bool {
    if self.in_flight.load(Ordering::SeqCst) == 0 {
      return false;
    }
    let last = *self.last_request.lock().unwrap();
    match (&*context.close_busy.lock().unwrap(), last) {
      (Some(busy), Some(last)) => busy.contains(&last),
      _ => true,
    }
  }

  /// Whether a request that arrives while the server closes is on a
  /// connection that http.Server.close() found without a response under
  /// way: node:http destroyed that connection, and here the request gets
  /// no answer. `previous`: the request before it on the connection.
  fn closed_for(&self, context: &ServerContext, previous: Option<RequestId>) -> bool {
    if self.kept.load(Ordering::Relaxed) {
      return false;
    }
    match &*context.close_busy.lock().unwrap() {
      // The response under way has ended since, and the connection goes on
      Some(busy) if previous.is_some_and(|previous| busy.contains(&previous)) => {
        self.kept.store(true, Ordering::Relaxed);
        false
      }
      Some(_) => true,
      // Not http.Server.close(): every request in flight is served
      None => false,
    }
  }

  /// The connection ended: retire its last request
  fn close(&self, context: &ServerContext) {
    if let Some(last) = self.last_request.lock().unwrap().take() {
      context.peers.remove(&last);
    }
    self.ended.store(true, Ordering::SeqCst);
    // Every reader of a paused body looks again
    if context.paused_count.load(Ordering::SeqCst) != 0 {
      let wakers: Vec<_> = context
        .paused_bodies
        .iter_mut()
        .filter_map(|mut waker| waker.take())
        .collect();
      for waker in wakers {
        waker.wake();
      }
    }
  }
}

/// Tells JS when a request ends without its response being handed to
/// hyper in full: the client disconnected (hyper drops the request future
/// or the response body), or the server answered on its own (413, 503).
/// Disarmed once the response body has produced its last frame.
struct AbortGuard {
  context: Arc<ServerContext>,
  peer: Arc<ConnectionPeer>,
  shard: usize,
  request_id: RequestId,
  armed: bool,
  /// Told when the response is done (forward_request_body waits on it)
  done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for AbortGuard {
  fn drop(&mut self) {
    if let Some(done) = self.done.take() {
      let _ = done.send(());
    }
    // The response is done (or abandoned)
    self.peer.in_flight.fetch_sub(1, Ordering::SeqCst);
    if !self.armed {
      return;
    }
    // Nothing will take a response for this request anymore
    self.context.pending_responses.remove(&self.request_id);
    let mut event = BytesMut::with_capacity(12);
    event.put_u64_le(self.request_id);
    event.put_u32_le(REQUEST_ABORTED);
    let context = self.context.clone();
    let shard = self.shard;
    let notify = async move {
      let _ = context.shards[shard]
        .bodies_writer
        .write_bytes(event.freeze())
        .await;
    };
    // On the runtime that drops the request, when there is one: at exit
    // it drops them all while napi's own handle to it is gone already,
    // and spawning through that one panics
    match tokio::runtime::Handle::try_current() {
      Ok(runtime) => drop(runtime.spawn(notify)),
      Err(_) => drop(napi::bindgen_prelude::spawn(notify)),
    }
  }
}

/// Response body that disarms its request's AbortGuard after the last frame
struct GuardedBody {
  inner: ResponseBody,
  guard: AbortGuard,
}

impl GuardedBody {
  fn new(inner: ResponseBody, mut guard: AbortGuard) -> Self {
    // hyper may never poll a body that is already complete
    if inner.is_end_stream() {
      guard.armed = false;
    }
    GuardedBody { inner, guard }
  }
}

impl HttpBody for GuardedBody {
  type Data = Bytes;
  type Error = ConnectionReset;

  fn poll_frame(
    mut self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<Option<std::result::Result<Frame<Bytes>, Self::Error>>> {
    let this = &mut *self;
    let result = Pin::new(&mut this.inner).poll_frame(cx);
    if let Poll::Ready(frame) = &result {
      if frame.is_none() || this.inner.is_end_stream() {
        this.guard.armed = false;
      }
    }
    result
  }

  fn is_end_stream(&self) -> bool {
    self.inner.is_end_stream()
  }

  fn size_hint(&self) -> hyper::body::SizeHint {
    self.inner.size_hint()
  }
}

// ============================================================================
// Response Buffer Parsing (JS → Rust)
// ============================================================================

/// Helper to read headers from buffer
fn read_headers(buffer: &[u8], offset: usize) -> Result<(Vec<(HeaderName, HeaderValue)>, usize)> {
  read_headers_from(buffer, None, offset)
}

/// A response's headers, in the order JS set them
pub(crate) type HeaderList = Vec<(HeaderName, HeaderValue)>;

/// How many header lists a thread keeps for its next responses, and how
/// long a list may be to be kept (a response with hundreds of headers does
/// not leave its list behind)
const HEADER_LISTS_KEPT: usize = 256;
const HEADER_LIST_KEPT_CAPACITY: usize = 64;

thread_local! {
  /// Header lists the LocalEventLoop connections are done with: every
  /// response needs one between its parsing and its connection, and they
  /// are all on one thread, so none has to be allocated in steady state
  static HEADER_LISTS: std::cell::RefCell<Vec<HeaderList>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn take_header_list(capacity: usize) -> HeaderList {
  let mut list = HEADER_LISTS
    .with(|lists| lists.borrow_mut().pop())
    .unwrap_or_default();
  list.reserve(capacity);
  list
}

/// Gives back the header list of a response that was sent (see
/// HEADER_LISTS); what it still holds is dropped
pub(crate) fn recycle_header_list(mut list: HeaderList) {
  list.clear();
  if list.capacity() == 0 || list.capacity() > HEADER_LIST_KEPT_CAPACITY {
    return;
  }
  HEADER_LISTS.with(|lists| {
    let mut lists = lists.borrow_mut();
    if lists.len() < HEADER_LISTS_KEPT {
      lists.push(list);
    }
  });
}

/// How many header pairs a thread remembers (a power of two), and how long
/// a pair may be, as JS wrote it: both lengths, the name and the value
const HEADER_PAIRS: usize = 256;
const HEADER_PAIR_MAX: usize = 99;

/// A response header that was parsed before: the bytes JS wrote for it,
/// and the name and value they made
struct HeaderPair {
  len: u8,
  bytes: [u8; HEADER_PAIR_MAX],
  name: HeaderName,
  value: HeaderValue,
}

/// The response headers the LocalEventLoop connections of a thread parsed
/// lately. Responses repeat their headers (content-type: text/plain, and
/// so on), and making a HeaderName and a HeaderValue of their bytes
/// (lowercase and token checks, the lookup among the standard names, the
/// check of every byte of the value) costs several times what finding
/// the bytes here does.
struct HeaderPairs {
  /// By `pair_hash`: one pair per slot, the last one stored there
  pairs: Vec<Option<Box<HeaderPair>>>,
  /// The hash of the last pair that was not found in each slot. A pair is
  /// stored the second time it comes: values that never repeat (an etag,
  /// a request id) cost a hash, not a copy.
  missed: Vec<u32>,
}

impl HeaderPairs {
  fn new() -> Self {
    HeaderPairs {
      pairs: (0..HEADER_PAIRS).map(|_| None).collect(),
      missed: vec![0; HEADER_PAIRS],
    }
  }

  /// The name and value `pair` made the last times, if it is remembered
  fn get(&self, pair: &[u8], hash: u32) -> Option<(HeaderName, HeaderValue)> {
    let known = self.pairs[pair_slot(hash)].as_ref()?;
    (known.len as usize == pair.len() && known.bytes[..pair.len()] == *pair)
      .then(|| (known.name.clone(), known.value.clone()))
  }

  /// `pair` was just parsed into `name` and the bytes `value`
  fn put(&mut self, pair: &[u8], hash: u32, name: &HeaderName, value: &[u8]) {
    let slot = pair_slot(hash);
    if self.missed[slot] != hash {
      self.missed[slot] = hash;
      return;
    }
    // Its own copy of the value: not a slice of the batch it came in
    let Ok(value) = HeaderValue::from_bytes(value) else {
      return;
    };
    let mut bytes = [0; HEADER_PAIR_MAX];
    bytes[..pair.len()].copy_from_slice(pair);
    self.pairs[slot] = Some(Box::new(HeaderPair {
      len: pair.len() as u8,
      bytes,
      name: name.clone(),
      value,
    }));
  }
}

fn pair_slot(hash: u32) -> usize {
  hash as usize >> (32 - HEADER_PAIRS.trailing_zeros())
}

/// Hashes a header pair by its length and its first and last 8 bytes:
/// pairs that only differ in between share a slot, and are told apart when
/// their bytes are compared
fn pair_hash(pair: &[u8]) -> u32 {
  let len = pair.len();
  let (first, last) = if len >= 8 {
    (
      u64::from_le_bytes(pair[..8].try_into().expect("8 bytes")),
      u64::from_le_bytes(pair[len - 8..].try_into().expect("8 bytes")),
    )
  } else {
    let mut padded = [0; 8];
    padded[..len].copy_from_slice(pair);
    (u64::from_le_bytes(padded), 0)
  };
  let mixed = (first ^ last.rotate_left(29) ^ len as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
  (mixed >> 32) as u32
}

thread_local! {
  static HEADER_PAIRS_KNOWN: std::cell::RefCell<HeaderPairs> = std::cell::RefCell::new(HeaderPairs::new());
}

/// read_headers for a buffer that `owner` holds, of the thread's own
/// connections: the values are slices of it, not copies (an allocation
/// less per header), or what the same bytes made before (see HeaderPairs)
fn read_headers_from(
  buffer: &[u8],
  owner: Option<&Bytes>,
  offset: usize,
) -> Result<(Vec<(HeaderName, HeaderValue)>, usize)> {
  match owner {
    Some(owner) => HEADER_PAIRS_KNOWN
      .with(|known| read_header_list(buffer, Some((owner, &mut *known.borrow_mut())), offset)),
    None => read_header_list(buffer, None, offset),
  }
}

fn read_header_list(
  buffer: &[u8],
  mut owner: Option<(&Bytes, &mut HeaderPairs)>,
  mut offset: usize,
) -> Result<(Vec<(HeaderName, HeaderValue)>, usize)> {
  let header_count = read_header_count(buffer, offset)?;
  offset += 2;

  // Parsed for the thread's own connections (`owner`): a list they gave
  // back, if there is one
  let mut headers = match owner {
    Some(_) => take_header_list(header_count),
    None => Vec::with_capacity(header_count),
  };
  for _ in 0..header_count {
    let start = offset;
    let (name, value, end) = read_header(buffer, offset)?;
    offset = end;

    let Some((owner, known)) = &mut owner else {
      if let (Ok(name), Ok(value)) = (HeaderName::from_bytes(name), HeaderValue::from_bytes(value))
      {
        headers.push((name, value));
      }
      continue;
    };
    if let Some(header) = known_or_parsed(known, owner, &buffer[start..offset], name, value) {
      headers.push(header);
    }
  }

  Ok((headers, offset))
}

/// The most headers of a response head, and of the trailers of a response:
/// MAX_RESPONSE_HEADERS of batched.js, which refuses more where they are
/// set. hyper's map of headers holds 24,576 names and panics over that; it
/// adds a few of its own.
pub(crate) const MAX_RESPONSE_HEADERS: usize = 16384;

/// The bytes a header takes before its name (the name's length) and before
/// its value (the value's length). A length is as wide as what it counts
/// can be long: hyper takes no name over 65,535 bytes, and a JS string is
/// shorter than 4 GiB. batched.js writes them (writeHeaderList), and never
/// a length cut to its field: what follows such a length would be read as
/// more headers, and as the responses of other requests.
const NAME_LEN_BYTES: usize = 2;
const VALUE_LEN_BYTES: usize = 4;

/// An error of a batch, made where it is found: out of the way of the
/// code that reads the batches that have none
#[cold]
#[inline(never)]
fn batch_error(reason: &'static str) -> Error {
  Error::from_reason(reason)
}

/// The count a list of headers starts with
#[inline(always)]
fn read_header_count(buffer: &[u8], offset: usize) -> Result<usize> {
  let Some([low, high, ..]) = buffer.get(offset..) else {
    return Err(batch_error("Unexpected end of buffer at header count"));
  };
  let count = u16::from_le_bytes([*low, *high]) as usize;
  if count > MAX_RESPONSE_HEADERS {
    return Err(batch_error("More headers than a response can have"));
  }
  Ok(count)
}

/// The name and the value of the header at `offset`, and where it ends.
/// None for one that is not all there (header_cut says where it ends).
///
/// Every response of every batch comes through here, once per header: a
/// length is compared with what is left of the buffer, which is all the
/// checking it takes, and nothing is made for the header that is cut.
#[inline(always)]
fn header_at(buffer: &[u8], offset: usize) -> Option<(&[u8], &[u8], usize)> {
  let [low, high, rest @ ..] = buffer.get(offset..)? else {
    return None;
  };
  let name_len = u16::from_le_bytes([*low, *high]) as usize;
  if rest.len() < name_len + VALUE_LEN_BYTES {
    return None;
  }
  let (name, rest) = rest.split_at(name_len);
  let (value_len, rest) = rest.split_at(VALUE_LEN_BYTES);
  let value_len =
    u32::from_le_bytes([value_len[0], value_len[1], value_len[2], value_len[3]]) as usize;
  let value = rest.get(..value_len)?;
  Some((
    name,
    value,
    offset + NAME_LEN_BYTES + name_len + VALUE_LEN_BYTES + value_len,
  ))
}

/// Why header_at() found no header at `offset`
#[cold]
#[inline(never)]
fn header_cut(buffer: &[u8], offset: usize) -> Error {
  let left = buffer.len().saturating_sub(offset);
  if left < NAME_LEN_BYTES {
    return Error::from_reason("Unexpected end of buffer at header name length");
  }
  let name_len = u16::from_le_bytes([buffer[offset], buffer[offset + 1]]) as usize;
  let left = left - NAME_LEN_BYTES;
  Error::from_reason(if left < name_len {
    "Unexpected end of buffer at header name"
  } else if left - name_len < VALUE_LEN_BYTES {
    "Unexpected end of buffer at header value length"
  } else {
    "Unexpected end of buffer at header value"
  })
}

/// The name and the value of the header at `offset`, and where it ends
#[inline(always)]
fn read_header(buffer: &[u8], offset: usize) -> Result<(&[u8], &[u8], usize)> {
  match header_at(buffer, offset) {
    Some(header) => Ok(header),
    None => Err(header_cut(buffer, offset)),
  }
}

/// The name and value of one header of a batch `owner` holds: what the
/// same bytes (`pair`: both lengths, the name and the value) made before,
/// or parsed now, the value a slice of `owner`. None for a name or a value
/// that is not valid.
fn known_or_parsed(
  known: &mut HeaderPairs,
  owner: &Bytes,
  pair: &[u8],
  name: &[u8],
  value: &[u8],
) -> Option<(HeaderName, HeaderValue)> {
  let hash = (pair.len() <= HEADER_PAIR_MAX).then(|| pair_hash(pair));
  if let Some(found) = hash.and_then(|hash| known.get(pair, hash)) {
    return Some(found);
  }
  let name = HeaderName::from_bytes(name).ok()?;
  let shared = HeaderValue::from_maybe_shared(owner.slice_ref(value)).ok()?;
  if let Some(hash) = hash {
    known.put(pair, hash, &name, value);
  }
  Some((name, shared))
}

/// Where the headers that start at `offset` end (their count, then each
/// name and value with its length), without making anything of them. An
/// error for a list that is not all there, or of more headers than a
/// response can have.
#[inline]
fn skip_headers(buffer: &[u8], mut offset: usize) -> Result<usize> {
  let count = read_header_count(buffer, offset)?;
  offset += 2;
  for _ in 0..count {
    match header_at(buffer, offset) {
      Some((_, _, end)) => offset = end,
      None => return Err(header_cut(buffer, offset)),
    }
  }
  Ok(offset)
}

/// Appends the headers `bytes` starts with (see Arrived::Whole) to `map`,
/// like read_headers_from reads them into a list: values are slices of
/// `bytes` or what the same bytes made before, and what is not a valid
/// name or value is left out.
///
/// A whole response keeps its headers as JS wrote them until its
/// connection sends it. A list of names and values made when the batch
/// arrives is three times their size, in memory of its own per response,
/// written then and read again once hundreds of other connections had
/// their turn; the bytes JS wrote lie one response after the other.
#[inline]
pub(crate) fn append_response_headers(bytes: &Bytes, map: &mut hyper::HeaderMap) {
  let buffer = bytes.as_ref();
  let Ok(count) = read_header_count(buffer, 0) else {
    return;
  };
  if count == 0 {
    return;
  }
  HEADER_PAIRS_KNOWN.with(|known| {
    let known = &mut *known.borrow_mut();
    let mut offset = 2;
    // for_each_response made sure that every length is within the buffer
    for _ in 0..count {
      let start = offset;
      let Some((name, value, end)) = header_at(buffer, offset) else {
        return;
      };
      offset = end;
      if let Some((name, value)) = known_or_parsed(known, bytes, &buffer[start..end], name, value) {
        // Never more than the map takes (see MAX_RESPONSE_HEADERS), and
        // no panic on the JS thread if it were
        let _ = map.try_append(name, value);
      }
    }
  });
}

// ============================================================================
// Split Buffer Response Parsing (JS → Rust)
// ============================================================================

/// Parse response headers from split buffer
/// Format: [request_id: u64, status: u16, header_count: u16, headers...]...
/// No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
fn parse_response_headers_buffer(buffer: &[u8]) -> Result<Vec<(u64, ResponseHead)>> {
  let mut offset = 0;
  let mut results = Vec::new();

  // Parse until buffer exhausted - no magic or count needed
  while offset < buffer.len() {
    let (request_id, status, after) = read_response_start(buffer, offset)?;
    let (headers, new_offset) = read_headers_from(buffer, None, after)?;
    offset = new_offset;

    results.push((request_id, (status, headers)));
  }

  Ok(results)
}

/// The request id and the status a response head starts with, and where
/// its headers start
#[inline(always)]
fn read_response_start(buffer: &[u8], offset: usize) -> Result<(u64, u16, usize)> {
  let Some(start) = buffer
    .get(offset..)
    .and_then(|rest| rest.first_chunk::<10>())
  else {
    return Err(batch_error(if buffer.len().saturating_sub(offset) < 8 {
      "Unexpected end at request_id"
    } else {
      "Unexpected end at status"
    }));
  };
  let request_id = u64::from_le_bytes([
    start[0], start[1], start[2], start[3], start[4], start[5], start[6], start[7],
  ]);
  let status = u16::from_le_bytes([start[8], start[9]]);
  Ok((request_id, status, offset + 10))
}

/// Set in the status of a response head the LocalEventLoop servers write:
/// the response is whole, its body follows the headers as [len: u32, data].
/// A status is at most 999, so the bit is free.
pub(crate) const RESPONSE_COMPLETE: u16 = 0x8000;

/// What for_each_response finds in a batch
pub(crate) enum Arrived {
  /// A whole response (RESPONSE_COMPLETE). `bytes` starts with its headers
  /// as JS wrote them (see append_response_headers), and from `body_at` on
  /// it is the body.
  Whole {
    status: u16,
    bytes: Bytes,
    body_at: usize,
  },
  /// A head whose body comes on the bodies stream
  Head(ResponseHead),
}

/// Where a response head of a batch lies: its headers from `headers` to
/// `headers_end`, and all of it up to `end`. After the headers of a whole
/// response (RESPONSE_COMPLETE) comes its body, after its length.
#[derive(Clone, Copy)]
struct ResponseExtent {
  request_id: u64,
  status: u16,
  headers: usize,
  headers_end: usize,
  end: usize,
}

/// The response head at `offset`. An error for one that is not all there.
#[inline(always)]
fn response_extent(bytes: &[u8], offset: usize) -> Result<ResponseExtent> {
  let (request_id, status, headers) = read_response_start(bytes, offset)?;
  let headers_end = skip_headers(bytes, headers)?;
  let mut end = headers_end;
  if status & RESPONSE_COMPLETE != 0 {
    let Some(len) = bytes[headers_end..].first_chunk::<4>() else {
      return Err(batch_error("Unexpected end at whole body length"));
    };
    let len = u32::from_le_bytes(*len) as usize;
    end = headers_end + 4;
    if len > bytes.len() - end {
      return Err(batch_error("Unexpected end at whole body"));
    }
    end += len;
  }
  Ok(ResponseExtent {
    request_id,
    status,
    headers,
    headers_end,
    end,
  })
}

/// The most responses whose list a thread keeps for its next batch
const EXTENTS_KEPT: usize = 1024;

thread_local! {
  /// Where the responses of a batch lie, between its check and their
  /// delivery (see for_each_response): the list of the batch before, empty
  static EXTENTS: std::cell::Cell<Vec<ResponseExtent>> = const { std::cell::Cell::new(Vec::new()) };
}

/// Reads a batch of response heads of the thread's own servers
/// (local_apply), in the format above. `each` gets every response of it:
/// neither a whole response (RESPONSE_COMPLETE) nor its batch need the
/// bodies stream. Its headers are left as they are; header values and
/// bodies are slices of `buffer`.
///
/// The batch is checked from its first byte to its last before `each` gets
/// anything of it: every head is all there, with its headers and, if it
/// is whole, its body. A batch that is wrong somewhere says nothing
/// reliable anywhere, and answers no request.
///
/// It is read once all the same: the check notes where each response lies
/// (in a list the thread keeps from batch to batch), and they are handed
/// out from that. A batch of one response, the usual one of a server with
/// few connections, needs no list.
pub(crate) fn for_each_response(buffer: &Bytes, mut each: impl FnMut(u64, Arrived)) -> Result<()> {
  let bytes = buffer.as_ref();
  if bytes.is_empty() {
    return Ok(());
  }
  let first = response_extent(bytes, 0)?;
  if first.end >= bytes.len() {
    return arrive(buffer, first, &mut each);
  }

  let mut extents = EXTENTS.take();
  extents.push(first);
  let mut offset = first.end;
  let mut result = Ok(());
  while offset < bytes.len() {
    match response_extent(bytes, offset) {
      Ok(extent) => {
        offset = extent.end;
        extents.push(extent);
      }
      Err(error) => {
        result = Err(error);
        break;
      }
    }
  }
  if result.is_ok() {
    for extent in &extents {
      result = arrive(buffer, *extent, &mut each);
      if result.is_err() {
        break;
      }
    }
  }
  if extents.capacity() <= EXTENTS_KEPT {
    extents.clear();
    EXTENTS.set(extents);
  }
  result
}

/// Hands the response at `extent`, which was checked, to `each`
#[inline(always)]
fn arrive(
  buffer: &Bytes,
  extent: ResponseExtent,
  each: &mut impl FnMut(u64, Arrived),
) -> Result<()> {
  let ResponseExtent {
    request_id,
    status,
    headers,
    headers_end,
    end,
  } = extent;
  if status & RESPONSE_COMPLETE == 0 {
    let (list, _) = read_headers_from(buffer.as_ref(), Some(buffer), headers)?;
    each(request_id, Arrived::Head((status, list)));
  } else {
    each(
      request_id,
      Arrived::Whole {
        status: status & !RESPONSE_COMPLETE,
        bytes: buffer.slice(headers..end),
        body_at: headers_end + 4 - headers,
      },
    );
  }
  Ok(())
}

/// Parses a batch of response body events, already copied out of JS.
/// Format: [request_id: u64, len: u32, data]...
/// len == 0 signals end-of-stream for that request; the largest lengths
/// are markers (RESPONSE_RESET, RESPONSE_TRAILERS, RESPONSE_CHUNK_APART).
/// No magic bytes or count: each event is self-delimiting, parse until
/// the buffer is exhausted. The chunks are slices of `buffer_bytes`,
/// except those that came apart from the batch: each of these takes the
/// place of its event, with its length.
fn parse_response_bodies_apart(
  buffer_bytes: Bytes,
  mut apart: impl Iterator<Item = Bytes>,
) -> Result<Vec<(u64, u32, Bytes)>> {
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

    if len == RESPONSE_CHUNK_APART {
      // An empty one would read as the end of the body, and one as long
      // as a marker as that marker
      let data = apart
        .next()
        .filter(|data| !data.is_empty() && data.len() < RESPONSE_WANT_DRAIN as usize)
        .ok_or_else(|| Error::from_reason("A body chunk apart did not come with its batch"))?;
      results.push((request_id, data.len() as u32, data));
      continue;
    }

    // Trailers: their header block's length follows
    let data_len = if len == RESPONSE_TRAILERS {
      if offset + 4 > buffer.len() {
        return Err(Error::from_reason("Unexpected end at trailers length"));
      }
      let trailers_len = u32::from_le_bytes([
        buffer[offset],
        buffer[offset + 1],
        buffer[offset + 2],
        buffer[offset + 3],
      ]);
      offset += 4;
      trailers_len
    } else {
      len
    };

    // Data (if len > 0; RESPONSE_RESET and RESPONSE_WANT_DRAIN carry none)
    let data = if data_len > 0 && len != RESPONSE_RESET && len != RESPONSE_WANT_DRAIN {
      let end = offset.saturating_add(data_len as usize);
      if end > buffer.len() {
        return Err(Error::from_reason("Unexpected end at body data"));
      }
      let data = buffer_bytes.slice(offset..end);
      offset = end;
      data
    } else {
      Bytes::new()
    };
    // Trailers are a list of headers, all of it: checked with the batch,
    // which is not acted upon with an error in it
    if len == RESPONSE_TRAILERS && skip_headers(&data, 0)? != data.len() {
      return Err(Error::from_reason("Trailers longer than their headers"));
    }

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
/// Answers an 'upgrade' or 'connect' request by handing its connection to
/// JS, which writes whatever answer it likes on it (101, 200, a refusal).
///
/// hyper gives a connection away once it has written a response that
/// switches protocols. So it gets one, written into the void: the
/// connection's writer drops it (RARE_SWALLOW), after hyper has flushed
/// what it had of the responses before. With the connection come the
/// bytes hyper had read past the request head.
async fn hand_over<B: Send>(
  mut req: Request<B>,
  context: Arc<ServerContext>,
  shard: usize,
  scratch: Arc<std::sync::Mutex<BytesMut>>,
  peer: Arc<ConnectionPeer>,
) -> std::result::Result<Response<ResponseBody>, ConnectionReset> {
  let Some(on_upgrade) = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>() else {
    return Err(ConnectionReset);
  };
  let request_id = context.next_request_id.fetch_add(1, Ordering::SeqCst);
  let (header_bytes, cut) = {
    let mut scratch = scratch.lock().unwrap();
    let cut =
      serialize_request_header_into(&mut scratch, request_id, false, &req, None, SPECIAL_UPGRADE);
    (scratch.split().freeze(), cut)
  };
  // maxHeaderSize, as for a request that stays with hyper
  if header_bytes.len() + req.headers().len() + cut > context.max_header_size {
    return refuse_head(&peer).await;
  }
  // No request is arriving any more, for the request timeouts
  peer.received();

  // The writer says when hyper has flushed: it wakes this task
  peer.set_rare(RARE_WANT_FLUSH);
  std::future::poll_fn(|_| {
    if peer.rare() & RARE_FLUSHED != 0 {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  peer.clear_rare(RARE_WANT_FLUSH | RARE_FLUSHED);
  peer.set_rare(RARE_SWALLOW);

  let active = ActiveConnection::new(&context);
  let addr = peer.addr;
  let status = if req.method() == hyper::Method::CONNECT {
    StatusCode::OK
  } else {
    StatusCode::SWITCHING_PROTOCOLS
  };
  outlined::spawn(async move {
    let Ok(upgraded) = on_upgrade.await else {
      return;
    };
    let Ok(parts) =
      hyper_util::server::conn::auto::upgrade::downcast::<TokioIo<Box<dyn ConnectionIo>>>(upgraded)
    else {
      return;
    };
    // hyper is done with the connection, whose writers stay under it:
    // they write again, and what they are given
    peer.rare.store(RARE_RAW, Ordering::Relaxed);
    context.raw_pending.insert(
      request_id,
      RawPending {
        io: parts.io.into_inner(),
        head: parts.read_buf,
        addr,
        shard,
        active,
      },
    );
    // JS hears of the request now that it can take the connection
    let _ = context.shards[shard]
      .headers_writer
      .write_bytes(header_bytes)
      .await;
  });
  Ok(
    Response::builder()
      .status(status)
      .body(response_body(http_body_util::Empty::new()))
      .unwrap(),
  )
}

/// The answer to an HTTP/1 request whose head is over maxHeaderSize, which
/// JS does not hear of as a request: a 431 that closes the connection.
/// With 'clientError' listeners JS answers instead: the connection ends
/// here, and its task hands it over like one whose head hyper refused
/// (HEAD_OVERFLOWED).
async fn refuse_head(
  peer: &ConnectionPeer,
) -> std::result::Result<Response<ResponseBody>, ConnectionReset> {
  if peer.head_overflow.load(Ordering::Relaxed) == HEAD_ANSWERED {
    return Ok(
      Response::builder()
        .status(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE)
        .header("connection", "close")
        .body(response_body(http_body_util::Empty::new()))
        .unwrap(),
    );
  }
  // What hyper has of the responses before goes out first: the writer
  // says when hyper has flushed, and wakes this task
  peer.set_rare(RARE_WANT_FLUSH);
  std::future::poll_fn(|_| {
    if peer.rare() & RARE_FLUSHED != 0 {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  peer.clear_rare(RARE_WANT_FLUSH | RARE_FLUSHED);
  peer.head_overflow.store(HEAD_OVERFLOWED, Ordering::Relaxed);
  Err(ConnectionReset)
}

/// Takes a request to JS and waits for its response. `B` is hyper's body
/// for HTTP/1.1 and HTTP/2, and http3::RequestBody for HTTP/3.
async fn handle_request_simplex<B>(
  req: Request<B>,
  context: Arc<ServerContext>,
  shard: usize,
  scratch: Arc<std::sync::Mutex<BytesMut>>,
  peer: Arc<ConnectionPeer>,
) -> std::result::Result<Response<ResponseBody>, ConnectionReset>
where
  B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
  B::Error: Send,
{
  if req.version() == hyper::Version::HTTP_10 {
    peer.set_rare(RARE_HTTP10);
  }
  // 'upgrade' and 'connect': the connection goes to JS
  if wants_takeover(&req, || context.features.load(Ordering::Relaxed)) {
    // Boxed: the future of this rare path would make the future of every
    // request bigger, and that one is moved for each request
    return Box::pin(hand_over(req, context, shard, scratch, peer)).await;
  }
  // maxRequestsPerSocket, like node:http: the last allowed request closes
  // the connection, later (pipelined) ones get a 503 without reaching JS
  let max_requests = context.max_requests_per_socket.load(Ordering::Relaxed);
  let mut last_on_connection = false;
  if max_requests > 0 {
    let served = peer.requests.fetch_add(1, Ordering::Relaxed) + 1;
    if served > max_requests {
      return Ok(
        Response::builder()
          .status(503)
          .header("connection", "close")
          .body(response_body(http_body_util::Empty::new()))
          .unwrap(),
      );
    }
    last_on_connection = served == max_requests;
  }

  // Generate unique request ID from context
  let request_id = context.next_request_id.fetch_add(1, Ordering::SeqCst);
  let previous = peer.track(&context, request_id);
  peer.head(request_id);

  // Protocol-agnostic body detection: h1 bodyless requests report end_stream
  // immediately, and h2 streamed POSTs carry no content-length at all
  let has_body = !HttpBody::is_end_stream(req.body());

  // Register pending response. The body simplex is created lazily on first
  // streaming use; the response arrives via the slot + waker, no channel.
  context.pending_responses.insert(
    request_id,
    PendingResponse {
      control: None,
      response: None,
      waker: None,
      head_sent: false,
      body_tx: None,
      body_rx: None,
      channel_created: false,
      body_complete: false,
    },
  );
  // Every return before the response body completes reports an abort
  peer.in_flight.fetch_add(1, Ordering::SeqCst);
  let mut abort_guard = AbortGuard {
    context: context.clone(),
    peer: peer.clone(),
    shard,
    request_id,
    armed: true,
    done: None,
  };
  // The server is closing (HTTP/2 streams finish, after hyper's GOAWAY)
  let mut after_close = 0;
  if context.closing.load(Ordering::SeqCst) && req.version() < hyper::Version::HTTP_2 {
    if peer.closed_for(&context, previous) {
      // JS never hears of the request, and the connection closes
      context.pending_responses.remove(&request_id);
      abort_guard.armed = false;
      return Err(ConnectionReset);
    }
    after_close = SPECIAL_AFTER_CLOSE;
  }

  // Serialize straight from the request into the connection scratch buffer
  // (no String/Vec per request), then hand the frozen slice to the stream
  // without copying. The lock is uncontended: requests on one connection are
  // handled sequentially and the guard never crosses an await.
  // 'checkContinue': the listener decides whether the body is read, and
  // with that whether hyper sends `100 Continue`
  let mut body_waits = has_body
    && context.features.load(Ordering::Relaxed) & FEATURE_CHECK_CONTINUE != 0
    && expects_continue(&req);
  let special = after_close | if body_waits { SPECIAL_BODY_WAITS } else { 0 };
  let (header_bytes, cut) = {
    let mut scratch = scratch.lock().unwrap();
    let cut = serialize_request_header_into(
      &mut scratch,
      request_id,
      has_body,
      &req,
      peer.session(),
      special,
    );
    (scratch.split().freeze(), cut)
  };
  // connection-level headers are illegal in HTTP/2 and HTTP/3 - gate them
  // by version
  let is_h1 = req.version() < hyper::Version::HTTP_2;

  // maxHeaderSize. The head as JS gets it is as long as it came, but for a
  // byte per header and for what did not fit its format.
  if header_bytes.len() + req.headers().len() + cut > context.max_header_size {
    context.pending_responses.remove(&request_id);
    abort_guard.armed = false;
    if is_h1 {
      return refuse_head(&peer).await;
    }
    // A stream of HTTP/2 or HTTP/3: the answer is its own, and the
    // connection goes on with the others
    peer.received();
    return Ok(
      Response::builder()
        .status(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE)
        .body(response_body(http_body_util::Empty::new()))
        .unwrap(),
    );
  }

  let _ = context.shards[shard]
    .headers_writer
    .write_bytes(header_bytes)
    .await;

  // Split request into parts for inline body handling (no spawn!)
  let (_parts, mut incoming_body) = req.into_parts();
  let mut body_complete = !has_body;
  if body_complete {
    peer.received();
  }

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

        // Wait for headers response from JS. Interim responses asked for
        // before it are written first (the writer wakes this task then)
        result = &mut await_response, if response_received.is_none() && peer.rare() & RARE_INTERIM == 0 => {
            match result {
                Some(Awaited::Control(control)) => {
                    if control.read_body {
                        body_waits = false;
                    }
                    // The writer under hyper's HTTP/1 sends them
                    if !control.interim.is_empty() && is_h1 {
                        peer.interim.lock().unwrap().extend_from_slice(&control.interim);
                        peer.set_rare(RARE_INTERIM);
                    }
                }
                Some(Awaited::Response(msg)) => {
                    // Like node:http, the response goes out right away; the
                    // rest of the body keeps flowing to JS in the background
                    response_received = Some(msg);
                    break;
                }
                None => {
                    // Channel dropped - clean up and return error
                    context.pending_responses.remove(&request_id);
                    let error_stream = futures::stream::once(async {
                        Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from("Internal Server Error")))
                    });
                    return Ok(Response::builder()
                        .status(500)
                        .body(response_body(StreamBody::new(error_stream)))
                        .unwrap());
                }
            }
        }

        // Read body frames inline (no spawn!)
        // Clone writer (lock-free) - no mutex contention!
        frame = read_frame(&context, &peer, request_id, &mut incoming_body), if !body_complete && !body_waits => {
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
                                .body(response_body(http_body_util::Full::new(Bytes::from_static(b"Payload Too Large"))))
                                .unwrap());
                        }
                        if !data.is_empty() {
                            send_request_data(&context, shard, &scratch, request_id, data).await;
                        }
                    }
                }
                Some(Err(_)) => {
                    // The client went away mid-body: the abort guard tells JS
                    return Ok(Response::builder()
                        .status(400)
                        .body(response_body(http_body_util::Empty::new()))
                        .unwrap());
                }
                None => {
                    // Body complete - send end signal
                    let end_bytes = {
                        let mut scratch = scratch.lock().unwrap();
                        serialize_request_body_into(&mut scratch, request_id, &[]);
                        scratch.split().freeze()
                    };
                    let _ = context.shards[shard].bodies_writer.write_bytes(end_bytes).await;
                    body_complete = true;
                    peer.received();

                    if response_received.is_some() {
                        break;
                    }
                }
            }
        }

        // The interim responses are written: the response may follow
        _ = std::future::poll_fn(|_| {
            if peer.rare() & RARE_INTERIM == 0 { Poll::Ready(()) } else { Poll::Pending }
        }), if peer.rare() & RARE_INTERIM != 0 => {}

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
                .body(response_body(http_body_util::Full::new(Bytes::from_static(b"Service Unavailable"))))
                .unwrap());
        }
    }
  }

  // Extract response (guaranteed Some here due to loop exit conditions)
  // Status 0: JS destroyed the response before its head (like destroying
  // the socket on node:http): drop the connection without a response
  let response_received = response_received.unwrap();
  if let ResponseMsg::Complete((0, _), _)
  | ResponseMsg::Parts((0, _), _)
  | ResponseMsg::Head((0, _), _) = &response_received
  {
    context.pending_responses.remove(&request_id);
    return Err(ConnectionReset);
  }

  let (status, response_headers, body) = match response_received {
    // Fast path: complete response in hand - plain Bytes body, no body
    // channel
    ResponseMsg::Complete((status, headers), bytes) => {
      // Entry is no longer needed - the whole response is in hand
      context.pending_responses.remove(&request_id);
      let body = response_body(http_body_util::Full::new(bytes));
      (status, headers, body)
    }
    ResponseMsg::Parts((status, headers), parts) => {
      context.pending_responses.remove(&request_id);
      (status, headers, response_body(PartsBody::new(parts)))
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
      let drained = {
        let context = context.clone();
        move || {
          let context = context.clone();
          outlined::spawn(async move {
            notify_js(&context, shard, request_id, RESPONSE_DRAINED).await;
          });
        }
      };
      let mut drained = drained;
      let body_stream =
        futures::stream::poll_fn(move |cx| poll_body_item(&mut body_rx, cx, &mut drained));
      let body = BodyExt::boxed(StreamBody::new(body_stream));
      (status, headers, body)
    }
  };

  let mut response =
    Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::OK));
  for (name, value) in response_headers {
    response = response.header(name, value);
  }
  if last_on_connection && is_h1 {
    if let Some(headers) = response.headers_mut() {
      headers.remove(hyper::header::CONNECTION);
      headers.remove("keep-alive");
      headers.insert(hyper::header::CONNECTION, HeaderValue::from_static("close"));
    }
  }

  if body_waits {
    // 'checkContinue' answered without asking for the body: it is not
    // read, hyper sends no `100 Continue` and closes the connection after
    // the response. For JS the request ends here.
    let end = {
      let mut scratch = scratch.lock().unwrap();
      serialize_request_body_into(&mut scratch, request_id, &[]);
      scratch.split().freeze()
    };
    // Boxed, like every rare await of this function: its future would
    // make the future of every request bigger
    let _ = Box::pin(context.shards[shard].bodies_writer.write_bytes(end)).await;
    peer.received();
  } else if !body_complete {
    // A response that closes the connection stops the forwarding once it
    // is complete (node:http destroys the socket then, read or not)
    let closes = response.headers_ref().is_some_and(|headers| {
      headers
        .get(hyper::header::CONNECTION)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"close"))
    });
    let stop = closes.then(|| {
      let (done, stop) = tokio::sync::oneshot::channel();
      abort_guard.done = Some(done);
      stop
    });
    outlined::spawn(forward_request_body(
      context.clone(),
      shard,
      scratch.clone(),
      request_id,
      incoming_body,
      peer.clone(),
      stop,
    ));
  }

  Ok(
    response
      .body(BodyExt::boxed(GuardedBody::new(body, abort_guard)))
      .unwrap(),
  )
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

/// The crypto provider of every TLS and QUIC configuration, of servers and
/// clients: aws-lc-rs (see Cargo.toml). Named explicitly, as rustls asks
/// since 0.23.49, so that no configuration depends on what the process has
/// installed as its default.
///
/// Its key exchange groups start with X25519MLKEM768, the hybrid with the
/// post-quantum ML-KEM-768: it is chosen with every peer that knows it.
pub(crate) fn crypto_provider() -> Arc<CryptoProvider> {
  static PROVIDER: once_cell::sync::Lazy<Arc<CryptoProvider>> = once_cell::sync::Lazy::new(|| {
    Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider())
  });
  PROVIDER.clone()
}

/// Build a rustls acceptor from PEM key/cert strings
fn build_tls_acceptor(key_pem: &str, cert_pem: &str) -> Result<TlsAcceptor> {
  // Negotiate HTTP/2 when the client supports it, HTTP/1.1 otherwise
  tls_acceptor_for(key_pem, cert_pem, &[b"h2", b"http/1.1"])
}

/// TLS acceptor for a PEM key and certificate chain, offering the given
/// ALPN protocols. Shared with the LocalEventLoop transport (HTTP/1.1 only).
fn tls_acceptor_for(key_pem: &str, cert_pem: &str, alpn: &[&[u8]]) -> Result<TlsAcceptor> {
  let (certs, key) = tls_identity(key_pem, cert_pem)?;
  let mut config = TlsServerConfig::builder_with_provider(crypto_provider())
    .with_safe_default_protocol_versions()
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {}", e)))?
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {}", e)))?;

  config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();

  Ok(TlsAcceptor::from(Arc::new(config)))
}

/// The certificate chain and the key of a server, from their PEM
fn tls_identity(
  key_pem: &str,
  cert_pem: &str,
) -> Result<(
  Vec<tokio_rustls::rustls::pki_types::CertificateDer<'static>>,
  PrivateKeyDer<'static>,
)> {
  let certs: Vec<_> = rustls_pemfile::certs(&mut cert_pem.as_bytes())
    .collect::<std::result::Result<_, _>>()
    .map_err(|e| Error::from_reason(format!("Invalid TLS certificate: {}", e)))?;
  if certs.is_empty() {
    return Err(Error::from_reason("No certificates found in tlsCert"));
  }

  let key: PrivateKeyDer = rustls_pemfile::private_key(&mut key_pem.as_bytes())
    .map_err(|e| Error::from_reason(format!("Invalid TLS key: {}", e)))?
    .ok_or_else(|| Error::from_reason("No private key found in tlsKey"))?;
  Ok((certs, key))
}

/// http.Server settings applied when listening
#[napi(object)]
#[derive(Default)]
pub struct ListenOptions {
  /// Idle keep-alive timeout in milliseconds (0: only headersTimeout)
  pub keep_alive_timeout: Option<u32>,
  /// Requests served per connection (0: unlimited). The last one closes
  /// the connection, later pipelined ones get a 503
  pub max_requests_per_socket: Option<u32>,
  /// Listen on this unix socket path instead of a TCP port (Unix only)
  pub path: Option<String>,
  /// node:http timeouts, in milliseconds (0: disabled). A request whose
  /// head (headersTimeout) or whole content (requestTimeout) takes longer
  /// to arrive gets a 408 through JS's 'clientError', checked every
  /// connectionsCheckingInterval
  pub headers_timeout: Option<u32>,
  pub request_timeout: Option<u32>,
  pub connections_checking_interval: Option<u32>,
  /// Share the TCP port with the other servers that ask for it too
  /// (SO_REUSEPORT): each new connection goes to one of them. Linux only,
  /// and not with HTTP/3
  pub reuse_port: Option<bool>,
}

/// node:http's headersTimeout/requestTimeout, enforced per connection
#[derive(Clone, Copy)]
struct ClientTimeouts {
  headers: u64,
  request: u64,
  interval: Duration,
}

/// What a connection's timeout check found
enum Expired {
  /// The request head did not arrive in time: no request reached JS
  Head,
  /// The request (with this id) did not arrive in full in time
  Request(RequestId),
}

/// Bodies-stream lengths (after REQUEST_ABORTED) for the timeouts: the id
/// is a raw connection's for the first, a request's for the second
const CONNECTION_TIMED_OUT: u32 = u32::MAX - 1;
const REQUEST_TIMED_OUT: u32 = u32::MAX - 2;

/// Bodies-stream lengths for HTTP/2 sessions of node:http2 servers: the
/// id is the session's
pub(crate) const SESSION_OPENED: u32 = u32::MAX - 3;
pub(crate) const SESSION_CLOSED: u32 = u32::MAX - 4;
/// Body-stream markers of a raw connection (the id is the connection's):
/// everything JS wrote is sent, as it asked to hear; the connection is gone
pub(crate) const RAW_DRAINED: u32 = u32::MAX - 6;
pub(crate) const RAW_CLOSED: u32 = u32::MAX - 7;
/// Bodies-stream length that answers RESPONSE_WANT_DRAIN: what the response
/// of this id wrote before it asked was taken to be sent
pub(crate) const RESPONSE_DRAINED: u32 = u32::MAX - 24;
/// Body-stream markers of a client error: CLIENT_ERROR_MIN plus one of the
/// codes below. The id is that of the raw connection JS answers on.
pub(crate) const CLIENT_ERROR_MIN: u32 = u32::MAX - 23;
pub(crate) const CLIENT_ERROR_INTERNAL: u32 = 0;
pub(crate) const CLIENT_ERROR_METHOD: u32 = 1;
pub(crate) const CLIENT_ERROR_CONTENT_LENGTH: u32 = 2;
pub(crate) const CLIENT_ERROR_OVERFLOW: u32 = 3;
pub(crate) const CLIENT_ERROR_EOF: u32 = 4;
pub(crate) const CLIENT_ERROR_VERSION: u32 = 5;
pub(crate) const CLIENT_ERROR_URL: u32 = 6;
pub(crate) const CLIENT_ERROR_HEADER: u32 = 7;
pub(crate) const CLIENT_ERROR_TRANSFER_ENCODING: u32 = 8;
/// Request-body length of a chunk that is not in the batch: it is the next
/// of the buffers handed over with it or with an earlier batch (see
/// REQUEST_APART_MIN)
pub(crate) const REQUEST_CHUNK_APART: u32 = u32::MAX - 5;

/// What JS asks of an HTTP/2 session
pub(crate) enum SessionCommand {
  Close,
  Destroy,
}

/// An HTTP/2 session as JS reaches it: the commands of its connection's
/// task, and the connection itself
struct SessionHandle {
  commands: UnboundedSender<SessionCommand>,
  peer: Arc<ConnectionPeer>,
}

impl SessionHandle {
  /// session.close(). New streams are refused from this call on, not from
  /// when the connection's task hears of it: the task can be in the middle
  /// of a poll that reads the next stream, and that stream's task then
  /// runs before the command is seen. The request would be answered after
  /// close() returned (and a client that expects the refusal waits on a
  /// response it never reads).
  fn close(&self) {
    self.peer.session_closing.store(true, Ordering::SeqCst);
    let _ = self.commands.send(SessionCommand::Close);
  }

  /// session.destroy()
  fn destroy(&self) {
    let _ = self.commands.send(SessionCommand::Destroy);
  }
}

/// The next command for a session; never ready on other connections
async fn recv_session_command(
  commands: &mut Option<UnboundedReceiver<SessionCommand>>,
) -> Option<SessionCommand> {
  match commands {
    Some(commands) => commands.recv().await,
    None => std::future::pending().await,
  }
}

/// The IO of an HTTP/1 connection, with what hyper does not do:
///
/// - hyper answers a request in its own version; node:http always writes
///   `HTTP/1.1`. So the first write of the answer to an HTTP/1.0 request
///   leaves with its status line changed.
/// - hyper has no interim responses (102, 103). They are written here,
///   between hyper's own writes: hyper flushes this IO when it has nothing
///   left to write, and the response they come before is kept from hyper
///   until they are out (see handle_request_simplex).
struct Http1Io {
  io: Box<dyn ConnectionIo>,
  peer: Arc<ConnectionPeer>,
  /// On a server of HTTP/1.1 only: how many bytes of NOT_HTTP1 the client
  /// may still match (0: it did not, or the server speaks HTTP/2)
  unchecked: u8,
  /// The start of an answer to an HTTP/1.0 request, changed, from `sent` on
  changed: Vec<u8>,
  sent: usize,
  /// The interim responses being written, from `interim_sent` on
  interim: Vec<u8>,
  interim_sent: usize,
}

/// The most bytes of a write that are copied to be changed
const HTTP10_COPY_MAX: usize = 16 * 1024;

/// How the preface of HTTP/2 starts. hyper serves HTTP/2 to a connection
/// that sent all of it, however slowly, so a server of HTTP/1.1 only ends
/// the connection here. `PRI` is no method of HTTP/1.1.
const NOT_HTTP1: &[u8; 4] = b"PRI ";

impl Http1Io {
  fn new(io: Box<dyn ConnectionIo>, peer: Arc<ConnectionPeer>, http1_only: bool) -> Self {
    Http1Io {
      io,
      peer,
      unchecked: if http1_only { NOT_HTTP1.len() as u8 } else { 0 },
      changed: Vec::new(),
      sent: 0,
      interim: Vec::new(),
      interim_sent: 0,
    }
  }

  /// Whether a write is not hyper's bytes as they are
  fn wanted(&self) -> bool {
    !self.changed.is_empty() || self.peer.rare() & !RARE_RAW != 0
  }

  /// Writes the interim responses that wait, at a flush: hyper has
  /// written all it had
  #[inline(never)]
  fn poll_interim(&mut self, cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
    if self.interim.is_empty() {
      std::mem::swap(&mut self.interim, &mut *self.peer.interim.lock().unwrap());
      self.interim_sent = 0;
    }
    while self.interim_sent < self.interim.len() {
      let written = std::task::ready!(tokio::io::AsyncWrite::poll_write(
        Pin::new(&mut self.io),
        cx,
        &self.interim[self.interim_sent..]
      ))?;
      if written == 0 {
        return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into()));
      }
      self.interim_sent += written;
    }
    self.interim.clear();
    self.interim_sent = 0;
    self.peer.clear_rare(RARE_INTERIM);
    // The response waits for this
    cx.waker().wake_by_ref();
    Poll::Ready(Ok(()))
  }

  /// A write while the answer to an HTTP/1.0 request is awaited, or while
  /// its changed start is being written
  #[inline(never)]
  fn poll_write_http10(
    &mut self,
    cx: &mut std::task::Context<'_>,
    buf: &[u8],
  ) -> Poll<std::io::Result<usize>> {
    const LINE: &[u8] = b"HTTP/1.0 ";
    if self.peer.rare() & RARE_SWALLOW != 0 {
      return Poll::Ready(Ok(buf.len()));
    }
    // Interim responses that are half written go out whole before
    // anything of hyper's (its `100 Continue`: the response waits)
    if self.interim_sent > 0 {
      std::task::ready!(self.poll_interim(cx))?;
    }
    if self.changed.is_empty() {
      // Not the head yet (hyper's `100 Continue` says 1.1 by itself)
      if self.peer.rare() & RARE_HTTP10 == 0 || !buf.starts_with(LINE) {
        return tokio::io::AsyncWrite::poll_write(Pin::new(&mut self.io), cx, buf);
      }
      self.peer.clear_rare(RARE_HTTP10);
      self
        .changed
        .extend_from_slice(&buf[..buf.len().min(HTTP10_COPY_MAX)]);
      self.changed[LINE.len() - 2] = b'1';
      self.sent = 0;
    }
    // hyper offers the same bytes again after a write that was not ready
    while self.sent < self.changed.len() {
      let written = std::task::ready!(tokio::io::AsyncWrite::poll_write(
        Pin::new(&mut self.io),
        cx,
        &self.changed[self.sent..]
      ))?;
      if written == 0 {
        return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into()));
      }
      self.sent += written;
    }
    let taken = self.changed.len();
    self.changed.clear();
    Poll::Ready(Ok(taken))
  }
}

impl tokio::io::AsyncRead for Http1Io {
  fn poll_read(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
    if this.unchecked == 0 {
      return Pin::new(&mut this.io).poll_read(cx, buf);
    }
    let before = buf.filled().len();
    let poll = Pin::new(&mut this.io).poll_read(cx, buf);
    if let Poll::Ready(Ok(())) = &poll {
      for byte in &buf.filled()[before..] {
        if *byte != NOT_HTTP1[NOT_HTTP1.len() - this.unchecked as usize] {
          this.unchecked = 0;
          break;
        }
        this.unchecked -= 1;
        if this.unchecked == 0 {
          return Poll::Ready(Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "HTTP/2 is not spoken",
          )));
        }
      }
    }
    poll
  }
}

impl tokio::io::AsyncWrite for Http1Io {
  fn poll_write(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &[u8],
  ) -> Poll<std::io::Result<usize>> {
    let this = self.get_mut();
    if this.wanted() {
      return this.poll_write_http10(cx, buf);
    }
    Pin::new(&mut this.io).poll_write(cx, buf)
  }

  fn poll_write_vectored(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    bufs: &[std::io::IoSlice<'_>],
  ) -> Poll<std::io::Result<usize>> {
    let this = self.get_mut();
    if this.wanted() {
      // The head is in the first buffer: that one alone, this time
      let first = bufs.iter().find(|buf| !buf.is_empty());
      return this.poll_write_http10(cx, first.map_or(&[], |buf| &**buf));
    }
    Pin::new(&mut this.io).poll_write_vectored(cx, bufs)
  }

  fn is_write_vectored(&self) -> bool {
    self.io.is_write_vectored()
  }

  fn poll_flush(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
    let rare = this.peer.rare();
    if rare & RARE_INTERIM != 0 {
      std::task::ready!(this.poll_interim(cx))?;
    }
    if rare & (RARE_WANT_FLUSH | RARE_FLUSHED) == RARE_WANT_FLUSH {
      // hyper flushes when it has written all it had: the service waits
      // to hear exactly that
      std::task::ready!(Pin::new(&mut this.io).poll_flush(cx))?;
      this.peer.set_rare(RARE_FLUSHED);
      cx.waker().wake_by_ref();
      return Poll::Ready(Ok(()));
    }
    Pin::new(&mut this.io).poll_flush(cx)
  }

  fn poll_shutdown(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<std::io::Result<()>> {
    Pin::new(&mut self.get_mut().io).poll_shutdown(cx)
  }
}

/// A connection's IO, which the timeout check can take back from hyper
type IoSlot = Arc<std::sync::Mutex<Option<Box<dyn ConnectionIo>>>>;

/// The IO hyper serves: records when a request starts arriving.
///
/// And, for 'clientError' (`refuses`): hyper answers what it refuses as a
/// request by itself, with an empty 400, and then ends the connection
/// with an error. JS is to answer instead. So what hyper writes while no
/// request is being answered, and that starts like such an answer, is
/// kept from the client (ConnectionPeer::refusal). The connection's task
/// looks at it after the poll: the connection ended with a parse error
/// and it goes to JS without those bytes; or it did not, they were part
/// of a response after all, and the next flush writes them.
struct SupervisedIo {
  io: IoSlot,
  peer: Arc<ConnectionPeer>,
  context: Arc<ServerContext>,
  refuses: bool,
  /// How much of ConnectionPeer::refusal is written (RARE_RELEASE)
  released: usize,
}

impl SupervisedIo {
  /// Whether a write that starts with `start` is kept from the client:
  /// what was kept before it is, and what comes behind it
  fn keeps(&self, start: &[u8]) -> bool {
    if !self.refuses {
      return false;
    }
    let rare = self.peer.rare();
    if rare & RARE_REFUSAL != 0 {
      return rare & RARE_RELEASE == 0;
    }
    rare & RARE_RAW == 0
      && self.peer.in_flight.load(Ordering::Relaxed) == 0
      && start.starts_with(REFUSAL_START)
  }

  #[inline(never)]
  fn keep(&self, bufs: &[std::io::IoSlice<'_>]) -> usize {
    let mut refusal = self.peer.refusal.lock().unwrap();
    let before = refusal.len();
    for buf in bufs {
      refusal.extend_from_slice(buf);
    }
    self.peer.set_rare(RARE_REFUSAL);
    refusal.len() - before
  }

  /// Writes what was kept and was no refusal
  #[inline(never)]
  fn poll_release(&mut self, cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
    let mut refusal = self.peer.refusal.lock().unwrap();
    let mut io = self.io.lock().unwrap();
    if let Some(io) = io.as_mut() {
      while self.released < refusal.len() {
        let written = std::task::ready!(tokio::io::AsyncWrite::poll_write(
          Pin::new(&mut *io),
          cx,
          &refusal[self.released..]
        ))?;
        if written == 0 {
          return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into()));
        }
        self.released += written;
      }
    }
    refusal.clear();
    self.released = 0;
    self.peer.clear_rare(RARE_REFUSAL | RARE_RELEASE);
    Poll::Ready(Ok(()))
  }
}

impl tokio::io::AsyncRead for SupervisedIo {
  fn poll_read(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> Poll<std::io::Result<()>> {
    let mut io = self.io.lock().unwrap();
    let Some(io) = io.as_mut() else {
      return Poll::Ready(Err(std::io::ErrorKind::NotConnected.into()));
    };
    let before = buf.filled().len();
    let result = Pin::new(io).poll_read(cx, buf);
    if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
      self.peer.receiving(&self.context);
    }
    result
  }
}

impl tokio::io::AsyncWrite for SupervisedIo {
  fn poll_write(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &[u8],
  ) -> Poll<std::io::Result<usize>> {
    let this = self.get_mut();
    if this.refuses {
      if this.keeps(buf) {
        return Poll::Ready(Ok(this.keep(&[std::io::IoSlice::new(buf)])));
      }
      if this.peer.rare() & RARE_REFUSAL != 0 {
        std::task::ready!(this.poll_release(cx))?;
      }
    }
    match this.io.lock().unwrap().as_mut() {
      Some(io) => Pin::new(io).poll_write(cx, buf),
      None => Poll::Ready(Err(std::io::ErrorKind::NotConnected.into())),
    }
  }

  fn poll_write_vectored(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    bufs: &[std::io::IoSlice<'_>],
  ) -> Poll<std::io::Result<usize>> {
    let this = self.get_mut();
    if this.refuses {
      let start = bufs
        .iter()
        .find(|buf| !buf.is_empty())
        .map_or(&[][..], |buf| &buf[..]);
      if this.keeps(start) {
        return Poll::Ready(Ok(this.keep(bufs)));
      }
      if this.peer.rare() & RARE_REFUSAL != 0 {
        std::task::ready!(this.poll_release(cx))?;
      }
    }
    match this.io.lock().unwrap().as_mut() {
      Some(io) => Pin::new(io).poll_write_vectored(cx, bufs),
      None => Poll::Ready(Err(std::io::ErrorKind::NotConnected.into())),
    }
  }

  fn is_write_vectored(&self) -> bool {
    self
      .io
      .lock()
      .unwrap()
      .as_ref()
      .is_some_and(|io| io.is_write_vectored())
  }

  fn poll_flush(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
    if this.refuses {
      let rare = this.peer.rare();
      if rare & RARE_REFUSAL != 0 {
        if rare & RARE_RELEASE == 0 {
          // Kept until the connection's task has looked
          return Poll::Ready(Ok(()));
        }
        std::task::ready!(this.poll_release(cx))?;
      }
    }
    match this.io.lock().unwrap().as_mut() {
      Some(io) => Pin::new(io).poll_flush(cx),
      None => Poll::Ready(Ok(())),
    }
  }

  fn poll_shutdown(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<std::io::Result<()>> {
    // hyper shuts the connection down before it reports the error it
    // answered: with a refusal kept, that is for the connection's task.
    // As is a connection that ended over a head too large (refuse_head).
    if self.refuses
      && (self.peer.rare() & RARE_REFUSAL != 0
        || self.peer.head_overflow.load(Ordering::Relaxed) == HEAD_OVERFLOWED)
    {
      return Poll::Ready(Ok(()));
    }
    match self.io.lock().unwrap().as_mut() {
      Some(io) => Pin::new(io).poll_shutdown(cx),
      None => Poll::Ready(Ok(())),
    }
  }
}

/// The rest of a request body, after its response went out: forwarded to
/// JS like before the response (without the maxBodyBytes 413, which can no
/// longer be sent: the connection closes instead).
///
/// JS hears how it went, and keeps the request until then: the body's end,
/// or that the rest will not come (the marker of an aborted request).
async fn forward_request_body<B>(
  context: Arc<ServerContext>,
  shard: usize,
  scratch: Arc<std::sync::Mutex<BytesMut>>,
  request_id: RequestId,
  body: B,
  peer: Arc<ConnectionPeer>,
  stop: Option<tokio::sync::oneshot::Receiver<()>>,
) where
  B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
  B::Error: Send,
{
  if forward_request_chunks(&context, shard, &scratch, request_id, body, &peer, stop).await {
    let end = {
      let mut scratch = scratch.lock().unwrap();
      serialize_request_body_into(&mut scratch, request_id, &[]);
      scratch.split().freeze()
    };
    let _ = context.shards[shard].bodies_writer.write_bytes(end).await;
    peer.received();
  } else {
    notify_js(&context, shard, request_id, REQUEST_ABORTED).await;
  }
}

/// Forwards the chunks of `forward_request_body`. True if the body came to
/// its end.
async fn forward_request_chunks<B>(
  context: &Arc<ServerContext>,
  shard: usize,
  scratch: &Arc<std::sync::Mutex<BytesMut>>,
  request_id: RequestId,
  mut body: B,
  peer: &ConnectionPeer,
  stop: Option<tokio::sync::oneshot::Receiver<()>>,
) -> bool
where
  B: HttpBody<Data = Bytes> + Send + Unpin + 'static,
  B::Error: Send,
{
  let mut received: u64 = 0;
  let stop = async move {
    match stop {
      Some(stop) => {
        let _ = stop.await;
      }
      None => std::future::pending().await,
    }
  };
  tokio::pin!(stop);
  loop {
    // Asked, and not waited for: hyper says that an HTTP/1 body of a known
    // length ended when the next request of its connection arrives, which
    // may be never
    if body.is_end_stream() {
      return true;
    }
    let frame = tokio::select! {
      frame = read_frame(context, peer, request_id, &mut body) => frame,
      // The closing response is complete: stop reading
      _ = &mut stop => return false,
    };
    match frame {
      Some(Ok(frame)) => {
        let Some(data) = frame.data_ref() else {
          continue;
        };
        received += data.len() as u64;
        if context.max_body_bytes > 0 && received > context.max_body_bytes {
          // Dropping the body makes hyper close the connection
          return false;
        }
        if !data.is_empty() {
          send_request_data(context, shard, scratch, request_id, data).await;
        }
      }
      // The client went away
      Some(Err(_)) => return false,
      None => return true,
    }
  }
}

/// Sends JS a marker event (id, marker) on a shard's bodies stream
async fn notify_js(context: &ServerContext, shard: usize, id: RequestId, marker: u32) {
  let mut event = BytesMut::with_capacity(12);
  event.put_u64_le(id);
  event.put_u32_le(marker);
  // Before, for a read that is waiting to fill its batch; and after, for
  // one that took the flag with what came before the marker
  let urgent = &context.shards[shard].bodies_urgent;
  urgent.store(true, Ordering::Relaxed);
  let _ = context.shards[shard]
    .bodies_writer
    .write_bytes(event.freeze())
    .await;
  urgent.store(true, Ordering::Relaxed);
}

/// What raw_take() gives: the bytes that came with the request head, and
/// the client's address (none on a unix socket)
#[napi(object)]
pub struct RawTaken {
  pub head: Buffer,
  pub address: Option<String>,
  pub port: Option<u32>,
  pub family: Option<String>,
}

/// HTTP Server with simplex stream architecture
#[napi]
pub struct HttpServer {
  /// Where the listening socket of the last listen() is (see
  /// ListenerSlot)
  listener: std::sync::Mutex<ListenerSlot>,
  address: Arc<std::sync::Mutex<Option<SocketAddr>>>,
  server_id: u64,
  context: Arc<ServerContext>,
  tls_acceptor: Option<TlsAcceptor>,
  /// HTTP/2 is not spoken (see ServerOptions)
  http1_only: bool,
  /// QUIC settings of a server that speaks HTTP/3 too
  http3: Option<quinn::ServerConfig>,
  /// Dropped by the HTTP/3 side once its UDP socket is closed
  http3_done: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
  headers_timeout: Duration,
  max_header_size: usize,
  /// Response data from JS, applied in call order by run_applier
  apply_tx: UnboundedSender<ApplyJob>,
  /// Unix socket path while listening on one, removed on close like libuv
  socket_path: std::sync::Mutex<Option<String>>,
  /// JS callbacks reporting finished reads (set_read_callbacks)
  read_callbacks: std::sync::Mutex<Option<Arc<ReadCallbacks>>>,
  /// What lends the large Buffers of response bodies to hyper's threads;
  /// made when the first one comes
  lender: std::sync::OnceLock<Arc<lend::Lender>>,
}

/// A JS callback called with (shard, bytesRead) when a read finishes. The
/// buffer that was read into comes along, to be released on the JS thread
/// it came from (see lend.rs).
type ReadCallback = ThreadsafeFunction<
  (u32, u32, lend::Borrowed),
  Unknown<'static>,
  FnArgs<(u32, u32)>,
  Status,
  false,
>;

/// The callback of the request body reads: (shard, bytesRead, apart).
/// `apart` has the chunks that came apart from the body events
/// (REQUEST_CHUNK_APART), each a Buffer over the memory it was read into,
/// in the order of their events; undefined without any. Their events may
/// be in a later read: one that was only partly in this one.
type BodiesCallback = ThreadsafeFunction<
  (u32, u32, lend::Borrowed, Vec<Bytes>),
  Unknown<'static>,
  FnArgs<(u32, u32, Unknown<'static>)>,
  Status,
  false,
>;

/// What the bodies callback does on the JS thread before JS is called
fn bodies_read_done(
  done: napi::threadsafe_function::ThreadsafeCallContext<(u32, u32, lend::Borrowed, Vec<Bytes>)>,
) -> Result<FnArgs<(u32, u32, Unknown<'static>)>> {
  let (shard, read, buffer, apart) = done.value;
  buffer.release();
  let env = done.env.raw();
  let apart = unsafe {
    let value = if apart.is_empty() {
      let mut undefined = std::ptr::null_mut();
      sys::napi_get_undefined(env, &mut undefined);
      undefined
    } else {
      lend::js_buffers_of(env, apart.into_iter())
    };
    Unknown::from_raw_unchecked(env, value)
  };
  Ok(FnArgs {
    data: (shard, read, apart),
  })
}

/// What a read callback does on the JS thread before JS is called
fn read_done(
  done: napi::threadsafe_function::ThreadsafeCallContext<(u32, u32, lend::Borrowed)>,
) -> Result<FnArgs<(u32, u32)>> {
  let (shard, read, buffer) = done.value;
  buffer.release();
  Ok(FnArgs {
    data: (shard, read),
  })
}

/// The callbacks of the request header and body reads. Unlike the promises
/// of exchange()/readBodies(), these can stop keeping the event loop alive
/// (server.unref())
struct ReadCallbacks {
  headers: ReadCallback,
  bodies: BodiesCallback,
}

impl ReadCallbacks {
  /// Refs or unrefs both callbacks; JS thread only
  fn set_ref(&self, env: &Env, referenced: bool) -> Result<()> {
    for raw in [self.headers.handle.get_raw(), self.bodies.handle.get_raw()] {
      let status = unsafe {
        if referenced {
          sys::napi_ref_threadsafe_function(env.raw(), raw)
        } else {
          sys::napi_unref_threadsafe_function(env.raw(), raw)
        }
      };
      if status != sys::Status::napi_ok {
        return Err(Error::from_reason(format!("napi call failed: {status}")));
      }
    }
    Ok(())
  }
}

impl HttpServer {
  /// The chunks that came apart from a batch of body events, as bytes
  /// that are not copied; JS thread only
  fn lend(&self, env: &Env, apart: Vec<Buffer>) -> Result<Vec<Bytes>> {
    if apart.is_empty() {
      return Ok(Vec::new());
    }
    let lender = match self.lender.get() {
      Some(lender) => lender,
      None => {
        let lender = lend::Lender::new(env)?;
        self.lender.get_or_init(|| lender)
      }
    };
    // The ones that were sent since the last time
    lender.take_back();
    Ok(
      apart
        .into_iter()
        .map(|buffer| lender.lend(buffer))
        .collect(),
    )
  }

  /// The read callbacks; None before setReadCallbacks() or after close()
  fn callbacks(&self) -> Option<Arc<ReadCallbacks>> {
    self.read_callbacks.lock().unwrap().clone()
  }
}

/// Response data handed over by one native call: the heads, the body
/// events, and the chunks that came apart from them (RESPONSE_CHUNK_APART)
struct ApplyJob(Bytes, Bytes, Vec<Bytes>);

/// Applies the response data from JS off the JS thread, one call at a time
/// in the order the calls were made. Overlapping calls must not reorder:
/// the chunks of a streamed response span several calls. Ends when the
/// server object is dropped.
async fn run_applier(context: Arc<ServerContext>, mut jobs: UnboundedReceiver<ApplyJob>) {
  while let Some(ApplyJob(headers, bodies, apart)) = jobs.recv().await {
    let _ = apply_responses_joint(&context, &headers, bodies, apart);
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

    let http1_only = options.http1_only.unwrap_or(false);
    // Invalid PEM fails construction, matching node:https behavior
    let tls_acceptor = match (&options.tls_key, &options.tls_cert) {
      (Some(key), Some(cert)) if http1_only => Some(tls_acceptor_for(key, cert, &[b"http/1.1"])?),
      (Some(key), Some(cert)) => Some(build_tls_acceptor(key, cert)?),
      (None, None) => None,
      _ => {
        return Err(Error::from_reason(
          "tlsKey and tlsCert must be provided together",
        ))
      }
    };

    let http3 = if options.http3 == Some(true) {
      let (Some(key), Some(cert)) = (&options.tls_key, &options.tls_cert) else {
        return Err(Error::from_reason("http3 needs key and cert"));
      };
      let (certs, key) = tls_identity(key, cert)?;
      Some(http3::server_config(certs, key)?)
    } else {
      None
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
      socket_path: std::sync::Mutex::new(None),
      read_callbacks: std::sync::Mutex::new(None),
      lender: std::sync::OnceLock::new(),
      listener: Default::default(),
      address: Arc::new(std::sync::Mutex::new(None)),
      server_id,
      tls_acceptor,
      http1_only,
      http3,
      http3_done: std::sync::Mutex::new(None),
    })
  }

  /// Start listening on the specified port and host
  #[napi]
  ///
  /// Binds synchronously, like net.Server: address() works as soon as this
  /// returns. The host can be an IPv4 or IPv6 literal or a name.
  ///
  /// `options` carries http.Server settings: keepAliveTimeout caps how long
  /// an idle keep-alive connection waits for its next request, and
  /// maxRequestsPerSocket how many requests a connection serves.
  pub fn listen(
    &self,
    port: u32,
    host: Option<String>,
    options: Option<ListenOptions>,
  ) -> Result<()> {
    let options = options.unwrap_or_default();
    let keep_alive_timeout_ms = options.keep_alive_timeout;
    let headers_timeout = options.headers_timeout.unwrap_or(0) as u64;
    let request_timeout = options.request_timeout.unwrap_or(0) as u64;
    let client_timeouts = (headers_timeout > 0 || request_timeout > 0).then(|| ClientTimeouts {
      headers: headers_timeout,
      request: request_timeout,
      interval: Duration::from_millis(
        options
          .connections_checking_interval
          .unwrap_or(30_000)
          .max(1) as u64,
      ),
    });
    self
      .context
      .close_all_pending
      .store(false, Ordering::SeqCst);
    self.context.max_requests_per_socket.store(
      options.max_requests_per_socket.unwrap_or(0),
      Ordering::SeqCst,
    );
    let host = host.unwrap_or_else(|| "127.0.0.1".to_string());
    let port =
      u16::try_from(port).map_err(|_| Error::from_reason(format!("Invalid port: {port}")))?;

    // Create shutdown channel and store in global registry
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    {
      let mut registry = SERVER_REGISTRY.lock().unwrap();
      registry.insert(self.server_id, shutdown_tx);
    }

    if self.http3.is_some() && options.path.is_some() {
      return Err(Error::from_reason(
        "http3 needs a TCP port, not a socket path",
      ));
    }
    // HTTP/3: the UDP socket of the TCP port's number
    let mut udp = None;

    // Bind on this thread; the accept loop turns it into a tokio listener
    let std_listener = match &options.path {
      #[cfg(unix)]
      Some(path) => {
        let listener =
          bind_unix(path).map_err(|e| Error::from_reason(format!("Failed to bind: {}", e)))?;
        listener.set_nonblocking(true)?;
        *self.socket_path.lock().unwrap() = Some(path.clone());
        StdListener::Unix(listener)
      }
      #[cfg(not(unix))]
      Some(_) => return Err(Error::from_reason("Unix sockets are not supported")),
      None => {
        let (listener, socket) = bind_tcp_and_udp(
          &host,
          port,
          self.http3.is_some(),
          options.reuse_port == Some(true),
          std::net::UdpSocket::bind,
        )?;
        listener.set_nonblocking(true)?;
        if let Some(socket) = socket {
          socket.set_nonblocking(true)?;
          udp = Some(socket);
        }
        let local_addr = listener
          .local_addr()
          .map_err(|e| Error::from_reason(format!("Failed to get local address: {}", e)))?;
        // Store bound address immediately
        *self.address.lock().unwrap() = Some(local_addr);
        StdListener::Tcp(listener)
      }
    };

    // Clone context for request handling
    let context = self.context.clone();
    let tls_acceptor = self.tls_acceptor.clone();

    // HTTP/3 has its own accept loop, on the UDP socket. The responses
    // over TCP say where it is (Alt-Svc).
    let alt_svc = match (udp, &self.http3) {
      (Some(socket), Some(config)) => {
        let port = socket.local_addr().map_or(port, |address| address.port());
        let (done, finished) = tokio::sync::oneshot::channel();
        *self.http3_done.lock().unwrap() = Some(finished);
        napi::bindgen_prelude::spawn(http3::serve(
          socket,
          config.clone(),
          context.clone(),
          self.max_header_size as u64,
          shutdown_rx.clone(),
          done,
        ));
        Some(http3::alt_svc(port))
      }
      _ => None,
    };

    // One configured connection builder cloned per connection. The auto
    // builder sniffs the client preface: HTTP/2 (h2c prior knowledge or TLS
    // ALPN) and HTTP/1.1 are both served. h1 gets bounded header read time
    // (also caps idle keep-alive) and bounded request head size.
    let mut http_builder = AutoBuilder::new(outlined::Executor);
    http_builder
      .http1()
      .timer(TokioTimer::new())
      .max_buf_size(self.max_header_size.max(REQUEST_READ_MAX));
    // hyper's header read timeout also runs while a keep-alive connection
    // waits for its next request
    let keep_alive = Duration::from_millis(keep_alive_timeout_ms.unwrap_or(0) as u64);
    let header_read_timeout = match (self.headers_timeout.is_zero(), keep_alive.is_zero()) {
      (true, true) => None,
      (false, true) => Some(self.headers_timeout),
      (true, false) => Some(keep_alive),
      (false, false) => Some(self.headers_timeout.min(keep_alive)),
    };
    if let Some(timeout) = header_read_timeout {
      http_builder.http1().header_read_timeout(timeout);
    }
    http_builder.http2().timer(TokioTimer::new());
    let http1_only = self.http1_only;
    // What bounds a TLS handshake and an HTTP/2 connection without a
    // request (see patience): node:http's headersTimeout if the compat
    // layer set one
    let patience = patience(
      Duration::from_millis(headers_timeout),
      header_read_timeout.unwrap_or_default(),
    );
    if !patience.is_zero() {
      // A client that is gone, or answers nothing, does not answer a ping
      // either: hyper closes its connection. One that does is closed
      // once it is idle (see IdleCheck).
      http_builder
        .http2()
        .keep_alive_interval(patience)
        .keep_alive_timeout(patience.min(HTTP2_PING_TIMEOUT));
    }
    // What a connection that sends nothing waits
    let silent = header_read_timeout.unwrap_or_default();

    // The listener goes where close() finds it (see stop_accepting). It
    // is registered with the runtime's reactor from this thread.
    let listener = napi::bindgen_prelude::within_runtime_if_available(|| match std_listener {
      StdListener::Tcp(listener) => TcpListener::from_std(listener).map(Listener::Tcp),
      #[cfg(unix)]
      StdListener::Unix(listener) => {
        tokio::net::UnixListener::from_std(listener).map(Listener::Unix)
      }
    })
    .map_err(|e| Error::from_reason(format!("Failed to listen: {e}")))?;
    let listening: ListenerSlot = Arc::new(std::sync::Mutex::new(Some(listener)));
    *self.listener.lock().unwrap() = listening.clone();

    // Spawn the accept loop on the SAME napi-rs tokio runtime
    napi::bindgen_prelude::spawn(async move {
      let mut accept_errors = AcceptErrors::default();
      loop {
        let accept_result = tokio::select! {
            result = std::future::poll_fn(|cx| match listening.lock().unwrap().as_ref() {
              Some(listener) => listener.poll_accept(cx).map(Some),
              // close() took it
              None => Poll::Ready(None),
            }) => result,
            _ = shutdown_rx.changed() => {
                break;
            }
        };
        let Some(accept_result) = accept_result else {
          break;
        };

        match accept_result {
          Ok((stream, addr)) => {
            accept_errors.accepted();
            let ctx = context.clone();
            let tls = tls_acceptor.clone();
            let http_builder = http_builder.clone();
            let alt_svc = alt_svc.clone();

            // Round-robin connections across shards so their request streams
            // (and the JS read loops draining them) work in parallel
            let shard =
              (ctx.next_shard.fetch_add(1, Ordering::Relaxed) as usize) % ctx.shards.len();

            let active = ActiveConnection::new(&ctx);
            outlined::spawn(async move {
              let _active = active;
              // Per-connection scratch: serialization reuses one growable
              // buffer across all of this connection's requests
              let scratch = Arc::new(std::sync::Mutex::new(BytesMut::with_capacity(8192)));
              let peer = ConnectionPeer::new(addr);
              let connection_peer = peer.clone();
              let connection_ctx = ctx.clone();
              let service = service_fn(move |req: Request<Incoming>| {
                let ctx = ctx.clone();
                let scratch = scratch.clone();
                let peer = peer.clone();
                let alt_svc = alt_svc.clone();
                async move {
                  // Like node:http2 after session.close(): new streams are
                  // refused (hyper sends the error's reason in RST_STREAM)
                  if peer.session_closing.load(Ordering::SeqCst) {
                    return Err(h2::Error::from(h2::Reason::REFUSED_STREAM));
                  }
                  // A reset drops an HTTP/1 connection, and resets an
                  // HTTP/2 stream with INTERNAL_ERROR like before
                  handle_request_simplex(req, ctx, shard, scratch, peer)
                    .await
                    .map(|mut response| {
                      // A server that speaks HTTP/3 too says so, unless
                      // the handler said something else
                      if let Some(alt_svc) = alt_svc {
                        response
                          .headers_mut()
                          .entry(hyper::header::ALT_SVC)
                          .or_insert(alt_svc);
                      }
                      response
                    })
                    .map_err(|ConnectionReset| h2::Error::from(h2::Reason::INTERNAL_ERROR))
                }
              });

              let dropped = connection_ctx.dropped.load(Ordering::SeqCst);
              let mut shutdown = connection_ctx.connection_shutdown.subscribe();
              // On node:http2 servers, an HTTP/2 connection is a session JS
              // hears of right away (ALPN h2, or the h2c preface)
              let (io, http2): (Box<dyn ConnectionIo>, bool) = match tls {
                Some(acceptor) => {
                  // A connection in its handshake is idle: closing the
                  // server closes it, and it has `patience` to finish
                  let handshake = tokio::select! {
                    handshake = acceptor.accept(stream.lingering(true, &connection_peer)) => handshake,
                    _ = shutdown.changed() => return,
                    _ = tokio::time::sleep(patience), if !patience.is_zero() => return,
                  };
                  match handshake {
                    Ok(tls_stream) => {
                      let http2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
                      (Box::new(tls_stream), http2)
                    }
                    // TLS handshake failed - drop the connection
                    Err(_) => return,
                  }
                }
                None => {
                  // What the client starts with says what it speaks, as on
                  // the local transport: the timeouts of HTTP/1 are not
                  // for an HTTP/2 connection, which has its own (see
                  // IdleCheck). A connection that sent nothing yet is
                  // idle: closing the server closes it, and it waits as
                  // long as one that waits for a request head.
                  let http2 = tokio::select! {
                    // A server of HTTP/1.1 only refuses the preface where
                    // it reads it (Http1Io): hyper finds it by itself
                    http2 = stream.starts_http2() => http2 && !http1_only,
                    _ = shutdown.changed() => return,
                    _ = tokio::time::sleep(silent), if !silent.is_zero() => return,
                  };
                  (stream.lingering(false, &connection_peer), http2)
                }
              };
              // HTTP/1 answers say HTTP/1.1 whatever the request's version
              let io: Box<dyn ConnectionIo> = if http2 {
                io
              } else {
                Box::new(Http1Io::new(io, connection_peer.clone(), http1_only))
              };
              let session = (connection_ctx.http2_sessions && http2).then(|| {
                let id = connection_ctx
                  .next_request_id
                  .fetch_add(1, Ordering::SeqCst);
                connection_peer.session.store(id, Ordering::Relaxed);
                let (commands, receiver) = unbounded_channel();
                connection_ctx.sessions.insert(
                  id,
                  SessionHandle {
                    commands,
                    peer: connection_peer.clone(),
                  },
                );
                (id, receiver)
              });
              let (session_id, mut session_commands) = match session {
                Some((id, receiver)) => {
                  notify_js(&connection_ctx, shard, id, SESSION_OPENED).await;
                  (id, Some(receiver))
                }
                None => (0, None),
              };
              // With node:http's request timeouts, the IO goes through a
              // SupervisedIo the timeout check can take back from hyper
              // 'clientError' (HTTP/1 only): the same, for the connections
              // hyper ends over what is no request
              let refuses = !http2
                && connection_ctx.features.load(Ordering::Relaxed) & FEATURE_CLIENT_ERROR != 0;
              if refuses {
                connection_peer
                  .head_overflow
                  .store(HEAD_TOLD, Ordering::Relaxed);
              }
              // Neither is for HTTP/2: what is read of its connection is
              // no request head, and a request under way is not late
              let (io, slot): (Box<dyn ConnectionIo>, Option<IoSlot>) =
                if (client_timeouts.is_some() && !http2) || refuses {
                  let slot: IoSlot = Arc::new(std::sync::Mutex::new(Some(io)));
                  let supervised = SupervisedIo {
                    io: slot.clone(),
                    peer: connection_peer.clone(),
                    context: connection_ctx.clone(),
                    refuses,
                    released: 0,
                  };
                  (Box::new(supervised), Some(slot))
                } else {
                  (io, None)
                };
              let mut check = tokio::time::interval(
                client_timeouts.map_or(Duration::from_secs(3600), |t| t.interval),
              );
              check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
              let mut taken_over = None;
              let mut timed_out = false;
              let mut ended = None;
              // Whether an HTTP/2 connection is idle, every `patience`.
              // An HTTP/1 connection has the keep-alive timeout.
              let mut idle_check = IdleCheck::default();
              let mut leaving = !http2 || patience.is_zero();
              let idle_timer = tokio::time::sleep(patience);
              tokio::pin!(idle_timer);
              // With upgrades: an 'upgrade' or 'connect' request has hyper
              // hand the connection over (see hand_over)
              let connection =
                http_builder.serve_connection_with_upgrades(TokioIo::new(io), service);
              tokio::pin!(connection);
              // Like http.Server.close(): the server is closing, so this
              // new connection closes right away
              if connection_ctx.closing.load(Ordering::SeqCst) {
                connection.as_mut().graceful_shutdown();
              }
              loop {
                // The connection, and after a poll that left it open: what
                // its writer kept as hyper's answer to a refused request
                // was none, the connection goes on. One more poll, whose
                // flush writes it.
                let polled = std::future::poll_fn(|cx| {
                  let poll = connection.as_mut().poll(cx);
                  if refuses && poll.is_pending() {
                    let rare = connection_peer.rare();
                    if rare & RARE_REFUSAL != 0 && rare & RARE_RELEASE == 0 {
                      connection_peer.set_rare(RARE_RELEASE);
                      return connection.as_mut().poll(cx);
                    }
                  }
                  poll
                });
                tokio::select! {
                  result = polled => {
                    ended = Some(result);
                    break;
                  }
                  changed = shutdown.changed() => {
                    if changed.is_err() {
                      let _ = connection.as_mut().await;
                      break;
                    }
                    let mode = *shutdown.borrow_and_update();
                    if mode == CLOSE_ALL || connection_ctx.dropped.load(Ordering::SeqCst) != dropped {
                      break;
                    }
                    // Busy connections stay open (keep-alive included) and
                    // end with their keep-alive timeout, like node:http
                    if mode == CLOSE_IDLE {
                      if connection_peer.busy(&connection_ctx) {
                        connection_peer.kept.store(true, Ordering::Relaxed);
                      } else {
                        connection.as_mut().graceful_shutdown();
                      }
                    }
                  }
                  command = recv_session_command(&mut session_commands) => {
                    match command {
                      // session.close(): GOAWAY, in-flight streams finish
                      // (new ones are refused since the call: SessionHandle)
                      Some(SessionCommand::Close) => {
                        connection.as_mut().graceful_shutdown();
                      }
                      // session.destroy()
                      Some(SessionCommand::Destroy) | None => break,
                    }
                  }
                  _ = idle_timer.as_mut(), if !leaving => {
                    let busy = connection_peer.in_flight.load(Ordering::SeqCst) != 0;
                    let last = *connection_peer.last_request.lock().unwrap();
                    if idle_check.idle(busy, last) {
                      leaving = true;
                      connection.as_mut().graceful_shutdown();
                    } else {
                      idle_timer.as_mut().reset(tokio::time::Instant::now() + patience);
                    }
                  }
                  _ = check.tick(), if client_timeouts.is_some() => {
                    let timeouts = client_timeouts.as_ref().expect("guarded");
                    match connection_peer.expired(&connection_ctx, timeouts) {
                      // No request reached JS: take the connection back
                      // from hyper and let JS answer on it
                      Some(Expired::Head) => {
                        taken_over = slot.as_ref().and_then(|slot| slot.lock().unwrap().take());
                        timed_out = true;
                        break;
                      }
                      Some(Expired::Request(request_id)) => {
                        connection_peer.received();
                        notify_js(&connection_ctx, shard, request_id, REQUEST_TIMED_OUT).await;
                      }
                      None => {}
                    }
                  }
                }
              }
              // What ended the connection, if JS is to answer for it
              // ('clientError'): hyper refused what the client sent, and
              // its own answer was kept; or the client left inside a
              // request head
              let mut client_error = None;
              if refuses {
                let kept = std::mem::take(&mut *connection_peer.refusal.lock().unwrap());
                // A head over maxHeaderSize ended it (refuse_head)
                let overflowed =
                  connection_peer.head_overflow.load(Ordering::Relaxed) == HEAD_OVERFLOWED;
                let code = match &ended {
                  _ if overflowed => Some(CLIENT_ERROR_OVERFLOW),
                  Some(Err(error)) => error
                    .downcast_ref::<hyper::Error>()
                    .and_then(client_error_code),
                  _ => None,
                };
                let io = || slot.as_ref().and_then(|slot| slot.lock().unwrap().take());
                let refused = match code {
                  _ if overflowed => true,
                  Some(CLIENT_ERROR_EOF) => connection_peer.arriving(),
                  Some(_) => !kept.is_empty(),
                  None => false,
                };
                if refused {
                  taken_over = io();
                  client_error = code;
                } else if !kept.is_empty() && ended.is_some() {
                  // Kept bytes of a response whose connection ended since
                  if let Some(mut io) = io() {
                    outlined::spawn(async move {
                      use tokio::io::AsyncWriteExt;
                      if io.write_all(&kept).await.is_ok() {
                        let _ = io.shutdown().await;
                      }
                    });
                  }
                }
              }
              connection_peer.close(&connection_ctx);
              if session_id != 0 {
                connection_ctx.sessions.remove(&session_id);
                notify_js(&connection_ctx, shard, session_id, SESSION_CLOSED).await;
              }
              if let Some(io) = taken_over {
                let id = connection_ctx
                  .next_request_id
                  .fetch_add(1, Ordering::SeqCst);
                let (handle, end) = raw::raw_channel();
                connection_ctx.raw_connections.insert(id, handle);
                let raw_ctx = connection_ctx.clone();
                outlined::spawn(async move {
                  raw::run_raw(io, id, end, raw::NoSink, false, Bytes::new()).await;
                  raw_ctx.raw_connections.remove(&id);
                });
                let marker = match client_error {
                  Some(code) if !timed_out => CLIENT_ERROR_MIN + code,
                  _ => CONNECTION_TIMED_OUT,
                };
                notify_js(&connection_ctx, shard, id, marker).await;
              }
            });
          }
          // No connection this time: the server goes on (see AcceptErrors)
          Err(error) => {
            if let Some(delay) = accept_errors.after(&error) {
              tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown_rx.changed() => break,
              }
            }
          }
        }
      }
      // Still there when close() was not the one to end the loop
      let listener = listening.lock().unwrap().take();
      drop(listener);
    });

    Ok(())
  }

  /// Registers the callbacks that exchangeCb()/readBodiesCb() report to,
  /// each called with (shard, bytesRead); 0 bytes means the server closed.
  /// The bodies callback gets a third argument: the chunks of request
  /// bodies that are not in the bytes read, as an array of Buffers in the
  /// order of their events (length REQUEST_CHUNK_APART), or undefined.
  #[napi(
    ts_args_type = "onHeaders: (shard: number, bytesRead: number) => unknown, onBodies: (shard: number, bytesRead: number, apart?: Array<Buffer>) => unknown"
  )]
  pub fn set_read_callbacks(
    &self,
    on_headers: Function<'_, FnArgs<(u32, u32)>, Unknown<'static>>,
    on_bodies: Function<'_, FnArgs<(u32, u32, Unknown<'static>)>, Unknown<'static>>,
  ) -> Result<()> {
    let callbacks = ReadCallbacks {
      headers: on_headers
        .build_threadsafe_function()
        .callee_handled::<false>()
        .build_callback(read_done)?,
      bodies: on_bodies
        .build_threadsafe_function()
        .callee_handled::<false>()
        .build_callback(bodies_read_done)?,
    };
    *self.read_callbacks.lock().unwrap() = Some(Arc::new(callbacks));
    Ok(())
  }

  /// Whether the read callbacks keep the event loop alive (server.ref() and
  /// server.unref())
  #[napi]
  pub fn set_ref(&self, env: Env, referenced: bool) -> Result<()> {
    match &*self.read_callbacks.lock().unwrap() {
      Some(callbacks) => callbacks.set_ref(&env, referenced),
      None => Ok(()),
    }
  }

  /// exchange() reporting through the headers callback instead of a
  /// promise. Returns false, starting no read, once the server closed.
  #[napi]
  pub fn exchange_cb(
    &self,
    shard: u32,
    response_headers: Buffer,
    response_bodies: Buffer,
    buffer: Buffer,
  ) -> bool {
    self.start_exchange(shard, response_headers, response_bodies, Vec::new(), buffer)
  }

  /// exchange_cb for body events with chunks apart: the events marked
  /// RESPONSE_CHUNK_APART in `response_bodies` are these Buffers, in order.
  /// They are not copied: each stays referenced until its bytes are sent
  /// (like the chunks of node:http, it must not be written to meanwhile).
  #[napi]
  pub fn exchange_cb_apart(
    &self,
    env: Env,
    shard: u32,
    response_headers: Buffer,
    response_bodies: Buffer,
    apart: Vec<Buffer>,
    buffer: Buffer,
  ) -> Result<bool> {
    let apart = self.lend(&env, apart)?;
    Ok(self.start_exchange(shard, response_headers, response_bodies, apart, buffer))
  }

  fn start_exchange(
    &self,
    shard: u32,
    response_headers: Buffer,
    response_bodies: Buffer,
    apart: Vec<Bytes>,
    buffer: Buffer,
  ) -> bool {
    if !response_headers.is_empty() || !response_bodies.is_empty() {
      let _ = self.apply_tx.send(ApplyJob(
        Bytes::copy_from_slice(&response_headers),
        Bytes::copy_from_slice(&response_bodies),
        apart,
      ));
    }
    let Some(callbacks) = self.callbacks() else {
      return false;
    };
    let context = self.context.clone();
    let mut buffer = lend::Borrowed::new(buffer);
    napi::bindgen_prelude::spawn(async move {
      let read = read_headers_batch(&context, shard, buffer.bytes())
        .await
        .unwrap_or(0);
      callbacks.headers.call(
        (shard, read, buffer),
        ThreadsafeFunctionCallMode::NonBlocking,
      );
    });
    true
  }

  /// readBodies() reporting through the bodies callback instead of a
  /// promise. Returns false, starting no read, once the server closed.
  #[napi]
  pub fn read_bodies_cb(&self, shard: u32, buffer: Buffer) -> bool {
    let Some(callbacks) = self.callbacks() else {
      return false;
    };
    let context = self.context.clone();
    let mut buffer = lend::Borrowed::new(buffer);
    napi::bindgen_prelude::spawn(async move {
      let (read, apart) = read_bodies_batch(&context, shard, buffer.bytes())
        .await
        .unwrap_or_default();
      callbacks.bodies.call(
        (shard, read, buffer, apart),
        ThreadsafeFunctionCallMode::NonBlocking,
      );
    });
    true
  }

  /// session.close(): GOAWAY to an HTTP/2 session, whose streams finish
  #[napi]
  pub fn session_close(&self, id: i64) {
    if let Some(session) = self.context.sessions.get(&(id as u64)) {
      session.close();
    }
  }

  /// session.destroy(): drops an HTTP/2 session's connection
  #[napi]
  pub fn session_destroy(&self, id: i64) {
    if let Some(session) = self.context.sessions.get(&(id as u64)) {
      session.destroy();
    }
  }

  /// What the server's listeners ask of its connections: FEATURE_* bits
  #[napi]
  pub fn set_features(&self, features: u32) {
    self
      .context
      .features
      .store(features as u8, Ordering::Relaxed);
  }

  /// Writes interim responses (their bytes: 102, 103) ahead of the
  /// response of request `id`, which was not given yet
  #[napi]
  pub fn write_interim(&self, id: i64, data: Buffer) {
    self.control(id as u64, |control| {
      control.interim.extend_from_slice(&data)
    });
  }

  /// Starts reading the body of request `id`, which waited for it
  /// ('checkContinue'): hyper sends `100 Continue` with the first read
  #[napi]
  pub fn read_body(&self, id: i64) {
    self.control(id as u64, |control| control.read_body = true);
  }

  /// Stops reading the body of request `id` (`paused`), or reads it again:
  /// the back-pressure of a request nobody reads, for the node:http compat
  /// layer. A request that is not paused costs nothing here, and JS reads
  /// again every request it paused, also when it is done with it.
  #[napi]
  pub fn pause_body(&self, id: i64, paused: bool) {
    let context = &self.context;
    let id = id as u64;
    if paused {
      if let dashmap::mapref::entry::Entry::Vacant(entry) = context.paused_bodies.entry(id) {
        entry.insert(None);
        context.paused_count.fetch_add(1, Ordering::SeqCst);
      }
      return;
    }
    if let Some((_, waker)) = context.paused_bodies.remove(&id) {
      context.paused_count.fetch_sub(1, Ordering::SeqCst);
      if let Some(waker) = waker {
        waker.wake();
      }
    }
  }

  fn control(&self, id: RequestId, change: impl FnOnce(&mut Control)) {
    let waker = match self.context.pending_responses.get_mut(&id) {
      // Not after the response: hyper has it, or is about to
      Some(mut pending) if !pending.head_sent => {
        change(pending.control.get_or_insert_with(Default::default));
        pending.waker.take()
      }
      _ => return,
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Writes raw bytes to a connection taken from hyper (the socket of a
  /// 'clientError', 'upgrade' or 'connect'). Returns how many bytes are
  /// queued with them.
  #[napi]
  pub fn raw_write(&self, id: i64, data: Buffer) -> u32 {
    match self.context.raw_connections.get(&(id as u64)) {
      Some(connection) => connection
        .write(Bytes::copy_from_slice(&data))
        .min(u32::MAX as usize) as u32,
      None => 0,
    }
  }

  /// Ends the writes of a raw connection once they are sent
  #[napi]
  pub fn raw_end(&self, id: i64) {
    if let Some(connection) = self.context.raw_connections.get(&(id as u64)) {
      connection.end();
    }
  }

  /// Closes a raw connection (after the writes already queued)
  #[napi]
  pub fn raw_destroy(&self, id: i64) {
    if let Some(connection) = self.context.raw_connections.get(&(id as u64)) {
      connection.destroy();
    }
  }

  /// Asks to hear (RAW_DRAINED) when everything written to a raw
  /// connection is sent. Returns true if it is already: nothing is told.
  #[napi]
  pub fn raw_want_drain(&self, id: i64) -> bool {
    match self.context.raw_connections.get(&(id as u64)) {
      Some(connection) => connection.want_drain(),
      None => true,
    }
  }

  /// Stops or resumes the reads of a raw connection
  #[napi]
  pub fn raw_pause(&self, id: i64, paused: bool) {
    if let Some(connection) = self.context.raw_connections.get(&(id as u64)) {
      connection.pause(paused);
    }
  }

  /// Takes the connection of an 'upgrade' or 'connect' request: from now
  /// on what it receives comes on the body stream under the request's id,
  /// and the raw_* calls write to it. Returns what came with the request
  /// head, and the client's address.
  #[napi]
  pub fn raw_take(&self, id: i64) -> Option<RawTaken> {
    let id = id as u64;
    let (_, pending) = self.context.raw_pending.remove(&id)?;
    let RawPending {
      io,
      head,
      addr,
      shard,
      active,
    } = pending;
    let (handle, end) = raw::raw_channel();
    self.context.raw_connections.insert(id, handle);
    let context = self.context.clone();
    napi::bindgen_prelude::spawn(async move {
      let sink = ShardSink {
        context: context.clone(),
        shard,
        active: std::sync::Mutex::new(Some(active)),
      };
      raw::run_raw(io, id, end, sink, true, Bytes::new()).await;
      context.raw_connections.remove(&id);
    });
    Some(RawTaken {
      head: head.to_vec().into(),
      address: addr.map(|addr| addr.ip().to_string()),
      port: addr.map(|addr| addr.port() as u32),
      family: addr.map(|addr| if addr.is_ipv4() { "IPv4" } else { "IPv6" }.to_string()),
    })
  }

  /// Drops every client connection, in-flight requests included, like
  /// http.Server.closeAllConnections()
  ///
  /// `closing`: close() was called before. Its work starts on another
  /// thread and may come after this call: it then drops the connections
  /// too, where it would let the busy ones finish.
  #[napi]
  pub fn close_all_connections(&self, closing: Option<bool>) {
    if closing == Some(true) {
      self.context.close_all_pending.store(true, Ordering::SeqCst);
    }
    self.context.dropped.fetch_add(1, Ordering::SeqCst);
    self.context.connection_shutdown.send_replace(CLOSE_ALL);
  }

  /// Client address of a request, while its connection serves it (see
  /// `ServerContext::peers`)
  #[napi]
  pub fn peer_address(&self, request_id: i64) -> Option<ServerAddress> {
    let addr = *self.context.peers.get(&(request_id as u64))?;
    Some(ServerAddress {
      port: addr.port() as u32,
      address: addr.ip().to_string(),
      family: if addr.is_ipv4() {
        "IPv4".to_string()
      } else {
        "IPv6".to_string()
      },
    })
  }

  /// Get the server's address
  #[napi]
  pub fn address(&self) -> Result<ServerAddress> {
    let address_lock = self.address.lock().unwrap();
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

  /// The part of http.Server.close() that node:http does before close()
  /// returns: the connections without a response under way are told to
  /// close. `busy_requests` lists the requests whose response JS has not
  /// finished. Call close() right after it.
  ///
  /// It runs on the JS thread, so what JS knew when it called close() is
  /// the line between two kinds of requests that JS has not seen:
  /// - one that arrives after this call is judged here: on a connection
  ///   that had a response under way it goes to JS, marked
  ///   SPECIAL_AFTER_CLOSE; on any other it gets no answer, like on
  ///   node:http, which destroyed that connection;
  /// - one that arrived before it and was on its way to JS is not marked.
  ///   Requests of a connection are served one at a time, so its
  ///   connection had no response under way: JS drops it when it reads it.
  #[napi]
  pub fn close_idle(&self, busy_requests: Vec<i64>) {
    *self.context.close_busy.lock().unwrap() =
      Some(busy_requests.into_iter().map(|id| id as u64).collect());
    self.context.close_begun.store(true, Ordering::SeqCst);
    self.context.closing.store(true, Ordering::SeqCst);
    self.tell_connections_to_close();
  }

  fn tell_connections_to_close(&self) {
    let mode = if self.context.close_all_pending.swap(false, Ordering::SeqCst) {
      CLOSE_ALL
    } else {
      CLOSE_IDLE
    };
    self.context.connection_shutdown.send_replace(mode);
  }

  /// The part of close() that cannot wait: the listening socket is closed
  /// when this returns, and the path of a Unix socket removed, so that
  /// another server can listen there right away, as after
  /// net.Server.close(). The accept loop sees that the listener is gone
  /// and ends. Nothing happens the second time.
  #[napi]
  pub fn stop_accepting(&self) {
    // tokio deregisters it from the reactor wherever it is dropped
    let listening = self.listener.lock().unwrap().clone();
    let listener = listening.lock().unwrap().take();
    drop(listener);
    if let Some(path) = self.socket_path.lock().unwrap().take() {
      let _ = std::fs::remove_file(path);
    }
    // The accept loop, and the HTTP/3 one
    let mut registry = SERVER_REGISTRY.lock().unwrap();
    if let Some(tx) = registry.remove(&self.server_id) {
      let _ = tx.send(true);
    }
  }

  /// Close the server
  #[napi]
  ///
  /// Like http.Server.close(): stops accepting, closes idle connections and
  /// resolves once the in-flight requests are done and every connection
  /// closed. JS keeps serving those requests meanwhile.
  ///
  /// `busy_requests` lists the requests whose response JS has not finished:
  /// connections serving other requests count as idle and close.
  pub async fn close(&self, busy_requests: Option<Vec<i64>>) -> Result<()> {
    // After close_idle(), the connections have heard of it already
    let begun = self.context.close_begun.swap(false, Ordering::SeqCst);
    if !begun {
      *self.context.close_busy.lock().unwrap() =
        busy_requests.map(|ids| ids.into_iter().map(|id| id as u64).collect());
    }

    // JS did this before it called (see stop_accepting): once more for a
    // caller that did not
    self.stop_accepting();

    if !begun {
      self.context.closing.store(true, Ordering::SeqCst);
      self.tell_connections_to_close();
    }
    wait_for_connections(&self.context).await;
    // HTTP/3: until its UDP socket is closed
    let http3_done = self.http3_done.lock().unwrap().take();
    if let Some(done) = http3_done {
      let _ = done.await;
    }
    // What is left of the raw connections: those whose client ended its
    // side, which JS could still write to
    for connection in self.context.raw_connections.iter() {
      connection.destroy();
    }

    // Signal shutdown to context
    self.context.shutdown_flag.store(true, Ordering::SeqCst);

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

    *self.address.lock().unwrap() = None;
    // The reads in flight returned 0 (closed readers) and hold their own
    // reference: once they report, nothing keeps the event loop alive
    self.read_callbacks.lock().unwrap().take();
    if let Some(path) = self.socket_path.lock().unwrap().take() {
      let _ = std::fs::remove_file(path);
    }

    Ok(())
  }

  /// Response heads and bodies in one call: what JS sends outside an
  /// exchange call, for the responses it did not answer while their request
  /// was dispatched (after a timer, a promise, I/O).
  /// Heads: [request_id: u64, status: u16, header_count: u16, headers...]...
  /// Bodies: [request_id: u64, len: u32, data]..., where len == 0 ends the
  /// response.
  ///
  /// A response whose head and whole body are in the call reaches hyper as
  /// one message, like in an exchange call (see apply_responses_joint): it
  /// leaves in one write, with a Content-Length. A head sent in a call of
  /// its own is on its way before the body arrives, and the body follows
  /// in chunks.
  ///
  /// Both buffers are copied and queued before returning (so they can be
  /// reused right away), and applied off the JS thread in call order:
  /// chunks of one response that span several calls reach hyper in that
  /// order.
  #[napi]
  pub fn write_responses(&self, headers: Buffer, bodies: Buffer) {
    self.queue_responses(headers, bodies, Vec::new());
  }

  /// write_responses with chunks apart (see exchange_cb_apart)
  #[napi]
  pub fn write_responses_apart(
    &self,
    env: Env,
    headers: Buffer,
    bodies: Buffer,
    apart: Vec<Buffer>,
  ) -> Result<()> {
    let apart = self.lend(&env, apart)?;
    self.queue_responses(headers, bodies, apart);
    Ok(())
  }

  fn queue_responses(&self, headers: Buffer, bodies: Buffer, apart: Vec<Bytes>) {
    if !headers.is_empty() || !bodies.is_empty() {
      let _ = self.apply_tx.send(ApplyJob(
        Bytes::copy_from_slice(&headers),
        Bytes::copy_from_slice(&bodies),
        apart,
      ));
    }
  }

  /// Combined response-delivery + headers-read call (fast path).
  /// Applies any piggybacked response headers/bodies first, then performs the
  /// same batched read as read_headers. A handler that responds synchronously
  /// during batch processing therefore costs no extra native round trip.
  ///
  /// The responses are queued before the call returns, like with
  /// write_responses, so both apply in call order.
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
      let _ = self.apply_tx.send(ApplyJob(
        Bytes::copy_from_slice(&response_headers),
        Bytes::copy_from_slice(&response_bodies),
        Vec::new(),
      ));
    }

    let context = self.context.clone();
    let mut buffer = buffer;
    env.spawn_future(async move { read_headers_batch(&context, shard, buffer.as_mut()).await })
  }
}

/// The read of readBodiesCb: waits for the next batch of request body
/// events. Waits indefinitely for the first byte, then takes what is
/// there already (the end of a body is written right behind its last
/// chunk) and what the connections that are ready add to it, up to
/// min_bytes or for max_wait_us at most.
/// Returns the bytes read, 0 only at shutdown, and the chunks that came
/// apart from the events (see MpscWriter::write_apart).
///
/// SAFETY: this uses UnsafeCell because it is only called from
/// single-threaded JS: one read per shard is in flight at a time.
async fn read_bodies_batch(
  context: &ServerContext,
  shard: u32,
  buf: &mut [u8],
) -> Result<(u32, Vec<Bytes>)> {
  use futures::FutureExt;

  // Check shutdown first - return 0 immediately
  if context.shutdown_flag.load(Ordering::SeqCst) {
    return Ok((0, Vec::new()));
  }

  let min_bytes = context.request_bodies_batch_min_bytes;
  let max_wait = Duration::from_micros(context.request_bodies_batch_max_wait_us);

  let shard = context
    .shards
    .get(shard as usize)
    .ok_or_else(|| Error::from_reason("Invalid shard index"))?;
  // SAFETY: Each shard's reader is only used by that shard's JS read loop,
  // one in-flight read at a time
  let reader = unsafe { &mut *shard.bodies_reader.get() };
  // Only what is Sync of the shard is kept across the reads
  let urgent = &shard.bodies_urgent;

  // Wait indefinitely for the first byte (no timeout)
  // This prevents returning 0 when there's no data yet
  let mut total_read = match reader.read(buf).await {
    // EOF (stream closed) or error: what came apart goes with the stream
    Ok(0) | Err(_) => return Ok((0, Vec::new())),
    Ok(n) => n,
  };
  let start = Instant::now();
  let mut turns = 0;

  // The events that come with the first one: see read_headers_batch
  loop {
    let before = total_read + reader.apart_bytes();
    // What was written since, without waiting for it
    while total_read < buf.len() {
      match reader.read(&mut buf[total_read..]).now_or_never() {
        Some(Ok(n)) if n > 0 => total_read += n,
        _ => break,
      }
    }
    // A chunk that came apart weighs what it would in the batch
    let read = total_read + reader.apart_bytes();
    if read >= min_bytes
      || total_read == buf.len()
      || (turns > 0 && read == before)
      || context.shutdown_flag.load(Ordering::SeqCst)
      || urgent.swap(false, Ordering::Relaxed)
      || start.elapsed() >= max_wait
    {
      break;
    }
    tokio::task::yield_now().await;
    turns += 1;
  }

  Ok((total_read as u32, reader.take_apart()))
}

/// The read half of exchange: waits for the next batch of request headers
async fn read_headers_batch(context: &ServerContext, shard: u32, buf: &mut [u8]) -> Result<u32> {
  use futures::FutureExt;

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

  let mut total_read = match reader.read(buf).await {
    Ok(0) | Err(_) => return Ok(0),
    Ok(n) => n,
  };
  let start = Instant::now();
  let mut turns = 0;

  // The requests that come with the first one go to JS in the same call.
  // Not by waiting for them: a timer of tokio has a resolution of a
  // millisecond, so the 50 microseconds of max_wait were one to two
  // milliseconds for every request that came alone. The connections that
  // are ready get a turn of the scheduler instead (yield_now), and the
  // batch leaves when a turn added nothing to it.
  loop {
    let before = total_read;
    // What was written since, without waiting for it
    while total_read < buf.len() {
      match reader.read(&mut buf[total_read..]).now_or_never() {
        Some(Ok(n)) if n > 0 => total_read += n,
        _ => break,
      }
    }
    if total_read >= min_bytes
      || total_read == buf.len()
      || (turns > 0 && total_read == before)
      || context.shutdown_flag.load(Ordering::SeqCst)
      || start.elapsed() >= max_wait
    {
      break;
    }
    tokio::task::yield_now().await;
    turns += 1;
  }

  Ok(total_read as u32)
}

/// Send body chunks into one request's channel, handling the end signal and
/// cleanup. Synchronous:
/// the sender never leaves the entry, so overlapping calls cannot lose
/// chunks, and chunks are queued in the order the calls are made.
fn apply_body_chunks(context: &ServerContext, request_id: RequestId, body: BodyChunks) {
  let should_remove = {
    let Some(mut pending) = context.pending_responses.get_mut(&request_id) else {
      return;
    };
    ensure_channel(&mut pending);
    let end = body.end;
    if let Some(tx) = &pending.body_tx {
      body.send(tx);
    }
    if end == BodyEnd::Open {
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

/// Applies the response data of one native call. When a request's head AND
/// its complete body arrive together, the whole response is sent through the
/// oneshot as ResponseMsg::Complete and hyper serves a plain Bytes body -
/// the per-request simplex stream is never touched (direct-call fast path).
fn apply_responses_joint(
  context: &ServerContext,
  h_data: &[u8],
  b_data: Bytes,
  apart: Vec<Bytes>,
) -> Result<()> {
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
    // An error in the batch: nothing of it is acted upon, its heads neither
    parse_response_bodies_apart(b_data, apart.into_iter())?
  };

  // Group body chunks per request
  let mut body_map: HashMap<RequestId, BodyChunks> = HashMap::new();
  for (request_id, len, data) in bodies {
    body_map.entry(request_id).or_default().push(len, data);
  }

  let mut to_cleanup = Vec::new();
  for (request_id, head) in heads {
    match body_map.remove(&request_id) {
      Some(BodyChunks {
        chunks,
        end: BodyEnd::End,
        trailers: None,
        want_drain: _,
      }) => {
        // Fast path: complete response in this exchange. Delivered via the
        // slot; the hyper task removes the entry after taking the message.
        let mut chunks = chunks;
        if chunks.len() > 1 && chunks.iter().map(Bytes::len).sum::<usize>() > JOINED_MAX {
          deliver_response(context, request_id, ResponseMsg::Parts(head, chunks));
          continue;
        }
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
  for (request_id, body) in body_map {
    apply_body_chunks(context, request_id, body);
  }

  Ok(())
}

#[cfg(test)]
mod crypto_provider_tests {
  use super::*;
  use tokio_rustls::rustls::NamedGroup;

  /// The post-quantum hybrid comes first, and the classical groups that
  /// every peer knows are there
  #[test]
  fn offers_the_post_quantum_hybrid_first() {
    let groups: Vec<NamedGroup> = crypto_provider()
      .kx_groups
      .iter()
      .map(|group| group.name())
      .collect();
    assert_eq!(groups[0], NamedGroup::X25519MLKEM768);
    for classical in [
      NamedGroup::X25519,
      NamedGroup::secp256r1,
      NamedGroup::secp384r1,
    ] {
      assert!(groups.contains(&classical), "{classical:?} is missing");
    }
  }
}

#[cfg(test)]
mod bind_tests {
  use super::*;
  use std::cell::Cell;
  use std::io::ErrorKind;

  /// Windows keeps ranges of UDP ports to itself (bind fails with
  /// WSAEACCES, 10013), and the TCP ports it hands out can all be in one
  fn refused_once(kind: ErrorKind) -> (std::net::TcpListener, std::net::UdpSocket) {
    let refused = Cell::new(false);
    let (listener, socket) = bind_tcp_and_udp("127.0.0.1", 0, true, false, |addr| {
      if !refused.replace(true) {
        return Err(kind.into());
      }
      std::net::UdpSocket::bind(addr)
    })
    .expect("another port is tried");
    (listener, socket.expect("HTTP/3 has a UDP socket"))
  }

  #[test]
  fn port_0_survives_a_udp_port_that_may_not_be_used() {
    let (listener, socket) = refused_once(ErrorKind::PermissionDenied);
    assert_eq!(
      listener.local_addr().unwrap().port(),
      socket.local_addr().unwrap().port()
    );
  }

  #[test]
  fn port_0_survives_a_udp_port_that_is_taken() {
    let (listener, socket) = refused_once(ErrorKind::AddrInUse);
    assert_eq!(
      listener.local_addr().unwrap().port(),
      socket.local_addr().unwrap().port()
    );
  }

  /// After a refusal the UDP socket picks the port: the system knows
  /// which UDP ports it allows
  #[test]
  fn after_a_refusal_the_udp_socket_picks_the_port() {
    let asked = std::cell::RefCell::new(Vec::new());
    let refused = Cell::new(false);
    bind_tcp_and_udp("127.0.0.1", 0, true, false, |addr| {
      asked.borrow_mut().push(addr.port());
      if !refused.replace(true) {
        return Err(ErrorKind::PermissionDenied.into());
      }
      std::net::UdpSocket::bind(addr)
    })
    .expect("another port is tried");
    let asked = asked.into_inner();
    assert_eq!(asked.len(), 2);
    assert_ne!(asked[0], 0);
    assert_eq!(asked[1], 0);
  }

  #[test]
  fn a_port_that_was_asked_for_is_not_replaced() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    drop(taken);
    let result = bind_tcp_and_udp("127.0.0.1", port, true, false, |_| {
      Err(ErrorKind::PermissionDenied.into())
    });
    assert!(result.is_err());
  }
}

#[cfg(test)]
mod idle_check_tests {
  use super::{patience, IdleCheck};
  use std::time::Duration;

  #[test]
  fn a_connection_that_does_nothing_is_idle_at_the_first_look() {
    let mut check = IdleCheck::default();
    assert!(check.idle(false, None));
  }

  #[test]
  fn a_request_since_the_last_look_is_not_idle() {
    let mut check = IdleCheck::default();
    assert!(!check.idle(false, Some(1)));
    assert!(!check.idle(false, Some(2)));
    assert!(check.idle(false, Some(2)));
  }

  #[test]
  fn a_response_under_way_is_not_idle_and_neither_is_the_look_after_it() {
    let mut check = IdleCheck::default();
    assert!(!check.idle(true, Some(1)));
    assert!(!check.idle(true, Some(1)));
    // It ended since the last look, a moment ago for all the check knows
    assert!(!check.idle(false, Some(1)));
    assert!(check.idle(false, Some(1)));
  }

  #[test]
  fn the_headers_timeout_comes_before_the_keep_alive_timeout() {
    let (headers, keep_alive) = (Duration::from_secs(60), Duration::from_secs(5));
    assert_eq!(patience(headers, keep_alive), headers);
    assert_eq!(patience(Duration::ZERO, keep_alive), keep_alive);
    assert_eq!(patience(Duration::ZERO, Duration::ZERO), Duration::ZERO);
  }
}

#[cfg(test)]
mod accept_error_tests {
  use super::AcceptErrors;
  use std::io::{Error, ErrorKind};
  use std::time::Duration;

  #[test]
  fn an_error_of_one_connection_does_not_delay_the_next() {
    let mut errors = AcceptErrors::default();
    for kind in [
      ErrorKind::ConnectionAborted,
      ErrorKind::ConnectionReset,
      ErrorKind::Interrupted,
    ] {
      assert_eq!(errors.after(&Error::from(kind)), None, "{kind:?}");
    }
  }

  #[cfg(unix)]
  #[test]
  fn running_out_of_descriptors_or_memory_waits_longer_every_time() {
    // EMFILE, ENFILE, ENOBUFS, ENOMEM on Linux and macOS
    for code in [24, 23, 105, 55, 12] {
      let mut errors = AcceptErrors::default();
      let error = Error::from_raw_os_error(code);
      let mut last = Duration::ZERO;
      for _ in 0..20 {
        let delay = errors.after(&error).expect("a wait");
        assert!(delay >= last && delay >= Duration::from_millis(1));
        assert!(delay <= Duration::from_millis(100));
        last = delay;
      }
      assert_eq!(last, Duration::from_millis(100));
      // A connection later, the first wait is short again
      errors.accepted();
      assert_eq!(errors.after(&error), Some(Duration::from_millis(1)));
    }
  }

  #[test]
  fn an_error_that_is_not_known_waits_too() {
    let mut errors = AcceptErrors::default();
    assert_eq!(
      errors.after(&Error::other("what")),
      Some(Duration::from_millis(1))
    );
  }
}

#[cfg(test)]
mod response_head_tests {
  use super::*;

  /// A header as JS writes it (writeHeaderList in batched.js): the name
  /// after its length in 16 bits, the value after its own in 32
  fn header(buffer: &mut Vec<u8>, name: &str, value: &[u8]) {
    buffer.extend_from_slice(&(name.len() as u16).to_le_bytes());
    buffer.extend_from_slice(name.as_bytes());
    buffer.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buffer.extend_from_slice(value);
  }

  /// Two heads: 200 with two headers, 404 with none
  fn heads() -> Vec<u8> {
    let mut buffer = Vec::new();
    buffer.extend_from_slice(&7u64.to_le_bytes());
    buffer.extend_from_slice(&200u16.to_le_bytes());
    buffer.extend_from_slice(&2u16.to_le_bytes());
    for (name, value) in [("content-type", "text/plain"), ("x-empty", "")] {
      header(&mut buffer, name, value.as_bytes());
    }
    buffer.extend_from_slice(&8u64.to_le_bytes());
    buffer.extend_from_slice(&404u16.to_le_bytes());
    buffer.extend_from_slice(&0u16.to_le_bytes());
    buffer
  }

  /// A response of a batch in one shape for both kinds: its head, with the
  /// headers a whole response gives its connection, and its body if it
  /// came with it
  fn eager(arrived: Arrived) -> (ResponseHead, Option<Bytes>) {
    match arrived {
      Arrived::Head(head) => (head, None),
      Arrived::Whole {
        status,
        bytes,
        body_at,
      } => {
        let mut map = hyper::HeaderMap::new();
        append_response_headers(&bytes, &mut map);
        let headers = map
          .iter()
          .map(|(name, value)| (name.clone(), value.clone()))
          .collect();
        ((status, headers), Some(bytes.slice(body_at..)))
      }
    }
  }

  /// The heads of a batch of the thread's own servers, without their bodies
  fn parse_response_headers_bytes(buffer: &Bytes) -> Result<Vec<(u64, ResponseHead)>> {
    let mut heads = Vec::new();
    for_each_response(buffer, |id, arrived| heads.push((id, eager(arrived).0)))?;
    Ok(heads)
  }

  /// `id`'s head with the status `status` and one header, as JS writes it
  fn head(buffer: &mut Vec<u8>, id: u64, status: u16) {
    buffer.extend_from_slice(&id.to_le_bytes());
    buffer.extend_from_slice(&status.to_le_bytes());
    buffer.extend_from_slice(&1u16.to_le_bytes());
    header(buffer, "x-id", id.to_string().as_bytes());
  }

  fn body(buffer: &mut Vec<u8>, data: &[u8]) {
    buffer.extend_from_slice(&(data.len() as u32).to_le_bytes());
    buffer.extend_from_slice(data);
  }

  /// One head with these headers, as JS writes it
  fn head_with(headers: &[(&str, &[u8])]) -> Bytes {
    response_with(200, headers)
  }

  /// A whole response with these headers and no body, as JS writes it
  fn whole_with(headers: &[(&str, &[u8])]) -> Bytes {
    let mut buffer = response_with(200 | RESPONSE_COMPLETE, headers).to_vec();
    body(&mut buffer, b"");
    Bytes::from(buffer)
  }

  fn response_with(status: u16, headers: &[(&str, &[u8])]) -> Bytes {
    let mut buffer = Vec::new();
    buffer.extend_from_slice(&1u64.to_le_bytes());
    buffer.extend_from_slice(&status.to_le_bytes());
    buffer.extend_from_slice(&(headers.len() as u16).to_le_bytes());
    for (name, value) in headers {
      header(&mut buffer, name, value);
    }
    Bytes::from(buffer)
  }

  /// The headers of a response with `headers`, as text: the same whether
  /// its head comes alone or with its body
  fn parsed(headers: &[(&str, &[u8])]) -> Vec<(String, Vec<u8>)> {
    let [alone, whole] = [head_with(headers), whole_with(headers)].map(|batch| {
      let heads = parse_response_headers_bytes(&batch).unwrap();
      assert_eq!(heads.len(), 1);
      heads[0]
        .1
         .1
        .iter()
        .map(|(name, value)| (name.as_str().to_string(), value.as_bytes().to_vec()))
        .collect::<Vec<_>>()
    });
    assert_eq!(alone, whole, "a head alone and a whole response");
    alone
  }

  fn text(headers: &[(&str, &[u8])]) -> Vec<(String, Vec<u8>)> {
    headers
      .iter()
      .map(|(name, value)| (name.to_ascii_lowercase(), value.to_vec()))
      .collect()
  }

  #[test]
  fn headers_parse_the_same_however_often_they_repeat() {
    let long = [b'v'; 300];
    let headers: [(&str, &[u8]); 6] = [
      ("content-type", b"text/plain"),
      ("x-custom-name", b"custom value"),
      ("x-empty", b""),
      ("x-long", &long),
      ("x-utf8", "caf\u{e9}".as_bytes()),
      ("a", b"b"),
    ];
    for _ in 0..5 {
      assert_eq!(parsed(&headers), text(&headers));
    }
  }

  #[test]
  fn headers_that_differ_in_one_byte_are_told_apart() {
    // Same lengths, same first and last bytes
    let variants: [[(&str, &[u8]); 1]; 6] = [
      [("x-request-kind", b"alpha-0000-omega")],
      [("x-request-kind", b"alpha-0001-omega")],
      [("x-request-kind", b"alpha-0010-omega")],
      [("x-request-kinD", b"alpha-0000-omega")],
      [("x-reQuest-kind", b"alpha-0000-omega")],
      [("y-request-kind", b"alpha-0000-omegb")],
    ];
    // Every one after every other one, several times: remembered or not
    for round in 0..6 {
      for step in 0..variants.len() * 3 {
        let headers = &variants[(step * (round + 1)) % variants.len()];
        assert_eq!(parsed(headers), text(headers), "round {round} step {step}");
      }
    }
  }

  #[test]
  fn many_different_headers_do_not_mix() {
    // More values than are remembered, each asked for several times
    for round in 0..4 {
      for n in 0..2000u32 {
        let value = format!("value-{n:05}-{}", n.wrapping_mul(2654435761));
        let name = format!("x-header-{}", n % 7);
        let headers = [(name.as_str(), value.as_bytes())];
        assert_eq!(parsed(&headers), text(&headers), "round {round} n {n}");
        assert_eq!(
          parsed(&headers),
          text(&headers),
          "round {round} n {n} again"
        );
      }
    }
  }

  #[test]
  fn invalid_headers_are_dropped_every_time() {
    let headers: [(&str, &[u8]); 4] = [
      ("x-good", b"fine"),
      ("x-bad-value", b"line\nbreak"),
      ("bad name", b"value"),
      ("x-also-good", b"fine too"),
    ];
    let kept: [(&str, &[u8]); 2] = [("x-good", b"fine"), ("x-also-good", b"fine too")];
    for _ in 0..5 {
      assert_eq!(parsed(&headers), text(&kept));
    }
  }

  #[test]
  fn remembered_headers_do_not_keep_their_batch() {
    let headers: [(&str, &[u8]); 2] = [("content-type", b"text/html"), ("x-kept", b"no")];
    for _ in 0..5 {
      for batch in [head_with(&headers), whole_with(&headers)] {
        let heads = parse_response_headers_bytes(&batch).unwrap();
        assert_eq!(heads[0].1 .1.len(), 2);
        drop(heads);
        assert!(batch.is_unique(), "nothing else holds the batch");
      }
    }
  }

  #[test]
  fn whole_responses_carry_their_body_after_their_head() {
    let mut buffer = Vec::new();
    head(&mut buffer, 7, 200 | RESPONSE_COMPLETE);
    body(&mut buffer, b"hello");
    // A head alone: its body is on the bodies stream
    head(&mut buffer, 8, 404);
    head(&mut buffer, 9, 204 | RESPONSE_COMPLETE);
    body(&mut buffer, b"");
    head(&mut buffer, 10, 999 | RESPONSE_COMPLETE);
    body(&mut buffer, &[0, 255, 10]);

    let mut seen = Vec::new();
    for_each_response(&Bytes::from(buffer), |id, arrived| {
      let ((status, headers), body) = eager(arrived);
      assert_eq!(headers.len(), 1);
      assert_eq!(headers[0].1, id.to_string().as_str());
      seen.push((id, status, body));
    })
    .unwrap();
    assert_eq!(
      seen,
      vec![
        (7, 200, Some(Bytes::from_static(b"hello"))),
        (8, 404, None),
        (9, 204, Some(Bytes::new())),
        (10, 999, Some(Bytes::from_static(&[0, 255, 10]))),
      ]
    );
  }

  #[test]
  fn a_whole_response_outlives_the_batch_it_came_in() {
    let mut seen = Vec::new();
    {
      let mut buffer = Vec::new();
      head(&mut buffer, 1, 200 | RESPONSE_COMPLETE);
      body(&mut buffer, b"kept");
      let buffer = Bytes::from(buffer);
      for_each_response(&buffer, |_, arrived| seen.push(eager(arrived))).unwrap();
    }
    let ((status, headers), body) = seen.pop().unwrap();
    assert_eq!(status, 200);
    assert_eq!(headers[0].1, "1");
    assert_eq!(body, Some(Bytes::from_static(b"kept")));
  }

  #[test]
  fn a_whole_response_keeps_its_headers_as_they_came() {
    let headers: [(&str, &[u8]); 4] = [
      ("set-cookie", b"a=1"),
      ("content-type", b"text/plain"),
      ("set-cookie", b"b=2"),
      ("x-empty", b""),
    ];
    let mut buffer = response_with(201 | RESPONSE_COMPLETE, &headers).to_vec();
    body(&mut buffer, b"made");
    let mut seen = Vec::new();
    for_each_response(&Bytes::from(buffer), |id, arrived| seen.push((id, arrived))).unwrap();
    let [(
      1,
      Arrived::Whole {
        status: 201,
        bytes,
        body_at,
      },
    )] = &seen[..]
    else {
      panic!("one whole response");
    };
    assert_eq!(&bytes[*body_at..], b"made");
    // Nothing was made of the headers yet: their count, then the first name
    assert_eq!(&bytes[..4], &[4, 0, 10, 0]);

    // Appended to what the map holds, every value of a repeated name
    let mut map = hyper::HeaderMap::new();
    map.insert("x-before", HeaderValue::from_static("kept"));
    for _ in 0..3 {
      map.clear();
      map.insert("x-before", HeaderValue::from_static("kept"));
      append_response_headers(bytes, &mut map);
      assert_eq!(map.len(), 5);
      assert_eq!(map["x-before"], "kept");
      assert_eq!(map["content-type"], "text/plain");
      assert_eq!(map["x-empty"], "");
      let cookies: Vec<_> = map.get_all("set-cookie").iter().collect();
      assert_eq!(cookies, ["a=1", "b=2"]);
    }
  }

  #[test]
  fn a_whole_response_without_headers_adds_none() {
    let mut buffer = response_with(204 | RESPONSE_COMPLETE, &[]).to_vec();
    body(&mut buffer, b"");
    let mut map = hyper::HeaderMap::new();
    for_each_response(&Bytes::from(buffer), |_, arrived| {
      let Arrived::Whole { bytes, body_at, .. } = arrived else {
        panic!("a whole response");
      };
      append_response_headers(&bytes, &mut map);
      assert_eq!(bytes.len(), body_at);
    })
    .unwrap();
    assert!(map.is_empty());
  }

  #[test]
  fn a_whole_response_cut_short_is_an_error() {
    let mut whole = Vec::new();
    head(&mut whole, 1, 200 | RESPONSE_COMPLETE);
    body(&mut whole, b"hello");
    // Without the body's last byte, without its length's, without both,
    // and then into the head: its header's value, the value's length, its
    // name, the name's length, the count of its headers
    for cut in [1, 5, 6, 9, 10, 11, 14, 15, 18, 19, 20, 21, 22, 23] {
      let buffer = Bytes::copy_from_slice(&whole[..whole.len() - cut]);
      assert!(
        for_each_response(&buffer, |_, _| {}).is_err(),
        "cut by {cut}"
      );
    }
    assert!(for_each_response(&Bytes::from(whole), |_, _| {}).is_ok());
  }

  #[test]
  fn heads_parse_the_same_from_a_slice_and_from_shared_bytes() {
    let buffer = heads();
    let copied = parse_response_headers_buffer(&buffer).unwrap();
    let shared = parse_response_headers_bytes(&Bytes::from(buffer)).unwrap();
    assert_eq!(copied, shared);
    assert_eq!(shared.len(), 2);
    let (id, (status, headers)) = &shared[0];
    assert_eq!((*id, *status), (7, 200));
    assert_eq!(headers[0].0, "content-type");
    assert_eq!(headers[0].1, "text/plain");
    assert_eq!(headers[1].1, "");
    assert_eq!(shared[1], (8, (404, vec![])));
  }

  #[test]
  fn header_values_outlive_the_batch_they_came_in() {
    let shared = {
      let buffer = Bytes::from(heads());
      parse_response_headers_bytes(&buffer).unwrap()
    };
    assert_eq!(shared[0].1 .1[0].1, "text/plain");
  }

  #[test]
  fn invalid_header_values_are_dropped_either_way() {
    let mut buffer = Vec::new();
    buffer.extend_from_slice(&1u64.to_le_bytes());
    buffer.extend_from_slice(&200u16.to_le_bytes());
    buffer.extend_from_slice(&2u16.to_le_bytes());
    for (name, value) in [("x-bad", &b"line\nbreak"[..]), ("x-good", &b"fine"[..])] {
      header(&mut buffer, name, value);
    }
    let copied = parse_response_headers_buffer(&buffer).unwrap();
    let shared = parse_response_headers_bytes(&Bytes::from(buffer)).unwrap();
    assert_eq!(copied, shared);
    assert_eq!(shared[0].1 .1.len(), 1);
    assert_eq!(shared[0].1 .1[0].0, "x-good");
  }

  #[test]
  fn a_recycled_header_list_carries_nothing_over() {
    let buffer = Bytes::from(heads());
    let first = parse_response_headers_bytes(&buffer).unwrap();
    let expected = first.clone();
    // Given back still full, then empty
    for (_, (_, list)) in first {
      recycle_header_list(list);
    }
    let kept = HEADER_LISTS.with(|lists| lists.borrow().len());
    assert_eq!(
      kept, 1,
      "the list of the head without headers has nothing to keep"
    );
    for _ in 0..3 {
      let again = parse_response_headers_bytes(&buffer).unwrap();
      assert_eq!(again, expected);
      for (_, (_, mut list)) in again {
        list.clear();
        recycle_header_list(list);
      }
    }
    assert_eq!(HEADER_LISTS.with(|lists| lists.borrow().len()), 1);
  }

  #[test]
  fn long_header_lists_and_too_many_are_not_kept() {
    HEADER_LISTS.with(|lists| lists.borrow_mut().clear());
    recycle_header_list(Vec::with_capacity(HEADER_LIST_KEPT_CAPACITY + 1));
    assert_eq!(HEADER_LISTS.with(|lists| lists.borrow().len()), 0);
    for _ in 0..HEADER_LISTS_KEPT + 10 {
      recycle_header_list(Vec::with_capacity(4));
    }
    assert_eq!(
      HEADER_LISTS.with(|lists| lists.borrow().len()),
      HEADER_LISTS_KEPT
    );
    HEADER_LISTS.with(|lists| lists.borrow_mut().clear());
  }

  #[test]
  fn truncated_heads_are_errors() {
    let buffer = heads();
    for end in [3, 9, 11, 14, 30] {
      assert!(parse_response_headers_bytes(&Bytes::copy_from_slice(&buffer[..end])).is_err());
    }
  }

  #[test]
  fn lengths_are_as_wide_as_what_they_count() {
    // Around what 8 and 16 bits count, and past it: a length cut to such a
    // field had the rest of its value read as more headers and responses
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut random = move |below: usize| {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      (state % below as u64) as usize
    };
    let name_lengths = [1, 2, 63, 64, 96, 254, 255, 256, 257, 1000, 65_534, 65_535];
    let value_lengths = [
      0, 1, 93, 94, 254, 255, 256, 257, 65_534, 65_535, 65_536, 65_537, 70_000, 200_000,
    ];
    for round in 0..60 {
      let count = [0, 1, 2, 3, 8, 40][random(6)];
      let headers: Vec<(String, Vec<u8>)> = (0..count)
        .map(|i| {
          let name_len = if random(4) == 0 {
            name_lengths[random(name_lengths.len())]
          } else {
            1 + random(24)
          };
          let value_len = if random(4) == 0 {
            value_lengths[random(value_lengths.len())]
          } else {
            random(60)
          };
          let letter = b'a' + (i % 26) as u8;
          let mut name = format!("x{i}-").into_bytes();
          name.resize(name_len.max(name.len()), letter);
          (String::from_utf8(name).unwrap(), vec![letter; value_len])
        })
        .collect();
      let borrowed: Vec<(&str, &[u8])> = headers
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_slice()))
        .collect();

      // A head alone, read both ways, and a whole response between two
      // others: each is read to its last byte and no further
      let alone = response_with(200, &borrowed);
      let copied = parse_response_headers_buffer(&alone).unwrap();
      let shared = parse_response_headers_bytes(&alone).unwrap();
      assert_eq!(copied, shared, "round {round}");
      let mut batch = Vec::new();
      head(&mut batch, 5, 201 | RESPONSE_COMPLETE);
      body(&mut batch, b"before");
      let mut middle = response_with(202 | RESPONSE_COMPLETE, &borrowed).to_vec();
      middle[..8].copy_from_slice(&6u64.to_le_bytes());
      batch.extend_from_slice(&middle);
      body(&mut batch, b"the body");
      head(&mut batch, 7, 203 | RESPONSE_COMPLETE);
      body(&mut batch, b"after");
      let mut seen = Vec::new();
      for_each_response(&Bytes::from(batch), |id, arrived| {
        seen.push((id, eager(arrived)))
      })
      .unwrap();
      assert_eq!(seen.len(), 3, "round {round}");
      assert_eq!(seen[0].1 .1, Some(Bytes::from_static(b"before")));
      assert_eq!(seen[1].1 .1, Some(Bytes::from_static(b"the body")));
      assert_eq!(seen[2].1 .1, Some(Bytes::from_static(b"after")));
      assert_eq!((seen[0].0, seen[1].0, seen[2].0), (5, 6, 7));

      for (which, list) in [&copied[0].1 .1, &seen[1].1 .0 .1].into_iter().enumerate() {
        assert_eq!(list.len(), headers.len(), "round {round} list {which}");
      }
      for (i, (name, value)) in headers.iter().enumerate() {
        assert_eq!(copied[0].1 .1[i].0.as_str(), name, "round {round}");
        assert_eq!(copied[0].1 .1[i].1.as_bytes(), value, "round {round}");
      }
      // The map groups the values of a name: these names all differ
      for (name, value) in &headers {
        let found = seen[1].1 .0 .1.iter().find(|(got, _)| got.as_str() == name);
        assert_eq!(found.unwrap().1.as_bytes(), value, "round {round}");
      }
    }
  }

  #[test]
  fn nothing_of_a_batch_with_an_error_in_it_is_read() {
    let mut batch = Vec::new();
    head(&mut batch, 1, 200 | RESPONSE_COMPLETE);
    body(&mut batch, b"one");
    head(&mut batch, 2, 200);
    head(&mut batch, 3, 200 | RESPONSE_COMPLETE);
    body(&mut batch, b"three");
    let whole = batch.len();
    // What a length cut to its field left behind: bytes that are no head
    batch.extend_from_slice(b"AAAAAAAAAAAAAAAAAAAAAAAAA");
    let mut seen = 0;
    assert!(for_each_response(&Bytes::copy_from_slice(&batch), |_, _| seen += 1).is_err());
    assert_eq!(seen, 0, "responses read ahead of the error");
    // And cut anywhere in its last response
    for end in whole - 20..whole {
      assert!(for_each_response(&Bytes::copy_from_slice(&batch[..end]), |_, _| seen += 1).is_err());
      assert_eq!(seen, 0, "responses read of a batch cut at {end}");
    }
    for_each_response(&Bytes::copy_from_slice(&batch[..whole]), |_, _| seen += 1).unwrap();
    assert_eq!(seen, 3);
  }

  /// A head with `count` headers `x<n>: v`
  fn head_of(count: usize) -> Vec<u8> {
    let mut buffer = Vec::new();
    buffer.extend_from_slice(&1u64.to_le_bytes());
    buffer.extend_from_slice(&(200 | RESPONSE_COMPLETE).to_le_bytes());
    buffer.extend_from_slice(&(count as u16).to_le_bytes());
    for n in 0..count {
      header(&mut buffer, &format!("x{n}"), b"v");
    }
    body(&mut buffer, b"");
    buffer
  }

  #[test]
  fn more_headers_than_a_response_can_have_are_an_error() {
    // As many as there can be reach the map hyper sends, which panics
    // when it is asked for more than it holds
    let most = Bytes::from(head_of(MAX_RESPONSE_HEADERS));
    let mut map = hyper::HeaderMap::new();
    map.insert("date", HeaderValue::from_static("now"));
    for_each_response(&most, |_, arrived| {
      let Arrived::Whole { bytes, .. } = arrived else {
        panic!("a whole response");
      };
      append_response_headers(&bytes, &mut map);
    })
    .unwrap();
    assert_eq!(map.len(), MAX_RESPONSE_HEADERS + 1);

    let over = Bytes::from(head_of(MAX_RESPONSE_HEADERS + 1));
    assert!(for_each_response(&over, |_, _| panic!("read")).is_err());
    let mut alone = over.to_vec();
    alone[8..10].copy_from_slice(&200u16.to_le_bytes());
    alone.truncate(alone.len() - 4);
    assert!(for_each_response(&Bytes::from(alone.clone()), |_, _| panic!("read")).is_err());
    assert!(parse_response_headers_buffer(&alone).is_err());
  }

  #[test]
  fn trailers_that_are_no_header_list_fail_their_batch() {
    let event = |block: &[u8]| {
      let mut bodies = Vec::new();
      bodies.extend_from_slice(&1u64.to_le_bytes());
      bodies.extend_from_slice(&2u32.to_le_bytes());
      bodies.extend_from_slice(b"ok");
      bodies.extend_from_slice(&1u64.to_le_bytes());
      bodies.extend_from_slice(&RESPONSE_TRAILERS.to_le_bytes());
      bodies.extend_from_slice(&(block.len() as u32).to_le_bytes());
      bodies.extend_from_slice(block);
      parse_response_bodies_apart(Bytes::from(bodies), std::iter::empty())
    };
    let mut block = 1u16.to_le_bytes().to_vec();
    header(&mut block, "x-checksum", b"abc");
    assert_eq!(event(&block).unwrap().len(), 2);
    // Cut short, with bytes after its headers, and with a count that is
    // not its own
    assert!(event(&block[..block.len() - 1]).is_err());
    let mut longer = block.clone();
    longer.push(0);
    assert!(event(&longer).is_err());
    block[0] = 2;
    assert!(event(&block).is_err());
  }
}
