//! Batched mode: batched.js's binary protocol on the LocalEventLoop.
//!
//! hyper tasks serialize request heads and body chunks (same format and same
//! serializers as the exchange path) into their server's outbox and wake
//! its flusher task. The flusher runs later in the same drive, after every
//! connection woken by this turn, and hands the whole outbox to JS in one
//! call. Request ids are unique across the thread's servers, so responses
//! need no server id. JS answers with one `localApply`, whose wakes land on the local run
//! queue because they happen inside `tick()`.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::poll_fn;
use std::task::{Poll, Waker};

use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use http_body_util::BodyExt;
use hyper::body::{Body as HttpBody, Frame, Incoming};
use hyper::{Request, Response, StatusCode};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::sync::mpsc;

use super::{call_js, js_buffer, js_buffers_of, js_null, js_u32};
use crate::{
  parse_response_bodies_buffer, serialize_request_body_into, serialize_request_header_into,
  BodyChunks, BodyEnd, ResponseHead,
};

type BodyItem = crate::BodyFrame;

enum Msg {
  /// A whole response as JS wrote it in one piece: its status, then its
  /// headers and, from the given offset on, its body (crate::Arrived::Whole)
  Whole(u16, Bytes, u32),
  /// Head and the whole body arrived in one apply: plain Bytes body
  Complete(ResponseHead, Bytes),
  /// Head first; body chunks follow through the channel
  Head(ResponseHead, mpsc::UnboundedReceiver<BodyItem>),
}

#[derive(Default)]
struct Pending {
  msg: Option<Msg>,
  waker: Option<Waker>,
}

#[derive(Default)]
struct Outbox {
  heads: BytesMut,
  bodies: BytesMut,
  /// The chunks of request bodies that are not copied into `bodies`, in
  /// the order of their events there (see request_data)
  apart: Vec<Bytes>,
  flusher: Option<Waker>,
}

/// A chunk of a request body of this size or more reaches JS as the memory
/// hyper read it into, wrapped in a Buffer of its own; a smaller one is
/// copied into the batch, which costs less than a Buffer does.
///
/// An upload read 64 KiB at a time was copied twice on its way, into the
/// batch and from there into the Buffer JS gets, each time to memory as
/// large as every body of the batch together: far more than the CPU caches
/// hold, so at the speed of main memory.
const APART_MIN: usize = 8 * 1024;

impl Outbox {
  /// Some of the body of request `id`, not empty
  fn request_data(&mut self, id: u64, data: &Bytes) {
    if data.len() < APART_MIN {
      return serialize_request_body_into(&mut self.bodies, id, data);
    }
    self.bodies.reserve(12);
    self.bodies.put_u64_le(id);
    self.bodies.put_u32_le(crate::REQUEST_CHUNK_APART);
    self.apart.push(data.clone());
  }
}

/// Hashes the ids of this module: server, request, connection and session
/// ids, all handed out in sequence by this process. One multiplication
/// spreads them over the table; the default SipHash defends against keys
/// an attacker picks, which these are not, and a request looks its id up
/// about ten times (5% of the addon's instructions for a hello world).
#[derive(Default, Clone, Copy)]
struct IdHasher(u64);

impl std::hash::Hasher for IdHasher {
  fn write(&mut self, bytes: &[u8]) {
    for byte in bytes {
      self.write_u64(self.0.rotate_left(8) ^ u64::from(*byte));
    }
  }

  fn write_u32(&mut self, id: u32) {
    self.write_u64(u64::from(id));
  }

  fn write_u64(&mut self, id: u64) {
    // 2^64 / the golden ratio: consecutive ids differ in the low bits (the
    // bucket) and in the high bits (the tag hashbrown compares first)
    self.0 = id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
  }

  fn finish(&self) -> u64 {
    self.0
  }
}

type IdMap<K, V> = HashMap<K, V, std::hash::BuildHasherDefault<IdHasher>>;

/// Request id → value for what every request sets and removes: see
/// DirectMap
type RequestMap<V> = super::direct_map::DirectMap<V, std::hash::BuildHasherDefault<IdHasher>>;

thread_local! {
  /// One outbox per batched server
  static OUTBOXES: RefCell<IdMap<u32, Outbox>> = RefCell::new(IdMap::default());
  static PENDING: RefCell<RequestMap<Pending>> = RefCell::new(RequestMap::default());
  /// Streaming responses whose head was delivered and body is still open
  static STREAMS: RefCell<IdMap<u64, mpsc::UnboundedSender<BodyItem>>> = RefCell::new(IdMap::default());
  static NEXT_ID: Cell<u64> = const { Cell::new(1) };
  /// Client address of each request, until the next request on its
  /// connection or the connection's end (like ServerContext::peers)
  static PEERS: RefCell<RequestMap<SocketAddr>> = RefCell::new(RequestMap::default());
  /// Connections taken over from hyper after a timeout, written by JS
  static RAW: RefCell<IdMap<u64, mpsc::UnboundedSender<RawCommand>>> = RefCell::new(IdMap::default());
  /// HTTP/2 sessions of node:http2 servers, controlled by JS
  static SESSIONS: RefCell<IdMap<u64, mpsc::UnboundedSender<crate::SessionCommand>>> = RefCell::new(IdMap::default());
}

/// The client connection of a request (batched mode).
///
/// In this order (`repr(C)`): what a finished response touches comes
/// first, next to the counts of the `Rc` it lives in. By then the request
/// that brought this struct into the CPU's cache is a few hundred
/// connections ago, and every cache line touched is waited for.
#[repr(C)]
pub(super) struct ConnectionPeer {
  /// Requests whose response is not done: closing the server leaves busy
  /// connections open
  in_flight: Cell<u32>,
  /// What the connection's supervisor has to tell its task (SERVER_CLOSED,
  /// KEEP_ALIVE, OVERDUE): the task takes it after each poll of the
  /// connection, from this struct every request touches anyway
  signals: Cell<u8>,
  /// For the request timeouts: whether the head of the request that is
  /// arriving reached the handler
  head_received: Cell<bool>,
  /// session.close() was called: new streams are refused
  pub(super) session_closing: Cell<bool>,
  /// What the connection's writer holds of a pipeline's responses (the
  /// byte that was padding here)
  pub(super) pipeline: super::cork::Pipeline,
  /// Since when the connection waits for a request head: nothing of a
  /// request is being received, and every response is done. The
  /// keep-alive timeout counts from here.
  waiting_since: Cell<Option<std::time::Instant>>,
  /// For the request timeouts: when the current request started arriving
  /// (None: none), and its id
  started: Cell<Option<std::time::Instant>>,
  receiving_request: Cell<u64>,
  last_request: Cell<Option<u64>>,
  /// HTTP/2 session id of the connection (0: none)
  session: Cell<u64>,
  /// None on unix sockets
  addr: Option<SocketAddr>,
}

/// The server closed: the connection closes too unless it is busy
pub(super) const SERVER_CLOSED: u8 = 1;
/// The keep-alive timeout passed while the connection waited
pub(super) const KEEP_ALIVE: u8 = 2;
/// A request is taking longer than the request timeouts allow
pub(super) const OVERDUE: u8 = 4;

/// node:http's headersTimeout/requestTimeout (milliseconds, 0: disabled)
#[derive(Clone, Copy)]
pub(super) struct ClientTimeouts {
  pub(super) headers: u64,
  pub(super) request: u64,
  pub(super) interval: std::time::Duration,
}

/// What a connection's timeout check found
pub(super) enum Expired {
  /// No request head in time: no request reached JS
  Head,
  /// The request with this id did not arrive in full in time
  Request(u64),
}

/// Outbox body-event lengths for the timeouts (CONNECTION_TIMED_OUT and
/// REQUEST_TIMED_OUT in src/lib.rs)
const CONNECTION_TIMED_OUT: u32 = u32::MAX - 1;
const REQUEST_TIMED_OUT: u32 = u32::MAX - 2;

/// Writes to a connection taken over from hyper (local_raw_write)
pub(super) enum RawCommand {
  Write(Bytes),
  End,
  Destroy,
}

impl ConnectionPeer {
  pub(super) fn new(addr: Option<SocketAddr>) -> Rc<Self> {
    Rc::new(ConnectionPeer {
      in_flight: Cell::new(0),
      signals: Cell::new(0),
      head_received: Cell::new(false),
      session_closing: Cell::new(false),
      pipeline: Default::default(),
      waiting_since: Cell::new(None),
      started: Cell::new(None),
      receiving_request: Cell::new(0),
      last_request: Cell::new(None),
      session: Cell::new(0),
      addr,
    })
  }

  /// Leaves `signal` for the connection's task, which the caller wakes
  pub(super) fn signal(&self, signal: u8) {
    self.signals.set(self.signals.get() | signal);
  }

  /// What was signalled since the last call
  pub(super) fn take_signals(&self) -> u8 {
    self.signals.replace(0)
  }

  pub(super) fn session(&self) -> Option<u64> {
    Some(self.session.get()).filter(|id| *id != 0)
  }

  /// Registers the address of a new request, retiring the previous one
  fn track(&self, id: u64) {
    PEERS.with(|p| {
      let mut p = p.borrow_mut();
      if let Some(previous) = self.last_request.replace(Some(id)) {
        p.remove(previous);
      }
      if let Some(addr) = self.addr {
        p.insert(id, addr);
      }
    });
  }

  /// Bytes of a request arrived: the first ones start its clock
  pub(super) fn receiving(&self) {
    if self.started.get().is_none() && !self.head_received.get() {
      self.started.set(Some(std::time::Instant::now()));
    }
  }

  fn head(&self, id: u64) {
    self.receiving_request.set(id);
    self.head_received.set(true);
    self.waiting_since.set(None);
  }

  /// The whole request arrived: its clock stops
  fn received(&self) {
    self.started.set(None);
    self.head_received.set(false);
    self.receiving_request.set(0);
    self.settle();
  }

  /// A response is done (or abandoned)
  fn responded(&self) {
    self.in_flight.set(self.in_flight.get().saturating_sub(1));
    self.settle();
  }

  /// The connection waits for its next request head once the last
  /// request arrived in full and every response is done, which is when
  /// hyper starts reading the next head
  fn settle(&self) {
    if self.in_flight.get() == 0 && !self.head_received.get() {
      self.waiting();
    }
  }

  /// The connection starts waiting for a request head
  pub(super) fn waiting(&self) {
    self.waiting_since.set(Some(std::time::Instant::now()));
  }

  /// When the keep-alive timeout closes the connection, if it waits for a
  /// request head
  pub(super) fn keep_alive_deadline(
    &self,
    keep_alive: std::time::Duration,
  ) -> Option<std::time::Instant> {
    self.waiting_since.get().map(|since| since + keep_alive)
  }

  /// Whether the request that is arriving is past a request timeout.
  /// Only looks: expired() is what acts on it.
  pub(super) fn overdue(&self, timeouts: &ClientTimeouts) -> bool {
    let Some(started) = self.started.get() else {
      return false;
    };
    let elapsed = started.elapsed().as_millis() as u64;
    (timeouts.request > 0 && elapsed > timeouts.request)
      || (!self.head_received.get() && timeouts.headers > 0 && elapsed > timeouts.headers)
  }

  /// Like checkConnections() in node:http
  pub(super) fn expired(&self, timeouts: &ClientTimeouts) -> Option<Expired> {
    if !self.overdue(timeouts) {
      return None;
    }
    if !self.head_received.get() {
      return Some(Expired::Head);
    }
    let id = self.receiving_request.get();
    self.received();
    Some(Expired::Request(id))
  }

  /// Whether a response of the connection is not done: closing the server
  /// leaves busy connections open
  pub(super) fn busy(&self) -> bool {
    self.in_flight.get() > 0
  }

  /// The connection ended: retire its last request
  pub(super) fn close(&self) {
    if let Some(last) = self.last_request.take() {
      PEERS.with(|p| p.borrow_mut().remove(last));
    }
  }
}

/// Client address of a request of a batched local server
#[napi]
pub fn local_peer_address(id: i64) -> Option<crate::ServerAddress> {
  let addr = PEERS.with(|p| p.borrow().get(id as u64).copied())?;
  Some(crate::ServerAddress {
    port: addr.port() as u32,
    address: addr.ip().to_string(),
    family: if addr.is_ipv4() { "IPv4" } else { "IPv6" }.to_string(),
  })
}

/// Tells JS when a request ends before its response body completed: the
/// client went away (hyper dropped the request or the body). Like
/// AbortGuard in src/lib.rs, through the server's outbox.
struct AbortGuard {
  server: u32,
  id: u64,
  peer: Rc<ConnectionPeer>,
  armed: bool,
  /// Told when the response is done (forward_body waits on it)
  done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for AbortGuard {
  fn drop(&mut self) {
    if let Some(done) = self.done.take() {
      let _ = done.send(());
    }
    self.peer.responded();
    if self.armed {
      let id = self.id;
      with_outbox(self.server, |o| {
        o.bodies.put_u64_le(id);
        o.bodies.put_u32_le(u32::MAX);
      });
    }
  }
}

/// A response body: all of it, or the chunks JS still sends. A
/// ConnectionReset error makes hyper drop the connection. Not a boxed
/// body: a response would allocate two (the body, and its guard around it).
pub(super) struct LocalBody {
  chunks: Chunks,
  /// Disarmed after the last frame
  guard: Option<AbortGuard>,
}

enum Chunks {
  /// The whole body, until hyper takes it (None: nothing left, or empty)
  Complete(Option<Bytes>),
  Streamed(mpsc::UnboundedReceiver<BodyItem>),
}

impl LocalBody {
  fn complete(bytes: Bytes) -> Self {
    LocalBody {
      chunks: Chunks::Complete(Some(bytes).filter(|bytes| !bytes.is_empty())),
      guard: None,
    }
  }

  fn streamed(chunks: mpsc::UnboundedReceiver<BodyItem>) -> Self {
    LocalBody {
      chunks: Chunks::Streamed(chunks),
      guard: None,
    }
  }
}

impl HttpBody for LocalBody {
  type Data = Bytes;
  type Error = crate::ConnectionReset;

  fn poll_frame(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<Option<std::result::Result<Frame<Bytes>, Self::Error>>> {
    let this = self.get_mut();
    let result = match &mut this.chunks {
      Chunks::Complete(bytes) => Poll::Ready(bytes.take().map(|bytes| Ok(Frame::data(bytes)))),
      Chunks::Streamed(chunks) => chunks.poll_recv(cx),
    };
    if let Poll::Ready(frame) = &result {
      if frame.is_none() || matches!(this.chunks, Chunks::Complete(None)) {
        if let Some(guard) = &mut this.guard {
          guard.armed = false;
        }
      }
    }
    result
  }

  fn is_end_stream(&self) -> bool {
    matches!(self.chunks, Chunks::Complete(None))
  }

  fn size_hint(&self) -> hyper::body::SizeHint {
    match &self.chunks {
      // What gives the response its content-length
      Chunks::Complete(bytes) => {
        hyper::body::SizeHint::with_exact(bytes.as_ref().map_or(0, |bytes| bytes.len() as u64))
      }
      Chunks::Streamed(_) => hyper::body::SizeHint::default(),
    }
  }
}

/// Writes into a server's outbox and wakes its flusher (once per batch).
/// Does nothing once the server closed.
fn with_outbox(server: u32, f: impl FnOnce(&mut Outbox)) {
  let waker = OUTBOXES.with(|o| {
    let mut o = o.borrow_mut();
    let outbox = o.get_mut(&server)?;
    f(outbox);
    outbox.flusher.take()
  });
  if let Some(waker) = waker {
    waker.wake();
  }
}

/// The task that hands each batch of a server to JS, until it closes.
pub(super) async fn flusher(server: u32) {
  loop {
    let open = poll_fn(|cx| {
      OUTBOXES.with(|o| match o.borrow_mut().get_mut(&server) {
        None => Poll::Ready(false),
        Some(o) if o.heads.is_empty() && o.bodies.is_empty() => {
          o.flusher = Some(cx.waker().clone());
          Poll::Pending
        }
        Some(_) => Poll::Ready(true),
      })
    })
    .await;
    if !open {
      return;
    }
    flush(server);
  }
}

/// A batched server starts: its outbox takes requests right away
pub(super) fn open_server(server: u32) {
  OUTBOXES.with(|o| o.borrow_mut().insert(server, Outbox::default()));
}

/// Server `server` closed and its connections ended: what they left in
/// the outbox (aborts, typically) goes to JS now, then its flusher ends
pub(super) fn close_server(server: u32) {
  flush(server);
  let outbox = OUTBOXES.with(|o| o.borrow_mut().remove(&server));
  if let Some(waker) = outbox.and_then(|o| o.flusher) {
    waker.wake();
  }
}

fn flush(server: u32) {
  let Some((mut heads, mut bodies, mut apart)) = OUTBOXES.with(|o| {
    let mut o = o.borrow_mut();
    let o = o.get_mut(&server)?;
    Some((
      std::mem::take(&mut o.heads),
      std::mem::take(&mut o.bodies),
      std::mem::take(&mut o.apart),
    ))
  }) else {
    return;
  };
  if heads.is_empty() && bodies.is_empty() {
    return;
  }

  // onBatch(headsLen, headsOverflow, bodies, apart)
  call_js(server, |env, js| unsafe {
    let (heads_len, heads_overflow) = if heads.len() <= js.shared_heads_len {
      std::ptr::copy_nonoverlapping(heads.as_ptr(), js.shared_heads, heads.len());
      (heads.len() as u32, js_null(env))
    } else {
      (0, js_buffer(env, &heads))
    };
    // Bodies always get a fresh Buffer: 'data' listeners may keep chunks
    let bodies = if bodies.is_empty() {
      js_null(env)
    } else {
      js_buffer(env, &bodies)
    };
    // The chunks that are not in `bodies`: each one a Buffer over the
    // memory it was read into
    let apart = if apart.is_empty() {
      js_null(env)
    } else {
      js_buffers_of(env, apart.drain(..))
    };
    (
      js.on_batch,
      vec![js_u32(env, heads_len), heads_overflow, bodies, apart],
    )
  });

  // Hand the allocations back for the next batch. Connection tasks cannot
  // run during the JS call, so the outbox is still empty.
  heads.clear();
  bodies.clear();
  apart.clear();
  OUTBOXES.with(|o| {
    if let Some(o) = o.borrow_mut().get_mut(&server) {
      if o.heads.is_empty() {
        o.heads = heads;
      }
      if o.bodies.is_empty() {
        o.bodies = bodies;
      }
      if o.apart.is_empty() {
        o.apart = apart;
      }
    }
  });
}

/// The response JS gave request `id`, if it has: Some(None) once nothing
/// waits for it any more (its server closed). Taking the response takes
/// the request out of PENDING; until then the task is woken when it comes.
fn poll_response(id: u64, cx: &mut std::task::Context<'_>) -> Poll<Option<Msg>> {
  PENDING.with(|p| {
    let mut p = p.borrow_mut();
    let Some(entry) = p.get_mut(id) else {
      return Poll::Ready(None);
    };
    if entry.msg.is_some() {
      return Poll::Ready(p.remove(id).and_then(|entry| entry.msg));
    }
    match &mut entry.waker {
      Some(w) => w.clone_from(cx.waker()),
      none => *none = Some(cx.waker().clone()),
    }
    Poll::Pending
  })
}

fn status_only(status: StatusCode) -> Response<LocalBody> {
  let mut res = Response::new(LocalBody::complete(Bytes::new()));
  *res.status_mut() = status;
  res
}

/// Serves one request: its head goes to JS, and the future is the
/// response JS answers with.
///
/// The head is serialized here, in the call, and not in the future: hyper
/// makes room for its next read right after it calls the service, before
/// it polls the future. The request's url and header values are slices of
/// hyper's read buffer, and while one of them is alive hyper cannot reuse
/// the buffer: it allocates another (8 KiB) for every request. So what the
/// request holds of the buffer is copied to JS's batch and dropped before
/// this returns.
pub(super) fn handle(server: u32, peer: Rc<ConnectionPeer>, req: Request<Incoming>) -> Respond {
  let id = NEXT_ID.with(|n| {
    let id = n.get();
    n.set(id + 1);
    id
  });
  PENDING.with(|p| p.borrow_mut().insert(id, Pending::default()));
  peer.track(id);
  peer.in_flight.set(peer.in_flight.get() + 1);
  peer.head(id);

  let has_body = !HttpBody::is_end_stream(req.body());
  with_outbox(server, |o| {
    serialize_request_header_into(&mut o.heads, id, has_body, &req, peer.session())
  });
  if !has_body {
    // Nothing more comes of the request: only the response is waited for
    peer.received();
  }

  let (parts, request_body) = req.into_parts();
  // The request's header map becomes the response's, emptied: JS has the
  // request's headers by now. hyper keeps a response's map for the next
  // request it parses on the connection, so neither is allocated again.
  let mut res_headers = parts.headers;
  res_headers.clear();
  // The url goes with the header values (see above); the extensions live
  // as long as they did
  drop(parts.uri);

  Respond(Some(Waiting {
    request_body,
    res_headers,
    // Every return before the response body completes reports an abort
    abort_guard: AbortGuard {
      server,
      id,
      peer,
      armed: true,
      done: None,
    },
    _extensions: parts.extensions,
    body_done: !has_body,
  }))
}

/// A request waiting for its response: the future `handle` gives hyper.
///
/// Written out, and not an `async fn`: hyper keeps it in a box per
/// connection, which is out of the CPU's cache when a request arrives and
/// again when its response does, once a few hundred connections take
/// turns. An `async fn` taking these fields keeps them twice (as its
/// arguments, and as the variables it moves them to): 472 bytes where
/// this is 192, three cache lines instead of eight.
pub(super) struct Respond(Option<Waiting>);

struct Waiting {
  request_body: Incoming,
  /// The request's header map, emptied, for the response
  res_headers: hyper::HeaderMap,
  /// Knows the request's id, its server and its connection
  abort_guard: AbortGuard,
  _extensions: hyper::http::Extensions,
  /// Nothing more comes of the request body
  body_done: bool,
}

impl Drop for Respond {
  fn drop(&mut self) {
    // The connection went away before JS answered
    if let Some(waiting) = &self.0 {
      PENDING.with(|p| p.borrow_mut().remove(waiting.abort_guard.id));
    }
  }
}

impl std::future::Future for Respond {
  type Output = std::result::Result<Response<LocalBody>, crate::ConnectionReset>;

  fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    loop {
      let waiting = this.0.as_mut().expect("polled after its response");
      let AbortGuard { server, id, .. } = waiting.abort_guard;
      // Like node:http, the response goes out right away; the rest of
      // the body keeps flowing to JS (forward_body)
      if let Poll::Ready(msg) = poll_response(id, cx) {
        let waiting = this.0.take().expect("checked above");
        return Poll::Ready(waiting.respond(msg));
      }
      if waiting.body_done {
        return Poll::Pending;
      }
      match Pin::new(&mut waiting.request_body).poll_frame(cx) {
        Poll::Pending => return Poll::Pending,
        Poll::Ready(Some(Ok(frame))) => {
          if let Some(data) = frame.data_ref() {
            if !data.is_empty() {
              with_outbox(server, |o| o.request_data(id, data));
            }
          }
        }
        Poll::Ready(Some(Err(_)) | None) => {
          with_outbox(server, |o| {
            serialize_request_body_into(&mut o.bodies, id, &[])
          });
          waiting.body_done = true;
          waiting.abort_guard.peer.received();
        }
      }
    }
  }
}

impl Waiting {
  /// The response hyper sends for what JS answered (None: nothing waits
  /// for this request any more)
  fn respond(
    self,
    msg: Option<Msg>,
  ) -> std::result::Result<Response<LocalBody>, crate::ConnectionReset> {
    let Waiting {
      request_body,
      mut res_headers,
      mut abort_guard,
      _extensions,
      body_done,
    } = self;
    let Some(msg) = msg else {
      return Ok(status_only(StatusCode::INTERNAL_SERVER_ERROR));
    };

    // Status 0: JS destroyed the response before its head, drop the
    // connection without a response
    if let Msg::Whole(0, ..) | Msg::Complete((0, _), _) | Msg::Head((0, _), _) = &msg {
      return Err(crate::ConnectionReset);
    }
    let (status, mut body) = match msg {
      Msg::Whole(status, mut bytes, body_at) => {
        // From the bytes JS wrote straight to the map hyper sends
        crate::append_response_headers(&bytes, &mut res_headers);
        bytes.advance(body_at as usize);
        (status, LocalBody::complete(bytes))
      }
      Msg::Complete((status, headers), bytes) => {
        append_header_list(&mut res_headers, headers);
        (status, LocalBody::complete(bytes))
      }
      Msg::Head((status, headers), chunks) => {
        append_header_list(&mut res_headers, headers);
        (status, LocalBody::streamed(chunks))
      }
    };
    if !body_done {
      let closes = res_headers
        .get_all(hyper::header::CONNECTION)
        .iter()
        .any(|value| value.as_bytes().eq_ignore_ascii_case(b"close"));
      let stop = closes.then(|| {
        let (done, stop) = tokio::sync::oneshot::channel();
        abort_guard.done = Some(done);
        stop
      });
      tokio::task::spawn_local(forward_body(
        abort_guard.server,
        abort_guard.id,
        request_body,
        abort_guard.peer.clone(),
        stop,
      ));
    }
    // hyper may never poll a body that is already complete
    if body.is_end_stream() {
      abort_guard.armed = false;
    }
    body.guard = Some(abort_guard);
    let mut res = Response::new(body);
    *res.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    *res.headers_mut() = res_headers;
    Ok(res)
  }
}

/// The headers of a response whose head came apart from its body
fn append_header_list(map: &mut hyper::HeaderMap, mut headers: crate::HeaderList) {
  for (name, value) in headers.drain(..) {
    map.append(name, value);
  }
  crate::recycle_header_list(headers);
}

/// The rest of a request body, after its response went out. A response
/// that closes the connection stops it once complete (`stop`), like
/// node:http destroying the socket then.
async fn forward_body(
  server: u32,
  id: u64,
  mut body: Incoming,
  peer: Rc<ConnectionPeer>,
  stop: Option<tokio::sync::oneshot::Receiver<()>>,
) {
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
    let frame = tokio::select! {
      frame = body.frame() => frame,
      _ = &mut stop => return,
    };
    match frame {
      Some(Ok(frame)) => {
        if let Some(data) = frame.data_ref() {
          if !data.is_empty() {
            with_outbox(server, |o| o.request_data(id, data));
          }
        }
      }
      Some(Err(_)) => return,
      None => {
        with_outbox(server, |o| {
          serialize_request_body_into(&mut o.bodies, id, &[])
        });
        peer.received();
        return;
      }
    }
  }
}

/// Tells JS about a timeout through the server's outbox
pub(super) fn notify_timeout(server: u32, expired: &Expired, raw_id: u64) {
  let (id, marker) = match expired {
    Expired::Head => (raw_id, CONNECTION_TIMED_OUT),
    Expired::Request(id) => (*id, REQUEST_TIMED_OUT),
  };
  with_outbox(server, |o| {
    o.bodies.put_u64_le(id);
    o.bodies.put_u32_le(marker);
  });
}

/// An HTTP/2 connection of a node:http2 server became a session: JS hears
/// of it, and controls it through the returned commands
pub(super) fn open_session(
  server: u32,
  peer: &ConnectionPeer,
) -> (u64, mpsc::UnboundedReceiver<crate::SessionCommand>) {
  let id = next_raw_id();
  peer.session.set(id);
  let (tx, rx) = mpsc::unbounded_channel();
  SESSIONS.with(|s| s.borrow_mut().insert(id, tx));
  with_outbox(server, |o| {
    o.bodies.put_u64_le(id);
    o.bodies.put_u32_le(crate::SESSION_OPENED);
  });
  (id, rx)
}

/// The connection of session `id` ended
pub(super) fn close_session(server: u32, id: u64) {
  SESSIONS.with(|s| s.borrow_mut().remove(&id));
  with_outbox(server, |o| {
    o.bodies.put_u64_le(id);
    o.bodies.put_u32_le(crate::SESSION_CLOSED);
  });
}

fn session_command(id: u64, command: crate::SessionCommand) {
  SESSIONS.with(|s| {
    if let Some(session) = s.borrow().get(&id) {
      let _ = session.send(command);
    }
  });
}

/// session.close(): GOAWAY, in-flight streams finish
#[napi]
pub fn local_session_close(id: i64) {
  session_command(id as u64, crate::SessionCommand::Close);
}

/// session.destroy(): drops the session's connection
#[napi]
pub fn local_session_destroy(id: i64) {
  session_command(id as u64, crate::SessionCommand::Destroy);
}

/// A new id for a connection taken over from hyper
pub(super) fn next_raw_id() -> u64 {
  NEXT_ID.with(|n| {
    let id = n.get();
    n.set(id + 1);
    id
  })
}

/// Serves a connection taken over from hyper: JS writes raw bytes to it
pub(super) async fn run_raw_connection(
  mut io: Box<dyn super::Connection>,
  id: u64,
  mut commands: mpsc::UnboundedReceiver<RawCommand>,
) {
  use tokio::io::AsyncWriteExt;
  while let Some(command) = commands.recv().await {
    match command {
      RawCommand::Write(data) => {
        if io.write_all(&data).await.is_err() {
          break;
        }
      }
      RawCommand::End => {
        let _ = io.shutdown().await;
        break;
      }
      RawCommand::Destroy => break,
    }
  }
  RAW.with(|r| r.borrow_mut().remove(&id));
}

/// Registers a connection taken over from hyper
pub(super) fn register_raw(id: u64) -> mpsc::UnboundedReceiver<RawCommand> {
  let (commands, receiver) = mpsc::unbounded_channel();
  RAW.with(|r| r.borrow_mut().insert(id, commands));
  receiver
}

fn raw_command(id: i64, command: RawCommand) {
  RAW.with(|r| {
    if let Some(connection) = r.borrow().get(&(id as u64)) {
      let _ = connection.send(command);
    }
  });
}

/// Writes raw bytes to a connection taken over after a timeout
#[napi]
pub fn local_raw_write(id: i64, data: Buffer) {
  raw_command(id, RawCommand::Write(Bytes::copy_from_slice(&data)));
}

/// Ends a raw connection once its writes are sent
#[napi]
pub fn local_raw_end(id: i64) {
  raw_command(id, RawCommand::End);
}

/// Closes a raw connection (after the writes already queued)
#[napi]
pub fn local_raw_destroy(id: i64) {
  raw_command(id, RawCommand::Destroy);
}

fn deliver(id: u64, msg: Msg) {
  let waker = PENDING.with(|p| {
    p.borrow_mut().get_mut(id).and_then(|entry| {
      entry.msg = Some(msg);
      entry.waker.take()
    })
  });
  if let Some(waker) = waker {
    waker.wake();
  }
}

fn concat(mut chunks: Vec<Bytes>) -> Bytes {
  match chunks.len() {
    0 => Bytes::new(),
    1 => chunks.pop().unwrap(),
    _ => {
      let mut buf = BytesMut::with_capacity(chunks.iter().map(|c| c.len()).sum());
      for c in &chunks {
        buf.extend_from_slice(c);
      }
      buf.freeze()
    }
  }
}

/// Applies one batch of responses, in batched.js's response format. Same
/// joint rule as the exchange path: a head whose body ended in the same
/// batch is delivered complete, anything else streams.
#[napi]
pub fn local_apply(heads: Buffer, bodies: Buffer) -> Result<()> {
  apply_batch(&heads, &bodies)
}

/// A batch of this size or more is copied into memory that is kept for the
/// next one (see batch_copy)
const POOLED_MIN: usize = 16 * 1024;
/// A copy larger than this is not kept
const POOLED_MAX: usize = 512 * 1024;
/// How much is kept at most, on a thread
const POOL_KEPT_BYTES: usize = 4 * 1024 * 1024;

thread_local! {
  /// Where batches were copied that were sent since, most recent last
  static BATCH_COPIES: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

/// The copy of a batch, which goes back to BATCH_COPIES when nothing of it
/// is in use any more
struct BatchCopy(Vec<u8>);

impl AsRef<[u8]> for BatchCopy {
  fn as_ref(&self) -> &[u8] {
    &self.0
  }
}

impl Drop for BatchCopy {
  fn drop(&mut self) {
    let memory = std::mem::take(&mut self.0);
    if memory.capacity() > POOLED_MAX {
      return;
    }
    // Not on a thread that is ending
    let _ = BATCH_COPIES.try_with(|kept| {
      let mut kept = kept.borrow_mut();
      let bytes: usize = kept.iter().map(Vec::capacity).sum();
      if bytes + memory.capacity() <= POOL_KEPT_BYTES {
        kept.push(memory);
      }
    });
  }
}

/// A copy of a batch that its responses share until they are sent.
///
/// Large responses come in batches of BATCH_FULL bytes (local-batched.js),
/// one after the other, each one freed once its responses went out: the
/// allocator gives such blocks back to the system and asks for them again,
/// and every page of them is then mapped anew. Kept here, the memory of
/// one batch is the next one's, still in the CPU's cache.
fn batch_copy(batch: &[u8]) -> Bytes {
  if batch.len() < POOLED_MIN || batch.len() > POOLED_MAX {
    return Bytes::copy_from_slice(batch);
  }
  let mut memory = BATCH_COPIES
    .with(|kept| kept.borrow_mut().pop())
    .unwrap_or_default();
  memory.clear();
  // In sizes that fit the next ones too
  memory.reserve_exact(batch.len().next_power_of_two());
  memory.extend_from_slice(batch);
  Bytes::from_owner(BatchCopy(memory))
}

fn apply_batch(heads: &[u8], bodies: &[u8]) -> Result<()> {
  // The heads that came without their body: it is on the bodies stream
  let mut alone = Vec::new();
  if !heads.is_empty() {
    // One copy of the batch's heads, which their header values and the
    // bodies of whole responses share
    let heads = batch_copy(heads);
    crate::for_each_response(&heads, |id, arrived| match arrived {
      // A whole response (res.end() with the head unsent): the usual
      // case, straight to its request
      crate::Arrived::Whole {
        status,
        bytes,
        body_at,
      } => deliver(id, Msg::Whole(status, bytes, body_at as u32)),
      crate::Arrived::Head(head) => alone.push((id, head)),
    })?;
  }
  if !alone.is_empty() || !bodies.is_empty() {
    apply(alone, parse_response_bodies_buffer(bodies)?);
  }
  Ok(())
}

type BodyEvent = (u64, u32, Bytes);

fn apply(heads: Vec<(u64, ResponseHead)>, mut bodies: Vec<BodyEvent>) {
  // Handlers that answer in the order their requests came leave the body
  // events of each response next to each other, by ascending id: a head's
  // events are then found by a search, without a map of the batch
  if !runs_ascend(&bodies) {
    return apply_grouped(heads, bodies);
  }

  let mut taken = vec![false; bodies.len()];
  for (id, head) in heads {
    let start = bodies.partition_point(|(body_id, _, _)| *body_id < id);
    let end = start
      + bodies[start..]
        .iter()
        .take_while(|(body_id, _, _)| *body_id == id)
        .count();
    taken[start..end].fill(true);
    match &mut bodies[start..end] {
      // The whole response in one batch, as one chunk: the usual case
      [(_, 0, _)] => deliver(id, Msg::Complete(head, Bytes::new())),
      [(_, len, data), (_, 0, _)] if is_data(*len) => {
        deliver(id, Msg::Complete(head, std::mem::take(data)))
      }
      events => deliver_grouped(id, head, group(events)),
    }
  }

  // Continuations of responses whose head went out in an earlier batch
  let mut start = 0;
  while start < bodies.len() {
    let id = bodies[start].0;
    let end = start
      + bodies[start..]
        .iter()
        .take_while(|(body_id, _, _)| *body_id == id)
        .count();
    if !taken[start] {
      continue_stream(id, group(&mut bodies[start..end]));
    }
    start = end;
  }
}

/// Whether a body event carries data (not an end, a reset or trailers)
fn is_data(len: u32) -> bool {
  len != 0 && len != crate::RESPONSE_RESET && len != crate::RESPONSE_TRAILERS
}

/// Whether the events of each id are next to each other and the ids
/// ascend: no id comes back later in the batch
fn runs_ascend(bodies: &[BodyEvent]) -> bool {
  bodies.windows(2).all(|pair| pair[0].0 <= pair[1].0)
}

/// The events of one response, as its chunks and how they end
fn group(events: &mut [BodyEvent]) -> Option<BodyChunks> {
  if events.is_empty() {
    return None;
  }
  let mut chunks = BodyChunks::default();
  for (_, len, data) in events {
    chunks.push(*len, std::mem::take(data));
  }
  Some(chunks)
}

/// A head and what the batch holds of its body
fn deliver_grouped(id: u64, head: ResponseHead, body: Option<BodyChunks>) {
  match body {
    Some(BodyChunks {
      chunks,
      end: BodyEnd::End,
      trailers: None,
    }) => deliver(id, Msg::Complete(head, concat(chunks))),
    partial => {
      let (tx, rx) = mpsc::unbounded_channel();
      let body = partial.unwrap_or_default();
      let open = body.end == BodyEnd::Open;
      send_chunks(&tx, body);
      if open {
        STREAMS.with(|s| s.borrow_mut().insert(id, tx));
      }
      deliver(id, Msg::Head(head, rx));
    }
  }
}

/// More of a response whose head went out in an earlier batch
fn continue_stream(id: u64, body: Option<BodyChunks>) {
  let Some(body) = body else {
    return;
  };
  STREAMS.with(|s| {
    let mut s = s.borrow_mut();
    let ended = body.end != BodyEnd::Open;
    if let Some(tx) = s.get(&id) {
      send_chunks(tx, body);
    }
    if ended {
      s.remove(&id);
    }
  });
}

/// The batch in any order (handlers that answer out of order): its body
/// events are grouped by id first
fn apply_grouped(heads: Vec<(u64, ResponseHead)>, bodies: Vec<BodyEvent>) {
  let mut body_map: IdMap<u64, BodyChunks> = IdMap::default();
  body_map.reserve(bodies.len());
  for (id, len, data) in bodies {
    body_map.entry(id).or_default().push(len, data);
  }
  for (id, head) in heads {
    deliver_grouped(id, head, body_map.remove(&id));
  }
  for (id, body) in body_map {
    continue_stream(id, Some(body));
  }
}

/// Sends a batch's chunks of one response; a reset makes hyper drop the
/// connection
fn send_chunks(tx: &mpsc::UnboundedSender<BodyItem>, body: BodyChunks) {
  body.send(tx)
}

pub(super) fn clear() {
  OUTBOXES.with(|o| o.borrow_mut().clear());
  PEERS.with(|p| p.borrow_mut().clear());

  PENDING.with(|p| p.borrow_mut().clear());
  STREAMS.with(|s| s.borrow_mut().clear());
}

#[cfg(test)]
mod tests {
  use super::*;

  /// The body events of an outbox: the id, the length or marker, the data
  fn body_events(mut bodies: &[u8]) -> Vec<(u64, u32, Vec<u8>)> {
    let mut events = Vec::new();
    while !bodies.is_empty() {
      let id = u64::from_le_bytes(bodies[..8].try_into().unwrap());
      let len = u32::from_le_bytes(bodies[8..12].try_into().unwrap());
      let data = if len < crate::REQUEST_CHUNK_APART {
        bodies[12..12 + len as usize].to_vec()
      } else {
        Vec::new()
      };
      bodies = &bodies[12 + data.len()..];
      events.push((id, len, data));
    }
    events
  }

  #[test]
  fn the_copy_of_a_large_batch_is_made_in_memory_kept_for_the_next() {
    BATCH_COPIES.with(|kept| kept.borrow_mut().clear());
    let batch = vec![3u8; POOLED_MIN * 4];
    let copy = batch_copy(&batch);
    assert_eq!(copy, batch);
    // A part of it keeps all of it
    let part = copy.slice(100..200);
    let at = copy.as_ptr();
    drop(copy);
    assert_eq!(BATCH_COPIES.with(|kept| kept.borrow().len()), 0);
    assert_eq!(part, vec![3u8; 100]);
    drop(part);
    assert_eq!(BATCH_COPIES.with(|kept| kept.borrow().len()), 1);

    // The next one, smaller or as large, is written where that one was
    for len in [POOLED_MIN, POOLED_MIN * 4] {
      let batch = vec![len as u8; len];
      let copy = batch_copy(&batch);
      assert_eq!(copy.as_ptr(), at);
      assert_eq!(copy, batch);
    }
    // And a larger one where there is room for it
    let batch = vec![9u8; POOLED_MIN * 6];
    assert_eq!(batch_copy(&batch), batch);
    BATCH_COPIES.with(|kept| kept.borrow_mut().clear());
  }

  #[test]
  fn small_batches_and_huge_ones_leave_nothing_behind() {
    BATCH_COPIES.with(|kept| kept.borrow_mut().clear());
    let small = vec![1u8; POOLED_MIN - 1];
    assert_eq!(batch_copy(&small), small);
    let huge = vec![2u8; POOLED_MAX + 1];
    assert_eq!(batch_copy(&huge), huge);
    assert_eq!(BATCH_COPIES.with(|kept| kept.borrow().len()), 0);

    // No more is kept than POOL_KEPT_BYTES, however many are in use at once
    let batch = vec![4u8; POOLED_MAX];
    let copies: Vec<Bytes> = (0..POOL_KEPT_BYTES / POOLED_MAX + 3)
      .map(|_| batch_copy(&batch))
      .collect();
    drop(copies);
    let kept: usize = BATCH_COPIES.with(|kept| kept.borrow().iter().map(Vec::capacity).sum());
    assert!(kept <= POOL_KEPT_BYTES, "{kept} bytes kept");
    assert!(kept >= POOL_KEPT_BYTES - POOLED_MAX, "{kept} bytes kept");
    BATCH_COPIES.with(|kept| kept.borrow_mut().clear());
  }

  #[test]
  fn a_small_chunk_of_a_request_body_is_copied_into_the_batch() {
    let mut outbox = Outbox::default();
    let data = Bytes::from(vec![7u8; APART_MIN - 1]);
    outbox.request_data(3, &data);
    outbox.request_data(3, &Bytes::from_static(b"tail"));
    assert!(outbox.apart.is_empty());
    assert_eq!(
      body_events(&outbox.bodies),
      vec![
        (3, data.len() as u32, data.to_vec()),
        (3, 4, b"tail".to_vec())
      ]
    );
  }

  #[test]
  fn a_large_chunk_of_a_request_body_goes_apart_as_it_is() {
    let mut outbox = Outbox::default();
    let first = Bytes::from(vec![1u8; APART_MIN]);
    let second = Bytes::from(vec![2u8; APART_MIN * 4]);
    outbox.request_data(5, &Bytes::from_static(b"before"));
    outbox.request_data(5, &first);
    outbox.request_data(9, &second);
    outbox.request_data(5, &Bytes::from_static(b"after"));
    // The batch says where each one belongs, in the order they came
    assert_eq!(
      body_events(&outbox.bodies),
      vec![
        (5, 6, b"before".to_vec()),
        (5, crate::REQUEST_CHUNK_APART, vec![]),
        (9, crate::REQUEST_CHUNK_APART, vec![]),
        (5, 5, b"after".to_vec()),
      ]
    );
    // The same memory, not a copy of it
    assert_eq!(outbox.apart.len(), 2);
    assert_eq!(outbox.apart[0].as_ptr(), first.as_ptr());
    assert_eq!(outbox.apart[0].len(), first.len());
    assert_eq!(outbox.apart[1].as_ptr(), second.as_ptr());
  }
  use std::collections::HashSet;
  use std::hash::Hasher;

  const END: u32 = 0;

  fn data(id: u64, bytes: &'static str) -> BodyEvent {
    (id, bytes.len() as u32, Bytes::from_static(bytes.as_bytes()))
  }

  fn marker(id: u64, len: u32) -> BodyEvent {
    (id, len, Bytes::new())
  }

  /// What a request waiting for its response gets from a batch
  #[derive(Debug, PartialEq)]
  enum Got {
    Nothing,
    /// Status and the whole body
    Complete(u16, String),
    /// Status, the chunks already there, and how the stream stands
    Streamed(u16, Vec<String>, &'static str),
  }

  fn expect(ids: &[u64]) {
    PENDING.with(|p| {
      let mut p = p.borrow_mut();
      p.clear();
      for id in ids {
        p.insert(*id, Pending::default());
      }
    });
    STREAMS.with(|s| s.borrow_mut().clear());
  }

  /// More requests waiting, next to those that already are
  fn expect_more(ids: &[u64]) {
    PENDING.with(|p| {
      let mut p = p.borrow_mut();
      for id in ids {
        p.insert(*id, Pending::default());
      }
    });
  }

  fn drain(chunks: &mut mpsc::UnboundedReceiver<BodyItem>) -> (Vec<String>, &'static str) {
    let mut seen = Vec::new();
    loop {
      match chunks.try_recv() {
        Ok(Ok(frame)) => match frame.into_data() {
          Ok(bytes) => seen.push(String::from_utf8_lossy(&bytes).into_owned()),
          Err(_) => seen.push("<trailers>".to_string()),
        },
        Ok(Err(_)) => return (seen, "reset"),
        Err(mpsc::error::TryRecvError::Empty) => return (seen, "open"),
        Err(mpsc::error::TryRecvError::Disconnected) => return (seen, "ended"),
      }
    }
  }

  fn got(id: u64) -> Got {
    let msg = PENDING.with(|p| {
      p.borrow_mut()
        .get_mut(id)
        .and_then(|entry| entry.msg.take())
    });
    match msg {
      None => Got::Nothing,
      Some(Msg::Complete((status, _), bytes)) => {
        Got::Complete(status, String::from_utf8_lossy(&bytes).into_owned())
      }
      Some(Msg::Whole(status, bytes, body_at)) => Got::Complete(
        status,
        String::from_utf8_lossy(&bytes[body_at as usize..]).into_owned(),
      ),
      Some(Msg::Head((status, _), mut chunks)) => {
        let (seen, state) = drain(&mut chunks);
        Got::Streamed(status, seen, state)
      }
    }
  }

  fn head(id: u64, status: u16) -> (u64, ResponseHead) {
    (id, (status, Vec::new()))
  }

  fn chunks(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| item.to_string()).collect()
  }

  /// A head as JS writes it, without headers
  fn wire_head(buffer: &mut Vec<u8>, id: u64, status: u16) {
    buffer.extend_from_slice(&id.to_le_bytes());
    buffer.extend_from_slice(&status.to_le_bytes());
    buffer.extend_from_slice(&0u16.to_le_bytes());
  }

  /// A whole response as JS writes it: the head, then the body
  fn wire_response(buffer: &mut Vec<u8>, id: u64, status: u16, body: &str) {
    wire_head(buffer, id, status | crate::RESPONSE_COMPLETE);
    buffer.extend_from_slice(&(body.len() as u32).to_le_bytes());
    buffer.extend_from_slice(body.as_bytes());
  }

  fn wire_body(buffer: &mut Vec<u8>, id: u64, data: &str) {
    buffer.extend_from_slice(&id.to_le_bytes());
    buffer.extend_from_slice(&(data.len() as u32).to_le_bytes());
    buffer.extend_from_slice(data.as_bytes());
  }

  #[test]
  fn whole_responses_need_no_body_events() {
    expect(&[1, 2, 3]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "one");
    wire_response(&mut heads, 2, 204, "");
    wire_response(&mut heads, 3, 404, "three");
    apply_batch(&heads, &[]).unwrap();
    assert_eq!(got(1), Got::Complete(200, "one".into()));
    assert_eq!(got(2), Got::Complete(204, "".into()));
    assert_eq!(got(3), Got::Complete(404, "three".into()));
    assert!(STREAMS.with(|s| s.borrow().is_empty()));
  }

  #[test]
  fn whole_responses_and_streamed_ones_share_a_batch() {
    expect(&[1, 2, 3, 4]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "one");
    wire_head(&mut heads, 2, 201);
    wire_response(&mut heads, 3, 200, "three");
    wire_head(&mut heads, 4, 200);
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 2, "two");
    wire_body(&mut bodies, 2, "");
    wire_body(&mut bodies, 4, "fo");
    apply_batch(&heads, &bodies).unwrap();
    assert_eq!(got(1), Got::Complete(200, "one".into()));
    assert_eq!(got(2), Got::Complete(201, "two".into()));
    assert_eq!(got(3), Got::Complete(200, "three".into()));
    assert_eq!(got(4), Got::Streamed(200, chunks(&["fo"]), "open"));

    // The rest of the stream, next to a whole response
    expect_more(&[5]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 5, 200, "five");
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 4, "ur");
    wire_body(&mut bodies, 4, "");
    apply_batch(&heads, &bodies).unwrap();
    assert_eq!(got(5), Got::Complete(200, "five".into()));
    assert!(STREAMS.with(|s| s.borrow().is_empty()));
  }

  #[test]
  fn a_whole_response_nobody_waits_for_is_ignored() {
    expect(&[2]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "gone");
    wire_response(&mut heads, 2, 200, "here");
    apply_batch(&heads, &[]).unwrap();
    assert_eq!(got(1), Got::Nothing);
    assert_eq!(got(2), Got::Complete(200, "here".into()));
  }

  #[test]
  fn responses_in_request_order_are_delivered_complete() {
    expect(&[1, 2, 3, 4]);
    apply(
      vec![head(1, 200), head(2, 204), head(3, 201), head(4, 200)],
      vec![
        data(1, "one"),
        marker(1, END),
        marker(2, END),
        data(3, "th"),
        data(3, "ree"),
        marker(3, END),
        data(4, "four"),
        marker(4, END),
      ],
    );
    assert_eq!(got(1), Got::Complete(200, "one".into()));
    assert_eq!(got(2), Got::Complete(204, "".into()));
    assert_eq!(got(3), Got::Complete(201, "three".into()));
    assert_eq!(got(4), Got::Complete(200, "four".into()));
    assert!(STREAMS.with(|s| s.borrow().is_empty()));
  }

  #[test]
  fn responses_out_of_order_are_delivered_the_same() {
    expect(&[1, 2, 3]);
    apply(
      vec![head(3, 200), head(1, 200), head(2, 200)],
      vec![
        data(3, "three"),
        data(1, "o"),
        marker(3, END),
        data(2, "two"),
        data(1, "ne"),
        marker(2, END),
        marker(1, END),
      ],
    );
    assert_eq!(got(1), Got::Complete(200, "one".into()));
    assert_eq!(got(2), Got::Complete(200, "two".into()));
    assert_eq!(got(3), Got::Complete(200, "three".into()));
  }

  #[test]
  fn a_body_that_does_not_end_in_the_batch_streams() {
    for bodies in [
      // In order, and with an id that comes back
      vec![data(1, "a"), data(2, "b"), marker(2, END)],
      vec![data(2, "b"), data(1, "a"), marker(2, END)],
    ] {
      expect(&[1, 2, 3]);
      apply(vec![head(1, 200), head(2, 200), head(3, 200)], bodies);
      // 1 has a chunk and stays open, 3 has only its head
      let mut first = match PENDING.with(|p| p.borrow_mut().get_mut(1).unwrap().msg.take()) {
        Some(Msg::Head((200, _), chunks)) => chunks,
        _ => panic!("1 must stream"),
      };
      assert_eq!(drain(&mut first), (chunks(&["a"]), "open"));
      assert_eq!(got(2), Got::Complete(200, "b".into()));
      assert_eq!(got(3), Got::Streamed(200, chunks(&[]), "open"));

      // The next batches continue 1 and end it; 3 is reset
      apply(vec![], vec![data(1, "b"), data(1, "c")]);
      assert_eq!(drain(&mut first), (chunks(&["b", "c"]), "open"));
      apply(
        vec![],
        vec![
          marker(3, crate::RESPONSE_RESET),
          data(1, "d"),
          marker(1, END),
        ],
      );
      assert_eq!(drain(&mut first), (chunks(&["d"]), "ended"));
      assert!(STREAMS.with(|s| s.borrow().is_empty()));
    }
  }

  #[test]
  fn resets_and_trailers_are_not_complete_bodies() {
    for reversed in [false, true] {
      expect(&[1, 2, 3]);
      let mut bodies = vec![
        vec![
          data(1, "partial"),
          marker(1, crate::RESPONSE_RESET),
          marker(1, END),
        ],
        // A header block with no headers
        vec![
          data(2, "body"),
          (2, crate::RESPONSE_TRAILERS, Bytes::from_static(&[0, 0])),
          marker(2, END),
        ],
        vec![marker(3, crate::RESPONSE_RESET)],
      ];
      // Descending ids take the grouped path
      if reversed {
        bodies.reverse();
      }
      apply(
        vec![head(1, 200), head(2, 200), head(3, 500)],
        bodies.into_iter().flatten().collect(),
      );
      assert_eq!(got(1), Got::Streamed(200, chunks(&["partial"]), "reset"));
      assert_eq!(
        got(2),
        Got::Streamed(200, chunks(&["body", "<trailers>"]), "ended")
      );
      assert_eq!(got(3), Got::Streamed(500, chunks(&[]), "reset"));
      assert!(STREAMS.with(|s| s.borrow().is_empty()));
    }
  }

  #[test]
  fn events_of_unknown_requests_are_ignored() {
    expect(&[2]);
    apply(
      vec![head(1, 200), head(2, 200)],
      vec![
        data(1, "gone"),
        marker(1, END),
        data(2, "here"),
        marker(2, END),
        data(9, "?"),
      ],
    );
    assert_eq!(got(1), Got::Nothing);
    assert_eq!(got(2), Got::Complete(200, "here".into()));
  }

  #[test]
  fn batches_are_told_apart_by_the_order_of_their_ids() {
    assert!(runs_ascend(&[]));
    assert!(runs_ascend(&[
      data(1, "a"),
      marker(1, END),
      data(5, "b"),
      marker(7, END)
    ]));
    assert!(!runs_ascend(&[data(1, "a"), data(2, "b"), marker(1, END)]));
    assert!(!runs_ascend(&[data(2, "a"), data(1, "b")]));
    assert!(is_data(1));
    assert!(!is_data(END));
    assert!(!is_data(crate::RESPONSE_RESET));
    assert!(!is_data(crate::RESPONSE_TRAILERS));
  }

  fn hash(id: u64) -> u64 {
    let mut hasher = IdHasher::default();
    hasher.write_u64(id);
    hasher.finish()
  }

  #[test]
  fn id_map_holds_sequential_ids() {
    let mut map: IdMap<u64, u64> = IdMap::default();
    for id in 1..=100_000u64 {
      map.insert(id, id * 2);
    }
    for id in (2..=100_000u64).step_by(2) {
      assert_eq!(map.remove(&id), Some(id * 2));
    }
    assert_eq!(map.len(), 50_000);
    assert_eq!(map.get(&99_999), Some(&199_998));
    assert_eq!(map.get(&100_000), None);
  }

  #[test]
  fn sequential_ids_spread_over_buckets_and_tags() {
    // hashbrown takes the bucket from the low bits and a 7-bit tag from the
    // high ones: consecutive ids must differ in both
    let buckets: HashSet<u64> = (1..=1024).map(|id| hash(id) & 1023).collect();
    assert_eq!(buckets.len(), 1024);
    let tags: HashSet<u64> = (1..=1024).map(|id| hash(id) >> 57).collect();
    assert!(tags.len() > 100, "{} tags", tags.len());
  }

  #[test]
  fn u32_ids_hash_like_u64_ids() {
    let mut hasher = IdHasher::default();
    hasher.write_u32(7);
    assert_eq!(hasher.finish(), hash(7));
  }

  fn returned_size<F>(_: impl Fn(u32, Rc<ConnectionPeer>, Request<Incoming>) -> F) -> usize {
    std::mem::size_of::<F>()
  }

  /// hyper keeps the future of a connection's request in a box of its own.
  /// With hundreds of connections in a batch that box is out of the CPU's
  /// cache when the request arrives and again when its response does, so
  /// what counts is how many cache lines it spans.
  #[test]
  fn a_request_waits_for_its_response_in_three_cache_lines() {
    assert!(
      returned_size(handle) <= 3 * 64,
      "the future of a request is {} bytes",
      returned_size(handle)
    );
  }
}
