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
use hyper::body::{Body as HttpBody, Frame};
use hyper::{Request, Response, StatusCode};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::sync::mpsc;

use super::{js_buffer, js_buffers_of, js_null, js_u32};
use crate::{
  parse_response_bodies_apart, serialize_request_body_into, serialize_request_header_into,
  BodyChunks, BodyEnd, ResponseHead,
};

use crate::BodyItem;

enum Msg {
  /// A whole response as JS wrote it in one piece: its status, then its
  /// headers and, from the given offset on, its body (crate::Arrived::Whole)
  Whole(u16, Bytes, u32),
  /// Head and the whole body arrived in one apply: plain Bytes body
  Complete(ResponseHead, Bytes),
  /// The same with a large body in several chunks, which are sent as they
  /// are: joining them would copy them
  Parts(ResponseHead, Vec<Bytes>),
  /// Head first; body chunks follow through the channel
  Head(ResponseHead, mpsc::UnboundedReceiver<BodyItem>),
  /// Not the response yet: what JS asks before it (interim responses to
  /// write, the body to read)
  Control(Box<crate::Control>),
}

#[derive(Default)]
struct Pending {
  msg: Option<Msg>,
  waker: Option<Waker>,
  /// None for nearly every request
  control: Option<Box<crate::Control>>,
  /// The server the request came to: only what that server writes answers
  /// it (see deliver)
  server: u32,
}

#[derive(Default)]
struct Outbox {
  /// What the server's listeners ask of its connections (FEATURE_*)
  features: u8,
  heads: BytesMut,
  bodies: BytesMut,
  /// The chunks of request bodies that are not copied into `bodies`, in
  /// the order of their events there (see request_data)
  apart: Vec<Bytes>,
  flusher: Option<Waker>,
}

impl Outbox {
  /// Some of the body of request `id`, not empty
  fn request_data(&mut self, id: u64, data: &Bytes) {
    if data.len() < crate::REQUEST_APART_MIN {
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
pub(super) struct IdHasher(u64);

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

pub(super) type IdMap<K, V> = HashMap<K, V, std::hash::BuildHasherDefault<IdHasher>>;

/// Request id → value for what every request sets and removes: see
/// DirectMap
type RequestMap<V> = super::direct_map::DirectMap<V, std::hash::BuildHasherDefault<IdHasher>>;

thread_local! {
  /// One outbox per batched server
  static OUTBOXES: RefCell<IdMap<u32, Outbox>> = RefCell::new(IdMap::default());
  static PENDING: RefCell<RequestMap<Pending>> = RefCell::new(RequestMap::default());
  /// Streaming responses whose head was delivered and body is still open,
  /// with their server
  static STREAMS: RefCell<IdMap<u64, (u32, mpsc::UnboundedSender<BodyItem>)>> = RefCell::new(IdMap::default());
  static NEXT_ID: Cell<u64> = const { Cell::new(1) };
  /// Whether the requests of this tick go to JS where they are read
  static SOLO: Cell<super::solo::Solo> = const { Cell::new(super::solo::Solo::new()) };
  /// Client address of each request, until the next request on its
  /// connection or the connection's end (like ServerContext::peers)
  static PEERS: RefCell<RequestMap<SocketAddr>> = RefCell::new(RequestMap::default());
  /// Connections taken from hyper, which JS writes to (and reads from):
  /// after a timeout, and for 'upgrade' and 'connect'
  /// (with their server)
  static RAW: RefCell<IdMap<u64, (u32, crate::raw::RawHandle)>> = RefCell::new(IdMap::default());
  /// The connections of 'upgrade' and 'connect' requests, until JS takes
  /// them (local_raw_take)
  static RAW_PENDING: RefCell<IdMap<u64, RawPending>> = RefCell::new(IdMap::default());
  /// The request bodies JS asked not to read for now (local_pause_body):
  /// their server, and who reads them again when JS asks for that
  static PAUSED: RefCell<IdMap<u64, (u32, Option<std::task::Waker>)>> = RefCell::new(IdMap::default());
  /// How many there are: all a body looks at before each of its reads
  static PAUSED_COUNT: Cell<u32> = const { Cell::new(0) };
  /// HTTP/2 sessions of node:http2 servers, controlled by JS
  static SESSIONS: RefCell<IdMap<u64, mpsc::UnboundedSender<crate::SessionCommand>>> = RefCell::new(IdMap::default());
}

impl crate::linger::Client for Rc<ConnectionPeer> {
  fn sending(&self) -> bool {
    self.head_received.get()
  }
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
  /// Requests received on the connection, counted only under a limit
  requests: Cell<u32>,
  /// http.Server.maxRequestsPerSocket (0: no limit)
  max_requests: u32,
  /// The most bytes of a request head, as JS gets it (0: no limit)
  max_head: u32,
  /// What http.Server.close() found (0 before it): CLOSED or KEPT. In
  /// what was padding, on the cache line every request reads.
  server_closed: Cell<u8>,
  /// The server speaks HTTP/3 too, and the responses of this connection
  /// say so (`alt_svc`). In padding as well.
  advertises: bool,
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
  /// What the connection's writer (cork.rs) has to do that it rarely does
  /// (RARE_*). The pipeline's byte says whether there is anything.
  rare: Cell<u8>,
  /// Interim responses to write ahead of the response (RARE_INTERIM)
  pub(super) interim: RefCell<Vec<u8>>,
  /// The connection ended: a body of it that JS paused is read, to find
  /// that out
  ended: Cell<bool>,
  /// 'clientError': what hyper answers to what it refuses as a request is
  /// kept from the client, for JS to answer instead (see cork.rs)
  refuses: Cell<bool>,
  /// What hyper wrote that looks like such an answer (RARE_REFUSAL)
  pub(super) refusal: RefCell<Vec<u8>>,
  /// The most bytes of a request body (0: no limit): a longer one gets a
  /// 413 that closes the connection
  max_body: u64,
  /// What the responses say of the server's HTTP/3 (Alt-Svc), unless the
  /// handler said something else
  alt_svc: Option<hyper::header::HeaderValue>,
}

/// Interim responses (102, 103) wait in `ConnectionPeer::interim`: the
/// writer sends them when hyper has nothing left to write, and the
/// response they come before is kept from hyper until then
pub(super) const RARE_INTERIM: u8 = 1;
/// The service waits to hear that hyper has nothing left to write, and
/// the writer neither
pub(super) const RARE_WANT_FLUSH: u8 = 2;
/// They have not: the writer was flushed since RARE_WANT_FLUSH
pub(super) const RARE_FLUSHED: u8 = 4;
/// What hyper writes is dropped: the response it is given so that it hands
/// the connection over ('upgrade', 'connect'). JS writes the real one.
pub(super) const RARE_SWALLOW: u8 = 8;
/// Bytes wait in `ConnectionPeer::refusal`
pub(super) const RARE_REFUSAL: u8 = 16;
/// They were no refusal: the next flush writes them
pub(super) const RARE_RELEASE: u8 = 32;

/// The server closed: the connection closes too unless it is busy
pub(super) const SERVER_CLOSED: u8 = 1;
/// The keep-alive timeout passed while the connection waited
pub(super) const KEEP_ALIVE: u8 = 2;
/// A request is taking longer than the request timeouts allow
pub(super) const OVERDUE: u8 = 4;
/// closeAllConnections(): the connection is dropped, busy or not
pub(super) const CLOSE_ALL: u8 = 8;

/// `ConnectionPeer::server_closed`: the connection had no response under
/// way when its server closed. node:http destroyed it in close(); here a
/// request that still arrives on it gets no answer.
const CLOSED: u8 = 1;
/// It had one, and stays open: the requests that follow go to JS marked
/// SPECIAL_AFTER_CLOSE (see crate::HttpServer::close_idle)
const KEPT: u8 = 2;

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

impl ConnectionPeer {
  #[cfg(test)]
  pub(super) fn new(addr: Option<SocketAddr>) -> Rc<Self> {
    Self::with_limit(addr, 0)
  }

  /// A connection that serves `max_requests` requests (0: any number)
  #[cfg(test)]
  pub(super) fn with_limit(addr: Option<SocketAddr>, max_requests: u32) -> Rc<Self> {
    Self::with_limits(addr, max_requests, 0, 0, None)
  }

  /// The same, with request heads of at most `max_head` bytes and request
  /// bodies of at most `max_body` (0: any size). `alt_svc`: what its
  /// responses say of the server's HTTP/3.
  pub(super) fn with_limits(
    addr: Option<SocketAddr>,
    max_requests: u32,
    max_head: u32,
    max_body: u64,
    alt_svc: Option<hyper::header::HeaderValue>,
  ) -> Rc<Self> {
    Rc::new(ConnectionPeer {
      in_flight: Cell::new(0),
      signals: Cell::new(0),
      head_received: Cell::new(false),
      session_closing: Cell::new(false),
      pipeline: Default::default(),
      requests: Cell::new(0),
      max_requests,
      max_head,
      server_closed: Cell::new(0),
      advertises: alt_svc.is_some(),
      waiting_since: Cell::new(None),
      started: Cell::new(None),
      receiving_request: Cell::new(0),
      last_request: Cell::new(None),
      session: Cell::new(0),
      addr,
      rare: Cell::new(0),
      interim: RefCell::new(Vec::new()),
      ended: Cell::new(false),
      refuses: Cell::new(false),
      refusal: RefCell::new(Vec::new()),
      max_body,
      alt_svc,
    })
  }

  /// Whether the server of the connection wants its client errors
  /// (FEATURE_CLIENT_ERROR), which is asked once, when it starts
  pub(super) fn refuses_for(&self, server: u32) -> bool {
    let refuses = features(server) & crate::FEATURE_CLIENT_ERROR != 0;
    self.refuses.set(refuses);
    refuses
  }

  /// A connection of a server that wants its client errors
  #[cfg(test)]
  pub(super) fn refusing() -> Rc<Self> {
    let peer = Self::new(None);
    peer.refuses.set(true);
    peer
  }

  /// Whether what hyper writes now may be its answer to what it refuses:
  /// no request is being answered
  #[inline]
  pub(super) fn may_refuse(&self) -> bool {
    self.refuses.get() && self.in_flight.get() == 0
  }

  /// Whether bytes are kept as a refusal, and nobody said they are none
  pub(super) fn keeps_refusal(&self) -> bool {
    self.pipeline.is_rare() && self.rare.get() & (RARE_REFUSAL | RARE_RELEASE) == RARE_REFUSAL
  }

  /// Whether a request head is arriving: bytes of it came, and it did not
  /// reach the handler
  pub(super) fn arriving(&self) -> bool {
    self.started.get().is_some() && !self.head_received.get()
  }

  pub(super) fn rare(&self) -> u8 {
    self.rare.get()
  }

  pub(super) fn set_rare(&self, flags: u8) {
    self.rare.set(self.rare.get() | flags);
    self.pipeline.rare(true);
  }

  pub(super) fn clear_rare(&self, flags: u8) {
    let rare = self.rare.get() & !flags;
    self.rare.set(rare);
    self.pipeline.rare(rare != 0);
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
  #[inline(always)]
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

  /// The last request of the connection that reached the handler
  pub(super) fn last_request(&self) -> Option<u64> {
    self.last_request.get()
  }

  /// http.Server.close() was called: whether the connection stays is
  /// settled now, by whether it has a response under way
  pub(super) fn server_closed(&self) {
    self
      .server_closed
      .set(if self.busy() { KEPT } else { CLOSED });
  }

  /// The connection ended: retire its last request
  pub(super) fn close(&self) {
    if let Some(last) = self.last_request.take() {
      PEERS.with(|p| p.borrow_mut().remove(last));
    }
    self.ended.set(true);
    if PAUSED_COUNT.get() != 0 {
      wake_paused();
    }
  }
}

/// Whether JS paused the body of request `id` of `server`, which is then
/// not read: what the client sends of it stays with the client, as it
/// does on node:http when nobody reads a request. Its reader is woken when
/// JS reads again (local_pause_body), or when the connection ended, which
/// only a read finds out.
///
/// One load for the bodies that are read as they come, which is all of
/// them when no handler is behind on its reading.
#[inline(always)]
fn body_paused(
  server: u32,
  id: u64,
  peer: &ConnectionPeer,
  cx: &mut std::task::Context<'_>,
) -> bool {
  PAUSED_COUNT.get() != 0 && body_paused_now(server, id, peer, cx)
}

#[cold]
#[inline(never)]
fn body_paused_now(
  server: u32,
  id: u64,
  peer: &ConnectionPeer,
  cx: &mut std::task::Context<'_>,
) -> bool {
  if peer.ended.get() {
    return false;
  }
  PAUSED.with(|p| match p.borrow_mut().get_mut(&id) {
    Some((of, waker)) if *of == server => {
      *waker = Some(cx.waker().clone());
      true
    }
    _ => false,
  })
}

/// Every reader of a paused body looks again
#[cold]
fn wake_paused() {
  let wakers: Vec<_> = PAUSED.with(|p| {
    p.borrow_mut()
      .values_mut()
      .filter_map(|(_, waker)| waker.take())
      .collect()
  });
  for waker in wakers {
    waker.wake();
  }
}

/// The next frame of a request body, once JS reads it (see body_paused)
async fn read_frame<B: HttpBody<Data = Bytes> + Unpin>(
  server: u32,
  id: u64,
  peer: &ConnectionPeer,
  body: &mut B,
) -> Option<std::result::Result<hyper::body::Frame<Bytes>, B::Error>> {
  std::future::poll_fn(|cx| {
    if body_paused(server, id, peer, cx) {
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
  .await;
  body.frame().await
}

/// Stops reading the body of request `id` of `server` (`paused`), or reads
/// it again: the back-pressure of a request nobody reads, for the node:http
/// compat layer. A request that is not paused costs nothing here, and JS
/// reads again every request it paused, also when it is done with it.
#[napi]
pub fn local_pause_body(server: u32, id: i64, paused: bool) {
  let id = id as u64;
  if paused {
    // Not of a server that is gone: nobody would read it again
    if !OUTBOXES.with(|o| o.borrow().contains_key(&server)) {
      return;
    }
    PAUSED.with(|p| {
      p.borrow_mut().entry(id).or_insert_with(|| {
        PAUSED_COUNT.set(PAUSED_COUNT.get() + 1);
        (server, None)
      });
    });
    return;
  }
  let waker = PAUSED.with(|p| {
    let mut p = p.borrow_mut();
    match p.get(&id) {
      Some((of, _)) if *of == server => {
        PAUSED_COUNT.set(PAUSED_COUNT.get() - 1);
        p.remove(&id).and_then(|(_, waker)| waker)
      }
      _ => None,
    }
  });
  if let Some(waker) = waker {
    waker.wake();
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
  /// The whole body in several chunks: those left, and their bytes
  Parts(std::vec::IntoIter<Bytes>, u64),
  Streamed(mpsc::UnboundedReceiver<BodyItem>),
}

impl LocalBody {
  fn complete(bytes: Bytes) -> Self {
    LocalBody {
      chunks: Chunks::Complete(Some(bytes).filter(|bytes| !bytes.is_empty())),
      guard: None,
    }
  }

  fn parts(parts: Vec<Bytes>) -> Self {
    let bytes = parts.iter().map(|part| part.len() as u64).sum();
    LocalBody {
      chunks: Chunks::Parts(parts.into_iter(), bytes),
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
      Chunks::Parts(parts, left) => Poll::Ready(parts.next().map(|part| {
        *left -= part.len() as u64;
        Ok(Frame::data(part))
      })),
      Chunks::Streamed(chunks) => {
        let guard = &this.guard;
        crate::poll_body_item(chunks, cx, || {
          if let Some(guard) = guard {
            let id = guard.id;
            with_outbox(guard.server, |o| {
              o.bodies.reserve(12);
              o.bodies.put_u64_le(id);
              o.bodies.put_u32_le(crate::RESPONSE_DRAINED);
            });
          }
        })
      }
    };
    if let Poll::Ready(frame) = &result {
      if frame.is_none() || this.is_end_stream() {
        if let Some(guard) = &mut this.guard {
          guard.armed = false;
        }
      }
    }
    result
  }

  fn is_end_stream(&self) -> bool {
    match &self.chunks {
      Chunks::Complete(bytes) => bytes.is_none(),
      Chunks::Parts(parts, _) => parts.len() == 0,
      Chunks::Streamed(_) => false,
    }
  }

  fn size_hint(&self) -> hyper::body::SizeHint {
    match &self.chunks {
      // What gives the response its content-length
      Chunks::Complete(bytes) => {
        hyper::body::SizeHint::with_exact(bytes.as_ref().map_or(0, |bytes| bytes.len() as u64))
      }
      Chunks::Parts(_, left) => hyper::body::SizeHint::with_exact(*left),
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

/// A tick of the event loop begins
pub(super) fn begin_tick() {
  SOLO.with(|solo| {
    let mut policy = solo.get();
    policy.tick();
    solo.set(policy);
  });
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
  // What is left of its raw connections: those whose client ended its
  // side, which JS could still write to
  RAW.with(|r| {
    for (of, connection) in r.borrow().values() {
      if *of == server {
        connection.destroy();
      }
    }
  });
  flush(server);
  let outbox = OUTBOXES.with(|o| o.borrow_mut().remove(&server));
  if let Some(waker) = outbox.and_then(|o| o.flusher) {
    waker.wake();
  }
  // Nobody reads the bodies it paused again
  if PAUSED_COUNT.get() != 0 {
    let wakers: Vec<_> = PAUSED.with(|p| {
      let mut p = p.borrow_mut();
      let mut wakers = Vec::new();
      p.retain(|_, (of, waker)| {
        if *of != server {
          return true;
        }
        wakers.extend(waker.take());
        false
      });
      PAUSED_COUNT.set(p.len() as u32);
      wakers
    });
    for waker in wakers {
      waker.wake();
    }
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
  super::call_batch(server, |env, js| unsafe {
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
    [js_u32(env, heads_len), heads_overflow, bodies, apart]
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
/// What JS asked before the response (Msg::Control) comes first, and the
/// response waits for the interim responses to be written.
///
/// Inlined, like `track` and DirectMap::insert: the request path has an
/// instance for hyper's bodies and one for HTTP/3's, and a function with
/// two callers is not inlined unasked. That was 130 instructions of a
/// hello world (callgrind).
#[inline(always)]
fn poll_response(
  id: u64,
  peer: &ConnectionPeer,
  cx: &mut std::task::Context<'_>,
) -> Poll<Option<Msg>> {
  PENDING.with(|p| {
    let mut p = p.borrow_mut();
    let Some(entry) = p.get_mut(id) else {
      return Poll::Ready(None);
    };
    if let Some(control) = entry.control.take() {
      return Poll::Ready(Some(Msg::Control(control)));
    }
    if entry.msg.is_some() {
      if peer.pipeline.is_rare() && peer.rare() & RARE_INTERIM != 0 {
        // The writer wakes this task once they are with what it sends
        return Poll::Pending;
      }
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

/// The answer to a request body over maxBodyBytes, like the thread
/// transport's: it closes an HTTP/1 connection (hyper leaves the header out
/// of an HTTP/2 response)
fn payload_too_large() -> Response<LocalBody> {
  let mut res = Response::new(LocalBody::complete(Bytes::from_static(
    b"Payload Too Large",
  )));
  *res.status_mut() = StatusCode::PAYLOAD_TOO_LARGE;
  let headers = res.headers_mut();
  headers.insert(
    hyper::header::CONTENT_TYPE,
    hyper::header::HeaderValue::from_static("text/plain"),
  );
  headers.insert(
    hyper::header::CONNECTION,
    hyper::header::HeaderValue::from_static("close"),
  );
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
///
/// `B` is `RequestBody` everywhere but in tests.
pub(super) fn handle<B>(server: u32, peer: Rc<ConnectionPeer>, req: Request<B>) -> Respond<B>
where
  B: HttpBody<Data = Bytes> + Unpin + 'static,
{
  // 'upgrade' and 'connect': the connection goes to JS
  if crate::wants_takeover(&req, || features(server)) {
    return hand_over(server, peer, req);
  }
  // The server closed (HTTP/2 streams finish, after hyper's GOAWAY)
  let mut after_close = 0;
  let server_closed = peer.server_closed.get();
  if server_closed != 0 && req.version() < hyper::Version::HTTP_2 {
    // JS never hears of the request, and the connection closes
    if server_closed == CLOSED {
      return Respond(State::Closed);
    }
    after_close = crate::SPECIAL_AFTER_CLOSE;
  }
  // maxRequestsPerSocket, like node:http: the last request the connection
  // may serve closes it, and what was pipelined behind it gets a 503
  // without reaching JS
  let mut last_on_connection = false;
  if peer.max_requests != 0 {
    let served = peer.requests.get() + 1;
    peer.requests.set(served);
    if served > peer.max_requests {
      return Respond(State::Refused(StatusCode::SERVICE_UNAVAILABLE));
    }
    last_on_connection = served == peer.max_requests && req.version() <= hyper::Version::HTTP_11;
  }
  let id = NEXT_ID.with(|n| {
    let id = n.get();
    n.set(id + 1);
    id
  });
  PENDING.with(|p| {
    p.borrow_mut().insert(
      id,
      Pending {
        server,
        ..Pending::default()
      },
    )
  });
  peer.track(id);
  peer.in_flight.set(peer.in_flight.get() + 1);
  peer.head(id);

  let has_body = !HttpBody::is_end_stream(req.body());
  // With few requests at a time, this one goes to JS from here (see
  // solo.rs). Not with a body: what hyper has of it by now joins the head
  // in the batch, and the handler gets both in one call.
  let alone = SOLO.with(|solo| {
    let mut policy = solo.get();
    let alone = policy.arrives(
      Rc::as_ptr(&peer) as usize,
      req.version() < hyper::Version::HTTP_2,
    );
    solo.set(policy);
    alone
  }) && !has_body;
  // 'checkContinue': the listener decides whether the body is read, and
  // with that whether hyper sends `100 Continue`
  let mut body_waits = false;
  let mut flusher = None;
  let open = OUTBOXES.with(|o| {
    let mut o = o.borrow_mut();
    let Some(o) = o.get_mut(&server) else {
      return false;
    };
    body_waits =
      o.features & crate::FEATURE_CHECK_CONTINUE != 0 && has_body && crate::expects_continue(&req);
    let special = after_close
      | if body_waits {
        crate::SPECIAL_BODY_WAITS
      } else {
        0
      };
    let start = o.heads.len();
    let cut =
      serialize_request_header_into(&mut o.heads, id, has_body, &req, peer.session(), special);
    // maxHeaderSize: the head as JS gets it is about as long as it came,
    // but for what did not fit its format
    if peer.max_head != 0 && o.heads.len() - start + cut > peer.max_head as usize {
      o.heads[start + crate::HEAD_FLAGS_AT] |= crate::SPECIAL_OVERFLOW;
    }
    if !alone {
      // The batch goes once the tick's other requests are in it
      flusher = o.flusher.take();
    }
    true
  });
  if let Some(flusher) = flusher {
    flusher.wake();
  }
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

  if alone && open {
    // The handler runs now. What it answered before it returned is what
    // hyper finds when it polls the future, next.
    flush(server);
  }
  Respond(State::Waiting(Waiting {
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
    body_received: 0,
    body_done: !has_body,
    body_waits,
    last_on_connection,
  }))
}

/// The body of a request: hyper's for HTTP/1.1 and HTTP/2, or HTTP/3's.
///
/// One type for both, so that the request path (`handle`, `Respond`) has
/// one instance. With one per kind of body every function they call has two
/// callers, and the compiler inlines none of them: 190 instructions more
/// for a hello world (callgrind). This costs a branch where the body is
/// read.
pub(super) enum RequestBody {
  Hyper(hyper::body::Incoming),
  /// Boxed: a request that waits for its response should stay in three
  /// cache lines, whatever HTTP/3's body takes
  Http3(Box<crate::http3::RequestBody>),
}

/// A request body failed: its connection did. Nobody asks how.
pub(super) struct BodyFailed;

impl HttpBody for RequestBody {
  type Data = Bytes;
  type Error = BodyFailed;

  #[inline]
  fn poll_frame(
    self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> Poll<Option<std::result::Result<Frame<Bytes>, BodyFailed>>> {
    match self.get_mut() {
      Self::Hyper(body) => Pin::new(body)
        .poll_frame(cx)
        .map(|frame| frame.map(|frame| frame.map_err(|_| BodyFailed))),
      Self::Http3(body) => Pin::new(&mut **body)
        .poll_frame(cx)
        .map(|frame| frame.map(|frame| frame.map_err(|_| BodyFailed))),
    }
  }

  #[inline]
  fn is_end_stream(&self) -> bool {
    match self {
      Self::Hyper(body) => body.is_end_stream(),
      Self::Http3(body) => body.is_end_stream(),
    }
  }

  #[inline]
  fn size_hint(&self) -> hyper::body::SizeHint {
    match self {
      Self::Hyper(body) => body.size_hint(),
      Self::Http3(body) => body.size_hint(),
    }
  }
}

/// A request waiting for its response: the future `handle` gives hyper.
///
/// Written out, and not an `async fn`: hyper keeps it in a box per
/// connection, which is out of the CPU's cache when a request arrives and
/// again when its response does, once a few hundred connections take
/// turns. An `async fn` taking these fields keeps them twice (as its
/// arguments, and as the variables it moves them to): 472 bytes where
/// this is 192, three cache lines instead of eight.
///
/// `Refused`: nothing waits. The request is answered with this status and
/// its connection closes: it came after the last one its connection
/// serves (maxRequestsPerSocket, 503), or it asks for the connection with
/// a head over maxHeaderSize (431).
/// `HandOver`: the request's connection goes to JS ('upgrade', 'connect').
pub(super) struct Respond<B>(State<B>);

enum State<B> {
  Refused(StatusCode),
  /// The server closed: the connection is dropped
  Closed,
  Waiting(Waiting<B>),
  HandOver(Box<HandOver>),
  Done,
}

/// An 'upgrade' or 'connect' request on its way to JS with its connection
/// (see crate::hand_over, which this mirrors)
struct HandOver {
  server: u32,
  id: u64,
  /// The request head, for JS once it can take the connection
  head: Bytes,
  on_upgrade: hyper::upgrade::OnUpgrade,
  status: StatusCode,
  peer: Rc<ConnectionPeer>,
  /// The writer was asked to say when all is flushed
  asked: bool,
}

/// A connection hyper handed over for an 'upgrade' or 'connect' request
struct RawPending {
  io: Box<dyn super::Connection>,
  /// What hyper had read past the request head
  head: Bytes,
  addr: Option<SocketAddr>,
  server: u32,
  /// The server waits for the connection to end, like for any other
  active: super::ActiveConnection,
}

/// What a raw connection receives goes into its server's batches, under
/// the connection's id
struct OutboxSink {
  server: u32,
  /// The server waits for the connection, until its client ended
  active: Cell<Option<super::ActiveConnection>>,
}

impl OutboxSink {
  fn marker(&self, id: u64, marker: u32) {
    with_outbox(self.server, |o| {
      o.bodies.reserve(12);
      o.bodies.put_u64_le(id);
      o.bodies.put_u32_le(marker);
    });
  }
}

impl crate::raw::RawSink for OutboxSink {
  async fn data(&self, id: u64, data: Bytes) {
    with_outbox(self.server, |o| o.request_data(id, &data));
    // JS gets the batch, and its say on whether to read on, before the
    // next read
    tokio::task::yield_now().await;
  }

  async fn end(&self, id: u64) {
    with_outbox(self.server, |o| {
      serialize_request_body_into(&mut o.bodies, id, &[])
    });
    self.active.take();
  }

  async fn drained(&self, id: u64) {
    self.marker(id, crate::RAW_DRAINED);
  }

  async fn closed(&self, id: u64) {
    self.marker(id, crate::RAW_CLOSED);
  }
}

/// What the listeners of a server ask of its connections (FEATURE_*)
fn features(server: u32) -> u8 {
  OUTBOXES.with(|o| o.borrow().get(&server).map_or(0, |o| o.features))
}

/// Starts handing the connection of an 'upgrade' or 'connect' request to
/// JS (see crate::hand_over)
#[inline(never)]
fn hand_over<B>(server: u32, peer: Rc<ConnectionPeer>, mut req: Request<B>) -> Respond<B> {
  let Some(on_upgrade) = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>() else {
    return Respond(State::Refused(StatusCode::SERVICE_UNAVAILABLE));
  };
  let id = next_raw_id();
  let mut head = BytesMut::new();
  let cut = serialize_request_header_into(&mut head, id, false, &req, None, crate::SPECIAL_UPGRADE);
  // maxHeaderSize. A request that stays with hyper is told to JS with a
  // flag (SPECIAL_OVERFLOW) and answered there; this one is answered here.
  if peer.max_head != 0 && head.len() + cut > peer.max_head as usize {
    return Respond(State::Refused(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE));
  }
  // No request is arriving any more, for the request timeouts
  peer.received();
  let status = if req.method() == hyper::Method::CONNECT {
    StatusCode::OK
  } else {
    StatusCode::SWITCHING_PROTOCOLS
  };
  Respond(State::HandOver(Box::new(HandOver {
    server,
    id,
    head: head.freeze(),
    on_upgrade,
    status,
    peer,
    asked: false,
  })))
}

impl HandOver {
  /// Waits for the writer to have sent the responses before this request,
  /// then gives hyper the response that makes it let go of the connection:
  /// the writer drops it
  fn poll(mut self: Box<Self>) -> std::result::Result<Response<LocalBody>, Box<Self>> {
    if !self.asked {
      self.asked = true;
      // The writer's flush wakes the connection's task
      self.peer.set_rare(RARE_WANT_FLUSH);
      return Err(self);
    }
    if self.peer.rare() & RARE_FLUSHED == 0 {
      return Err(self);
    }
    self.peer.clear_rare(RARE_WANT_FLUSH | RARE_FLUSHED);
    self.peer.set_rare(RARE_SWALLOW);
    let HandOver {
      server,
      id,
      head,
      on_upgrade,
      status,
      peer,
      ..
    } = *self;
    let active = super::ActiveConnection::new(server);
    tokio::task::spawn_local(async move {
      let Ok(upgraded) = on_upgrade.await else {
        return;
      };
      let Ok(parts) = upgraded.downcast::<hyper_util::rt::TokioIo<super::cork::Cork<super::Io>>>()
      else {
        return;
      };
      let io = parts.io.into_inner().into_inner().boxed();
      RAW_PENDING.with(|r| {
        r.borrow_mut().insert(
          id,
          RawPending {
            io,
            head: parts.read_buf,
            addr: peer.addr,
            server,
            active,
          },
        )
      });
      // JS hears of the request now that it can take the connection
      with_outbox(server, |o| o.heads.extend_from_slice(&head));
    });
    Ok(status_only(status))
  }
}

struct Waiting<B> {
  request_body: B,
  /// The request's header map, emptied, for the response
  res_headers: hyper::HeaderMap,
  /// Knows the request's id, its server and its connection
  abort_guard: AbortGuard,
  _extensions: hyper::http::Extensions,
  /// How much of the request body came, counted only under a limit
  /// (maxBodyBytes)
  body_received: u64,
  /// Nothing more comes of the request body
  body_done: bool,
  /// The body is not read until JS asks for it ('checkContinue')
  body_waits: bool,
  /// maxRequestsPerSocket: the response closes the connection
  last_on_connection: bool,
}

impl<B> Drop for Respond<B> {
  fn drop(&mut self) {
    // The connection went away before JS answered
    if let State::Waiting(waiting) = &self.0 {
      PENDING.with(|p| p.borrow_mut().remove(waiting.abort_guard.id));
    }
  }
}

impl<B> std::future::Future for Respond<B>
where
  B: HttpBody<Data = Bytes> + Unpin + 'static,
{
  type Output = std::result::Result<Response<LocalBody>, crate::ConnectionReset>;

  fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    loop {
      let waiting = match &mut this.0 {
        State::Waiting(waiting) => waiting,
        State::HandOver(_) => {
          let State::HandOver(hand_over) = std::mem::replace(&mut this.0, State::Done) else {
            unreachable!()
          };
          return match hand_over.poll() {
            Ok(response) => Poll::Ready(Ok(response)),
            Err(hand_over) => {
              this.0 = State::HandOver(hand_over);
              Poll::Pending
            }
          };
        }
        State::Closed => return Poll::Ready(Err(crate::ConnectionReset)),
        State::Refused(_) | State::Done => {
          let status = match this.0 {
            State::Refused(status) => status,
            _ => StatusCode::SERVICE_UNAVAILABLE,
          };
          let mut res = status_only(status);
          res.headers_mut().insert(
            hyper::header::CONNECTION,
            hyper::header::HeaderValue::from_static("close"),
          );
          return Poll::Ready(Ok(res));
        }
      };
      let AbortGuard { server, id, .. } = waiting.abort_guard;
      // Like node:http, the response goes out right away; the rest of
      // the body keeps flowing to JS (forward_body)
      if let Poll::Ready(msg) = poll_response(id, &waiting.abort_guard.peer, cx) {
        if let Some(Msg::Control(control)) = msg {
          if control.read_body {
            waiting.body_waits = false;
          }
          if !control.interim.is_empty() {
            let peer = &waiting.abort_guard.peer;
            peer
              .interim
              .borrow_mut()
              .extend_from_slice(&control.interim);
            peer.set_rare(RARE_INTERIM);
          }
          continue;
        }
        let State::Waiting(waiting) = std::mem::replace(&mut this.0, State::Done) else {
          unreachable!()
        };
        return Poll::Ready(waiting.respond(msg));
      }
      if waiting.body_done || waiting.body_waits {
        return Poll::Pending;
      }
      if body_paused(server, id, &waiting.abort_guard.peer, cx) {
        return Poll::Pending;
      }
      match Pin::new(&mut waiting.request_body).poll_frame(cx) {
        Poll::Pending => return Poll::Pending,
        Poll::Ready(Some(Ok(frame))) => {
          if let Some(data) = frame.data_ref() {
            if !data.is_empty() {
              let max_body = waiting.abort_guard.peer.max_body;
              if max_body != 0 {
                waiting.body_received += data.len() as u64;
                if waiting.body_received > max_body {
                  // The rest is not read. JS hears that the request was
                  // aborted, from its guard, which goes with `this.0`.
                  PENDING.with(|p| p.borrow_mut().remove(id));
                  this.0 = State::Done;
                  return Poll::Ready(Ok(payload_too_large()));
                }
              }
              with_outbox(server, |o| o.request_data(id, data));
            }
          }
        }
        Poll::Ready(None) => {
          with_outbox(server, |o| {
            serialize_request_body_into(&mut o.bodies, id, &[])
          });
          waiting.body_done = true;
          waiting.abort_guard.peer.received();
        }
        Poll::Ready(Some(Err(_))) => {
          // Not the end of the body: the client left before it, reset its
          // stream, or sent what is no body (a chunk that is none, fewer
          // bytes than it announced). What came of it is not the request.
          // JS hears that the request was aborted, from its guard, which
          // goes with `this.0` (as forward_body says it, once the response
          // is out), and the connection is dropped, or the stream reset.
          PENDING.with(|p| p.borrow_mut().remove(id));
          this.0 = State::Closed;
          return Poll::Ready(Err(crate::ConnectionReset));
        }
      }
    }
  }
}

impl<B: HttpBody<Data = Bytes> + Unpin + 'static> Waiting<B> {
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
      body_received,
      body_done,
      body_waits,
      last_on_connection,
    } = self;
    let Some(msg) = msg else {
      return Ok(status_only(StatusCode::INTERNAL_SERVER_ERROR));
    };

    // Status 0: JS destroyed the response before its head, drop the
    // connection without a response
    if let Msg::Whole(0, ..)
    | Msg::Complete((0, _), _)
    | Msg::Parts((0, _), _)
    | Msg::Head((0, _), _) = &msg
    {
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
      Msg::Parts((status, headers), parts) => {
        append_header_list(&mut res_headers, headers);
        (status, LocalBody::parts(parts))
      }
      Msg::Head((status, headers), chunks) => {
        append_header_list(&mut res_headers, headers);
        (status, LocalBody::streamed(chunks))
      }
      // Taken before the response (Respond::poll)
      Msg::Control(_) => return Ok(status_only(StatusCode::INTERNAL_SERVER_ERROR)),
    };
    if abort_guard.peer.advertises {
      if let Some(alt_svc) = &abort_guard.peer.alt_svc {
        res_headers
          .entry(hyper::header::ALT_SVC)
          .or_insert_with(|| alt_svc.clone());
      }
    }
    if last_on_connection {
      res_headers.remove("keep-alive");
      res_headers.insert(
        hyper::header::CONNECTION,
        hyper::header::HeaderValue::from_static("close"),
      );
    }
    if body_waits {
      // 'checkContinue' answered without asking for the body: it is not
      // read, hyper sends no `100 Continue` and closes the connection
      // after the response. For JS the request ends here.
      with_outbox(abort_guard.server, |o| {
        serialize_request_body_into(&mut o.bodies, abort_guard.id, &[])
      });
      abort_guard.peer.received();
    } else if !body_done {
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
        body_received,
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
/// node:http destroying the socket then. `received`: how much of the body
/// came before, for maxBodyBytes.
///
/// JS hears how it went, and keeps the request until then: the body's end,
/// or that the rest will not come (the marker of an aborted request).
async fn forward_body<B: HttpBody<Data = Bytes> + Unpin>(
  server: u32,
  id: u64,
  body: B,
  peer: Rc<ConnectionPeer>,
  stop: Option<tokio::sync::oneshot::Receiver<()>>,
  received: u64,
) {
  if forward_body_chunks(server, id, body, &peer, stop, received).await {
    with_outbox(server, |o| {
      serialize_request_body_into(&mut o.bodies, id, &[])
    });
    peer.received();
  } else {
    with_outbox(server, |o| {
      o.bodies.put_u64_le(id);
      o.bodies.put_u32_le(crate::REQUEST_ABORTED);
    });
  }
}

/// Forwards the chunks of `forward_body`. True if the body came to its end.
async fn forward_body_chunks<B: HttpBody<Data = Bytes> + Unpin>(
  server: u32,
  id: u64,
  mut body: B,
  peer: &ConnectionPeer,
  stop: Option<tokio::sync::oneshot::Receiver<()>>,
  mut received: u64,
) -> bool {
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
      frame = read_frame(server, id, peer, &mut body) => frame,
      _ = &mut stop => return false,
    };
    match frame {
      Some(Ok(frame)) => {
        if let Some(data) = frame.data_ref() {
          if !data.is_empty() {
            if peer.max_body != 0 {
              received += data.len() as u64;
              if received > peer.max_body {
                // maxBodyBytes, after the response went out: the rest is
                // not read, and hyper closes the connection over that
                return false;
              }
            }
            with_outbox(server, |o| o.request_data(id, data));
          }
        }
      }
      Some(Err(_)) => return false,
      None => return true,
    }
  }
}

/// Tells JS about a timeout through the server's outbox
/// Tells JS of a client error (a CLIENT_ERROR_* code) on the connection
/// it answers on as raw connection `raw_id`
pub(super) fn notify_client_error(server: u32, raw_id: u64, code: u32) {
  with_outbox(server, |o| {
    o.bodies.put_u64_le(raw_id);
    o.bodies.put_u32_le(crate::CLIENT_ERROR_MIN + code);
  });
}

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

/// How many requests the servers of this thread were given so far (and
/// connections taken over from hyper): the ids are handed out in sequence
pub(super) fn requests_seen() -> u64 {
  NEXT_ID.get()
}

/// A new id for a connection taken over from hyper
pub(super) fn next_raw_id() -> u64 {
  NEXT_ID.with(|n| {
    let id = n.get();
    n.set(id + 1);
    id
  })
}

/// Serves a connection taken back from hyper (after a timeout, or for a
/// client error): JS writes raw bytes to it, a response usually. It is
/// there for JS from now on, before JS hears of it.
pub(super) fn serve_taken(io: Box<dyn super::Connection>, id: u64, server: u32) {
  let (handle, end) = crate::raw::raw_channel();
  RAW.with(|r| r.borrow_mut().insert(id, (server, handle)));
  tokio::task::spawn_local(async move {
    crate::raw::run_raw(io, id, end, crate::raw::NoSink, false, Bytes::new()).await;
    RAW.with(|r| r.borrow_mut().remove(&id));
  });
}

fn with_raw<T>(id: i64, f: impl FnOnce(&crate::raw::RawHandle) -> T) -> Option<T> {
  RAW.with(|r| r.borrow().get(&(id as u64)).map(|(_, raw)| f(raw)))
}

/// Writes raw bytes to a connection taken from hyper (the socket of a
/// 'clientError', 'upgrade' or 'connect'). Returns how many bytes are
/// queued with them.
#[napi]
pub fn local_raw_write(id: i64, data: Buffer) -> u32 {
  with_raw(id, |raw| raw.write(Bytes::copy_from_slice(&data)))
    .unwrap_or(0)
    .min(u32::MAX as usize) as u32
}

/// Ends the writes of a raw connection once they are sent
#[napi]
pub fn local_raw_end(id: i64) {
  with_raw(id, |raw| raw.end());
}

/// Closes a raw connection (after the writes already queued)
#[napi]
pub fn local_raw_destroy(id: i64) {
  with_raw(id, |raw| raw.destroy());
}

/// Asks to hear (RAW_DRAINED) when everything written to a raw connection
/// is sent. Returns true if it is already: nothing is told.
#[napi]
pub fn local_raw_want_drain(id: i64) -> bool {
  with_raw(id, |raw| raw.want_drain()).unwrap_or(true)
}

/// Stops or resumes the reads of a raw connection
#[napi]
pub fn local_raw_pause(id: i64, paused: bool) {
  with_raw(id, |raw| raw.pause(paused));
}

/// Takes the connection of an 'upgrade' or 'connect' request: from now on
/// what it receives comes with the body events under the request's id, and
/// the local_raw_* calls write to it. Returns what came with the request
/// head, and the client's address.
#[napi]
pub fn local_raw_take(id: i64) -> Option<crate::RawTaken> {
  let id = id as u64;
  let RawPending {
    io,
    head,
    addr,
    server,
    active,
  } = RAW_PENDING.with(|r| r.borrow_mut().remove(&id))?;
  let (handle, end) = crate::raw::raw_channel();
  RAW.with(|r| r.borrow_mut().insert(id, (server, handle)));
  tokio::task::spawn_local(async move {
    let sink = OutboxSink {
      server,
      active: Cell::new(Some(active)),
    };
    crate::raw::run_raw(io, id, end, sink, true, Bytes::new()).await;
    RAW.with(|r| r.borrow_mut().remove(&id));
  });
  Some(crate::RawTaken {
    head: head.to_vec().into(),
    address: addr.map(|addr| addr.ip().to_string()),
    port: addr.map(|addr| addr.port() as u32),
    family: addr.map(|addr| if addr.is_ipv4() { "IPv4" } else { "IPv6" }.to_string()),
  })
}

/// What the listeners of server `id` ask of its connections: FEATURE_* bits
#[napi]
pub fn local_set_features(id: u32, features: u32) {
  OUTBOXES.with(|o| {
    if let Some(outbox) = o.borrow_mut().get_mut(&id) {
      outbox.features = features as u8;
    }
  });
}

/// Writes interim responses (their bytes: 102, 103) ahead of the response
/// of request `id`, which was not given yet
#[napi]
pub fn local_write_interim(id: i64, data: Buffer) {
  control(id as u64, |control| {
    control.interim.extend_from_slice(&data)
  });
}

/// Starts reading the body of request `id`, which waited for it
/// ('checkContinue'): hyper sends `100 Continue` with the first read
#[napi]
pub fn local_read_body(id: i64) {
  control(id as u64, |control| control.read_body = true);
}

fn control(id: u64, change: impl FnOnce(&mut crate::Control)) {
  let waker = PENDING.with(|p| {
    let mut p = p.borrow_mut();
    // Not after the response: it is in PENDING until hyper takes it
    let entry = p.get_mut(id).filter(|entry| entry.msg.is_none())?;
    change(entry.control.get_or_insert_with(Default::default));
    entry.waker.take()
  });
  if let Some(waker) = waker {
    waker.wake();
  }
}

/// The response of request `id`, written by `server`: whether the request
/// was there to take it. Request ids are handed out in sequence to all the
/// servers of a thread: a response for the request of another server
/// answers nothing, whatever wrote it.
fn deliver(server: u32, id: u64, msg: Msg) -> bool {
  let (found, waker) = PENDING.with(|p| {
    match p
      .borrow_mut()
      .get_mut(id)
      .filter(|entry| entry.server == server)
    {
      Some(entry) => {
        entry.msg = Some(msg);
        (true, entry.waker.take())
      }
      None => (false, None),
    }
  });
  if let Some(waker) = waker {
    waker.wake();
  }
  found
}

/// A response whose chunks all came with its head: one body, or its
/// chunks as they are when joining them would copy much
fn whole(head: ResponseHead, chunks: Vec<Bytes>) -> Msg {
  if chunks.len() > 1 && chunks.iter().map(Bytes::len).sum::<usize>() > crate::JOINED_MAX {
    return Msg::Parts(head, chunks);
  }
  Msg::Complete(head, concat(chunks))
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
///
/// The batch is the first `heads_len` and `bodies_len` bytes of the two
/// Buffers, which JS writes into again for the next one: they are read
/// where they are, during the call, and nothing of them is kept.
///
/// `server` wrote it (the id local_batch_listen returned): it answers the
/// requests of that server and no others. A batch with an error anywhere
/// in it is an error, and answers nothing.
#[napi]
pub fn local_apply(
  server: u32,
  heads: BufferSlice,
  heads_len: u32,
  bodies: BufferSlice,
  bodies_len: u32,
) -> Result<()> {
  apply_batch(
    server,
    written(&heads, heads_len)?,
    written(&bodies, bodies_len)?,
  )
}

/// What JS wrote of a batch buffer
fn written(buffer: &[u8], len: u32) -> Result<&[u8]> {
  buffer
    .get(..len as usize)
    .ok_or_else(|| Error::from_reason("a batch longer than its buffer"))
}

/// local_apply for a batch with body chunks apart: the events marked
/// RESPONSE_CHUNK_APART in `bodies` are these Buffers, in order. They are
/// not copied: each stays referenced until its bytes are sent (like the
/// chunks of node:http, it must not be written to meanwhile).
#[napi]
pub fn local_apply_apart(
  server: u32,
  heads: BufferSlice,
  heads_len: u32,
  bodies: BufferSlice,
  bodies_len: u32,
  apart: Vec<Buffer>,
) -> Result<()> {
  apply_batch_apart(
    server,
    written(&heads, heads_len)?,
    written(&bodies, bodies_len)?,
    apart.into_iter().map(Bytes::from_owner),
  )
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

fn apply_batch(server: u32, heads: &[u8], bodies: &[u8]) -> Result<()> {
  apply_batch_apart(server, heads, bodies, std::iter::empty())
}

/// A batch of whole responses and nothing else: what onBatch() hands back
/// (see call_batch)
pub(super) fn apply_heads(server: u32, heads: &[u8]) -> Result<()> {
  apply_batch(server, heads, &[])
}

fn apply_batch_apart(
  server: u32,
  heads: &[u8],
  bodies: &[u8],
  apart: impl Iterator<Item = Bytes>,
) -> Result<()> {
  // The body events first: nothing of a batch is delivered before all of
  // it was read without an error
  let bodies = if bodies.is_empty() {
    Vec::new()
  } else {
    parse_response_bodies_apart(Bytes::copy_from_slice(bodies), apart)?
  };
  // The heads that came without their body: it is on the bodies stream
  let mut alone = Vec::new();
  if !heads.is_empty() {
    // One copy of the batch's heads, which their header values and the
    // bodies of whole responses share
    let heads = batch_copy(heads);
    // Checked whole before the first of them is delivered
    crate::for_each_response(&heads, |id, arrived| match arrived {
      // A whole response (res.end() with the head unsent): the usual
      // case, straight to its request
      crate::Arrived::Whole {
        status,
        bytes,
        body_at,
      } => {
        deliver(server, id, Msg::Whole(status, bytes, body_at as u32));
      }
      crate::Arrived::Head(head) => alone.push((id, head)),
    })?;
  }
  if !alone.is_empty() || !bodies.is_empty() {
    apply(server, alone, bodies);
  }
  Ok(())
}

type BodyEvent = (u64, u32, Bytes);

fn apply(server: u32, heads: Vec<(u64, ResponseHead)>, mut bodies: Vec<BodyEvent>) {
  // Handlers that answer in the order their requests came leave the body
  // events of each response next to each other, by ascending id: a head's
  // events are then found by a search, without a map of the batch
  if !runs_ascend(&bodies) {
    return apply_grouped(server, heads, bodies);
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
      [(_, 0, _)] => {
        deliver(server, id, Msg::Complete(head, Bytes::new()));
      }
      [(_, len, data), (_, 0, _)] if is_data(*len) => {
        deliver(server, id, Msg::Complete(head, std::mem::take(data)));
      }
      events => deliver_grouped(server, id, head, group(events)),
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
      continue_stream(server, id, group(&mut bodies[start..end]));
    }
    start = end;
  }
}

/// Whether a body event carries data (not an end, a reset or trailers)
fn is_data(len: u32) -> bool {
  len != 0 && len < crate::RESPONSE_WANT_DRAIN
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
fn deliver_grouped(server: u32, id: u64, head: ResponseHead, body: Option<BodyChunks>) {
  match body {
    Some(BodyChunks {
      chunks,
      end: BodyEnd::End,
      trailers: None,
      want_drain: _,
    }) => {
      deliver(server, id, whole(head, chunks));
    }
    partial => {
      let (tx, rx) = mpsc::unbounded_channel();
      let body = partial.unwrap_or_default();
      let open = body.end == BodyEnd::Open;
      send_chunks(&tx, body);
      // The rest of the body goes where the head went: nowhere, for a
      // request that is gone or is another server's (see deliver)
      if deliver(server, id, Msg::Head(head, rx)) && open {
        STREAMS.with(|s| s.borrow_mut().insert(id, (server, tx)));
      }
    }
  }
}

/// More of a response whose head went out in an earlier batch
fn continue_stream(server: u32, id: u64, body: Option<BodyChunks>) {
  let Some(body) = body else {
    return;
  };
  STREAMS.with(|s| {
    let mut s = s.borrow_mut();
    let ended = body.end != BodyEnd::Open;
    // The response of another server is not this one's to go on with
    let Some((_, tx)) = s.get(&id).filter(|(owner, _)| *owner == server) else {
      return;
    };
    send_chunks(tx, body);
    if ended {
      s.remove(&id);
    }
  });
}

/// The batch in any order (handlers that answer out of order): its body
/// events are grouped by id first
fn apply_grouped(server: u32, heads: Vec<(u64, ResponseHead)>, bodies: Vec<BodyEvent>) {
  let mut body_map: IdMap<u64, BodyChunks> = IdMap::default();
  body_map.reserve(bodies.len());
  for (id, len, data) in bodies {
    body_map.entry(id).or_default().push(len, data);
  }
  for (id, head) in heads {
    deliver_grouped(server, id, head, body_map.remove(&id));
  }
  for (id, body) in body_map {
    continue_stream(server, id, Some(body));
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
    let data = Bytes::from(vec![7u8; crate::REQUEST_APART_MIN - 1]);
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
    let first = Bytes::from(vec![1u8; crate::REQUEST_APART_MIN]);
    let second = Bytes::from(vec![2u8; crate::REQUEST_APART_MIN * 4]);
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
        Ok(BodyItem::Frame(frame)) => match frame.into_data() {
          Ok(bytes) => seen.push(String::from_utf8_lossy(&bytes).into_owned()),
          Err(_) => seen.push("<trailers>".to_string()),
        },
        Ok(BodyItem::Mark) => seen.push("<mark>".to_string()),
        Ok(BodyItem::Reset) => return (seen, "reset"),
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
      None | Some(Msg::Control(_)) => Got::Nothing,
      Some(Msg::Complete((status, _), bytes)) => {
        Got::Complete(status, String::from_utf8_lossy(&bytes).into_owned())
      }
      Some(Msg::Whole(status, bytes, body_at)) => Got::Complete(
        status,
        String::from_utf8_lossy(&bytes[body_at as usize..]).into_owned(),
      ),
      Some(Msg::Parts((status, _), parts)) => Got::Complete(
        status,
        String::from_utf8_lossy(&parts.concat()).into_owned(),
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

  /// A body event whose data is the next of the buffers apart
  fn wire_apart(buffer: &mut Vec<u8>, id: u64) {
    buffer.extend_from_slice(&id.to_le_bytes());
    buffer.extend_from_slice(&crate::RESPONSE_CHUNK_APART.to_le_bytes());
  }

  fn take(id: u64) -> Option<Msg> {
    PENDING.with(|p| {
      p.borrow_mut()
        .get_mut(id)
        .and_then(|entry| entry.msg.take())
    })
  }

  /// expect() for requests that came to `server`
  fn expect_of(server: u32, ids: &[u64]) {
    expect(ids);
    PENDING.with(|p| {
      let mut p = p.borrow_mut();
      for id in ids {
        p.get_mut(*id).unwrap().server = server;
      }
    });
  }

  #[test]
  fn a_batch_with_an_error_in_it_answers_nothing() {
    // Whole responses ahead of a head that is cut short
    expect(&[1, 2, 3]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "one");
    wire_response(&mut heads, 2, 200, "two");
    let good = heads.len();
    wire_response(&mut heads, 3, 200, "three");
    for end in [good + 3, good + 9, good + 11, good + 14, heads.len() - 1] {
      assert!(apply_batch(0, &heads[..end], &[]).is_err(), "cut at {end}");
      assert_eq!(got(1), Got::Nothing, "cut at {end}");
      assert_eq!(got(2), Got::Nothing, "cut at {end}");
    }

    // Good heads, whole and alone, with body events that are not
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "one");
    wire_head(&mut heads, 2, 201);
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 2, "two");
    wire_body(&mut bodies, 2, "");
    for end in [5, 10, 13, bodies.len() - 3] {
      assert!(
        apply_batch(0, &heads, &bodies[..end]).is_err(),
        "cut at {end}"
      );
      assert_eq!(got(1), Got::Nothing, "cut at {end}");
      assert_eq!(got(2), Got::Nothing, "cut at {end}");
    }
    // A chunk apart that did not come
    let mut apart = Vec::new();
    wire_apart(&mut apart, 2);
    wire_body(&mut apart, 2, "");
    assert!(apply_batch(0, &heads, &apart).is_err());
    assert_eq!(got(1), Got::Nothing);
    assert_eq!(got(2), Got::Nothing);

    // The batch after it is applied as if nothing had been
    apply_batch(0, &heads, &bodies).unwrap();
    assert_eq!(got(1), Got::Complete(200, "one".into()));
    assert_eq!(got(2), Got::Complete(201, "two".into()));
    assert!(STREAMS.with(|s| s.borrow().is_empty()));
  }

  #[test]
  fn a_response_answers_only_a_request_of_its_server() {
    expect_of(7, &[1, 2, 3]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "whole");
    wire_head(&mut heads, 2, 200);
    wire_head(&mut heads, 3, 200);
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 2, "complete");
    wire_body(&mut bodies, 2, "");
    wire_body(&mut bodies, 3, "open");

    // Written by another server: nothing of it reaches these requests
    apply_batch(8, &heads, &bodies).unwrap();
    for id in [1, 2, 3] {
      assert_eq!(got(id), Got::Nothing, "request {id}");
    }
    assert!(STREAMS.with(|s| s.borrow().is_empty()));

    // By their own: all of it
    apply_batch(7, &heads, &bodies).unwrap();
    assert_eq!(got(1), Got::Complete(200, "whole".into()));
    assert_eq!(got(2), Got::Complete(200, "complete".into()));
    let Some(Msg::Head((200, _), mut stream)) = take(3) else {
      panic!("not a streamed response");
    };
    assert_eq!(drain(&mut stream), (chunks(&["open"]), "open"));

    // The rest of an open body comes from its server too: another one
    // neither adds to it nor ends it
    let mut more = Vec::new();
    wire_body(&mut more, 3, "forged");
    wire_body(&mut more, 3, "");
    apply_batch(8, &[], &more).unwrap();
    assert_eq!(drain(&mut stream), (chunks(&[]), "open"));
    let mut reset = Vec::new();
    reset.extend_from_slice(&3u64.to_le_bytes());
    reset.extend_from_slice(&crate::RESPONSE_RESET.to_le_bytes());
    apply_batch(8, &[], &reset).unwrap();
    assert_eq!(drain(&mut stream), (chunks(&[]), "open"));
    apply_batch(7, &[], &more).unwrap();
    assert_eq!(drain(&mut stream), (chunks(&["forged"]), "ended"));
    assert!(STREAMS.with(|s| s.borrow().is_empty()));
  }

  #[test]
  fn a_chunk_apart_is_the_memory_it_came_in() {
    expect(&[1]);
    let mut heads = Vec::new();
    wire_head(&mut heads, 1, 200);
    let mut bodies = Vec::new();
    wire_apart(&mut bodies, 1);
    wire_body(&mut bodies, 1, "");
    let large = Bytes::from(vec![7u8; 100_000]);
    let at = large.as_ptr();
    apply_batch_apart(0, &heads, &bodies, vec![large].into_iter()).unwrap();
    match take(1) {
      Some(Msg::Complete((200, _), bytes)) => {
        assert_eq!(bytes.len(), 100_000);
        assert_eq!(bytes.as_ptr(), at);
      }
      _ => panic!("not a complete response"),
    }
  }

  #[test]
  fn chunks_apart_keep_their_place_among_the_others() {
    expect(&[1, 2]);
    let mut heads = Vec::new();
    wire_head(&mut heads, 1, 200);
    wire_head(&mut heads, 2, 201);
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 1, "a");
    wire_apart(&mut bodies, 1);
    wire_body(&mut bodies, 1, "b");
    wire_apart(&mut bodies, 1);
    wire_body(&mut bodies, 1, "");
    wire_apart(&mut bodies, 2);
    wire_body(&mut bodies, 2, "open");
    let first = Bytes::from(vec![b'X'; 200_000]);
    let second = Bytes::from(vec![b'Y'; 300_000]);
    let third = Bytes::from(vec![b'Z'; 70_000]);
    let places = [first.as_ptr(), second.as_ptr()];
    apply_batch_apart(0, &heads, &bodies, vec![first, second, third].into_iter()).unwrap();

    // Ended in the batch: whole, with its length, and the large chunks
    // are not copied into one
    match take(1) {
      Some(Msg::Parts((200, _), parts)) => {
        let sizes: Vec<usize> = parts.iter().map(Bytes::len).collect();
        assert_eq!(sizes, [1, 200_000, 1, 300_000]);
        assert_eq!(&parts[0][..], b"a");
        assert_eq!(&parts[2][..], b"b");
        assert_eq!([parts[1].as_ptr(), parts[3].as_ptr()], places);
      }
      _ => panic!("not a response in parts"),
    }
    // Still open: a stream
    match take(2) {
      Some(Msg::Head((201, _), mut chunks)) => {
        let (seen, state) = drain(&mut chunks);
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].len(), 70_000);
        assert_eq!(seen[1], "open");
        assert_eq!(state, "open");
      }
      _ => panic!("not a streamed response"),
    }

    // More of the stream, apart again
    let mut bodies = Vec::new();
    wire_apart(&mut bodies, 2);
    wire_body(&mut bodies, 2, "");
    let fourth = Bytes::from(vec![b'W'; 90_000]);
    apply_batch_apart(0, &[], &bodies, vec![fourth].into_iter()).unwrap();
    assert!(STREAMS.with(|s| s.borrow().is_empty()));
    clear();
  }

  fn wire_want_drain(buffer: &mut Vec<u8>, id: u64) {
    buffer.extend_from_slice(&id.to_le_bytes());
    buffer.extend_from_slice(&crate::RESPONSE_WANT_DRAIN.to_le_bytes());
  }

  #[test]
  fn a_mark_follows_the_chunks_of_an_open_response() {
    expect(&[1]);
    let mut heads = Vec::new();
    wire_head(&mut heads, 1, 200);
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 1, "one");
    wire_want_drain(&mut bodies, 1);
    wire_body(&mut bodies, 1, "two");
    apply_batch(0, &heads, &bodies).unwrap();
    let Some(Msg::Head((200, _), mut chunks)) = take(1) else {
      panic!("not a streamed response");
    };
    // After the chunks of the batch, not between them: one mark answers
    // for all that was written before it was asked for
    assert_eq!(
      drain(&mut chunks),
      (vec!["one".into(), "two".into(), "<mark>".into()], "open")
    );

    // In a later batch, alone and with chunks
    let mut bodies = Vec::new();
    wire_want_drain(&mut bodies, 1);
    apply_batch(0, &[], &bodies).unwrap();
    assert_eq!(drain(&mut chunks), (vec!["<mark>".into()], "open"));
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 1, "three");
    wire_want_drain(&mut bodies, 1);
    apply_batch(0, &[], &bodies).unwrap();
    assert_eq!(
      drain(&mut chunks),
      (vec!["three".into(), "<mark>".into()], "open")
    );
    clear();
  }

  #[test]
  fn a_response_that_ends_is_not_marked() {
    expect(&[1, 2]);
    let mut heads = Vec::new();
    wire_head(&mut heads, 1, 200);
    wire_head(&mut heads, 2, 201);
    let mut bodies = Vec::new();
    // Whole in the batch: one body, as without the mark
    wire_body(&mut bodies, 1, "one ");
    wire_want_drain(&mut bodies, 1);
    wire_body(&mut bodies, 1, "two");
    wire_body(&mut bodies, 1, "");
    wire_body(&mut bodies, 2, "open");
    apply_batch(0, &heads, &bodies).unwrap();
    assert_eq!(got(1), Got::Complete(200, "one two".into()));
    let Some(Msg::Head((201, _), mut chunks)) = take(2) else {
      panic!("not a streamed response");
    };
    assert_eq!(drain(&mut chunks), (vec!["open".into()], "open"));

    // Ends in the batch of the mark
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 2, "last");
    wire_want_drain(&mut bodies, 2);
    wire_body(&mut bodies, 2, "");
    apply_batch(0, &[], &bodies).unwrap();
    assert_eq!(drain(&mut chunks), (vec!["last".into()], "ended"));
    clear();
  }

  #[test]
  fn small_parts_that_end_in_a_batch_are_one_body() {
    expect(&[1]);
    let mut heads = Vec::new();
    wire_head(&mut heads, 1, 200);
    let mut bodies = Vec::new();
    wire_body(&mut bodies, 1, "one ");
    wire_body(&mut bodies, 1, "two");
    wire_body(&mut bodies, 1, "");
    apply_batch(0, &heads, &bodies).unwrap();
    assert!(matches!(take(1), Some(Msg::Complete((200, _), bytes)) if &bytes[..] == b"one two"));
  }

  #[test]
  fn a_chunk_apart_that_did_not_come_is_an_error() {
    expect(&[1]);
    let mut heads = Vec::new();
    wire_head(&mut heads, 1, 200);
    let mut bodies = Vec::new();
    wire_apart(&mut bodies, 1);
    wire_body(&mut bodies, 1, "");
    assert!(apply_batch(0, &heads, &bodies).is_err());
    assert!(apply_batch_apart(0, &heads, &bodies, vec![Bytes::new()].into_iter()).is_err());
    clear();
  }

  #[test]
  fn whole_responses_need_no_body_events() {
    expect(&[1, 2, 3]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "one");
    wire_response(&mut heads, 2, 204, "");
    wire_response(&mut heads, 3, 404, "three");
    apply_batch(0, &heads, &[]).unwrap();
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
    apply_batch(0, &heads, &bodies).unwrap();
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
    apply_batch(0, &heads, &bodies).unwrap();
    assert_eq!(got(5), Got::Complete(200, "five".into()));
    assert!(STREAMS.with(|s| s.borrow().is_empty()));
  }

  #[test]
  fn a_whole_response_nobody_waits_for_is_ignored() {
    expect(&[2]);
    let mut heads = Vec::new();
    wire_response(&mut heads, 1, 200, "gone");
    wire_response(&mut heads, 2, 200, "here");
    apply_batch(0, &heads, &[]).unwrap();
    assert_eq!(got(1), Got::Nothing);
    assert_eq!(got(2), Got::Complete(200, "here".into()));
  }

  #[test]
  fn responses_in_request_order_are_delivered_complete() {
    expect(&[1, 2, 3, 4]);
    apply(
      0,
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
      0,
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
      apply(0, vec![head(1, 200), head(2, 200), head(3, 200)], bodies);
      // 1 has a chunk and stays open, 3 has only its head
      let mut first = match PENDING.with(|p| p.borrow_mut().get_mut(1).unwrap().msg.take()) {
        Some(Msg::Head((200, _), chunks)) => chunks,
        _ => panic!("1 must stream"),
      };
      assert_eq!(drain(&mut first), (chunks(&["a"]), "open"));
      assert_eq!(got(2), Got::Complete(200, "b".into()));
      assert_eq!(got(3), Got::Streamed(200, chunks(&[]), "open"));

      // The next batches continue 1 and end it; 3 is reset
      apply(0, vec![], vec![data(1, "b"), data(1, "c")]);
      assert_eq!(drain(&mut first), (chunks(&["b", "c"]), "open"));
      apply(
        0,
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
        0,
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
      0,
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

  fn returned_size<F>(_: impl Fn(u32, Rc<ConnectionPeer>, Request<RequestBody>) -> F) -> usize {
    std::mem::size_of::<F>()
  }

  /// hyper keeps the future of a connection's request in a box of its own.
  /// With hundreds of connections in a batch that box is out of the CPU's
  /// cache when the request arrives and again when its response does, so
  /// what counts is how many cache lines it spans.
  #[test]
  fn a_request_waits_for_its_response_in_three_cache_lines() {
    assert!(
      returned_size(handle::<RequestBody>) <= 3 * 64,
      "the future of a request is {} bytes",
      returned_size(handle::<RequestBody>)
    );
  }
}
