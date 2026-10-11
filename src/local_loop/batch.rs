//! Batched mode: batched.js's binary protocol on the LocalEventLoop.
//!
//! hyper tasks serialize request heads and body chunks (same format and same
//! serializers as the exchange path) into their server's outbox and wake
//! its flusher task. The flusher runs later in the same drive, after every
//! connection woken by this turn, and hands the whole outbox to JS in one
//! call. Request ids are unique across the thread's servers, so responses
//! need no server id. JS answers with one `localApply`, whose wakes land on the local run
//! queue because they happen inside `drive()`.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::poll_fn;
use std::task::{Poll, Waker};

use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;

use bytes::{BufMut, Bytes, BytesMut};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Body as HttpBody, Frame, Incoming};
use hyper::{Request, Response, StatusCode};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::sync::mpsc;

use super::{call_js, js_buffer, js_null, js_u32};
use crate::{
  parse_response_bodies_buffer, parse_response_headers_buffer, serialize_request_body_into,
  serialize_request_header_into, BodyChunks, BodyEnd, ResponseHead,
};

// A ConnectionReset error makes hyper drop the connection
type LocalBody = UnsyncBoxBody<Bytes, crate::ConnectionReset>;
type BodyItem = crate::BodyFrame;

enum Msg {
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
  flusher: Option<Waker>,
}

thread_local! {
  /// One outbox per batched server
  static OUTBOXES: RefCell<HashMap<u32, Outbox>> = RefCell::new(HashMap::new());
  static PENDING: RefCell<HashMap<u64, Pending>> = RefCell::new(HashMap::new());
  /// Streaming responses whose head was delivered and body is still open
  static STREAMS: RefCell<HashMap<u64, mpsc::UnboundedSender<BodyItem>>> = RefCell::new(HashMap::new());
  static NEXT_ID: Cell<u64> = const { Cell::new(1) };
  /// Client address of each request, until the next request on its
  /// connection or the connection's end (like ServerContext::peers)
  static PEERS: RefCell<HashMap<u64, SocketAddr>> = RefCell::new(HashMap::new());
  /// Connections taken over from hyper after a timeout, written by JS
  static RAW: RefCell<HashMap<u64, mpsc::UnboundedSender<RawCommand>>> = RefCell::new(HashMap::new());
  /// HTTP/2 sessions of node:http2 servers, controlled by JS
  static SESSIONS: RefCell<HashMap<u64, mpsc::UnboundedSender<crate::SessionCommand>>> = RefCell::new(HashMap::new());
}

/// The client connection of a request (batched mode)
pub(super) struct ConnectionPeer {
  /// Requests whose response is not done: closing the server leaves busy
  /// connections open. Shared with the AbortGuards, which must be Send
  in_flight: std::sync::Arc<std::sync::atomic::AtomicU32>,
  /// None on unix sockets
  addr: Option<SocketAddr>,
  last_request: Cell<Option<u64>>,
  /// For the request timeouts: when the current request started arriving
  /// (0: none), whether its head reached the handler, and its id
  started: Cell<Option<std::time::Instant>>,
  head_received: Cell<bool>,
  receiving_request: Cell<u64>,
  /// HTTP/2 session id of the connection (0: none)
  session: Cell<u64>,
  /// session.close() was called: new streams are refused
  pub(super) session_closing: Cell<bool>,
}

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
      in_flight: Default::default(),
      addr,
      last_request: Cell::new(None),
      started: Cell::new(None),
      head_received: Cell::new(false),
      receiving_request: Cell::new(0),
      session: Cell::new(0),
      session_closing: Cell::new(false),
    })
  }

  pub(super) fn session(&self) -> Option<u64> {
    Some(self.session.get()).filter(|id| *id != 0)
  }

  /// Registers the address of a new request, retiring the previous one
  fn track(&self, id: u64) {
    PEERS.with(|p| {
      let mut p = p.borrow_mut();
      if let Some(previous) = self.last_request.replace(Some(id)) {
        p.remove(&previous);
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
  }

  /// The whole request arrived: its clock stops
  fn received(&self) {
    self.started.set(None);
    self.head_received.set(false);
    self.receiving_request.set(0);
  }

  /// Like checkConnections() in node:http
  pub(super) fn expired(&self, timeouts: &ClientTimeouts) -> Option<Expired> {
    let elapsed = self.started.get()?.elapsed().as_millis() as u64;
    if !self.head_received.get() {
      let late = (timeouts.headers > 0 && elapsed > timeouts.headers)
        || (timeouts.request > 0 && elapsed > timeouts.request);
      return late.then_some(Expired::Head);
    }
    if timeouts.request > 0 && elapsed > timeouts.request {
      let id = self.receiving_request.get();
      self.received();
      return Some(Expired::Request(id));
    }
    None
  }

  /// Whether a response of the connection is not done: closing the server
  /// leaves busy connections open
  pub(super) fn busy(&self) -> bool {
    self.in_flight.load(std::sync::atomic::Ordering::Relaxed) > 0
  }

  /// The connection ended: retire its last request
  pub(super) fn close(&self) {
    if let Some(last) = self.last_request.take() {
      PEERS.with(|p| p.borrow_mut().remove(&last));
    }
  }
}

/// Client address of a request of a batched local server
#[napi]
pub fn local_peer_address(id: i64) -> Option<crate::ServerAddress> {
  let addr = PEERS.with(|p| p.borrow().get(&(id as u64)).copied())?;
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
  in_flight: std::sync::Arc<std::sync::atomic::AtomicU32>,
  armed: bool,
  /// Told when the response is done (forward_body waits on it)
  done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for AbortGuard {
  fn drop(&mut self) {
    if let Some(done) = self.done.take() {
      let _ = done.send(());
    }
    // The response is done (or abandoned)
    self
      .in_flight
      .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    if self.armed {
      let id = self.id;
      with_outbox(self.server, |o| {
        o.bodies.put_u64_le(id);
        o.bodies.put_u32_le(u32::MAX);
      });
    }
  }
}

/// Response body that disarms its request's AbortGuard after the last frame
struct GuardedBody {
  inner: LocalBody,
  guard: AbortGuard,
}

impl HttpBody for GuardedBody {
  type Data = Bytes;
  type Error = crate::ConnectionReset;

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
  let Some((mut heads, mut bodies)) = OUTBOXES.with(|o| {
    let mut o = o.borrow_mut();
    let o = o.get_mut(&server)?;
    Some((std::mem::take(&mut o.heads), std::mem::take(&mut o.bodies)))
  }) else {
    return;
  };
  if heads.is_empty() && bodies.is_empty() {
    return;
  }

  // onBatch(headsLen, headsOverflow, bodies)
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
    (
      js.on_batch,
      vec![js_u32(env, heads_len), heads_overflow, bodies],
    )
  });

  // Hand the allocations back for the next batch. Connection tasks cannot
  // run during the JS call, so the outbox is still empty.
  heads.clear();
  bodies.clear();
  OUTBOXES.with(|o| {
    if let Some(o) = o.borrow_mut().get_mut(&server) {
      if o.heads.is_empty() {
        o.heads = heads;
      }
      if o.bodies.is_empty() {
        o.bodies = bodies;
      }
    }
  });
}

/// Drops the pending entry if the connection goes away before JS answers.
struct PendingGuard(u64);

impl Drop for PendingGuard {
  fn drop(&mut self) {
    PENDING.with(|p| p.borrow_mut().remove(&self.0));
  }
}

fn wait_response(id: u64) -> impl std::future::Future<Output = Option<Msg>> {
  poll_fn(move |cx| {
    PENDING.with(|p| match p.borrow_mut().get_mut(&id) {
      Some(entry) => match entry.msg.take() {
        Some(msg) => Poll::Ready(Some(msg)),
        None => {
          match &mut entry.waker {
            Some(w) => w.clone_from(cx.waker()),
            none => *none = Some(cx.waker().clone()),
          }
          Poll::Pending
        }
      },
      None => Poll::Ready(None),
    })
  })
}

fn full(bytes: Bytes) -> LocalBody {
  Full::new(bytes)
    .map_err(|never: Infallible| match never {})
    .boxed_unsync()
}

fn status_only(status: StatusCode) -> Response<LocalBody> {
  let mut res = Response::new(full(Bytes::new()));
  *res.status_mut() = status;
  res
}

pub(super) async fn handle(
  server: u32,
  peer: Rc<ConnectionPeer>,
  req: Request<Incoming>,
) -> std::result::Result<Response<LocalBody>, crate::ConnectionReset> {
  let id = NEXT_ID.with(|n| {
    let id = n.get();
    n.set(id + 1);
    id
  });
  PENDING.with(|p| p.borrow_mut().insert(id, Pending::default()));
  let _guard = PendingGuard(id);
  peer.track(id);
  peer
    .in_flight
    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
  // Every return before the response body completes reports an abort
  let mut abort_guard = AbortGuard {
    server,
    id,
    in_flight: peer.in_flight.clone(),
    armed: true,
    done: None,
  };
  peer.head(id);

  let has_body = !HttpBody::is_end_stream(req.body());
  with_outbox(server, |o| {
    serialize_request_header_into(&mut o.heads, id, has_body, &req, peer.session())
  });

  let (_parts, mut request_body) = req.into_parts();
  let mut body_done = !has_body;
  if body_done {
    peer.received();
  }
  let mut msg = None;
  loop {
    tokio::select! {
      biased;

      m = wait_response(id), if msg.is_none() => match m {
        Some(m) => {
          // Like node:http, the response goes out right away; the rest of
          // the body keeps flowing to JS (forward_body)
          msg = Some(m);
          break;
        }
        None => return Ok(status_only(StatusCode::INTERNAL_SERVER_ERROR)),
      },

      frame = request_body.frame(), if !body_done => match frame {
        Some(Ok(frame)) => {
          if let Some(data) = frame.data_ref() {
            if !data.is_empty() {
              with_outbox(server, |o| serialize_request_body_into(&mut o.bodies, id, data));
            }
          }
        }
        Some(Err(_)) | None => {
          with_outbox(server, |o| serialize_request_body_into(&mut o.bodies, id, &[]));
          body_done = true;
          peer.received();
          if msg.is_some() {
            break;
          }
        }
      },
    }
  }

  let msg = msg.expect("loop exits with a response");
  // Status 0: JS destroyed the response before its head, drop the
  // connection without a response
  if let Msg::Complete((0, _), _) | Msg::Head((0, _), _) = &msg {
    return Err(crate::ConnectionReset);
  }
  let ((status, headers), body) = match msg {
    Msg::Complete(head, bytes) => (head, full(bytes)),
    Msg::Head(head, rx) => {
      let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
      });
      (head, StreamBody::new(stream).boxed_unsync())
    }
  };
  if !body_done {
    let closes = headers.iter().any(|(name, value)| {
      name == hyper::header::CONNECTION && value.as_bytes().eq_ignore_ascii_case(b"close")
    });
    let stop = closes.then(|| {
      let (done, stop) = tokio::sync::oneshot::channel();
      abort_guard.done = Some(done);
      stop
    });
    tokio::task::spawn_local(forward_body(server, id, request_body, peer.clone(), stop));
  }
  // hyper may never poll a body that is already complete
  if body.is_end_stream() {
    abort_guard.armed = false;
  }
  let body = GuardedBody {
    inner: body,
    guard: abort_guard,
  }
  .boxed_unsync();
  let mut res = Response::new(body);
  *res.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
  let res_headers = res.headers_mut();
  for (name, value) in headers {
    res_headers.append(name, value);
  }
  Ok(res)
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
            with_outbox(server, |o| {
              serialize_request_body_into(&mut o.bodies, id, data)
            });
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
    p.borrow_mut().get_mut(&id).and_then(|entry| {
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
  let heads = parse_response_headers_buffer(&heads)?;
  let bodies = parse_response_bodies_buffer(&bodies)?;

  let mut body_map: HashMap<u64, BodyChunks> = HashMap::new();
  for (id, len, data) in bodies {
    body_map.entry(id).or_default().push(len, data);
  }

  for (id, head) in heads {
    match body_map.remove(&id) {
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

  // Continuations of responses whose head went out in an earlier batch
  STREAMS.with(|s| {
    let mut s = s.borrow_mut();
    for (id, body) in body_map {
      let ended = body.end != BodyEnd::Open;
      if let Some(tx) = s.get(&id) {
        send_chunks(tx, body);
      }
      if ended {
        s.remove(&id);
      }
    }
  });
  Ok(())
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
