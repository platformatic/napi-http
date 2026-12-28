//! EXPERIMENT: an HTTP/1.1 client on the thread's LocalEventLoop, behind
//! the undici dispatcher of agent.js.
//!
//! The batched server transport, the other way around. JS appends its
//! commands (requests, aborts, pauses) to a buffer it shares with this
//! module: no native call per request. Each drive reads them after its tick
//! (`after_tick()`), while tokio counts the host as busy, so the wakeups
//! they cause only queue. hyper's client connections run as tasks of the
//! event loop, one per connection, and serialize what they receive into the
//! thread's outbox, which goes to JS in one `onBatch` call per tick.
//!
//! Each origin has its own pool: idle connections take a request right
//! away (most recently used first), otherwise requests queue and
//! connections open up to the origin's limit.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use hyper::client::conn::http1;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, Uri};
use hyper_util::rt::TokioIo;
use napi::bindgen_prelude::*;
use napi::sys;
use napi_derive::napi;
use tokio::time::{Instant, Sleep};
use tokio_rustls::rustls::client::danger::{
  HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::WebPkiSupportedAlgorithms;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{
  CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use tokio_rustls::TlsConnector;

use super::{js_buffer, js_null, js_u32};

/// The commands buffer starts with its write offset (JS writes it, this
/// module resets it) and the driving flag (this module writes it)
const COMMANDS_HEADER: usize = 8;

// Commands, in the first byte of their first word
const OP_REQUEST: u32 = 1;
const OP_ABORT: u32 = 2;
const OP_PAUSE: u32 = 3;
const OP_RESUME: u32 = 4;

// Request flags, in the second byte of its first word
/// The body comes through clientBody()
const FLAG_STREAM: u32 = 1;
/// The connection closes after the response
const FLAG_RESET: u32 = 2;

/// A request's timeout that takes the origin's value
const DEFAULT_TIMEOUT: u32 = u32::MAX;

// Events, in the first byte of their first word
const EVENT_HEAD: u32 = 1;
const EVENT_DATA: u32 = 2;
const EVENT_END: u32 = 3;
const EVENT_ERROR: u32 = 4;
const EVENT_DRAIN: u32 = 5;

// Kinds of error events: agent.js builds undici's error classes from them
/// The connection closed or failed (SocketError)
const ERROR_SOCKET: u32 = 1;
const ERROR_HEADERS_TIMEOUT: u32 = 2;
const ERROR_BODY_TIMEOUT: u32 = 3;
const ERROR_CONNECT_TIMEOUT: u32 = 4;
/// A system or TLS error with a Node-style code (ECONNREFUSED, ...)
const ERROR_CODE: u32 = 5;
/// The response could not be parsed
const ERROR_PARSE: u32 = 6;
/// The request could not be built
const ERROR_INVALID: u32 = 7;

/// Bytes of a streamed request body queued here before clientBody() asks
/// JS to wait for a drain event
const UPLOAD_HIGH_WATER_MARK: usize = 256 * 1024;

/// Rounds of commands and events per tick before the drive ticks again
const MAX_ROUNDS_PER_TICK: usize = 16;

/// Body bytes in the outbox after which a connection lets the flusher run
/// before it reads more
const OUTBOX_HIGH_WATER_MARK: usize = 1024 * 1024;

/// The outbox keeps its allocations between batches, up to this size
const OUTBOX_KEEP: usize = 1024 * 1024;

/// Response header names sent as a code instead of their bytes. agent.js
/// reads the list through clientHeaderNames().
macro_rules! known_headers {
  ($($name:literal => $code:literal,)*) => {
    const KNOWN_HEADERS: &[&str] = &[$($name),*];

    /// 0: not in the list
    fn known_header(name: &str) -> u32 {
      match name {
        $($name => $code,)*
        _ => 0,
      }
    }
  };
}

known_headers! {
  "content-type" => 1,
  "content-length" => 2,
  "date" => 3,
  "connection" => 4,
  "keep-alive" => 5,
  "server" => 6,
  "transfer-encoding" => 7,
  "cache-control" => 8,
  "etag" => 9,
  "vary" => 10,
  "content-encoding" => 11,
  "set-cookie" => 12,
  "location" => 13,
  "last-modified" => 14,
  "accept-ranges" => 15,
  "expires" => 16,
  "age" => 17,
  "x-powered-by" => 18,
  "access-control-allow-origin" => 19,
  "strict-transport-security" => 20,
  "content-security-policy" => 21,
  "x-content-type-options" => 22,
  "x-frame-options" => 23,
  "via" => 24,
  "x-request-id" => 25,
  "pragma" => 26,
  "trailer" => 27,
  "www-authenticate" => 28,
  "retry-after" => 29,
  "link" => 30,
  "alt-svc" => 31,
  "content-disposition" => 32,
  "content-language" => 33,
  "content-range" => 34,
  "referrer-policy" => 35,
  "access-control-allow-credentials" => 36,
  "access-control-allow-headers" => 37,
  "access-control-allow-methods" => 38,
  "access-control-expose-headers" => 39,
  "x-cache" => 40,
}

/// What JS registered with clientSetup(), for the life of its environment
struct Shared {
  on_batch: sys::napi_ref,
  commands: *mut u8,
  commands_len: usize,
  events: *mut u8,
  events_len: usize,
}

#[derive(Default)]
struct Outbox {
  events: BytesMut,
  bodies: BytesMut,
  /// The flusher task, while it waits for events
  flusher: Option<Waker>,
  /// Whether a flusher task runs on the thread's reactor
  flushing: bool,
}

thread_local! {
  static SHARED: RefCell<Option<Shared>> = const { RefCell::new(None) };
  static ORIGINS: RefCell<HashMap<u32, Rc<Origin>>> = RefCell::new(HashMap::new());
  static NEXT_ORIGIN: Cell<u32> = const { Cell::new(1) };
  /// The requests JS can still abort, pause or feed, by the slot of their
  /// id (see agent.js: its low bits; the rest tells the uses of a slot
  /// apart)
  static REQUESTS: RefCell<Vec<Option<Rc<Control>>>> = const { RefCell::new(Vec::new()) };
  static IN_FLIGHT: Cell<usize> = const { Cell::new(0) };
  static OUTBOX: RefCell<Outbox> = RefCell::new(Outbox::default());
  /// Node's root certificates, parsed once per thread
  static DEFAULT_ROOTS: RefCell<Option<Arc<RootCertStore>>> = const { RefCell::new(None) };
}

/// Where an origin's connections go
enum Target {
  Tcp(String, u16),
  Unix(String),
}

struct Settings {
  /// 0: no limit
  connections: usize,
  keep_alive: Duration,
  keep_alive_max: Duration,
  keep_alive_threshold: Duration,
  headers_timeout: Duration,
  body_timeout: Duration,
  connect_timeout: Duration,
}

/// An origin of an agent, with its pool of connections
struct Origin {
  target: Target,
  tls: Option<(TlsConnector, ServerName<'static>)>,
  settings: Settings,
  /// Requests waiting for a connection
  queue: RefCell<VecDeque<Job>>,
  /// Connections waiting for a request, the most recently used last
  idle: RefCell<Vec<Rc<Slot>>>,
  /// Every connection, open or opening: closing the origin wakes them
  slots: RefCell<Vec<Rc<Slot>>>,
  connecting: Cell<usize>,
  established: Cell<usize>,
  closed: Cell<bool>,
}

/// How a connection's task hears of its next request, and of its origin
/// closing
#[derive(Default)]
struct Slot {
  job: RefCell<Option<Job>>,
  waker: RefCell<Option<Waker>>,
}

impl Slot {
  fn register(&self, cx: &Context<'_>) {
    register(&self.waker, cx);
  }

  fn wake(&self) {
    if let Some(waker) = self.waker.borrow().as_ref() {
      waker.wake_by_ref();
    }
  }
}

fn register(slot: &RefCell<Option<Waker>>, cx: &Context<'_>) {
  let mut slot = slot.borrow_mut();
  match slot.as_ref() {
    Some(waker) if waker.will_wake(cx.waker()) => {}
    _ => *slot = Some(cx.waker().clone()),
  }
}

/// What JS controls of a request in flight
struct Control {
  id: u32,
  aborted: Cell<bool>,
  /// JS paused the response body
  paused: Cell<bool>,
  /// The task of the connection that serves the request
  waker: RefCell<Option<Waker>>,
  upload: RefCell<Upload>,
}

/// A streamed request body: clientBody() fills it, hyper drains it
#[derive(Default)]
struct Upload {
  chunks: VecDeque<Bytes>,
  buffered: usize,
  ended: bool,
  /// clientBody() reported the queue as full: JS waits for a drain event
  wants_drain: bool,
  /// hyper took a chunk since the last check of the headers timeout
  progressed: bool,
  waker: Option<Waker>,
}

impl Control {
  fn wake(&self) {
    if let Some(waker) = self.waker.borrow().as_ref() {
      waker.wake_by_ref();
    }
  }
}

/// A request from its command to the end of its response
struct Job {
  request: Request<RequestBody>,
  control: Rc<Control>,
  headers_timeout: Duration,
  body_timeout: Duration,
  reset: bool,
  streaming: bool,
  /// Times it was put back in the queue (its connection was gone)
  retries: u8,
  _flight: Flight,
}

/// Counts a request in flight: the reactor keeps the Node event loop alive
/// while there is one
struct Flight(u32);

/// Bits of a request id that are its slot
const SLOT_BITS: u32 = 22;

fn slot_of(id: u32) -> usize {
  (id & ((1 << SLOT_BITS) - 1)) as usize
}

/// The request in flight with this id, if it still is
fn control_of(id: u32) -> Option<Rc<Control>> {
  REQUESTS.with(|r| {
    r.borrow()
      .get(slot_of(id))
      .and_then(|slot| slot.as_ref())
      .filter(|control| control.id == id)
      .cloned()
  })
}

impl Flight {
  fn new(id: u32, control: &Rc<Control>) -> Self {
    REQUESTS.with(|r| {
      let mut r = r.borrow_mut();
      let slot = slot_of(id);
      if r.len() <= slot {
        r.resize(slot + 1, None);
      }
      r[slot] = Some(control.clone());
    });
    IN_FLIGHT.set(IN_FLIGHT.get() + 1);
    Flight(id)
  }
}

impl Drop for Flight {
  fn drop(&mut self) {
    // May run while the thread's locals are destroyed
    let _ = REQUESTS.try_with(|r| {
      if let Ok(mut r) = r.try_borrow_mut() {
        // JS may have reused the slot already
        if let Some(slot) = r.get_mut(slot_of(self.0)) {
          if slot.as_ref().is_some_and(|control| control.id == self.0) {
            *slot = None;
          }
        }
      }
    });
    let _ = IN_FLIGHT.try_with(|n| n.set(n.get().saturating_sub(1)));
  }
}

enum RequestBody {
  /// Sent with the request's command (None: no body)
  Fixed(Option<Bytes>),
  Stream(Rc<Control>),
}

#[derive(Debug)]
struct BodyAborted;

impl std::fmt::Display for BodyAborted {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("request body aborted")
  }
}

impl std::error::Error for BodyAborted {}

impl HttpBody for RequestBody {
  type Data = Bytes;
  type Error = BodyAborted;

  fn poll_frame(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
  ) -> Poll<Option<std::result::Result<Frame<Bytes>, BodyAborted>>> {
    match self.get_mut() {
      RequestBody::Fixed(body) => Poll::Ready(body.take().map(|body| Ok(Frame::data(body)))),
      RequestBody::Stream(control) => {
        if control.aborted.get() {
          return Poll::Ready(Some(Err(BodyAborted)));
        }
        let mut upload = control.upload.borrow_mut();
        match upload.chunks.pop_front() {
          Some(chunk) => {
            upload.buffered -= chunk.len();
            upload.progressed = true;
            if upload.buffered == 0 && upload.wants_drain {
              upload.wants_drain = false;
              emit_drain(control.id);
            }
            Poll::Ready(Some(Ok(Frame::data(chunk))))
          }
          None if upload.ended => Poll::Ready(None),
          None => {
            upload.waker = Some(cx.waker().clone());
            Poll::Pending
          }
        }
      }
    }
  }

  fn is_end_stream(&self) -> bool {
    match self {
      RequestBody::Fixed(body) => body.is_none(),
      RequestBody::Stream(_) => false,
    }
  }

  fn size_hint(&self) -> SizeHint {
    match self {
      RequestBody::Fixed(body) => SizeHint::with_exact(body.as_ref().map_or(0, |b| b.len() as u64)),
      RequestBody::Stream(_) => SizeHint::default(),
    }
  }
}

/// A request's failure, as its error event
struct Failure {
  kind: u32,
  code: String,
  message: String,
}

impl Failure {
  fn new(kind: u32, message: impl Into<String>) -> Self {
    Failure {
      kind,
      code: String::new(),
      message: message.into(),
    }
  }

  fn closed() -> Self {
    Failure::new(ERROR_SOCKET, "other side closed")
  }

  /// `target`: what node:net names after the code (`127.0.0.1:80`, a
  /// socket path), and the host name of a failed lookup
  fn from_io(err: &std::io::Error, syscall: &str, target: &Target) -> Self {
    use std::io::ErrorKind::*;
    if let Some(tls) = err
      .get_ref()
      .and_then(|inner| inner.downcast_ref::<tokio_rustls::rustls::Error>())
    {
      return Failure::from_tls(tls);
    }
    let code = match err.kind() {
      ConnectionRefused => "ECONNREFUSED",
      ConnectionReset => "ECONNRESET",
      ConnectionAborted => "ECONNABORTED",
      NotConnected => "ENOTCONN",
      AddrNotAvailable => "EADDRNOTAVAIL",
      BrokenPipe => "EPIPE",
      TimedOut => "ETIMEDOUT",
      NotFound => "ENOENT",
      PermissionDenied => "EACCES",
      HostUnreachable => "EHOSTUNREACH",
      NetworkUnreachable => "ENETUNREACH",
      UnexpectedEof => return Failure::closed(),
      _ => {
        // getaddrinfo() failures have no kind of their own
        let message = err.to_string();
        let code = if message.contains("Temporary failure") {
          "EAI_AGAIN"
        } else if message.contains("failed to lookup address") {
          "ENOTFOUND"
        } else {
          return Failure::new(ERROR_SOCKET, message);
        };
        return Failure {
          kind: ERROR_CODE,
          code: code.to_string(),
          message: match target {
            Target::Tcp(host, _) => format!("getaddrinfo {code} {host}"),
            Target::Unix(_) => format!("getaddrinfo {code}"),
          },
        };
      }
    };
    Failure {
      kind: ERROR_CODE,
      code: code.to_string(),
      message: match target {
        Target::Tcp(host, port) if syscall == "connect" => {
          format!("{syscall} {code} {host}:{port}")
        }
        Target::Unix(path) if syscall == "connect" => format!("{syscall} {code} {path}"),
        _ => format!("{syscall} {code}"),
      },
    }
  }

  /// With the codes of node:tls where there is one
  fn from_tls(err: &tokio_rustls::rustls::Error) -> Self {
    use tokio_rustls::rustls::Error;
    let code = match err {
      Error::InvalidCertificate(CertificateError::UnknownIssuer) => {
        "UNABLE_TO_GET_ISSUER_CERT_LOCALLY"
      }
      Error::InvalidCertificate(
        CertificateError::Expired | CertificateError::ExpiredContext { .. },
      ) => "CERT_HAS_EXPIRED",
      Error::InvalidCertificate(
        CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. },
      ) => "CERT_NOT_YET_VALID",
      Error::InvalidCertificate(
        CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
      ) => "ERR_TLS_CERT_ALTNAME_INVALID",
      Error::InvalidCertificate(CertificateError::Revoked) => "CERT_REVOKED",
      Error::InvalidCertificate(_) => "CERT_UNTRUSTED",
      _ => "ERR_SSL_HANDSHAKE_FAILURE",
    };
    Failure {
      kind: ERROR_CODE,
      code: code.to_string(),
      message: err.to_string(),
    }
  }

  fn from_hyper(err: &hyper::Error, target: &Target) -> Self {
    let mut source = std::error::Error::source(err);
    while let Some(cause) = source {
      if let Some(io) = cause.downcast_ref::<std::io::Error>() {
        return Failure::from_io(io, "read", target);
      }
      source = cause.source();
    }
    if err.is_parse() {
      Failure::new(ERROR_PARSE, err.to_string())
    } else if err.is_incomplete_message() || err.is_canceled() || err.is_closed() {
      Failure::closed()
    } else {
      Failure::new(ERROR_SOCKET, err.to_string())
    }
  }
}

// ---------------------------------------------------------------------------
// Events: tasks -> outbox -> JS
// ---------------------------------------------------------------------------

fn pad(buf: &mut BytesMut) {
  let rest = buf.len() % 4;
  if rest != 0 {
    buf.put_bytes(0, 4 - rest);
  }
}

/// name length | code << 16, value length, name (without a code), value
fn put_headers(events: &mut BytesMut, headers: &HeaderMap) {
  for (name, value) in headers {
    let name = name.as_str();
    let code = known_header(name);
    let value = value.as_bytes();
    if code != 0 {
      events.put_u32_le(code << 16);
      events.put_u32_le(value.len() as u32);
    } else {
      events.put_u32_le(name.len() as u32 & 0xffff);
      events.put_u32_le(value.len() as u32);
      events.put_slice(name.as_bytes());
    }
    events.put_slice(value);
    pad(events);
  }
}

/// Writes an event and wakes the flusher, once per batch
fn with_outbox(f: impl FnOnce(&mut Outbox)) {
  // Not while the thread's locals are destroyed
  let waker = OUTBOX.try_with(|o| {
    let mut o = o.borrow_mut();
    f(&mut o);
    o.flusher.take()
  });
  if let Ok(Some(waker)) = waker {
    waker.wake();
  }
}

/// The task that hands the outbox to JS from inside the tick, like the
/// batched server's: it runs after the connections this turn of the driver
/// woke, and the requests its handlers dispatch reach their connections in
/// the same tick, without another turn of the driver.
async fn flusher() {
  loop {
    poll_fn(|cx| {
      OUTBOX.with(|o| {
        let mut o = o.borrow_mut();
        if o.events.is_empty() {
          o.flusher = Some(cx.waker().clone());
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
    })
    .await;
    flush();
    drain_commands();
    // Events from the commands themselves (a request that cannot be
    // built): after the tasks already woken, not in a loop of its own
    if OUTBOX.with(|o| !o.borrow().events.is_empty()) {
      tokio::task::yield_now().await;
    }
  }
}

/// Starts the flusher on a new reactor
fn ensure_flusher() {
  let start = OUTBOX.with(|o| !std::mem::replace(&mut o.borrow_mut().flushing, true));
  if start {
    super::enter(|| tokio::task::spawn_local(flusher()));
  }
}

/// The reactor went away, and the flusher with it
pub(super) fn reactor_released() {
  let _ = OUTBOX.try_with(|o| {
    let mut o = o.borrow_mut();
    o.flushing = false;
    o.flusher = None;
  });
}

/// status, headers and the reason phrase when it is not the status's own
fn emit_head(id: u32, response: &Response<Incoming>) {
  let reason = response
    .extensions()
    .get::<hyper::ext::ReasonPhrase>()
    .map(|reason| reason.as_bytes())
    .unwrap_or_default();
  let headers = response.headers();
  with_outbox(|o| {
    let events = &mut o.events;
    events.put_u32_le(EVENT_HEAD | (response.status().as_u16() as u32) << 8);
    events.put_u32_le(id);
    events.put_u32_le(headers.len() as u32 & 0xffff | (reason.len() as u32 & 0xffff) << 16);
    put_headers(events, headers);
    events.put_slice(&reason[..reason.len() & 0xffff]);
    pad(events);
  });
}

/// Returns how many body bytes wait in the outbox
fn emit_data(id: u32, data: &[u8]) -> usize {
  let mut waiting = 0;
  with_outbox(|o| {
    o.events.put_u32_le(EVENT_DATA);
    o.events.put_u32_le(id);
    o.events.put_u32_le(o.bodies.len() as u32);
    o.events.put_u32_le(data.len() as u32);
    o.bodies.put_slice(data);
    waiting = o.bodies.len();
  });
  waiting
}

fn emit_end(id: u32, trailers: Option<&HeaderMap>) {
  with_outbox(|o| {
    let count = trailers.map_or(0, |t| t.len() as u32 & 0xffff);
    o.events.put_u32_le(EVENT_END | count << 8);
    o.events.put_u32_le(id);
    if let Some(trailers) = trailers {
      put_headers(&mut o.events, trailers);
    }
  });
}

fn emit_error(id: u32, failure: &Failure) {
  with_outbox(|o| {
    let code = failure.code.as_bytes();
    let message = failure.message.as_bytes();
    let message = &message[..message.len().min(0xffff)];
    o.events.put_u32_le(EVENT_ERROR | failure.kind << 8);
    o.events.put_u32_le(id);
    o.events
      .put_u32_le(code.len() as u32 | (message.len() as u32) << 16);
    o.events.put_slice(code);
    o.events.put_slice(message);
    pad(&mut o.events);
  });
}

fn emit_drain(id: u32) {
  with_outbox(|o| {
    o.events.put_u32_le(EVENT_DRAIN);
    o.events.put_u32_le(id);
  });
}

/// Hands the outbox to JS: onBatch(eventsLength, eventsOverflow, bodies).
/// The events are copied to the shared events buffer unless they do not
/// fit; body chunks always get a fresh Buffer, since handlers keep them.
/// Returns false if there was nothing to hand over.
fn flush() -> bool {
  let (mut events, mut bodies) = OUTBOX.with(|o| {
    let mut o = o.borrow_mut();
    (std::mem::take(&mut o.events), std::mem::take(&mut o.bodies))
  });
  if events.is_empty() {
    return false;
  }
  let shared = SHARED.with(|s| {
    s.borrow()
      .as_ref()
      .map(|s| (s.on_batch, s.events, s.events_len))
  });
  if let Some((on_batch, shared_events, shared_len)) = shared {
    super::with_scope(|env| unsafe {
      let (length, overflow) = if events.len() <= shared_len {
        std::ptr::copy_nonoverlapping(events.as_ptr(), shared_events, events.len());
        (events.len() as u32, js_null(env))
      } else {
        (0, js_buffer(env, &events))
      };
      let bodies = if bodies.is_empty() {
        js_null(env)
      } else {
        js_buffer(env, &bodies)
      };
      let args = [js_u32(env, length), overflow, bodies];
      let mut function = std::ptr::null_mut();
      sys::napi_get_reference_value(env, on_batch, &mut function);
      let mut receiver = std::ptr::null_mut();
      sys::napi_get_undefined(env, &mut receiver);
      let mut returned = std::ptr::null_mut();
      let status = sys::napi_call_function(
        env,
        receiver,
        function,
        args.len(),
        args.as_ptr(),
        &mut returned,
      );
      if status != sys::Status::napi_ok {
        let mut exception = std::ptr::null_mut();
        sys::napi_get_and_clear_last_exception(env, &mut exception);
      }
    });
  }

  // Hand the allocations back for the next batch
  OUTBOX.with(|o| {
    let mut o = o.borrow_mut();
    if o.events.is_empty() && events.capacity() <= OUTBOX_KEEP {
      events.clear();
      o.events = events;
    }
    if o.bodies.is_empty() && bodies.capacity() <= OUTBOX_KEEP {
      bodies.clear();
      o.bodies = bodies;
    }
  });
  true
}

// ---------------------------------------------------------------------------
// Commands: JS -> shared buffer -> pools
// ---------------------------------------------------------------------------

fn word(buf: &[u8], at: usize) -> u32 {
  u32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], buf[at + 3]])
}

fn padded(len: usize) -> usize {
  (len + 3) & !3
}

/// Reads the commands JS wrote since the last call. JS is not running, and
/// nothing here calls into it.
fn drain_commands() {
  let Some((commands, len)) =
    SHARED.with(|s| s.borrow().as_ref().map(|s| (s.commands, s.commands_len)))
  else {
    return;
  };
  // SAFETY: a reference keeps the buffer alive, and only this thread uses it
  let buf = unsafe { std::slice::from_raw_parts_mut(commands, len) };
  let end = (word(buf, 0) as usize).min(len);
  if end <= COMMANDS_HEADER {
    return;
  }
  buf[..4].copy_from_slice(&(COMMANDS_HEADER as u32).to_le_bytes());

  let mut at = COMMANDS_HEADER;
  while at + 8 <= end {
    let first = word(buf, at);
    let id = word(buf, at + 4);
    match first & 0xff {
      OP_REQUEST => {
        if at + 28 > end {
          break;
        }
        let flags = first >> 8 & 0xff;
        let origin = word(buf, at + 8);
        let headers_timeout = word(buf, at + 12);
        let body_timeout = word(buf, at + 16);
        let head_len = word(buf, at + 20) as usize;
        let body_len = word(buf, at + 24) as usize;
        let head_at = at + 28;
        let body_at = head_at + padded(head_len);
        let next = body_at + padded(body_len);
        if next > end {
          break;
        }
        submit(
          id,
          origin,
          flags,
          (headers_timeout, body_timeout),
          &buf[head_at..head_at + head_len],
          &buf[body_at..body_at + body_len],
        );
        at = next;
      }
      op => {
        if let Some(control) = control_of(id) {
          match op {
            OP_ABORT => {
              control.aborted.set(true);
              control.wake();
              // hyper may be waiting for the rest of the request body
              let waker = control.upload.borrow_mut().waker.take();
              if let Some(waker) = waker {
                waker.wake();
              }
            }
            OP_PAUSE => control.paused.set(true),
            OP_RESUME => {
              control.paused.set(false);
              control.wake();
            }
            _ => {}
          }
        }
        at += 8;
      }
    }
  }
}

/// Queues a request on its origin. The head is `method\npath\n` followed by
/// `name\nvalue\n` for each header: none of them can hold a line feed.
fn submit(id: u32, origin: u32, flags: u32, timeouts: (u32, u32), head: &[u8], body: &[u8]) {
  // The origin closed since JS wrote the command: JS failed the request
  let Some(origin) = ORIGINS.with(|o| o.borrow().get(&origin).cloned()) else {
    return;
  };
  let streaming = flags & FLAG_STREAM != 0;
  let control = Rc::new(Control {
    id,
    aborted: Cell::new(false),
    paused: Cell::new(false),
    waker: RefCell::new(None),
    upload: RefCell::new(Upload::default()),
  });
  let body = if streaming {
    RequestBody::Stream(control.clone())
  } else if body.is_empty() {
    RequestBody::Fixed(None)
  } else {
    RequestBody::Fixed(Some(Bytes::copy_from_slice(body)))
  };
  let request = match build_request(head, body) {
    Ok(request) => request,
    Err(message) => {
      emit_error(id, &Failure::new(ERROR_INVALID, message));
      return;
    }
  };
  let timeout = |value: u32, default: Duration| match value {
    DEFAULT_TIMEOUT => default,
    value => Duration::from_millis(value as u64),
  };
  let job = Job {
    request,
    headers_timeout: timeout(timeouts.0, origin.settings.headers_timeout),
    body_timeout: timeout(timeouts.1, origin.settings.body_timeout),
    reset: flags & FLAG_RESET != 0,
    streaming,
    retries: 0,
    _flight: Flight::new(id, &control),
    control,
  };
  origin.submit(job);
}

fn build_request(
  head: &[u8],
  body: RequestBody,
) -> std::result::Result<Request<RequestBody>, &'static str> {
  // One copy: the URI and the header values are slices of it
  let head = Bytes::copy_from_slice(head);
  let mut lines = memchr::memchr_iter(b'\n', &head);
  let mut start = 0;
  let mut next = || {
    let end = lines.next()?;
    let range = start..end;
    start = end + 1;
    Some(range)
  };
  let method = next().ok_or("invalid request")?;
  let path = next().ok_or("invalid request")?;

  let mut request = Request::new(body);
  *request.method_mut() =
    Method::from_bytes(&head[method]).map_err(|_| "invalid request method")?;
  *request.uri_mut() =
    Uri::from_maybe_shared(head.slice(path)).map_err(|_| "invalid request path")?;
  let headers = request.headers_mut();
  while let Some(name) = next() {
    let value = next().ok_or("invalid request")?;
    let name = HeaderName::from_bytes(&head[name]).map_err(|_| "invalid header key")?;
    let value =
      HeaderValue::from_maybe_shared(head.slice(value)).map_err(|_| "invalid header value")?;
    headers.append(name, value);
  }
  Ok(request)
}

// ---------------------------------------------------------------------------
// Pools
// ---------------------------------------------------------------------------

impl Origin {
  /// An idle connection takes the request, or it queues and a connection
  /// opens for it
  fn submit(self: &Rc<Self>, job: Job) {
    let idle = self.idle.borrow_mut().pop();
    match idle {
      Some(slot) => {
        *slot.job.borrow_mut() = Some(job);
        slot.wake();
      }
      None => {
        self.queue.borrow_mut().push_back(job);
        self.grow();
      }
    }
  }

  /// Opens the connections the queue needs, within the origin's limit
  fn grow(self: &Rc<Self>) {
    if self.closed.get() {
      return;
    }
    let queued = self.queue.borrow().len();
    let limit = self.settings.connections;
    while self.connecting.get() < queued && (limit == 0 || self.slots.borrow().len() < limit) {
      let slot = Rc::new(Slot::default());
      self.slots.borrow_mut().push(slot.clone());
      self.connecting.set(self.connecting.get() + 1);
      tokio::task::spawn_local(run_connection(self.clone(), slot));
    }
  }

  /// The next request that JS did not abort while it waited
  fn next_job(&self) -> Option<Job> {
    let mut queue = self.queue.borrow_mut();
    loop {
      let job = queue.pop_front()?;
      if !job.control.aborted.get() {
        return Some(job);
      }
    }
  }

  /// A connection could not open. Without any open connection the origin
  /// is unreachable and every waiting request fails, like the requests
  /// pending on an undici Client; otherwise only the one it opened for.
  fn fail_connect(&self, failure: &Failure) {
    let all = self.established.get() == 0;
    while let Some(job) = self.next_job() {
      emit_error(job.control.id, failure);
      if !all {
        break;
      }
    }
  }

  /// No new requests, and every connection ends: the requests in flight
  /// were already failed, or completed, by JS
  fn close(&self) {
    self.closed.set(true);
    // Their Flights leave REQUESTS: not while it is borrowed
    let queued = std::mem::take(&mut *self.queue.borrow_mut());
    drop(queued);
    self.idle.borrow_mut().clear();
    let slots = std::mem::take(&mut *self.slots.borrow_mut());
    for slot in slots {
      let job = slot.job.borrow_mut().take();
      drop(job);
      slot.wake();
    }
  }
}

/// A connection's task ends: it leaves its origin's pool, and a request it
/// was given but never started goes back to the front of the queue
struct Membership {
  origin: Rc<Origin>,
  slot: Rc<Slot>,
  connecting: bool,
  established: bool,
}

impl Drop for Membership {
  fn drop(&mut self) {
    let origin = &self.origin;
    if self.connecting {
      origin.connecting.set(origin.connecting.get() - 1);
    }
    if self.established {
      origin.established.set(origin.established.get() - 1);
    }
    let job = self.slot.job.borrow_mut().take();
    // A closed origin emptied its lists (and the runtime may be going away)
    if origin.closed.get() {
      return;
    }
    origin
      .idle
      .borrow_mut()
      .retain(|slot| !Rc::ptr_eq(slot, &self.slot));
    origin
      .slots
      .borrow_mut()
      .retain(|slot| !Rc::ptr_eq(slot, &self.slot));
    if let Some(job) = job {
      origin.queue.borrow_mut().push_front(job);
    }
    origin.grow();
  }
}

/// One timer for all the timeouts of a connection. Each request moves the
/// deadline, but the timer is only set again when it fires early or when
/// the deadline moves before it: a busy connection sets it every few
/// seconds instead of several times per request.
#[derive(Default)]
struct Deadline {
  at: Option<Instant>,
  sleep: Option<Pin<Box<Sleep>>>,
  /// When `sleep` fires (None: it fired, or was never set)
  armed: Option<Instant>,
  /// `sleep` has the task's waker
  registered: bool,
}

impl Deadline {
  /// Zero: no deadline
  fn set(&mut self, after: Duration) {
    self.at = (!after.is_zero()).then(|| Instant::now() + after);
  }

  fn clear(&mut self) {
    self.at = None;
  }

  /// Ready once the deadline passed (and it is cleared)
  fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    let Some(at) = self.at else {
      return Poll::Pending;
    };
    loop {
      match (self.sleep.as_mut(), self.armed) {
        (Some(sleep), Some(armed)) if armed <= at => {
          if self.registered && !sleep.is_elapsed() {
            return Poll::Pending;
          }
          if sleep.as_mut().poll(cx).is_pending() {
            self.registered = true;
            return Poll::Pending;
          }
          self.armed = None;
          self.registered = false;
          if Instant::now() >= at {
            self.at = None;
            return Poll::Ready(());
          }
        }
        (Some(sleep), _) => {
          sleep.as_mut().reset(at);
          self.armed = Some(at);
          self.registered = false;
        }
        (None, _) => {
          self.sleep = Some(Box::pin(tokio::time::sleep_until(at)));
          self.armed = Some(at);
          self.registered = false;
        }
      }
    }
  }
}

type Io = TokioIo<Box<dyn super::Connection>>;

/// hyper's side of a connection, polled by the same task as its requests:
/// what one produces the other consumes in the same poll, without a
/// wakeup in between
struct Driver<'a> {
  connection: Pin<&'a mut http1::Connection<Io, RequestBody>>,
  done: bool,
}

impl Driver<'_> {
  /// Returns whether the connection ended
  fn poll(&mut self, cx: &mut Context<'_>) -> bool {
    if !self.done && self.connection.as_mut().poll(cx).is_ready() {
      self.done = true;
    }
    self.done
  }
}

async fn connect(origin: &Origin) -> std::result::Result<Box<dyn super::Connection>, Failure> {
  let stream: Box<dyn super::Connection> = match &origin.target {
    Target::Tcp(host, port) => {
      let stream = tokio::net::TcpStream::connect((host.as_str(), *port))
        .await
        .map_err(|e| Failure::from_io(&e, "connect", &origin.target))?;
      let _ = stream.set_nodelay(true);
      Box::new(stream)
    }
    Target::Unix(path) => Box::new(
      tokio::net::UnixStream::connect(path)
        .await
        .map_err(|e| Failure::from_io(&e, "connect", &origin.target))?,
    ),
  };
  match &origin.tls {
    Some((connector, name)) => {
      let stream = connector
        .connect(name.clone(), stream)
        .await
        .map_err(|e| Failure::from_io(&e, "connect", &origin.target))?;
      Ok(Box::new(stream))
    }
    None => Ok(stream),
  }
}

/// How a connection waits: for its origin to close, or a timeout
enum Opened {
  Connected(std::result::Result<Box<dyn super::Connection>, Failure>),
  Closed,
}

// Lives on the stack of one poll: boxing the response would cost an
// allocation per request
#[allow(clippy::large_enum_variant)]
enum Sent {
  Response(
    std::result::Result<
      Response<Incoming>,
      hyper::client::conn::TrySendError<Request<RequestBody>>,
    >,
  ),
  TimedOut,
  Aborted,
}

enum Received {
  Frame(Option<std::result::Result<Frame<Bytes>, hyper::Error>>),
  TimedOut,
  Aborted,
}

/// A connection of an origin: opens it, then serves one request at a time
/// until it closes, idles for too long, or its origin closes
async fn run_connection(origin: Rc<Origin>, slot: Rc<Slot>) {
  let mut membership = Membership {
    origin: origin.clone(),
    slot: slot.clone(),
    connecting: true,
    established: false,
  };
  let mut deadline = Deadline::default();

  let opened = {
    let connecting = connect(&origin);
    tokio::pin!(connecting);
    deadline.set(origin.settings.connect_timeout);
    poll_fn(|cx| {
      if origin.closed.get() {
        return Poll::Ready(Opened::Closed);
      }
      if let Poll::Ready(result) = connecting.as_mut().poll(cx) {
        return Poll::Ready(Opened::Connected(result));
      }
      if deadline.poll(cx).is_ready() {
        return Poll::Ready(Opened::Connected(Err(Failure::new(
          ERROR_CONNECT_TIMEOUT,
          "Connect Timeout Error",
        ))));
      }
      slot.register(cx);
      Poll::Pending
    })
    .await
  };
  let handshake = match opened {
    Opened::Closed => return,
    Opened::Connected(Err(failure)) => {
      origin.fail_connect(&failure);
      return;
    }
    Opened::Connected(Ok(io)) => {
      http1::Builder::new()
        .handshake::<_, RequestBody>(TokioIo::new(io))
        .await
    }
  };
  let (mut sender, connection) = match handshake {
    Ok(parts) => parts,
    Err(err) => {
      origin.fail_connect(&Failure::from_hyper(&err, &origin.target));
      return;
    }
  };
  membership.connecting = false;
  origin.connecting.set(origin.connecting.get() - 1);
  membership.established = true;
  origin.established.set(origin.established.get() + 1);

  tokio::pin!(connection);
  let mut driver = Driver {
    connection,
    done: false,
  };
  let mut keep_alive = origin.settings.keep_alive;
  let mut served = 0u32;

  loop {
    // After a response, hyper says when the connection takes the next
    // request (or that it closed)
    if served > 0 {
      let ready = poll_fn(|cx| {
        driver.poll(cx);
        sender.poll_ready(cx)
      })
      .await;
      if ready.is_err() {
        return;
      }
    }

    let job = match origin.next_job() {
      Some(job) => job,
      None => {
        deadline.set(keep_alive);
        origin.idle.borrow_mut().push(slot.clone());
        let next = poll_fn(|cx| {
          if let Some(job) = slot.job.borrow_mut().take() {
            return Poll::Ready(Some(job));
          }
          if origin.closed.get() || driver.poll(cx) || deadline.poll(cx).is_ready() {
            return Poll::Ready(None);
          }
          slot.register(cx);
          Poll::Pending
        })
        .await;
        match next {
          Some(job) => job,
          None => return,
        }
      }
    };
    let Job {
      request,
      control,
      headers_timeout,
      body_timeout,
      reset,
      streaming,
      retries,
      _flight: flight,
    } = job;
    if control.aborted.get() {
      continue;
    }
    let id = control.id;

    // The headers timeout runs from here; a request body that is still
    // being sent pushes it back
    let mut started = false;
    let sending = sender.try_send_request(request);
    tokio::pin!(sending);
    let sent = poll_fn(|cx| {
      driver.poll(cx);
      if control.aborted.get() {
        return Poll::Ready(Sent::Aborted);
      }
      if let Poll::Ready(result) = sending.as_mut().poll(cx) {
        return Poll::Ready(Sent::Response(result));
      }
      if !std::mem::replace(&mut started, true) {
        deadline.set(headers_timeout);
      }
      while deadline.poll(cx).is_ready() {
        if !std::mem::take(&mut control.upload.borrow_mut().progressed) {
          return Poll::Ready(Sent::TimedOut);
        }
        deadline.set(headers_timeout);
      }
      register(&control.waker, cx);
      Poll::Pending
    })
    .await;
    let response = match sent {
      // The connection goes with its request
      Sent::Aborted => return,
      Sent::TimedOut => {
        emit_error(
          id,
          &Failure::new(ERROR_HEADERS_TIMEOUT, "Headers Timeout Error"),
        );
        return;
      }
      Sent::Response(Ok(response)) => response,
      Sent::Response(Err(mut err)) => {
        match err.take_message() {
          // The keep-alive connection closed before the request left: it
          // goes to another connection
          Some(request) if served > 0 && retries < 3 => {
            origin.queue.borrow_mut().push_front(Job {
              request,
              control,
              headers_timeout,
              body_timeout,
              reset,
              streaming,
              retries: retries + 1,
              _flight: flight,
            });
          }
          _ => emit_error(id, &Failure::from_hyper(err.error(), &origin.target)),
        }
        return;
      }
    };

    emit_head(id, &response);
    // undici's keep-alive: the server's hint minus a safety margin, capped
    let mut reusable = !reset;
    keep_alive = origin.settings.keep_alive;
    if let Some(hint) = response
      .headers()
      .get("keep-alive")
      .and_then(keep_alive_hint)
    {
      match hint.checked_sub(origin.settings.keep_alive_threshold) {
        Some(timeout) if !timeout.is_zero() => {
          keep_alive = timeout.min(origin.settings.keep_alive_max);
        }
        _ => reusable = false,
      }
    }

    let mut body = response.into_body();
    let mut trailers = None;
    // The body timeout restarts with every frame, but its clock is only
    // read when the next one has to be waited for
    let mut restart = true;
    loop {
      let received = poll_fn(|cx| {
        if control.aborted.get() {
          return Poll::Ready(Received::Aborted);
        }
        // A paused body is not read, and does not time out
        if control.paused.get() {
          restart = true;
          driver.poll(cx);
          register(&control.waker, cx);
          return Poll::Pending;
        }
        // Asking for a frame is what makes hyper read one: ask, let it
        // read, and take the frame in the same poll
        if let Poll::Ready(frame) = Pin::new(&mut body).poll_frame(cx) {
          return Poll::Ready(Received::Frame(frame));
        }
        driver.poll(cx);
        if let Poll::Ready(frame) = Pin::new(&mut body).poll_frame(cx) {
          return Poll::Ready(Received::Frame(frame));
        }
        if std::mem::take(&mut restart) {
          deadline.set(body_timeout);
        }
        if deadline.poll(cx).is_ready() {
          return Poll::Ready(Received::TimedOut);
        }
        register(&control.waker, cx);
        Poll::Pending
      })
      .await;
      restart = true;
      match received {
        Received::Frame(Some(Ok(frame))) => match frame.into_data() {
          Ok(data) => {
            if !data.is_empty() {
              // A fast download must not fill the outbox in one poll: JS
              // gets what is there, and a say in whether more is read
              if emit_data(id, &data) > OUTBOX_HIGH_WATER_MARK {
                tokio::task::yield_now().await;
              }
            }
          }
          Err(frame) => {
            if let Ok(headers) = frame.into_trailers() {
              trailers = Some(headers);
            }
          }
        },
        Received::Frame(None) => break,
        Received::Frame(Some(Err(err))) => {
          emit_error(id, &Failure::from_hyper(&err, &origin.target));
          return;
        }
        Received::TimedOut => {
          emit_error(id, &Failure::new(ERROR_BODY_TIMEOUT, "Body Timeout Error"));
          return;
        }
        Received::Aborted => return,
      }
    }
    emit_end(id, trailers.as_ref());
    deadline.clear();
    served += 1;

    // Like undici, a response that ends before its request body does takes
    // the connection with it
    let uploading = streaming && !control.upload.borrow().ended;
    drop(flight);
    if !reusable || uploading || driver.done {
      return;
    }
  }
}

/// The `timeout` parameter of a Keep-Alive response header
fn keep_alive_hint(value: &HeaderValue) -> Option<Duration> {
  let value = value.to_str().ok()?;
  value.split(',').find_map(|parameter| {
    let seconds = parameter.trim().strip_prefix("timeout=")?;
    seconds.trim().parse().ok().map(Duration::from_secs)
  })
}

// ---------------------------------------------------------------------------
// The reactor's side
// ---------------------------------------------------------------------------

/// Tells JS whether a drive is running: its commands are read at the end
/// of the tick, without a native call
pub(super) fn set_driving(driving: bool) {
  SHARED.with(|s| {
    if let Some(shared) = s.borrow().as_ref() {
      // SAFETY: the flag is the second word of the commands buffer
      unsafe {
        shared
          .commands
          .add(4)
          .cast::<u32>()
          .write_unaligned((driving as u32).to_le())
      };
    }
  });
}

/// The host's work between a tick and next_sleep(): reads the commands JS
/// wrote, hands it what the tick's tasks produced, and reads what its
/// handlers wrote in turn. Returns whether there is more to hand over.
pub(super) fn after_tick() -> bool {
  if SHARED.with(|s| s.borrow().is_none()) {
    return false;
  }
  let mut more = true;
  for _ in 0..MAX_ROUNDS_PER_TICK {
    super::enter(drain_commands);
    more = flush();
    if !more {
      break;
    }
  }
  super::update_reactor_ref();
  more
}

pub(super) fn in_flight() -> usize {
  IN_FLIGHT.get()
}

pub(super) fn has_origins() -> bool {
  ORIGINS.with(|o| !o.borrow().is_empty())
}

/// The environment goes away: every origin closes before the runtime
pub(super) fn shutdown() {
  let origins = ORIGINS.with(|o| std::mem::take(&mut *o.borrow_mut()));
  for origin in origins.values() {
    origin.close();
  }
  SHARED.with(|s| s.borrow_mut().take());
}

// ---------------------------------------------------------------------------
// The JS side
// ---------------------------------------------------------------------------

unsafe fn buffer_info(env: sys::napi_env, value: sys::napi_value) -> Result<(*mut u8, usize)> {
  let mut data = std::ptr::null_mut();
  let mut len = 0;
  super::check(sys::napi_get_buffer_info(env, value, &mut data, &mut len))?;
  Ok((data.cast(), len))
}

/// Registers the thread's batch callback and its shared buffers, once per
/// environment: `commands` (8 header bytes, then what JS dispatches) and
/// `events` (what onBatch reads).
#[napi]
pub fn client_setup(
  env: Env,
  on_batch: Unknown<'_>,
  commands: Unknown<'_>,
  events: Unknown<'_>,
) -> Result<()> {
  if SHARED.with(|s| s.borrow().is_some()) {
    return Err(Error::from_reason("the client is already set up"));
  }
  let raw = env.raw();
  let reference = |value: sys::napi_value| -> Result<sys::napi_ref> {
    let mut reference = std::ptr::null_mut();
    unsafe { super::check(sys::napi_create_reference(raw, value, 1, &mut reference))? };
    Ok(reference)
  };
  let (commands_data, commands_len) = unsafe { buffer_info(raw, commands.raw())? };
  let (events_data, events_len) = unsafe { buffer_info(raw, events.raw())? };
  if commands_len < COMMANDS_HEADER {
    return Err(Error::from_reason("the commands buffer is too small"));
  }
  // The references keep the buffers, and so their data, alive
  reference(commands.raw())?;
  reference(events.raw())?;
  let on_batch = reference(on_batch.raw())?;
  SHARED.with(|s| {
    *s.borrow_mut() = Some(Shared {
      on_batch,
      commands: commands_data,
      commands_len,
      events: events_data,
      events_len,
    })
  });
  Ok(())
}

/// The header names that events carry as a code (their index plus one)
#[napi]
pub fn client_header_names() -> Vec<String> {
  KNOWN_HEADERS.iter().map(|name| name.to_string()).collect()
}

/// The reason phrases that events leave out, by status code
#[napi]
pub fn client_status_texts() -> Vec<String> {
  (0..600u16)
    .map(|code| {
      hyper::StatusCode::from_u16(code)
        .ok()
        .and_then(|status| status.canonical_reason())
        .unwrap_or_default()
        .to_string()
    })
    .collect()
}

/// Whether Node's root certificates reached this thread already
#[napi]
pub fn client_has_default_roots() -> bool {
  DEFAULT_ROOTS.with(|r| r.borrow().is_some())
}

/// An origin of an agent: where and how its connections open
#[napi(object)]
pub struct ClientOriginOptions {
  pub host: String,
  pub port: u32,
  pub tls: bool,
  /// Connect to this unix socket instead of host and port
  pub socket_path: Option<String>,
  /// TLS server name, when it is not the host
  pub servername: Option<String>,
  /// PEM certificates to trust instead of Node's roots
  pub ca: Option<String>,
  /// Node's roots as PEM, when clientHasDefaultRoots() is false
  pub default_ca: Option<String>,
  pub reject_unauthorized: Option<bool>,
  /// PEM client certificate chain and key
  pub cert: Option<String>,
  pub key: Option<String>,
  /// Connections to the origin (0: no limit)
  pub connections: Option<u32>,
  /// Milliseconds, as in undici (0: disabled)
  pub keep_alive_timeout: Option<u32>,
  pub keep_alive_max_timeout: Option<u32>,
  pub keep_alive_timeout_threshold: Option<u32>,
  pub headers_timeout: Option<u32>,
  pub body_timeout: Option<u32>,
  pub connect_timeout: Option<u32>,
}

/// Accepts any certificate: `rejectUnauthorized: false`
#[derive(Debug)]
struct AcceptAnyCertificate(WebPkiSupportedAlgorithms);

impl ServerCertVerifier for AcceptAnyCertificate {
  fn verify_server_cert(
    &self,
    _end_entity: &CertificateDer<'_>,
    _intermediates: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    _now: UnixTime,
  ) -> std::result::Result<ServerCertVerified, tokio_rustls::rustls::Error> {
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> std::result::Result<HandshakeSignatureValid, tokio_rustls::rustls::Error> {
    tokio_rustls::rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> std::result::Result<HandshakeSignatureValid, tokio_rustls::rustls::Error> {
    tokio_rustls::rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.0.supported_schemes()
  }
}

fn root_store(pem: &str) -> Result<RootCertStore> {
  let certificates: Vec<_> = rustls_pemfile::certs(&mut pem.as_bytes())
    .collect::<std::result::Result<_, _>>()
    .map_err(|e| Error::from_reason(format!("Invalid CA certificate: {e}")))?;
  let mut roots = RootCertStore::empty();
  let (added, _) = roots.add_parsable_certificates(certificates);
  if added == 0 {
    return Err(Error::from_reason("No CA certificate found"));
  }
  Ok(roots)
}

/// TLS settings of an origin's connections: HTTP/1.1 only
fn tls_connector(options: &ClientOriginOptions) -> Result<TlsConnector> {
  let provider = crate::crypto_provider();
  let algorithms = provider.signature_verification_algorithms;
  let builder = ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {e}")))?;
  let builder = if options.reject_unauthorized == Some(false) {
    builder
      .dangerous()
      .with_custom_certificate_verifier(Arc::new(AcceptAnyCertificate(algorithms)))
  } else {
    let roots = match &options.ca {
      Some(ca) => Arc::new(root_store(ca)?),
      None => DEFAULT_ROOTS.with(|r| -> Result<_> {
        let mut r = r.borrow_mut();
        if r.is_none() {
          let pem = options
            .default_ca
            .as_deref()
            .ok_or_else(|| Error::from_reason("The root certificates are missing"))?;
          *r = Some(Arc::new(root_store(pem)?));
        }
        Ok(r.as_ref().expect("set above").clone())
      })?,
    };
    builder.with_root_certificates(roots)
  };
  let mut config = match (&options.cert, &options.key) {
    (Some(cert), Some(key)) => {
      let certificates: Vec<_> = rustls_pemfile::certs(&mut cert.as_bytes())
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| Error::from_reason(format!("Invalid TLS certificate: {e}")))?;
      let key = rustls_pemfile::private_key(&mut key.as_bytes())
        .map_err(|e| Error::from_reason(format!("Invalid TLS key: {e}")))?
        .ok_or_else(|| Error::from_reason("No private key found"))?;
      builder
        .with_client_auth_cert(certificates, key)
        .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {e}")))?
    }
    (None, None) => builder.with_no_client_auth(),
    _ => return Err(Error::from_reason("key and cert must be provided together")),
  };
  config.alpn_protocols = vec![b"http/1.1".to_vec()];
  Ok(TlsConnector::from(Arc::new(config)))
}

/// Opens an origin: requests name it by the returned id. It keeps the
/// thread's reactor until clientCloseOrigin().
#[napi]
pub fn client_origin(env: Env, options: ClientOriginOptions) -> Result<u32> {
  if SHARED.with(|s| s.borrow().is_none()) {
    return Err(Error::from_reason("the client is not set up"));
  }
  let tls = if options.tls {
    let name = options.servername.as_deref().unwrap_or(&options.host);
    let name = ServerName::try_from(name.to_string())
      .map_err(|_| Error::from_reason(format!("Invalid server name: {name}")))?;
    Some((tls_connector(&options)?, name))
  } else {
    None
  };
  let target = match &options.socket_path {
    Some(path) => Target::Unix(path.clone()),
    None => {
      let port = u16::try_from(options.port)
        .map_err(|_| Error::from_reason(format!("Invalid port: {}", options.port)))?;
      Target::Tcp(options.host.clone(), port)
    }
  };
  let millis = |value: Option<u32>, default: u64| {
    Duration::from_millis(value.map_or(default, |value| value as u64))
  };
  let settings = Settings {
    connections: options.connections.unwrap_or(0) as usize,
    keep_alive: millis(options.keep_alive_timeout, 4_000),
    keep_alive_max: millis(options.keep_alive_max_timeout, 600_000),
    keep_alive_threshold: millis(options.keep_alive_timeout_threshold, 2_000),
    headers_timeout: millis(options.headers_timeout, 300_000),
    body_timeout: millis(options.body_timeout, 300_000),
    connect_timeout: millis(options.connect_timeout, 10_000),
  };

  super::ensure_reactor(env.raw())?;
  ensure_flusher();
  let id = NEXT_ORIGIN.with(|n| {
    let id = n.get();
    n.set(id.wrapping_add(1).max(1));
    id
  });
  let origin = Rc::new(Origin {
    target,
    tls,
    settings,
    queue: RefCell::new(VecDeque::new()),
    idle: RefCell::new(Vec::new()),
    slots: RefCell::new(Vec::new()),
    connecting: Cell::new(0),
    established: Cell::new(0),
    closed: Cell::new(false),
  });
  ORIGINS.with(|o| o.borrow_mut().insert(id, origin));
  super::update_reactor_ref();
  Ok(id)
}

/// Closes an origin and its connections. JS completed or failed its
/// requests before. The reactor is released with the thread's last origin
/// (and server).
#[napi]
pub fn client_close_origin(id: u32) {
  // What JS dispatched to it before must not outlive it
  super::enter(drain_commands);
  let Some(origin) = ORIGINS.with(|o| o.borrow_mut().remove(&id)) else {
    return;
  };
  origin.close();
  super::update_reactor_ref();
  // The next drive lets the connections' tasks end
  super::request_drive();
  super::teardown_reactor_if_idle();
}

/// How many origins are open on the thread, for the tests
#[napi]
pub fn client_origin_count() -> u32 {
  ORIGINS.with(|o| o.borrow().len() as u32)
}

/// Drives the event loop now: JS dispatched outside of a drive. The
/// requests leave in this call, instead of after a wakeup through the
/// reactor's descriptor.
#[napi]
pub fn client_drive() {
  super::run_drives();
}

/// Reads the commands now: their buffer is full
#[napi]
pub fn client_drain() {
  super::enter(drain_commands);
  finish_call();
}

/// A chunk of a streamed request body, and whether it is the last one.
/// Returns false when JS should wait for the request's drain event before
/// the next chunk.
#[napi]
pub fn client_body(env: Env, id: u32, chunk: Unknown<'_>, end: bool) -> Result<bool> {
  // The request's command comes first
  super::enter(drain_commands);
  let (data, len) = unsafe { buffer_info(env.raw(), chunk.raw())? };
  let Some(control) = control_of(id) else {
    finish_call();
    return Ok(true);
  };
  let (waker, writable) = {
    let mut upload = control.upload.borrow_mut();
    if len > 0 {
      // SAFETY: the chunk is alive for the call, and copied
      let chunk = unsafe { std::slice::from_raw_parts(data, len) };
      upload.chunks.push_back(Bytes::copy_from_slice(chunk));
      upload.buffered += len;
    }
    upload.ended |= end;
    let writable = upload.buffered < UPLOAD_HIGH_WATER_MARK;
    if !writable && !end {
      upload.wants_drain = true;
    }
    (upload.waker.take(), writable)
  };
  if let Some(waker) = waker {
    waker.wake();
  }
  finish_call();
  Ok(writable)
}

/// After a call from JS outside of a drive: what it left in the outbox
/// needs one
fn finish_call() {
  if OUTBOX.with(|o| !o.borrow().events.is_empty()) {
    super::request_drive();
  }
  super::update_reactor_ref();
}
