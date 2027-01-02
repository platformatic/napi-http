//! The local transport: hyper on a tokio `LocalEventLoop`
//! (tokio-rs/tokio#8479), driven from libuv on the JS thread. No tokio
//! threads. It is the transport of createServer() on Unix (`server.js`).
//!
//! Two servers are here. The batched one (`localBatchListen`, `batch.rs`,
//! `local-batched.js`) is that default: a turn of the loop hands JS every
//! request it read in one call, and takes the responses back in one. The
//! per-request one (`localListen`, `local.js`) is the experiment the
//! transport started as: the hyper service calls into JS synchronously from
//! inside `tick()`, and JS answers through `localRespond`.
//!
//! libuv integration follows the `uv_backend_fd` / `uv_backend_timeout`
//! shape: a `uv_poll_t` on the loop's `event_fd()` and a `uv_timer_t` armed
//! from `next_sleep()`, both calling `tick()`.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::convert::Infallible;
use std::ffi::{c_int, c_void};
use std::ptr;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body as HttpBody, Incoming};
use hyper::header::{HeaderName, HeaderValue};
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use napi::bindgen_prelude::*;
use napi::sys;
use napi_derive::napi;

use crate::lend::{js_buffer, js_buffers_of};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::runtime::event_loop::LocalEventLoop;
use tokio::runtime::{Builder, Handle};
use tokio::sync::{oneshot, watch};
use tokio_rustls::TlsAcceptor;

mod batch;
mod client;
mod cork;
mod direct_map;
mod http3;
mod look_again;
mod solo;

type UvLoop = c_void;
type UvHandle = c_void;

// uv_handle_type values from uv.h
const UV_POLL: c_int = 8;
const UV_TIMER: c_int = 13;
const UV_READABLE: c_int = 1;

extern "C" {
  fn napi_get_uv_event_loop(env: sys::napi_env, loop_: *mut *mut UvLoop) -> sys::napi_status;
  // Node-API 8, which the napi crate only declares behind its `napi8` feature
  fn napi_add_async_cleanup_hook(
    env: sys::napi_env,
    hook: unsafe extern "C" fn(*mut c_void, *mut c_void),
    arg: *mut c_void,
    remove_handle: *mut *mut c_void,
  ) -> sys::napi_status;
  fn napi_remove_async_cleanup_hook(remove_handle: *mut c_void) -> sys::napi_status;
  fn uv_handle_size(kind: c_int) -> usize;
  fn uv_poll_init(loop_: *mut UvLoop, handle: *mut UvHandle, fd: c_int) -> c_int;
  fn uv_poll_start(
    handle: *mut UvHandle,
    events: c_int,
    cb: unsafe extern "C" fn(*mut UvHandle, c_int, c_int),
  ) -> c_int;
  fn uv_poll_stop(handle: *mut UvHandle) -> c_int;
  fn uv_timer_init(loop_: *mut UvLoop, handle: *mut UvHandle) -> c_int;
  fn uv_timer_start(
    handle: *mut UvHandle,
    cb: unsafe extern "C" fn(*mut UvHandle),
    timeout: u64,
    repeat: u64,
  ) -> c_int;
  fn uv_timer_stop(handle: *mut UvHandle) -> c_int;
  fn uv_close(handle: *mut UvHandle, cb: unsafe extern "C" fn(*mut UvHandle));
  fn uv_ref(handle: *mut UvHandle);
  fn uv_unref(handle: *mut UvHandle);
  #[link_name = "malloc"]
  fn libc_malloc(size: usize) -> *mut c_void;
  #[link_name = "free"]
  fn libc_free(ptr: *mut c_void);
}

/// Upper bound on back-to-back ticks per libuv callback, so a busy runtime
/// still yields to the rest of the Node event loop.
const MAX_DRIVES_PER_WAKE: usize = 4;
/// Tasks polled per `tick()`. Each tick ends with one batch for JS, so a
/// tick that polls every ready connection makes the biggest batches: with
/// 61 (the old `event_interval` default) the client is 15% slower on 64
/// connections. The servers do not care. Together with
/// MAX_DRIVES_PER_WAKE, about 4000 polls per libuv callback, as before.
const DEFAULT_TICK_BUDGET: usize = 1024;

/// The thread's event loop, shared by all its servers, with the libuv
/// handles that drive it. Created with the first server, torn down after
/// the last one closes.
struct Reactor {
  /// Mutably borrowed while it ticks; JS reaches the runtime through
  /// `handle` instead (`spawn_local()`).
  el: RefCell<LocalEventLoop>,
  handle: Handle,
  /// Tasks polled per tick
  tick_budget: usize,
  poll: *mut UvHandle,
  timer: *mut UvHandle,
  /// Resource and async context for the callback scope each wake runs in,
  /// so nextTicks and microtasks drain like after any libuv callback.
  resource: sys::napi_ref,
  async_context: sys::napi_async_context,
  /// The hook that releases the reactor when its environment exits first
  /// (a worker thread that ends with an agent or a server still open)
  cleanup: *mut c_void,
}

/// One server: its JS callbacks and the signal that stops it. Kept apart
/// from `REACTOR`, and never borrowed while JS runs, so JS can start and
/// close servers from inside `tick()`.
struct Server {
  // Per-request mode callbacks (null in batched mode)
  on_request: sys::napi_ref,
  on_data: sys::napi_ref,
  on_end: sys::napi_ref,
  // Batched mode: one callback per batch, plus the shared request-heads
  // buffer it reads from (null in per-request mode)
  on_batch: sys::napi_ref,
  shared_heads: *mut u8,
  shared_heads_len: usize,
  /// Where JS writes the heads of its responses: what a batch's handlers
  /// answered before they returned is read from here once the callback
  /// returns how much that is (see call_batch)
  response_heads: *const u8,
  response_heads_len: usize,
  /// Every reference above, deleted on close
  refs: Vec<sys::napi_ref>,
  /// Stops the accept loop and closes the server's connections, gracefully
  /// or at once
  shutdown: watch::Sender<Shutdown>,
  /// Open connections. A closed server stays registered until they end, so
  /// their in-flight requests (and client aborts) still reach JS
  connections: usize,
  closing: bool,
  /// The connections, for localClose() to tell each whether it stays
  /// (those that ended are dropped from the list as it grows)
  peers: Vec<std::rc::Weak<batch::ConnectionPeer>>,
  /// The listening socket, closed right away by localClose() like
  /// net.Server.close() (the accept loop only borrows it while polling)
  listener: ListenerSlot,
  socket_path: Option<String>,
  /// server.ref()/unref(): an unreferenced server does not keep the Node
  /// event loop alive (its open connections still do)
  referenced: bool,
  /// The server has a QUIC endpoint (HTTP/3). localClose() counts it as a
  /// connection, which ends once its UDP socket is closed (http3::serve).
  http3: bool,
}

type ListenerSlot = std::rc::Rc<RefCell<Option<Listener>>>;

/// What a server tells its connections
#[derive(Clone, Copy, Default)]
struct Shutdown {
  /// The server closed: connections end once they are idle
  closing: bool,
  /// How many times closeAllConnections() was called: each call drops the
  /// connections open then, requests in flight included
  drop_all: u32,
}

/// A client connection, TCP or unix socket
trait Connection: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin> Connection for T {}

/// An accepted connection, with its client address (TCP only)
type Accepted = (crate::Accepted, Option<std::net::SocketAddr>);

impl crate::Accepted {
  /// The connection as hyper or TLS gets it. One the server ends can be
  /// closed in two steps (linger.rs), like on the thread transport.
  fn local(self, tls: bool, peer: &std::rc::Rc<batch::ConnectionPeer>) -> Io {
    use crate::flat_write::FlatWrite;
    use crate::linger::Lingering;
    match self {
      crate::Accepted::Tcp(stream) => Io::Tcp(Lingering::new(FlatWrite(stream), tls, peer.clone())),
      crate::Accepted::Unix(stream) => Io::Other(Box::new(Lingering::new(
        FlatWrite(stream),
        tls,
        peer.clone(),
      ))),
    }
  }
}

/// What a connection is served on. A plain TCP stream, by far the usual
/// case, is kept in place, in the connection's task: in a box of its own it
/// is one more cache line to wait for every time hyper reads or writes,
/// once a few hundred connections take turns. Everything else (a unix
/// socket, TLS, a stream the request timeouts supervise) is boxed.
enum Io {
  Tcp(
    crate::linger::Lingering<
      crate::flat_write::FlatWrite<tokio::net::TcpStream>,
      std::rc::Rc<batch::ConnectionPeer>,
    >,
  ),
  Other(Box<dyn Connection>),
}

impl Io {
  fn boxed(self) -> Box<dyn Connection> {
    match self {
      Io::Tcp(stream) => Box::new(stream),
      Io::Other(stream) => stream,
    }
  }
}

// Inlined into hyper's reads and writes, as they were before the
// connections were Lingering: a call each is 100 instructions of a request
impl AsyncRead for Io {
  #[inline(always)]
  fn poll_read(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> std::task::Poll<std::io::Result<()>> {
    match self.get_mut() {
      Io::Tcp(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
      Io::Other(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
    }
  }
}

impl AsyncWrite for Io {
  #[inline(always)]
  fn poll_write(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &[u8],
  ) -> std::task::Poll<std::io::Result<usize>> {
    match self.get_mut() {
      Io::Tcp(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
      Io::Other(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
    }
  }

  #[inline(always)]
  fn poll_write_vectored(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    bufs: &[std::io::IoSlice<'_>],
  ) -> std::task::Poll<std::io::Result<usize>> {
    match self.get_mut() {
      Io::Tcp(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
      Io::Other(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
    }
  }

  #[inline(always)]
  fn is_write_vectored(&self) -> bool {
    match self {
      Io::Tcp(stream) => stream.is_write_vectored(),
      Io::Other(stream) => stream.is_write_vectored(),
    }
  }

  #[inline(always)]
  fn poll_flush(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<std::io::Result<()>> {
    match self.get_mut() {
      Io::Tcp(stream) => std::pin::Pin::new(stream).poll_flush(cx),
      Io::Other(stream) => std::pin::Pin::new(stream).poll_flush(cx),
    }
  }

  fn poll_shutdown(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<std::io::Result<()>> {
    match self.get_mut() {
      Io::Tcp(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
      Io::Other(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
    }
  }
}

/// The listening socket of a server
enum Listener {
  Tcp(TcpListener),
  Unix(tokio::net::UnixListener),
}

impl Listener {
  /// Accepts a connection, with its client address (TCP only)
  fn poll_accept(
    &self,
    cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<std::io::Result<Accepted>> {
    match self {
      Listener::Tcp(listener) => listener.poll_accept(cx).map_ok(|(stream, addr)| {
        let _ = stream.set_nodelay(true);
        (crate::Accepted::Tcp(stream), Some(addr))
      }),
      Listener::Unix(listener) => listener
        .poll_accept(cx)
        .map_ok(|(stream, _)| (crate::Accepted::Unix(stream), None)),
    }
  }
}

/// A bound socket, before the reactor takes it
enum StdListener {
  Tcp(std::net::TcpListener),
  Unix(std::os::unix::net::UnixListener),
}

struct LocalResponse {
  status: u16,
  headers: Vec<String>,
  body: Bytes,
}

/// Where a thread keeps its reactor. One that is still there when the
/// thread ends (process.exit() with servers open: the environment's cleanup
/// hook does not run) is left as it is: dropping it would cancel its tasks
/// one by one, and what they hold reaches for thread-locals that may be
/// gone already, which panics, and aborts the process if it happens outside
/// a task. The process is exiting: its sockets go with it.
struct ReactorSlot(RefCell<Option<Reactor>>);

impl std::ops::Deref for ReactorSlot {
  type Target = RefCell<Option<Reactor>>;

  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl Drop for ReactorSlot {
  fn drop(&mut self) {
    std::mem::forget(self.0.get_mut().take());
  }
}

thread_local! {
  static REACTOR: ReactorSlot = const { ReactorSlot(RefCell::new(None)) };
  /// Looked up for every call into JS: by id, without hashing it
  static SERVERS: RefCell<batch::IdMap<u32, Server>> = RefCell::new(batch::IdMap::default());
  static NEXT_SERVER: Cell<u32> = const { Cell::new(1) };
  /// The env of the thread's servers, null without a reactor
  static ENV: Cell<sys::napi_env> = const { Cell::new(ptr::null_mut()) };
  /// Set while the reactor drives: its teardown waits for the end of it
  static DRIVING: Cell<bool> = const { Cell::new(false) };
  /// Whether a tick with a few requests is followed by another at once
  static LOOK_AGAIN: Cell<look_again::LookAgain> =
    const { Cell::new(look_again::LookAgain::new()) };
  /// Open connections of all the thread's servers
  static ACTIVE_CONNECTIONS: Cell<usize> = const { Cell::new(0) };
  /// Whether the reactor's libuv handles are referenced (new handles are)
  static REACTOR_REFERENCED: Cell<bool> = const { Cell::new(true) };
  static TEARDOWN: Cell<bool> = const { Cell::new(false) };
  static PENDING: RefCell<HashMap<u32, oneshot::Sender<LocalResponse>>> = RefCell::new(HashMap::new());
  static NEXT_ID: Cell<u32> = const { Cell::new(1) };
}

unsafe extern "C" fn on_poll(_h: *mut UvHandle, _status: c_int, _events: c_int) {
  run_drives();
}

unsafe extern "C" fn on_timer(_h: *mut UvHandle) {
  run_drives();
}

unsafe extern "C" fn free_handle(h: *mut UvHandle) {
  libc_free(h);
}

/// What the reactor's two handles share while they close at the exit of
/// their environment: the cleanup hook Node waits for
struct ClosingAtExit {
  remaining: usize,
  hook: *mut c_void,
}

unsafe extern "C" fn free_handle_at_exit(h: *mut UvHandle) {
  // `data` is the first field of every uv_handle_t
  let closing = *h.cast::<*mut ClosingAtExit>();
  libc_free(h);
  (*closing).remaining -= 1;
  if (*closing).remaining == 0 {
    let closing = Box::from_raw(closing);
    // The environment can go on exiting
    napi_remove_async_cleanup_hook(closing.hook);
  }
}

/// The environment exits with the reactor still alive: its handles must be
/// closed before the event loop is, and its runtime dropped while the
/// thread's locals still exist
unsafe extern "C" fn on_environment_exit(_hook: *mut c_void, _arg: *mut c_void) {
  release_reactor(true);
}

/// Drives the event loop until it reports no ready work (bounded), then
/// re-arms the timer from `next_timeout()`. Each call into JS gets its own
/// callback scope (call_js()), so the nextTicks and microtasks of a batch run
/// before the next one, as after any other libuv callback.
fn run_drives() {
  // JS can ask for a drive (clientDrive()) from inside one
  if DRIVING.replace(true) {
    return;
  }
  client::set_driving(true);
  REACTOR.with(|r| {
    let r = r.borrow();
    let Some(reactor) = r.as_ref() else { return };

    let mut el = reactor.el.borrow_mut();
    let mut sleep = Some(Duration::ZERO);
    let mut look = LOOK_AGAIN.get();
    // The tick about to run is a look for the request after the ones the
    // last tick brought (see look_again.rs)
    let mut looking = false;
    for _ in 0..MAX_DRIVES_PER_WAKE {
      let seen = batch::requests_seen();
      batch::begin_tick();
      el.tick(reactor.tick_budget);
      // The host's own work goes between a tick and next_sleep(): tokio
      // only queues what it wakes, and next_sleep() reports it
      let more = client::after_tick();
      let requests = batch::requests_seen() - seen;
      if looking {
        look.looked(requests != 0);
      }
      looking = look.after(requests);
      if more || looking {
        // Another tick follows: how long the loop could sleep is not
        // asked (the timer wheel is not free to read)
        sleep = Some(Duration::ZERO);
        continue;
      }
      sleep = el.next_sleep();
      if sleep != Some(Duration::ZERO) {
        break;
      }
    }
    LOOK_AGAIN.set(look);
    drop(el);

    // Still busy (Some(ZERO)): come back on the next loop iteration instead
    // of starving libuv. Otherwise wait for the event fd or the soonest
    // tokio timer.
    let timeout = sleep.map(|d| d.as_nanos().div_ceil(1_000_000) as u64);
    unsafe {
      match timeout {
        Some(ms) => uv_timer_start(reactor.timer, on_timer, ms, 0),
        None => uv_timer_stop(reactor.timer),
      };
    }
  });
  client::set_driving(false);
  DRIVING.set(false);

  // The last server closed while driving
  if TEARDOWN.replace(false) {
    teardown_reactor_if_idle();
  }
}

/// Makes sure a drive follows a call from JS that left work for one
fn request_drive() {
  if DRIVING.get() {
    return;
  }
  REACTOR.with(|r| {
    if let Some(reactor) = r.borrow().as_ref() {
      unsafe { uv_timer_start(reactor.timer, on_timer, 0, 0) };
    }
  });
}

/// Runs `f` in the runtime's context (for spawn_local()), also from inside
/// its tick. Without a reactor `f` runs as is.
fn enter<R>(f: impl FnOnce() -> R) -> R {
  let handle = REACTOR.with(|r| r.borrow().as_ref().map(|reactor| reactor.handle.clone()));
  let _guard = handle.as_ref().map(|handle| handle.enter());
  f()
}

/// Runs `f` inside a handle scope and a callback scope of its own, like
/// call_js(): closing it drains nextTicks and microtasks. None without a
/// reactor.
fn with_scope<R>(f: impl FnOnce(sys::napi_env) -> R) -> Option<R> {
  let env = ENV.get();
  if env.is_null() {
    return None;
  }
  unsafe {
    let (scope, callback_scope) =
      REACTOR.with(|r| r.borrow().as_ref().map(|r| r.open_scope(env)))?;
    let result = f(env);
    sys::napi_close_callback_scope(env, callback_scope);
    sys::napi_close_handle_scope(env, scope);
    Some(result)
  }
}

impl Reactor {
  /// Spawns onto the loop, also from inside its tick (when `el` is borrowed)
  fn spawn_local<F: std::future::Future<Output = ()> + 'static>(&self, future: F) {
    let _guard = self.handle.enter();
    tokio::task::spawn_local(future);
  }

  unsafe fn open_scope(
    &self,
    env: sys::napi_env,
  ) -> (sys::napi_handle_scope, sys::napi_callback_scope) {
    let mut handle_scope = ptr::null_mut();
    sys::napi_open_handle_scope(env, &mut handle_scope);
    (handle_scope, self.open_callback_scope(env))
  }

  /// The callback scope alone, inside a handle scope
  unsafe fn open_callback_scope(&self, env: sys::napi_env) -> sys::napi_callback_scope {
    let mut resource = ptr::null_mut();
    sys::napi_get_reference_value(env, self.resource, &mut resource);
    let mut callback_scope = ptr::null_mut();
    sys::napi_open_callback_scope(env, resource, self.async_context, &mut callback_scope);
    callback_scope
  }
}

unsafe fn js_u32(env: sys::napi_env, v: u32) -> sys::napi_value {
  let mut out = ptr::null_mut();
  sys::napi_create_uint32(env, v, &mut out);
  out
}

unsafe fn js_null(env: sys::napi_env) -> sys::napi_value {
  let mut out = ptr::null_mut();
  sys::napi_get_null(env, &mut out);
  out
}

unsafe fn js_str(env: sys::napi_env, s: &[u8]) -> sys::napi_value {
  let mut out = ptr::null_mut();
  sys::napi_create_string_utf8(env, s.as_ptr().cast(), s.len() as _, &mut out);
  out
}

/// Calls one of a server's JS callbacks inside its own handle and callback
/// scope. `prepare` picks the callback and builds the arguments while the
/// server is borrowed; the call itself runs without any borrow, so JS may
/// start or close servers. Closing the callback scope drains nextTicks and
/// microtasks, which would otherwise wait for the end of the whole wake and
/// keep a batch's requests alive (and unanswered) until then; responses they
/// produce wake their tasks through the reactor fd. Returns false if the
/// server is gone or the call threw (the exception is cleared).
fn call_js<A: AsRef<[sys::napi_value]>>(
  server: u32,
  prepare: impl FnOnce(sys::napi_env, &Server) -> (sys::napi_ref, A),
) -> bool {
  let env = ENV.get();
  if env.is_null() {
    return false;
  }
  unsafe {
    let Some((scope, callback_scope)) =
      REACTOR.with(|r| r.borrow().as_ref().map(|r| r.open_scope(env)))
    else {
      return false;
    };
    let prepared = SERVERS.with(|s| s.borrow().get(&server).map(|server| prepare(env, server)));
    let ok = match prepared {
      Some((func, args)) => {
        let args = args.as_ref();
        let mut f = ptr::null_mut();
        sys::napi_get_reference_value(env, func, &mut f);
        let mut recv = ptr::null_mut();
        sys::napi_get_undefined(env, &mut recv);
        let mut ret = ptr::null_mut();
        let ok = sys::napi_call_function(env, recv, f, args.len(), args.as_ptr(), &mut ret)
          == sys::Status::napi_ok;
        if !ok {
          let mut exc = ptr::null_mut();
          sys::napi_get_and_clear_last_exception(env, &mut exc);
        }
        ok
      }
      None => false,
    };
    sys::napi_close_callback_scope(env, callback_scope);
    sys::napi_close_handle_scope(env, scope);
    ok
  }
}

/// Set in what onBatch() returns: the batch left something that the tick
/// queue or a microtask may go on with (a response still open, a body
/// event, a promise of the server's own)
const BATCH_DRAINS: u32 = 1;

/// Calls a batched server's onBatch() with the arguments `prepare` makes,
/// for one batch of requests.
///
/// What its handlers answered before they returned comes back with the
/// call instead of through one of its own (localApply): the number it
/// returns is twice the bytes of response heads JS wrote at the start of
/// the server's `response_heads`, plus BATCH_DRAINS. They are applied here,
/// before any other JS runs and writes there again.
///
/// The call has no callback scope around it, unlike call_js(): the scope
/// costs about as much as the rest of the call, twice for a batch of one
/// request. A batch that asks for it (BATCH_DRAINS) gets one right after,
/// whose end runs the tick queue and the microtasks, as before; they find
/// its unanswered requests registered. After a batch that did not ask,
/// what its handlers queued for later runs with the next scope to close.
/// JS leaves it to that only where the next one is Node's own in the check
/// phase of this loop iteration (up to Node.js 24: SCOPE_EVERY_BATCH in
/// lib/local-batched.js); on Node.js 26 there is none, and every batch
/// asks.
fn call_batch(server: u32, prepare: impl FnOnce(sys::napi_env, &Server) -> [sys::napi_value; 4]) {
  let env = ENV.get();
  if env.is_null() {
    return;
  }
  unsafe {
    let mut scope = ptr::null_mut();
    sys::napi_open_handle_scope(env, &mut scope);
    let prepared = SERVERS.with(|s| {
      s.borrow().get(&server).map(|js| {
        (
          js.on_batch,
          js.response_heads,
          js.response_heads_len,
          prepare(env, js),
        )
      })
    });
    if let Some((func, heads, heads_len, args)) = prepared {
      let mut f = ptr::null_mut();
      sys::napi_get_reference_value(env, func, &mut f);
      let mut recv = ptr::null_mut();
      sys::napi_get_undefined(env, &mut recv);
      let mut ret = ptr::null_mut();
      let ok = sys::napi_call_function(env, recv, f, args.len(), args.as_ptr(), &mut ret)
        == sys::Status::napi_ok;
      // Anything but a number (it threw, say) is a batch to clean up after
      let mut returned = BATCH_DRAINS;
      if ok {
        if sys::napi_get_value_uint32(env, ret, &mut returned) != sys::Status::napi_ok {
          returned = BATCH_DRAINS;
        }
      } else {
        let mut exc = ptr::null_mut();
        sys::napi_get_and_clear_last_exception(env, &mut exc);
      }
      let written = (returned >> 1) as usize;
      if written != 0 && written <= heads_len {
        // The buffer is the server's own, alive at least as long as the
        // callback that just wrote it. A batch JS got wrong is dropped, as
        // when localApply() throws into it.
        let _ = batch::apply_heads(server, std::slice::from_raw_parts(heads, written));
      }
      if returned & BATCH_DRAINS != 0 {
        if let Some(callback_scope) =
          REACTOR.with(|r| r.borrow().as_ref().map(|r| r.open_callback_scope(env)))
        {
          sys::napi_close_callback_scope(env, callback_scope);
        }
      }
    }
    sys::napi_close_handle_scope(env, scope);
  }
}

/// Drops the pending entry if the connection goes away before JS answers.
struct PendingGuard(u32);

impl Drop for PendingGuard {
  fn drop(&mut self) {
    PENDING.with(|p| p.borrow_mut().remove(&self.0));
  }
}

fn internal_error() -> Response<Full<Bytes>> {
  let mut res = Response::new(Full::new(Bytes::new()));
  *res.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
  res
}

async fn handle(
  server: u32,
  req: Request<Incoming>,
) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
  let id = NEXT_ID.with(|n| {
    let id = n.get();
    n.set(id.wrapping_add(1).max(1));
    id
  });
  let (tx, rx) = oneshot::channel();
  PENDING.with(|p| p.borrow_mut().insert(id, tx));
  let _guard = PendingGuard(id);

  let (parts, body) = req.into_parts();
  let has_body = !body.is_end_stream();

  // onRequest(id, method, url, rawHeaders, hasBody)
  let ok = call_js(server, |env, js| unsafe {
    let url = parts
      .uri
      .path_and_query()
      .map(|p| p.as_str())
      .unwrap_or("/");
    let mut raw = ptr::null_mut();
    sys::napi_create_array_with_length(env, parts.headers.len() * 2, &mut raw);
    for (i, (name, value)) in parts.headers.iter().enumerate() {
      sys::napi_set_element(
        env,
        raw,
        (i * 2) as u32,
        js_str(env, name.as_str().as_bytes()),
      );
      sys::napi_set_element(env, raw, (i * 2 + 1) as u32, js_str(env, value.as_bytes()));
    }
    let mut has_body_js = ptr::null_mut();
    sys::napi_get_boolean(env, has_body, &mut has_body_js);
    (
      js.on_request,
      vec![
        js_u32(env, id),
        js_str(env, parts.method.as_str().as_bytes()),
        js_str(env, url.as_bytes()),
        raw,
        has_body_js,
      ],
    )
  });
  if !ok {
    return Ok(internal_error());
  }

  if has_body {
    let mut body = body;
    // Whether the body came to its end: one that was cut short, or is not
    // what its framing says, is no body
    let complete = loop {
      match body.frame().await {
        Some(Ok(frame)) => {
          if let Ok(data) = frame.into_data() {
            call_js(server, |env, js| unsafe {
              (js.on_data, vec![js_u32(env, id), js_buffer(env, &data)])
            });
          }
        }
        Some(Err(_)) => break false,
        None => break true,
      }
    };
    // onEnd(id, complete)
    call_js(server, |env, js| unsafe {
      let mut complete_js = ptr::null_mut();
      sys::napi_get_boolean(env, complete, &mut complete_js);
      (js.on_end, vec![js_u32(env, id), complete_js])
    });
    if !complete {
      // The request was aborted for JS: nothing it answers is sent
      let mut res = Response::new(Full::new(Bytes::new()));
      *res.status_mut() = StatusCode::BAD_REQUEST;
      res
        .headers_mut()
        .insert(hyper::header::CONNECTION, HeaderValue::from_static("close"));
      return Ok(res);
    }
  }

  let Ok(local) = rx.await else {
    return Ok(internal_error());
  };
  let mut res = Response::new(Full::new(local.body));
  *res.status_mut() =
    StatusCode::from_u16(local.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
  let headers = res.headers_mut();
  let (pairs, _) = local.headers.as_chunks::<2>();
  for [name, value] in pairs {
    if let (Ok(name), Ok(value)) = (
      HeaderName::from_bytes(name.as_bytes()),
      HeaderValue::from_bytes(value.as_bytes()),
    ) {
      // No panic on the JS thread for more headers than the map takes
      let _ = headers.try_append(name, value);
    }
  }
  Ok(res)
}

/// Completes request `id`: flat [name, value, ...] headers and the whole body.
#[napi]
pub fn local_respond(id: u32, status: u32, headers: Vec<String>, body: Option<Buffer>) {
  let Some(tx) = PENDING.with(|p| p.borrow_mut().remove(&id)) else {
    return;
  };
  let body = body.map(|b| Bytes::copy_from_slice(&b)).unwrap_or_default();
  let _ = tx.send(LocalResponse {
    status: status as u16,
    headers,
    body,
  });
}

#[derive(Clone, Copy)]
enum Mode {
  PerRequest,
  Batched,
}

/// A listening server: its id, for localClose(), and the address it bound
#[napi(object)]
pub struct LocalListening {
  pub id: u32,
  pub port: u32,
  pub address: String,
  pub family: String,
}

/// Starts a per-request experimental server. Any number of servers can
/// listen on a thread; they share its event loop. With `tls` it serves
/// HTTPS.
#[napi]
pub fn local_listen(
  env: Env,
  on_request: Unknown<'_>,
  on_data: Unknown<'_>,
  on_end: Unknown<'_>,
  port: u32,
  host: String,
  options: Option<LocalListenOptions>,
) -> Result<LocalListening> {
  let config = listen_options(options, Mode::PerRequest)?;
  start(
    env,
    Mode::PerRequest,
    port,
    host,
    config,
    |server, reference| {
      server.on_request = reference(on_request.raw())?;
      server.on_data = reference(on_data.raw())?;
      server.on_end = reference(on_end.raw())?;
      Ok(())
    },
  )
}

/// Starts a batched server: request heads are copied into
/// `shared_heads` and `on_batch(headsLen, headsOverflow, bodies)` is called
/// once per batch. What it returns says how many bytes of response heads it
/// left in `response_heads` (see call_batch). With `tls` it serves HTTPS.
#[napi]
pub fn local_batch_listen(
  env: Env,
  on_batch: Unknown<'_>,
  shared_heads: Unknown<'_>,
  response_heads: Unknown<'_>,
  port: u32,
  host: String,
  options: Option<LocalListenOptions>,
) -> Result<LocalListening> {
  let config = listen_options(options, Mode::Batched)?;
  start(
    env,
    Mode::Batched,
    port,
    host,
    config,
    |server, reference| {
      server.on_batch = reference(on_batch.raw())?;
      let shared = shared_heads.raw();
      // The reference keeps the buffer, and so its data pointer, alive
      reference(shared)?;
      let mut data = ptr::null_mut();
      unsafe {
        check(sys::napi_get_buffer_info(
          env.raw(),
          shared,
          &mut data,
          &mut server.shared_heads_len,
        ))?
      };
      server.shared_heads = data.cast();
      let responses = response_heads.raw();
      reference(responses)?;
      let mut data = ptr::null_mut();
      unsafe {
        check(sys::napi_get_buffer_info(
          env.raw(),
          responses,
          &mut data,
          &mut server.response_heads_len,
        ))?
      };
      server.response_heads = data.cast();
      Ok(())
    },
  )
}

/// Settings of a local server
#[napi(object)]
pub struct LocalListenOptions {
  /// PEM private key and certificate chain: the server speaks HTTPS
  pub key: Option<String>,
  pub cert: Option<String>,
  /// Milliseconds an idle keep-alive connection waits for its next request
  /// (0: forever)
  pub keep_alive_timeout: Option<u32>,
  /// Listen on this unix socket path instead of a TCP port
  pub path: Option<String>,
  /// node:http timeouts, in milliseconds (0: disabled): requests whose head
  /// or whole content takes longer get a 408 through JS's 'clientError',
  /// checked every connectionsCheckingInterval (batched mode)
  pub headers_timeout: Option<u32>,
  pub request_timeout: Option<u32>,
  pub connections_checking_interval: Option<u32>,
  /// Requests a connection serves (0: unlimited). The last one closes it,
  /// later (pipelined) ones get a 503 (batched mode).
  pub max_requests_per_socket: Option<u32>,
  /// The most bytes of a request head (0: no limit): JS is told of a
  /// larger one (SPECIAL_OVERFLOW), for node:http's maxHeaderSize. hyper's
  /// own limit is left alone: it is also the most a read takes of a
  /// request body.
  pub max_header_size: Option<u32>,
  /// node:http2 servers (batched mode): each HTTP/2 connection is a
  /// session JS hears of and controls. A batched server speaks HTTP/2
  /// either way: it is offered over ALPN, and spoken with the clients that
  /// start with its preface (h2c with prior knowledge).
  pub http2: Option<bool>,
  /// HTTP/1.1 only: HTTP/2 is not offered over ALPN, and a connection
  /// that starts with its preface is not one of HTTP/2. What node:http's
  /// own servers do, and so the compat layer's http.createServer().
  pub http1_only: Option<bool>,
  /// The most bytes of a request body (0: no limit): a longer one gets a
  /// 413 that closes its connection (batched mode)
  pub max_body_bytes: Option<f64>,
  /// HTTP/3 too, on the UDP port of the TCP port's number (batched mode;
  /// needs key and cert)
  pub http3: Option<bool>,
  /// Share the TCP port with the other servers that ask for it too
  /// (SO_REUSEPORT): each new connection goes to one of them. Linux only,
  /// and not with HTTP/3
  pub reuse_port: Option<bool>,
}

/// Settings of a server once validated
#[derive(Default)]
struct ListenConfig {
  tls: Option<TlsAcceptor>,
  path: Option<String>,
  connection: ConnectionSettings,
  /// QUIC settings of a server that speaks HTTP/3
  http3: Option<quinn::ServerConfig>,
  /// The TCP port is shared (SO_REUSEPORT)
  reuse_port: bool,
}

/// How a server serves each of its connections
#[derive(Default, Clone, Copy)]
struct ConnectionSettings {
  keep_alive: Duration,
  timeouts: Option<batch::ClientTimeouts>,
  /// HTTP/2 connections are sessions (node:http2 servers)
  http2: bool,
  /// HTTP/2 is not spoken
  http1_only: bool,
  max_requests: u32,
  /// 0: no limit
  max_header_size: u32,
  /// 0: no limit
  max_body: u64,
}

impl ConnectionSettings {
  /// What bounds a TLS handshake and an HTTP/2 connection without a
  /// request (see crate::patience): node:http's headersTimeout if the
  /// compat layer set one, or what an idle HTTP/1 connection has
  fn patience(&self) -> Duration {
    let headers = self.timeouts.map_or(0, |timeouts| timeouts.headers);
    crate::patience(Duration::from_millis(headers), self.keep_alive)
  }
}

/// TLS acceptor for the optional key/cert pair, and the connection
/// settings. HTTP/2 is offered over ALPN by batched servers: the
/// per-request mode has no way to tell JS of a stream.
fn listen_options(options: Option<LocalListenOptions>, mode: Mode) -> Result<ListenConfig> {
  let Some(options) = options else {
    return Ok(ListenConfig::default());
  };
  let keep_alive = Duration::from_millis(options.keep_alive_timeout.unwrap_or(0) as u64);
  let http2 = options.http2.unwrap_or(false);
  let http1_only = options.http1_only.unwrap_or(false);
  let alpn: &[&[u8]] = match mode {
    Mode::Batched if !http1_only => &[b"h2", b"http/1.1"],
    _ => &[b"http/1.1"],
  };
  let tls = match (&options.key, &options.cert) {
    (Some(key), Some(cert)) => Some(crate::tls_acceptor_for(key, cert, alpn)?),
    (None, None) => None,
    _ => return Err(Error::from_reason("key and cert must be provided together")),
  };
  let http3 = if options.http3 == Some(true) {
    let (Mode::Batched, Some(key), Some(cert)) = (mode, &options.key, &options.cert) else {
      return Err(Error::from_reason("http3 needs key and cert"));
    };
    if options.path.is_some() {
      return Err(Error::from_reason(
        "http3 needs a TCP port, not a socket path",
      ));
    }
    let (certs, key) = crate::tls_identity(key, cert)?;
    Some(crate::http3::server_config(certs, key)?)
  } else {
    None
  };
  let headers = options.headers_timeout.unwrap_or(0) as u64;
  let request = options.request_timeout.unwrap_or(0) as u64;
  let timeouts = (headers > 0 || request > 0).then(|| batch::ClientTimeouts {
    headers,
    request,
    interval: Duration::from_millis(
      options
        .connections_checking_interval
        .unwrap_or(30_000)
        .max(1) as u64,
    ),
  });
  Ok(ListenConfig {
    tls,
    path: options.path,
    http3,
    reuse_port: options.reuse_port == Some(true),
    connection: ConnectionSettings {
      keep_alive,
      timeouts,
      http2,
      http1_only,
      max_requests: options.max_requests_per_socket.unwrap_or(0),
      max_header_size: options.max_header_size.unwrap_or(0),
      max_body: options.max_body_bytes.unwrap_or(0.0).max(0.0) as u64,
    },
  })
}

/// Serves one connection of `server`, plain or TLS. When the server
/// closes, an idle connection closes; a busy one keeps serving until it is
/// idle for `keep_alive`, like on http.Server.close() (which only closes
/// idle connections).
async fn serve(
  stream: Io,
  mode: Mode,
  server: u32,
  closed: watch::Receiver<Shutdown>,
  peer: std::rc::Rc<batch::ConnectionPeer>,
  settings: ConnectionSettings,
) {
  let ConnectionSettings {
    keep_alive,
    timeouts,
    ..
  } = settings;
  // node:http's request timeouts (batched mode): the IO goes through a
  // SupervisedIo the timeout check can take back from hyper
  let timeouts = if let Mode::Batched = mode {
    timeouts
  } else {
    None
  };
  // 'clientError' (batched mode): the same, for the connections hyper
  // ends over what is no request
  let refuses = matches!(mode, Mode::Batched) && peer.refuses_for(server);
  let (stream, slot): (Io, Option<IoSlot>) = if timeouts.is_some() || refuses {
    let slot: IoSlot = std::rc::Rc::new(RefCell::new(Some(stream.boxed())));
    let supervised = SupervisedIo {
      io: slot.clone(),
      peer: peer.clone(),
    };
    (Io::Other(Box::new(supervised)), Some(slot))
  } else {
    (stream, None)
  };
  let mut taken_over = None;
  let mut timed_out = false;
  // How hyper ended the connection, if it did
  let mut ended: Option<hyper::Result<()>> = None;

  // The keep-alive timeout: a connection that waits for a request head for
  // `keep_alive` closes. hyper's header_read_timeout does that with a timer
  // per request (allocated, registered, polled, dropped: 1100 instructions
  // of a hello world's 25000). In batched mode the connection knows since
  // when it waits (ConnectionPeer), so one timer per connection does: it
  // is only looked at again when it fires (see supervise).
  let own_keep_alive = matches!(mode, Mode::Batched) && !keep_alive.is_zero();
  if own_keep_alive {
    peer.waiting();
  }

  // What happens to a connection now and then is watched by a task of its
  // own, which signals this one
  let mut closed = closed;
  let closing = closed.borrow_and_update().closing;
  let task = std::future::poll_fn(|cx| std::task::Poll::Ready(cx.waker().clone())).await;
  let _supervisor = AbortOnDrop(tokio::task::spawn_local(supervise(
    closed,
    peer.clone(),
    task,
    own_keep_alive.then_some(keep_alive),
    timeouts,
  )));

  // The two modes have different connection types: same loop for both
  macro_rules! serve_until_closed {
    ($service:expr) => {{
      let mut builder = http1::Builder::new();
      if !keep_alive.is_zero() && !own_keep_alive {
        // Also bounds the wait for the first request's head
        builder
          .timer(TokioTimer::new())
          .header_read_timeout(keep_alive);
      }
      // The responses to pipelined requests leave together (see cork.rs)
      let stream = cork::Cork::new(stream, peer.clone());
      // With upgrades: an 'upgrade' or 'connect' request has hyper hand
      // the connection over (see batch::hand_over)
      let connection = builder
        .serve_connection(TokioIo::new(stream), service_fn($service))
        .with_upgrades();
      tokio::pin!(connection);
      if closing {
        connection.as_mut().graceful_shutdown();
      }
      loop {
        // The connection, and then what its supervisor left: a flag in the
        // ConnectionPeer the request just went through
        let signals = std::future::poll_fn(|cx| {
          if let std::task::Poll::Ready(result) = std::future::Future::poll(connection.as_mut(), cx)
          {
            ended = Some(result);
            return std::task::Poll::Ready(None);
          }
          if peer.keeps_refusal() {
            // What the writer kept as hyper's answer to a refused request
            // was none, the connection goes on: this flush writes it
            peer.set_rare(batch::RARE_RELEASE);
            if let std::task::Poll::Ready(result) =
              std::future::Future::poll(connection.as_mut(), cx)
            {
              ended = Some(result);
              return std::task::Poll::Ready(None);
            }
          }
          match peer.pipeline.after_poll() {
            cork::AfterPoll::Nothing => {}
            // Responses are held for the one after them, whose request
            // just went to JS. This task runs again after the batch that
            // takes it there: an answer given at once is written by then.
            cork::AfterPoll::LookAgain => cx.waker().wake_by_ref(),
            // It was not: hyper flushes each time it is polled, and this
            // time the flush writes them
            cork::AfterPoll::Release => {
              if let std::task::Poll::Ready(result) =
                std::future::Future::poll(connection.as_mut(), cx)
              {
                ended = Some(result);
                return std::task::Poll::Ready(None);
              }
            }
          }
          match peer.take_signals() {
            0 => std::task::Poll::Pending,
            signals => std::task::Poll::Ready(Some(signals)),
          }
        })
        .await;
        let Some(signals) = signals else { break };
        // closeAllConnections(): the connection goes with what it serves
        if signals & batch::CLOSE_ALL != 0 {
          break;
        }
        if signals & batch::SERVER_CLOSED != 0 && !peer.busy() {
          connection.as_mut().graceful_shutdown();
        }
        if signals & batch::KEEP_ALIVE != 0 {
          // Like hyper's header read timeout: the connection goes, without
          // a response. Unless a request came with the very poll above.
          let now = std::time::Instant::now();
          if peer
            .keep_alive_deadline(keep_alive)
            .is_some_and(|deadline| deadline <= now)
          {
            break;
          }
        }
        if signals & batch::OVERDUE != 0 {
          match timeouts.as_ref().and_then(|limits| peer.expired(limits)) {
            // No request reached JS: take the connection back from
            // hyper and let JS answer on it
            Some(batch::Expired::Head) => {
              taken_over = slot.as_ref().and_then(|slot| slot.borrow_mut().take());
              timed_out = true;
              break;
            }
            Some(expired) => batch::notify_timeout(server, &expired, 0),
            None => {}
          }
        }
      }
    }};
  }
  match mode {
    Mode::PerRequest => {
      let service_peer = peer.clone();
      serve_until_closed!(move |req| {
        service_peer.pipeline.request();
        handle(server, req)
      })
    }
    Mode::Batched => {
      let service_peer = peer.clone();
      serve_until_closed!(move |req: Request<Incoming>| {
        service_peer.pipeline.request();
        if req.version() == hyper::Version::HTTP_10 {
          service_peer.pipeline.http10();
        }
        batch::handle(
          server,
          service_peer.clone(),
          req.map(batch::RequestBody::Hyper),
        )
      })
    }
  }
  // What ended the connection, if JS is to answer for it ('clientError'):
  // hyper refused what the client sent, and its own answer was kept; or
  // the client left inside a request head
  let mut client_error = None;
  if refuses {
    let kept = std::mem::take(&mut *peer.refusal.borrow_mut());
    let code = match &ended {
      Some(Err(error)) => crate::client_error_code(error),
      _ => None,
    };
    let refused = match code {
      Some(crate::CLIENT_ERROR_EOF) => peer.arriving(),
      Some(_) => !kept.is_empty(),
      None => false,
    };
    let io = || slot.as_ref().and_then(|slot| slot.borrow_mut().take());
    if refused {
      taken_over = io();
      client_error = code;
    } else if !kept.is_empty() && ended.is_some() {
      // Kept bytes of a response whose connection ended since
      if let Some(mut io) = io() {
        tokio::task::spawn_local(async move {
          use tokio::io::AsyncWriteExt;
          if io.write_all(&kept).await.is_ok() {
            let _ = io.shutdown().await;
          }
        });
      }
    }
  }
  if let Some(io) = taken_over {
    let id = batch::next_raw_id();
    batch::serve_taken(io, id, server);
    match client_error {
      Some(code) if !timed_out => batch::notify_client_error(server, id, code),
      _ => batch::notify_timeout(server, &batch::Expired::Head, id),
    }
  }
}

/// Ends a connection's supervisor with the connection
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
  fn drop(&mut self) {
    self.0.abort();
  }
}

/// Watches what rarely happens to a connection: its server closing, its
/// keep-alive timeout, the request timeouts. It leaves a signal in the
/// ConnectionPeer and wakes the connection's task, which acts on it.
///
/// These used to be branches of the `select!` that serves the connection.
/// `select!` polls every branch each time its task wakes, and a connection
/// wakes twice per request: each time it looked at a timer and at the
/// server's close channel to hear "not yet", in memory nothing else of the
/// request touches. With a few hundred connections taking turns, each such
/// look waits for the CPU's cache. Here they are polled when they fire.
async fn supervise(
  mut closed: watch::Receiver<Shutdown>,
  peer: std::rc::Rc<batch::ConnectionPeer>,
  task: std::task::Waker,
  keep_alive: Option<Duration>,
  timeouts: Option<batch::ClientTimeouts>,
) {
  let keep_alive_timer = tokio::time::sleep(keep_alive.unwrap_or_default());
  tokio::pin!(keep_alive_timer);
  let mut check = timeouts.map(|limits| {
    let mut check = tokio::time::interval(limits.interval);
    check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    check
  });
  let mut dropped = closed.borrow().drop_all;
  loop {
    let signal = tokio::select! {
      biased;

      changed = closed.changed() => {
        // The server is gone, which it is not before its connections
        if changed.is_err() {
          return;
        }
        let Shutdown { closing, drop_all } = *closed.borrow_and_update();
        let mut signal = if closing { batch::SERVER_CLOSED } else { 0 };
        if drop_all != dropped {
          dropped = drop_all;
          signal |= batch::CLOSE_ALL;
        }
        signal
      }
      _ = keep_alive_timer.as_mut(), if keep_alive.is_some() => {
        let keep_alive = keep_alive.expect("guarded");
        let now = std::time::Instant::now();
        match peer.keep_alive_deadline(keep_alive) {
          Some(deadline) if deadline <= now => {
            keep_alive_timer.as_mut().reset((now + keep_alive).into());
            batch::KEEP_ALIVE
          }
          // A request came and went since the timer was set
          Some(deadline) => {
            keep_alive_timer.as_mut().reset(deadline.into());
            0
          }
          // A request is in flight: look again later
          None => {
            keep_alive_timer.as_mut().reset((now + keep_alive).into());
            0
          }
        }
      }
      _ = async { check.as_mut().expect("guarded").tick().await }, if check.is_some() => {
        let limits = timeouts.as_ref().expect("guarded");
        if peer.overdue(limits) { batch::OVERDUE } else { 0 }
      }
    };
    if signal != 0 {
      peer.signal(signal);
      task.wake_by_ref();
    }
  }
}

/// Runs hyper's HTTP/2 tasks (streams) on the thread's event loop
#[derive(Clone, Copy)]
struct LocalExec;

impl<F: std::future::Future + 'static> hyper::rt::Executor<F> for LocalExec {
  fn execute(&self, future: F) {
    tokio::task::spawn_local(future);
  }
}

/// Serves an HTTP/2 connection (batched mode). On a node:http2 server
/// (`sessions`) it is a session JS hears of and controls (session.close()
/// and destroy()). The server closing closes it like an HTTP/1 connection.
///
/// Without a request for `patience` (zero: no bound), it is closed like an
/// idle HTTP/1 connection: see crate::IdleCheck.
async fn serve_http2(
  stream: Box<dyn Connection>,
  server: u32,
  mut closed: watch::Receiver<Shutdown>,
  peer: std::rc::Rc<batch::ConnectionPeer>,
  sessions: bool,
  patience: Duration,
) {
  let (session, mut commands) = if sessions {
    let (session, commands) = batch::open_session(server, &peer);
    (Some(session), Some(commands))
  } else {
    (None, None)
  };
  let service_peer = peer.clone();
  let service = service_fn(move |req| {
    let peer = service_peer.clone();
    async move {
      // Like node:http2 after session.close(): new streams are refused
      // (hyper sends the error's reason in RST_STREAM)
      if peer.session_closing.get() {
        return Err(h2::Error::from(h2::Reason::REFUSED_STREAM));
      }
      batch::handle(server, peer, req.map(batch::RequestBody::Hyper))
        .await
        .map_err(|crate::ConnectionReset| h2::Error::from(h2::Reason::INTERNAL_ERROR))
    }
  });
  let mut builder = http2::Builder::new(LocalExec);
  builder.timer(TokioTimer::new());
  if !patience.is_zero() {
    // A client that is gone, or answers nothing, does not answer a ping
    // either: hyper closes its connection. One that does is closed once
    // it is idle, below.
    builder
      .keep_alive_interval(patience)
      .keep_alive_timeout(patience.min(crate::HTTP2_PING_TIMEOUT));
  }
  let connection = builder.serve_connection(TokioIo::new(stream), service);
  tokio::pin!(connection);
  let Shutdown {
    closing,
    drop_all: dropped,
  } = *closed.borrow_and_update();
  if closing {
    connection.as_mut().graceful_shutdown();
  }
  let mut idle_check = crate::IdleCheck::default();
  let mut leaving = patience.is_zero();
  let idle_timer = tokio::time::sleep(patience);
  tokio::pin!(idle_timer);
  loop {
    tokio::select! {
      _ = connection.as_mut() => break,
      _ = idle_timer.as_mut(), if !leaving => {
        if idle_check.idle(peer.busy(), peer.last_request()) {
          leaving = true;
          connection.as_mut().graceful_shutdown();
        } else {
          idle_timer.as_mut().reset(tokio::time::Instant::now() + patience);
        }
      }
      changed = closed.changed() => {
        if changed.is_err() {
          let _ = connection.as_mut().await;
          break;
        }
        let Shutdown { closing, drop_all } = *closed.borrow_and_update();
        // closeAllConnections(): the session goes with its streams
        if drop_all != dropped {
          break;
        }
        if closing && !peer.busy() {
          connection.as_mut().graceful_shutdown();
        }
      }
      command = crate::recv_session_command(&mut commands) => match command {
        Some(crate::SessionCommand::Close) => {
          peer.session_closing.set(true);
          connection.as_mut().graceful_shutdown();
        }
        Some(crate::SessionCommand::Destroy) | None => break,
      },
    }
  }
  if let Some(session) = session {
    batch::close_session(server, session);
  }
}

/// A connection's IO, which the timeout check can take back from hyper
type IoSlot = std::rc::Rc<RefCell<Option<Box<dyn Connection>>>>;

/// The IO hyper serves: records when a request starts arriving
struct SupervisedIo {
  io: IoSlot,
  peer: std::rc::Rc<batch::ConnectionPeer>,
}

impl AsyncRead for SupervisedIo {
  fn poll_read(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> std::task::Poll<std::io::Result<()>> {
    let mut io = self.io.borrow_mut();
    let Some(io) = io.as_mut() else {
      return std::task::Poll::Ready(Err(std::io::ErrorKind::NotConnected.into()));
    };
    let before = buf.filled().len();
    let result = std::pin::Pin::new(io).poll_read(cx, buf);
    if matches!(result, std::task::Poll::Ready(Ok(()))) && buf.filled().len() > before {
      self.peer.receiving();
    }
    result
  }
}

impl AsyncWrite for SupervisedIo {
  fn poll_write(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &[u8],
  ) -> std::task::Poll<std::io::Result<usize>> {
    match self.io.borrow_mut().as_mut() {
      Some(io) => std::pin::Pin::new(io).poll_write(cx, buf),
      None => std::task::Poll::Ready(Err(std::io::ErrorKind::NotConnected.into())),
    }
  }

  // Like the stream it wraps: hyper copies every body into its own buffer
  // before writing to a stream that does not take several buffers
  fn poll_write_vectored(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    bufs: &[std::io::IoSlice<'_>],
  ) -> std::task::Poll<std::io::Result<usize>> {
    match self.io.borrow_mut().as_mut() {
      Some(io) => std::pin::Pin::new(io).poll_write_vectored(cx, bufs),
      None => std::task::Poll::Ready(Err(std::io::ErrorKind::NotConnected.into())),
    }
  }

  fn is_write_vectored(&self) -> bool {
    self
      .io
      .borrow()
      .as_ref()
      .is_some_and(|io| io.is_write_vectored())
  }

  fn poll_flush(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<std::io::Result<()>> {
    match self.io.borrow_mut().as_mut() {
      Some(io) => std::pin::Pin::new(io).poll_flush(cx),
      None => std::task::Poll::Ready(Ok(())),
    }
  }

  fn poll_shutdown(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<std::io::Result<()>> {
    match self.io.borrow_mut().as_mut() {
      Some(io) => std::pin::Pin::new(io).poll_shutdown(cx),
      None => std::task::Poll::Ready(Ok(())),
    }
  }
}

/// Counts an open connection of a server, and in ACTIVE_CONNECTIONS: the
/// reactor and a closed server live until their connections end
struct ActiveConnection(u32);

impl ActiveConnection {
  /// A connection that was accepted: localClose() tells `peer` whether
  /// it stays
  fn accepted(server: u32, peer: &std::rc::Rc<batch::ConnectionPeer>) -> Self {
    SERVERS.with(|s| {
      if let Some(server) = s.borrow_mut().get_mut(&server) {
        if server.peers.len() > 2 * server.connections + 16 {
          server.peers.retain(|peer| peer.strong_count() > 0);
        }
        server.peers.push(std::rc::Rc::downgrade(peer));
      }
    });
    Self::new(server)
  }

  fn new(server: u32) -> Self {
    ACTIVE_CONNECTIONS.set(ACTIVE_CONNECTIONS.get() + 1);
    SERVERS.with(|s| {
      if let Some(server) = s.borrow_mut().get_mut(&server) {
        server.connections += 1;
      }
    });
    update_reactor_ref();
    ActiveConnection(server)
  }
}

/// The reactor's libuv handles keep the event loop alive while a server is
/// referenced, a connection is open or a client request is in flight, like
/// a net.Server and its sockets
fn update_reactor_ref() {
  let referenced = ACTIVE_CONNECTIONS.get() > 0
    || client::in_flight() > 0
    || SERVERS.with(|s| {
      s.borrow()
        .values()
        .any(|server| server.referenced && !server.closing)
    });
  if REACTOR_REFERENCED.replace(referenced) == referenced {
    return;
  }
  REACTOR.with(|r| {
    if let Some(reactor) = r.borrow().as_ref() {
      unsafe {
        if referenced {
          uv_ref(reactor.poll);
          uv_ref(reactor.timer);
        } else {
          uv_unref(reactor.poll);
          uv_unref(reactor.timer);
        }
      }
    }
  });
}

/// server.ref() and server.unref()
#[napi]
pub fn local_set_ref(id: u32, referenced: bool) {
  SERVERS.with(|s| {
    if let Some(server) = s.borrow_mut().get_mut(&id) {
      server.referenced = referenced;
    }
  });
  update_reactor_ref();
}

impl Drop for ActiveConnection {
  fn drop(&mut self) {
    ACTIVE_CONNECTIONS.set(ACTIVE_CONNECTIONS.get() - 1);
    update_reactor_ref();
    let finished = SERVERS.with(|s| {
      s.borrow_mut().get_mut(&self.0).is_some_and(|server| {
        server.connections -= 1;
        server.closing && server.connections == 0
      })
    });
    if finished {
      // What the connection left for JS (an abort, typically), then the
      // news that it was the last one
      batch::close_server(self.0);
      notify_closed(self.0);
      release_server(self.0);
    }
    teardown_reactor_if_idle();
  }
}

/// The QUIC endpoint of server `id` ended before the server closed:
/// localClose() has nothing to wait for
fn http3_ended(id: u32) {
  SERVERS.with(|s| {
    if let Some(server) = s.borrow_mut().get_mut(&id) {
      server.http3 = false;
    }
  });
}

/// What a batched server's callback gets for a length once the server
/// closed and its last connection ended (see `local_close`)
const BATCH_SERVER_CLOSED: u32 = u32::MAX;

/// Tells a batched server that closed with connections open that the last
/// one ended: http.Server emits 'close' then
fn notify_closed(id: u32) {
  let batched = SERVERS.with(|s| {
    s.borrow()
      .get(&id)
      .is_some_and(|server| !server.on_batch.is_null())
  });
  if !batched {
    return;
  }
  call_js(id, |env, js| unsafe {
    (
      js.on_batch,
      vec![
        js_u32(env, BATCH_SERVER_CLOSED),
        js_null(env),
        js_null(env),
        js_null(env),
      ],
    )
  });
}

/// Forgets a closed server whose connections all ended
fn release_server(id: u32) {
  // Delivers what the server's outbox still holds while its callbacks exist
  batch::close_server(id);
  let Some(server) = SERVERS.with(|s| s.borrow_mut().remove(&id)) else {
    return;
  };
  let env = ENV.get();
  if !env.is_null() {
    for r in server.refs {
      unsafe { sys::napi_delete_reference(env, r) };
    }
  }
}

/// The thread's reactor, created on first use
fn ensure_reactor(env: sys::napi_env) -> Result<()> {
  if REACTOR.with(|r| r.borrow().is_some()) {
    return Ok(());
  }

  let tick_budget = std::env::var("EVENT_INTERVAL")
    .ok()
    .and_then(|v| v.parse().ok())
    .unwrap_or(DEFAULT_TICK_BUDGET);
  // I/O and timers, and not `enable_all()`: nothing here spawns a process
  // or waits for a signal, and their drivers take a turn in every tick
  let el = Builder::new_current_thread()
    .enable_io()
    .enable_time()
    .build_local_event_loop(Default::default())
    .map_err(|e| Error::from_reason(e.to_string()))?;
  let event_fd = el
    .event_fd()
    .ok_or_else(|| Error::from_reason("the event loop has no event fd"))?;

  let (resource, async_context) = unsafe {
    let mut object = ptr::null_mut();
    check(sys::napi_create_object(env, &mut object))?;
    let mut resource = ptr::null_mut();
    check(sys::napi_create_reference(env, object, 1, &mut resource))?;
    let name = js_str(env, b"napi-http:local");
    let mut async_context = ptr::null_mut();
    check(sys::napi_async_init(env, object, name, &mut async_context))?;
    (resource, async_context)
  };

  let mut uv_loop = ptr::null_mut();
  unsafe { check(napi_get_uv_event_loop(env, &mut uv_loop))? };
  let (poll, timer) = unsafe {
    let poll = libc_malloc(uv_handle_size(UV_POLL));
    let timer = libc_malloc(uv_handle_size(UV_TIMER));
    uv_poll_init(uv_loop, poll, event_fd);
    uv_timer_init(uv_loop, timer);
    uv_poll_start(poll, UV_READABLE, on_poll);
    (poll, timer)
  };

  let mut cleanup = ptr::null_mut();
  unsafe {
    check(napi_add_async_cleanup_hook(
      env,
      on_environment_exit,
      ptr::null_mut(),
      &mut cleanup,
    ))?
  };

  ENV.set(env);
  REACTOR_REFERENCED.set(true);
  REACTOR.with(|r| {
    *r.borrow_mut() = Some(Reactor {
      handle: el.handle().clone(),
      el: RefCell::new(el),
      tick_budget,
      poll,
      timer,
      resource,
      async_context,
      cleanup,
    })
  });
  Ok(())
}

/// Releases the reactor once no server, connection or client origin is
/// left, unless it is driving (the end of run_drives() does it then)
fn teardown_reactor_if_idle() {
  if ACTIVE_CONNECTIONS.get() != 0
    || SERVERS.with(|s| !s.borrow().is_empty())
    || client::has_origins()
  {
    return;
  }
  if DRIVING.get() {
    TEARDOWN.set(true);
    return;
  }
  release_reactor(false);
}

/// Closes the reactor's libuv handles and drops its runtime. `exiting`:
/// from the environment's cleanup hook, with servers, origins and
/// connections possibly still open; they go with the runtime.
fn release_reactor(exiting: bool) {
  let Some(reactor) = REACTOR.with(|r| r.borrow_mut().take()) else {
    return;
  };
  let env = ENV.replace(ptr::null_mut());
  unsafe {
    // The fd must leave libuv's set before the runtime closes it.
    uv_poll_stop(reactor.poll);
    uv_timer_stop(reactor.timer);
    if exiting {
      // Node keeps the event loop running until the hook is removed, by
      // the handles' close callbacks
      let closing = Box::into_raw(Box::new(ClosingAtExit {
        remaining: 2,
        hook: reactor.cleanup,
      }));
      *reactor.poll.cast::<*mut ClosingAtExit>() = closing;
      *reactor.timer.cast::<*mut ClosingAtExit>() = closing;
      uv_close(reactor.poll, free_handle_at_exit);
      uv_close(reactor.timer, free_handle_at_exit);
    } else {
      uv_close(reactor.poll, free_handle);
      uv_close(reactor.timer, free_handle);
      napi_remove_async_cleanup_hook(reactor.cleanup);
    }
    sys::napi_async_destroy(env, reactor.async_context);
    sys::napi_delete_reference(env, reactor.resource);
  }
  if exiting {
    // Their tasks end with the runtime, without telling JS
    client::shutdown();
    SERVERS.with(|s| s.borrow_mut().clear());
  }
  drop(reactor.el.into_inner());
  client::reactor_released();
  PENDING.with(|p| p.borrow_mut().clear());
  batch::clear();
}

fn start(
  env: Env,
  mode: Mode,
  port: u32,
  host: String,
  config: ListenConfig,
  init: impl FnOnce(&mut Server, &mut dyn FnMut(sys::napi_value) -> Result<sys::napi_ref>) -> Result<()>,
) -> Result<LocalListening> {
  let raw = env.raw();
  let port =
    u16::try_from(port).map_err(|_| Error::from_reason(format!("Invalid port: {port}")))?;
  let ListenConfig {
    tls,
    path,
    connection,
    http3,
    reuse_port,
  } = config;
  // HTTP/3: the UDP socket of the TCP port's number
  let mut udp = None;
  let (std_listener, listening) = match &path {
    Some(path) => {
      let listener =
        crate::bind_unix(path).map_err(|e| Error::from_reason(format!("Failed to bind: {e}")))?;
      listener.set_nonblocking(true)?;
      // net.Server reports a unix socket by its path
      let listening = (0, path.clone(), "unix".to_string());
      (StdListener::Unix(listener), listening)
    }
    None => {
      let (listener, socket) = crate::bind_tcp_and_udp(
        &host,
        port,
        http3.is_some(),
        reuse_port,
        std::net::UdpSocket::bind,
      )?;
      listener.set_nonblocking(true)?;
      if let Some(socket) = socket {
        socket.set_nonblocking(true)?;
        udp = Some(socket);
      }
      let bound = listener.local_addr()?;
      let family = if bound.is_ipv4() { "IPv4" } else { "IPv6" };
      let listening = (
        bound.port() as u32,
        bound.ip().to_string(),
        family.to_string(),
      );
      (StdListener::Tcp(listener), listening)
    }
  };

  ensure_reactor(raw)?;

  // The QUIC endpoint, and what the responses over TCP say of it (Alt-Svc)
  let endpoint = match (udp, http3) {
    (Some(socket), Some(config)) => {
      let alt_svc = socket
        .local_addr()
        .map(|address| crate::http3::alt_svc(address.port()));
      match alt_svc.and_then(|alt_svc| Ok((enter(|| http3::endpoint(socket, config))?, alt_svc))) {
        Ok(endpoint) => Some(endpoint),
        Err(e) => {
          teardown_reactor_if_idle();
          return Err(Error::from_reason(format!(
            "Failed to listen on the UDP port for HTTP/3: {e}"
          )));
        }
      }
    }
    _ => None,
  };

  let (shutdown, shutdown_rx) = watch::channel(Shutdown::default());
  let mut server = Server {
    on_request: ptr::null_mut(),
    on_data: ptr::null_mut(),
    on_end: ptr::null_mut(),
    on_batch: ptr::null_mut(),
    shared_heads: ptr::null_mut(),
    shared_heads_len: 0,
    response_heads: ptr::null(),
    response_heads_len: 0,
    refs: Vec::new(),
    shutdown,
    connections: 0,
    closing: false,
    peers: Vec::new(),
    listener: ListenerSlot::default(),
    socket_path: None,
    referenced: true,
    http3: endpoint.is_some(),
  };
  let mut refs = Vec::new();
  let mut reference = |v: sys::napi_value| -> Result<sys::napi_ref> {
    let mut r = ptr::null_mut();
    unsafe { check(sys::napi_create_reference(raw, v, 1, &mut r))? };
    refs.push(r);
    Ok(r)
  };
  if let Err(err) = init(&mut server, &mut reference) {
    for r in refs {
      unsafe { sys::napi_delete_reference(raw, r) };
    }
    teardown_reactor_if_idle();
    return Err(err);
  }
  server.refs = refs;

  let id = NEXT_SERVER.with(|n| {
    let id = n.get();
    n.set(id.wrapping_add(1).max(1));
    id
  });
  SERVERS.with(|s| s.borrow_mut().insert(id, server));
  update_reactor_ref();

  REACTOR.with(|r| -> Result<()> {
    let r = r.borrow();
    let reactor = r.as_ref().expect("reactor created above");
    let listener = {
      let _guard = reactor.handle.enter();
      match std_listener {
        StdListener::Tcp(listener) => Listener::Tcp(TcpListener::from_std(listener)?),
        StdListener::Unix(listener) => {
          Listener::Unix(tokio::net::UnixListener::from_std(listener)?)
        }
      }
    };
    let listener = SERVERS.with(|s| {
      let s = s.borrow();
      let slot = &s.get(&id).expect("server registered above").listener;
      *slot.borrow_mut() = Some(listener);
      slot.clone()
    });
    if let Mode::Batched = mode {
      batch::open_server(id);
      reactor.spawn_local(batch::flusher(id));
    }
    let alt_svc = endpoint.map(|(endpoint, alt_svc)| {
      reactor.spawn_local(http3::serve(endpoint, id, shutdown_rx.clone(), connection));
      alt_svc
    });
    reactor.spawn_local(accept_loop(
      listener,
      tls,
      mode,
      id,
      shutdown_rx,
      connection,
      alt_svc,
    ));
    // The next drive, on the next loop turn, runs the accept task
    unsafe { uv_timer_start(reactor.timer, on_timer, 0, 0) };
    Ok(())
  })?;
  if let Some(path) = path {
    SERVERS.with(|s| {
      if let Some(server) = s.borrow_mut().get_mut(&id) {
        server.socket_path = Some(path);
      }
    });
  }
  let (port, address, family) = listening;
  Ok(LocalListening {
    id,
    port,
    address,
    family,
  })
}

/// Accepts the connections of server `id` until it closes
async fn accept_loop(
  listener: ListenerSlot,
  tls: Option<TlsAcceptor>,
  mode: Mode,
  id: u32,
  mut shutdown: watch::Receiver<Shutdown>,
  settings: ConnectionSettings,
  alt_svc: Option<HeaderValue>,
) {
  // HTTP/2 needs the batched protocol
  let batched = matches!(mode, Mode::Batched);
  let sessions = settings.http2 && batched;
  let mut errors = crate::AcceptErrors::default();
  loop {
    let accept = std::future::poll_fn(|cx| match listener.borrow().as_ref() {
      Some(listener) => listener.poll_accept(cx).map(Some),
      // localClose() took it
      None => std::task::Poll::Ready(None),
    });
    let accepted = tokio::select! {
      r = accept => match r {
        Some(accepted) => accepted,
        None => break,
      },
      _ = shutdown.wait_for(|shutdown| shutdown.closing) => break,
    };
    let (stream, addr) = match accepted {
      Ok(accepted) => {
        errors.accepted();
        accepted
      }
      // No connection this time: the server goes on (see AcceptErrors)
      Err(error) => {
        if let Some(delay) = errors.after(&error) {
          tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = shutdown.wait_for(|shutdown| shutdown.closing) => break,
          }
        }
        continue;
      }
    };
    let peer = batch::ConnectionPeer::with_limits(
      addr,
      settings.max_requests,
      settings.max_header_size,
      settings.max_body,
      alt_svc.clone(),
    );
    let tls = tls.clone();
    let closed = shutdown.clone();
    let active = ActiveConnection::accepted(id, &peer);
    tokio::task::spawn_local(async move {
      let _active = active;
      let patience = settings.patience();
      let (stream, http2): (Io, bool) = match tls {
        Some(acceptor) => {
          // A connection in its handshake is idle: closing the server
          // closes it, and it has `patience` to finish
          let mut closed = closed.clone();
          let handshake = tokio::select! {
            biased;

            handshake = acceptor.accept(stream.local(true, &peer)) => handshake.ok(),
            _ = closed.wait_for(|closed| closed.closing) => None,
            _ = tokio::time::sleep(patience), if !patience.is_zero() => None,
          };
          match handshake {
            Some(stream) => {
              let http2 = batched && stream.get_ref().1.alpn_protocol() == Some(b"h2");
              (Io::Other(Box::new(stream)), http2)
            }
            // A failed handshake only drops this connection
            None => {
              peer.close();
              return;
            }
          }
        }
        None if batched => {
          // What the client starts with says what it speaks. A connection
          // that sent nothing yet is idle: closing the server closes it,
          // and it waits as long as one that waits for a request head.
          let mut closed = closed.clone();
          let keep_alive = settings.keep_alive;
          let silent = async {
            if keep_alive.is_zero() {
              std::future::pending::<()>().await
            }
            tokio::time::sleep(keep_alive).await
          };
          let http2 = tokio::select! {
            biased;

            http2 = stream.starts_http2() => http2 && !settings.http1_only,
            _ = closed.wait_for(|closed| closed.closing) => {
              peer.close();
              return;
            }
            _ = silent => {
              peer.close();
              return;
            }
          };
          (stream.local(false, &peer), http2)
        }
        None => (stream.local(false, &peer), false),
      };
      if http2 {
        serve_http2(stream.boxed(), id, closed, peer.clone(), sessions, patience).await;
      } else {
        serve(stream, mode, id, closed, peer.clone(), settings).await;
      }
      peer.close();
    });
  }
}

/// Stops server `id`: no new connections, and open ones close once their
/// in-flight request is done. The thread's event loop is released once no
/// server or connection is left.
///
/// Returns whether the server is gone already. Otherwise connections are
/// left, and a batched server hears of the last one's end: its batch
/// callback is called with `BATCH_SERVER_CLOSED` for a length.
#[napi]
pub fn local_close(id: u32) -> Result<bool> {
  let idle = SERVERS.with(|s| {
    let mut s = s.borrow_mut();
    let server = s.get_mut(&id)?;
    if server.closing {
      return None;
    }
    server.closing = true;
    // New connections are refused from now on, and a unix socket's file
    // goes away like with libuv
    server.listener.borrow_mut().take();
    if let Some(path) = server.socket_path.take() {
      let _ = std::fs::remove_file(path);
    }
    // Like http.Server.close(), which destroys the connections without a
    // response under way before it returns: each connection hears now
    // whether it stays, and not when its task next runs, which may be
    // after its next request arrived
    for peer in server.peers.drain(..) {
      if let Some(peer) = peer.upgrade() {
        peer.server_closed();
      }
    }
    // The QUIC endpoint closes after its connections: it counts as one
    // until then (http3::serve releases it)
    if std::mem::take(&mut server.http3) {
      server.connections += 1;
      ACTIVE_CONNECTIONS.set(ACTIVE_CONNECTIONS.get() + 1);
    }
    server
      .shutdown
      .send_modify(|shutdown| shutdown.closing = true);
    Some(server.connections == 0)
  });
  if idle == Some(true) {
    release_server(id);
    teardown_reactor_if_idle();
  }
  update_reactor_ref();
  Ok(idle != Some(false))
}

/// Drops every connection of server `id`, requests in flight included,
/// like http.Server.closeAllConnections(). Also after localClose(), while
/// connections are left.
#[napi]
pub fn local_close_all_connections(id: u32) {
  SERVERS.with(|s| {
    if let Some(server) = s.borrow().get(&id) {
      server
        .shutdown
        .send_modify(|shutdown| shutdown.drop_all = shutdown.drop_all.wrapping_add(1));
    }
  });
}

fn check(status: sys::napi_status) -> Result<()> {
  if status == sys::Status::napi_ok {
    Ok(())
  } else {
    Err(Error::from_reason(format!("napi call failed: {status}")))
  }
}

#[cfg(test)]
mod io_tests {
  use super::*;
  use futures::task::noop_waker;
  use std::io::IoSlice;
  use std::pin::Pin;
  use std::task::{Context, Poll};

  /// hyper asks the stream whether to hand it a response as several
  /// buffers: a boxed stream answers for what it wraps, and gets them
  #[test]
  fn a_boxed_stream_is_written_to_like_the_stream_in_it() {
    let (ours, mut theirs) = tokio::io::duplex(1024);
    let mut io = Io::Other(Box::new(crate::flat_write::FlatWrite(ours)));
    assert!(io.is_write_vectored());

    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    let bufs = [IoSlice::new(b"head\r\n"), IoSlice::new(b"body")];
    let written = Pin::new(&mut io).poll_write_vectored(&mut cx, &bufs);
    assert!(matches!(written, Poll::Ready(Ok(10))));
    assert!(matches!(
      Pin::new(&mut io).poll_flush(&mut cx),
      Poll::Ready(Ok(()))
    ));

    let mut bytes = [0; 32];
    let mut read = tokio::io::ReadBuf::new(&mut bytes);
    assert!(matches!(
      Pin::new(&mut theirs).poll_read(&mut cx, &mut read),
      Poll::Ready(Ok(()))
    ));
    assert_eq!(read.filled(), b"head\r\nbody");
  }

  /// The stream of a server with request timeouts is wrapped once more:
  /// hyper still hands it a response as several buffers, instead of
  /// copying every body into one of its own first
  #[test]
  fn a_supervised_stream_is_written_to_like_the_stream_in_it() {
    let (ours, mut theirs) = tokio::io::duplex(1024);
    let slot: IoSlot = std::rc::Rc::new(RefCell::new(Some(Box::new(
      crate::flat_write::FlatWrite(ours),
    ))));
    let mut io = SupervisedIo {
      io: slot.clone(),
      peer: batch::ConnectionPeer::new(None),
    };
    assert!(io.is_write_vectored());

    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    let bufs = [IoSlice::new(b"head\r\n"), IoSlice::new(b"body")];
    let written = Pin::new(&mut io).poll_write_vectored(&mut cx, &bufs);
    assert!(matches!(written, Poll::Ready(Ok(10))));
    let mut bytes = [0; 32];
    let mut read = tokio::io::ReadBuf::new(&mut bytes);
    assert!(matches!(
      Pin::new(&mut theirs).poll_read(&mut cx, &mut read),
      Poll::Ready(Ok(()))
    ));
    assert_eq!(read.filled(), b"head\r\nbody");

    // Taken back (a request timed out): nothing to write to
    slot.borrow_mut().take();
    assert!(!io.is_write_vectored());
    assert!(matches!(
      Pin::new(&mut io).poll_write_vectored(&mut cx, &bufs),
      Poll::Ready(Err(_))
    ));
  }

  #[test]
  fn what_a_boxed_stream_reads_comes_from_the_stream_in_it() {
    let (ours, mut theirs) = tokio::io::duplex(1024);
    let mut io = Io::Other(Box::new(crate::flat_write::FlatWrite(ours)));
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(
      Pin::new(&mut theirs).poll_write(&mut cx, b"GET / HTTP/1.1\r\n"),
      Poll::Ready(Ok(16))
    ));

    let mut bytes = [0; 32];
    let mut read = tokio::io::ReadBuf::new(&mut bytes);
    assert!(matches!(
      Pin::new(&mut io).poll_read(&mut cx, &mut read),
      Poll::Ready(Ok(()))
    ));
    assert_eq!(read.filled(), b"GET / HTTP/1.1\r\n");

    // And boxed() is the same stream
    let mut boxed = io.boxed();
    assert!(matches!(
      Pin::new(&mut theirs).poll_write(&mut cx, b"\r\n"),
      Poll::Ready(Ok(2))
    ));
    let mut read = tokio::io::ReadBuf::new(&mut bytes);
    assert!(matches!(
      Pin::new(&mut boxed).poll_read(&mut cx, &mut read),
      Poll::Ready(Ok(()))
    ));
    assert_eq!(read.filled(), b"\r\n");
  }
}
