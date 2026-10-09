//! EXPERIMENT: hyper on a tokio `LocalEventLoop` (tokio-rs/tokio#8479),
//! driven from libuv on the JS thread. No tokio threads, no batching: the
//! hyper service calls into JS synchronously from inside `drive()`, and JS
//! answers through `localRespond`. `local.js` wraps this in the same
//! Request/Response classes `batched.js` uses.
//!
//! libuv integration follows the `uv_backend_fd` / `uv_backend_timeout`
//! shape: a `uv_poll_t` on the reactor fd and a `uv_timer_t` armed from
//! `next_timeout()`, both calling `drive()`.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::convert::Infallible;
use std::ffi::{c_int, c_void};
use std::os::fd::AsRawFd;
use std::ptr;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body as HttpBody, Incoming};
use hyper::header::{HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use napi::bindgen_prelude::*;
use napi::sys;
use napi_derive::napi;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::runtime::{Builder, LocalEventLoop};
use tokio::sync::{oneshot, watch};
use tokio_rustls::TlsAcceptor;

mod batch;

type UvLoop = c_void;
type UvHandle = c_void;

// uv_handle_type values from uv.h
const UV_POLL: c_int = 8;
const UV_TIMER: c_int = 13;
const UV_READABLE: c_int = 1;

extern "C" {
  fn napi_get_uv_event_loop(env: sys::napi_env, loop_: *mut *mut UvLoop) -> sys::napi_status;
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
  #[link_name = "malloc"]
  fn libc_malloc(size: usize) -> *mut c_void;
  #[link_name = "free"]
  fn libc_free(ptr: *mut c_void);
}

/// Upper bound on back-to-back drives per libuv callback, so a busy runtime
/// still yields to the rest of the Node event loop.
const MAX_DRIVES_PER_WAKE: usize = 64;

struct LocalServer {
  el: LocalEventLoop,
  poll: *mut UvHandle,
  timer: *mut UvHandle,
  shutdown: watch::Sender<bool>,
}

/// JS-side state, kept apart from `SERVER` so calls made from inside
/// `drive()` do not re-borrow the event loop.
struct Js {
  env: sys::napi_env,
  // Per-request mode callbacks (null in batched mode)
  on_request: sys::napi_ref,
  on_data: sys::napi_ref,
  on_end: sys::napi_ref,
  // Batched mode: one callback per batch, plus the shared request-heads
  // buffer it reads from (null in per-request mode)
  on_batch: sys::napi_ref,
  shared_heads: *mut u8,
  shared_heads_len: usize,
  /// Every reference above, deleted on close
  refs: Vec<sys::napi_ref>,
  /// Resource and async context for the callback scope each wake runs in,
  /// so nextTicks and microtasks drain like after any libuv callback.
  resource: sys::napi_ref,
  async_context: sys::napi_async_context,
}

struct LocalResponse {
  status: u16,
  headers: Vec<String>,
  body: Bytes,
}

thread_local! {
  static SERVER: RefCell<Option<LocalServer>> = const { RefCell::new(None) };
  static JS: RefCell<Option<Js>> = const { RefCell::new(None) };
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

/// Drives the event loop until it reports no ready work (bounded), then
/// re-arms the timer from `next_timeout()`. Runs inside a callback scope so
/// JS called from the drives behaves as in any other libuv callback.
fn run_drives() {
  let scope = JS.with(|js| js.borrow().as_ref().map(|js| unsafe { js.open_scope() }));

  SERVER.with(|s| {
    let s = s.borrow();
    let Some(server) = s.as_ref() else { return };

    let mut busy = true;
    for _ in 0..MAX_DRIVES_PER_WAKE {
      busy = server.el.drive();
      if !busy {
        break;
      }
    }

    // Still busy: come back on the next loop iteration instead of starving
    // libuv. Otherwise wait for the reactor fd or the soonest tokio timer.
    let timeout = if busy {
      Some(0)
    } else {
      server
        .el
        .next_timeout()
        .map(|d| d.as_nanos().div_ceil(1_000_000) as u64)
    };
    unsafe {
      match timeout {
        Some(ms) => uv_timer_start(server.timer, on_timer, ms, 0),
        None => uv_timer_stop(server.timer),
      };
    }
  });

  // Closing the callback scope drains nextTicks and microtasks; responses
  // they produce wake their tasks through the reactor fd.
  if let Some((env, handle_scope, callback_scope)) = scope {
    unsafe {
      sys::napi_close_callback_scope(env, callback_scope);
      sys::napi_close_handle_scope(env, handle_scope);
    }
  }
}

impl Js {
  unsafe fn open_scope(
    &self,
  ) -> (
    sys::napi_env,
    sys::napi_handle_scope,
    sys::napi_callback_scope,
  ) {
    let mut handle_scope = ptr::null_mut();
    sys::napi_open_handle_scope(self.env, &mut handle_scope);
    let mut resource = ptr::null_mut();
    sys::napi_get_reference_value(self.env, self.resource, &mut resource);
    let mut callback_scope = ptr::null_mut();
    sys::napi_open_callback_scope(self.env, resource, self.async_context, &mut callback_scope);
    (self.env, handle_scope, callback_scope)
  }

  /// Calls one of the JS callbacks inside its own handle scope. Returns
  /// false if it threw (the exception is cleared).
  unsafe fn call(
    &self,
    func: sys::napi_ref,
    build_args: impl FnOnce(&Js) -> Vec<sys::napi_value>,
  ) -> bool {
    let env = self.env;
    let mut scope = ptr::null_mut();
    sys::napi_open_handle_scope(env, &mut scope);
    let mut f = ptr::null_mut();
    sys::napi_get_reference_value(env, func, &mut f);
    let mut recv = ptr::null_mut();
    sys::napi_get_undefined(env, &mut recv);
    let args = build_args(self);
    let mut ret = ptr::null_mut();
    let ok = sys::napi_call_function(env, recv, f, args.len(), args.as_ptr(), &mut ret)
      == sys::Status::napi_ok;
    if !ok {
      let mut exc = ptr::null_mut();
      sys::napi_get_and_clear_last_exception(env, &mut exc);
    }
    sys::napi_close_handle_scope(env, scope);
    ok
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

unsafe fn js_buffer(env: sys::napi_env, data: &[u8]) -> sys::napi_value {
  let mut out = ptr::null_mut();
  sys::napi_create_buffer_copy(
    env,
    data.len(),
    data.as_ptr().cast(),
    ptr::null_mut(),
    &mut out,
  );
  out
}

unsafe fn js_str(env: sys::napi_env, s: &[u8]) -> sys::napi_value {
  let mut out = ptr::null_mut();
  sys::napi_create_string_utf8(env, s.as_ptr().cast(), s.len() as _, &mut out);
  out
}

fn call_js(
  which: fn(&Js) -> sys::napi_ref,
  build_args: impl FnOnce(&Js) -> Vec<sys::napi_value>,
) -> bool {
  JS.with(|js| match js.borrow().as_ref() {
    Some(js) => unsafe { js.call(which(js), build_args) },
    None => false,
  })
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

async fn handle(req: Request<Incoming>) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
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
  let ok = call_js(
    |js| js.on_request,
    |js| unsafe {
      let env = js.env;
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
      vec![
        js_u32(env, id),
        js_str(env, parts.method.as_str().as_bytes()),
        js_str(env, url.as_bytes()),
        raw,
        has_body_js,
      ]
    },
  );
  if !ok {
    return Ok(internal_error());
  }

  if has_body {
    let mut body = body;
    while let Some(Ok(frame)) = body.frame().await {
      if let Ok(data) = frame.into_data() {
        call_js(
          |js| js.on_data,
          |js| unsafe { vec![js_u32(js.env, id), js_buffer(js.env, &data)] },
        );
      }
    }
    call_js(|js| js.on_end, |js| unsafe { vec![js_u32(js.env, id)] });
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
      headers.append(name, value);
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

/// Starts the per-request experimental server. Returns the bound port. One
/// server per thread. With `tls` it serves HTTPS.
#[napi]
pub fn local_listen(
  env: Env,
  on_request: Unknown<'_>,
  on_data: Unknown<'_>,
  on_end: Unknown<'_>,
  port: u32,
  host: String,
  tls: Option<LocalTlsOptions>,
) -> Result<u32> {
  let tls = local_tls(tls)?;
  start(env, Mode::PerRequest, port, host, tls, |js, reference| {
    js.on_request = reference(on_request.raw())?;
    js.on_data = reference(on_data.raw())?;
    js.on_end = reference(on_end.raw())?;
    Ok(())
  })
}

/// Starts the batched experimental server: request heads are copied into
/// `shared_heads` and `on_batch(headsLen, headsOverflow, bodies)` is called
/// once per batch. Returns the bound port. With `tls` it serves HTTPS.
#[napi]
pub fn local_batch_listen(
  env: Env,
  on_batch: Unknown<'_>,
  shared_heads: Unknown<'_>,
  port: u32,
  host: String,
  tls: Option<LocalTlsOptions>,
) -> Result<u32> {
  let tls = local_tls(tls)?;
  start(env, Mode::Batched, port, host, tls, |js, reference| {
    js.on_batch = reference(on_batch.raw())?;
    let shared = shared_heads.raw();
    // The reference keeps the buffer, and so its data pointer, alive
    reference(shared)?;
    let mut data = ptr::null_mut();
    unsafe {
      check(sys::napi_get_buffer_info(
        js.env,
        shared,
        &mut data,
        &mut js.shared_heads_len,
      ))?
    };
    js.shared_heads = data.cast();
    Ok(())
  })
}

/// PEM private key and certificate chain of an HTTPS server
#[napi(object)]
pub struct LocalTlsOptions {
  pub key: Option<String>,
  pub cert: Option<String>,
}

/// TLS acceptor for the optional key/cert pair. hyper serves HTTP/1.1 only
/// here, so that is the only protocol offered over ALPN.
fn local_tls(tls: Option<LocalTlsOptions>) -> Result<Option<TlsAcceptor>> {
  let Some(LocalTlsOptions { key, cert }) = tls else {
    return Ok(None);
  };
  match (key, cert) {
    (Some(key), Some(cert)) => Ok(Some(crate::tls_acceptor_for(&key, &cert, &[b"http/1.1"])?)),
    (None, None) => Ok(None),
    _ => Err(Error::from_reason("key and cert must be provided together")),
  }
}

/// Serves one connection, plain or TLS
async fn serve<T>(stream: T, mode: Mode)
where
  T: AsyncRead + AsyncWrite + Unpin,
{
  let io = TokioIo::new(stream);
  let _ = match mode {
    Mode::PerRequest => {
      http1::Builder::new()
        .serve_connection(io, service_fn(handle))
        .await
    }
    Mode::Batched => {
      http1::Builder::new()
        .serve_connection(io, service_fn(batch::handle))
        .await
    }
  };
}

fn start(
  env: Env,
  mode: Mode,
  port: u32,
  host: String,
  tls: Option<TlsAcceptor>,
  init: impl FnOnce(&mut Js, &mut dyn FnMut(sys::napi_value) -> Result<sys::napi_ref>) -> Result<()>,
) -> Result<u32> {
  if SERVER.with(|s| s.borrow().is_some()) {
    return Err(Error::from_reason("local server already listening"));
  }

  let mut builder = Builder::new_current_thread();
  builder.enable_all();
  if let Some(n) = std::env::var("EVENT_INTERVAL")
    .ok()
    .and_then(|v| v.parse().ok())
  {
    builder.event_interval(n);
  }
  let el = builder
    .build_local_event_loop(Default::default())
    .map_err(|e| Error::from_reason(e.to_string()))?;

  let port =
    u16::try_from(port).map_err(|_| Error::from_reason(format!("Invalid port: {port}")))?;
  let std_listener = std::net::TcpListener::bind((host.as_str(), port))
    .map_err(|e| Error::from_reason(format!("Failed to bind: {e}")))?;
  std_listener.set_nonblocking(true)?;
  let bound = std_listener.local_addr()?.port() as u32;
  let listener = {
    let _guard = el.handle().enter();
    TcpListener::from_std(std_listener)?
  };

  let (shutdown, mut shutdown_rx) = watch::channel(false);
  if let Mode::Batched = mode {
    el.spawn_local(batch::flusher());
  }
  el.spawn_local(async move {
    loop {
      let stream = tokio::select! {
        r = listener.accept() => match r {
          Ok((stream, _)) => stream,
          Err(_) => break,
        },
        _ = shutdown_rx.changed() => break,
      };
      let _ = stream.set_nodelay(true);
      let tls = tls.clone();
      tokio::task::spawn_local(async move {
        match tls {
          Some(acceptor) => {
            // A failed handshake only drops this connection
            if let Ok(stream) = acceptor.accept(stream).await {
              serve(stream, mode).await;
            }
          }
          None => serve(stream, mode).await,
        }
      });
    }
  });

  let raw = env.raw();
  let mut js = Js {
    env: raw,
    on_request: ptr::null_mut(),
    on_data: ptr::null_mut(),
    on_end: ptr::null_mut(),
    on_batch: ptr::null_mut(),
    shared_heads: ptr::null_mut(),
    shared_heads_len: 0,
    refs: Vec::new(),
    resource: ptr::null_mut(),
    async_context: ptr::null_mut(),
  };
  let mut refs = Vec::new();
  let mut reference = |v: sys::napi_value| -> Result<sys::napi_ref> {
    let mut r = ptr::null_mut();
    unsafe { check(sys::napi_create_reference(raw, v, 1, &mut r))? };
    refs.push(r);
    Ok(r)
  };
  init(&mut js, &mut reference)?;
  unsafe {
    let mut resource = ptr::null_mut();
    check(sys::napi_create_object(raw, &mut resource))?;
    js.resource = reference(resource)?;
    let name = js_str(raw, b"napi-http:local");
    check(sys::napi_async_init(
      raw,
      resource,
      name,
      &mut js.async_context,
    ))?;
  }
  js.refs = refs;

  let mut uv_loop = ptr::null_mut();
  unsafe { check(napi_get_uv_event_loop(raw, &mut uv_loop))? };
  let (poll, timer) = unsafe {
    let poll = libc_malloc(uv_handle_size(UV_POLL));
    let timer = libc_malloc(uv_handle_size(UV_TIMER));
    uv_poll_init(uv_loop, poll, el.as_raw_fd());
    uv_timer_init(uv_loop, timer);
    uv_poll_start(poll, UV_READABLE, on_poll);
    // First drive on the next loop turn runs the accept task.
    uv_timer_start(timer, on_timer, 0, 0);
    (poll, timer)
  };

  JS.with(|j| *j.borrow_mut() = Some(js));
  SERVER.with(|s| {
    *s.borrow_mut() = Some(LocalServer {
      el,
      poll,
      timer,
      shutdown,
    })
  });
  Ok(bound)
}

/// Stops the experimental server and releases the event loop.
#[napi]
pub fn local_close(env: Env) -> Result<()> {
  let Some(server) = SERVER.with(|s| s.borrow_mut().take()) else {
    return Ok(());
  };
  let _ = server.shutdown.send(true);
  unsafe {
    // The fd must leave libuv's set before the runtime closes it.
    uv_poll_stop(server.poll);
    uv_timer_stop(server.timer);
    uv_close(server.poll, free_handle);
    uv_close(server.timer, free_handle);
  }
  drop(server.el);
  PENDING.with(|p| p.borrow_mut().clear());
  batch::clear();
  if let Some(js) = JS.with(|j| j.borrow_mut().take()) {
    let raw = env.raw();
    unsafe {
      sys::napi_async_destroy(raw, js.async_context);
      for r in js.refs {
        check(sys::napi_delete_reference(raw, r))?;
      }
    }
  }
  Ok(())
}

fn check(status: sys::napi_status) -> Result<()> {
  if status == sys::Status::napi_ok {
    Ok(())
  } else {
    Err(Error::from_reason(format!("napi call failed: {status}")))
  }
}
