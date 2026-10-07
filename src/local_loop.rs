//! EXPERIMENT: hyper on a tokio `LocalEventLoop` (tokio-rs/tokio#8479),
//! driven from libuv on the JS thread. No tokio threads, no batching: the
//! hyper service calls the JS handler synchronously from inside `drive()`.
//!
//! libuv integration follows the `uv_backend_fd` / `uv_backend_timeout`
//! shape: a `uv_poll_t` on the reactor fd and a `uv_timer_t` armed from
//! `next_timeout()`, both calling `drive()`.

use std::cell::RefCell;
use std::convert::Infallible;
use std::ffi::{c_int, c_void};
use std::os::fd::AsRawFd;
use std::ptr;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use napi::bindgen_prelude::*;
use napi::sys;
use napi_derive::napi;
use tokio::net::TcpListener;
use tokio::runtime::{Builder, LocalEventLoop};
use tokio::sync::watch;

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

/// JS-side state, kept apart from `SERVER` so the handler call made from
/// inside `drive()` does not re-borrow the event loop.
struct JsHandler {
  env: sys::napi_env,
  handler: sys::napi_ref,
}

thread_local! {
  static SERVER: RefCell<Option<LocalServer>> = const { RefCell::new(None) };
  static JS: RefCell<Option<JsHandler>> = const { RefCell::new(None) };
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
/// re-arms the timer from `next_timeout()`.
fn run_drives() {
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
}

/// Calls the JS handler with (method, url) and returns its string result,
/// or `None` if it threw or returned a non-string.
fn call_handler(method: &str, url: &str) -> Option<String> {
  JS.with(|js| {
    let js = js.borrow();
    let js = js.as_ref()?;
    let env = js.env;
    unsafe {
      let mut scope = ptr::null_mut();
      sys::napi_open_handle_scope(env, &mut scope);
      let result = (|| {
        let mut func = ptr::null_mut();
        sys::napi_get_reference_value(env, js.handler, &mut func);
        let mut recv = ptr::null_mut();
        sys::napi_get_undefined(env, &mut recv);
        let mut args = [ptr::null_mut(); 2];
        sys::napi_create_string_latin1(env, method.as_ptr().cast(), method.len() as _, &mut args[0]);
        sys::napi_create_string_utf8(env, url.as_ptr().cast(), url.len() as _, &mut args[1]);
        let mut ret = ptr::null_mut();
        let status = sys::napi_call_function(env, recv, func, 2, args.as_ptr(), &mut ret);
        if status != sys::Status::napi_ok {
          let mut exc = ptr::null_mut();
          sys::napi_get_and_clear_last_exception(env, &mut exc);
          return None;
        }
        let mut len = 0usize;
        if sys::napi_get_value_string_utf8(env, ret, ptr::null_mut(), 0, &mut len) != sys::Status::napi_ok {
          return None;
        }
        let mut buf = vec![0u8; len + 1];
        sys::napi_get_value_string_utf8(env, ret, buf.as_mut_ptr().cast(), len + 1, &mut len);
        buf.truncate(len);
        String::from_utf8(buf).ok()
      })();
      sys::napi_close_handle_scope(env, scope);
      result
    }
  })
}

async fn handle(req: Request<Incoming>) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
  let url = req
    .uri()
    .path_and_query()
    .map(|p| p.as_str())
    .unwrap_or("/");
  let response = match call_handler(req.method().as_str(), url) {
    Some(body) => Response::builder()
      .header("content-type", "text/plain")
      .body(Full::new(Bytes::from(body))),
    None => Response::builder()
      .status(StatusCode::INTERNAL_SERVER_ERROR)
      .body(Full::new(Bytes::new())),
  };
  Ok(response.unwrap())
}

/// Starts the experimental server. Returns the bound port. One server per
/// thread.
#[napi]
pub fn local_listen(env: Env, handler: Unknown<'_>, port: u32, host: String) -> Result<u32> {
  if SERVER.with(|s| s.borrow().is_some()) {
    return Err(Error::from_reason("local server already listening"));
  }

  let mut builder = Builder::new_current_thread();
  builder.enable_all();
  if let Some(n) = std::env::var("EVENT_INTERVAL").ok().and_then(|v| v.parse().ok()) {
    builder.event_interval(n);
  }
  let el = builder
    .build_local_event_loop(Default::default())
    .map_err(|e| Error::from_reason(e.to_string()))?;

  let std_listener = std::net::TcpListener::bind(format!("{host}:{port}"))
    .map_err(|e| Error::from_reason(format!("Failed to bind: {e}")))?;
  std_listener.set_nonblocking(true)?;
  let bound = std_listener.local_addr()?.port() as u32;
  let listener = {
    let _guard = el.handle().enter();
    TcpListener::from_std(std_listener)?
  };

  let (shutdown, mut shutdown_rx) = watch::channel(false);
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
      tokio::task::spawn_local(async move {
        let _ = http1::Builder::new()
          .serve_connection(TokioIo::new(stream), service_fn(handle))
          .await;
      });
    }
  });

  let mut handler_ref = ptr::null_mut();
  let mut uv_loop = ptr::null_mut();
  unsafe {
    check(sys::napi_create_reference(env.raw(), handler.raw(), 1, &mut handler_ref))?;
    check(napi_get_uv_event_loop(env.raw(), &mut uv_loop))?;
  }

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

  JS.with(|js| {
    *js.borrow_mut() = Some(JsHandler {
      env: env.raw(),
      handler: handler_ref,
    })
  });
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
  if let Some(js) = JS.with(|js| js.borrow_mut().take()) {
    unsafe { check(sys::napi_delete_reference(env.raw(), js.handler))? };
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

extern "C" {
  #[link_name = "malloc"]
  fn libc_malloc(size: usize) -> *mut c_void;
  #[link_name = "free"]
  fn libc_free(ptr: *mut c_void);
}
