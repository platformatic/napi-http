//! Buffers of JS that Rust sends from where they are, on threads other
//! than the one they came from.
//!
//! A `Buffer` argument holds a reference to its JS object, and that
//! reference has to be released on the JS thread of its environment.
//! napi-rs does release a `Buffer` that is dropped on another thread on a
//! JS thread, but always through the first environment that loaded the
//! addon: for a server in a worker thread of a process whose main thread
//! loaded the addon first, that is the wrong thread. A `Lender` belongs to
//! one server and brings what it lent back to the thread it was made on.
//!
//! And the other way around: memory of Rust that JS reads where it is
//! (`js_buffer_of`).

use std::ffi::c_void;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::Duration;

use bytes::Bytes;
use napi::bindgen_prelude::*;
use napi::sys;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};

/// How long Buffers that came back wait for their JS thread to pass by
/// before it is asked for a turn of its own. A busy server lends again
/// well within that, and takes them back then (see `Lender::take_back`):
/// a wake for every Buffer is a turn of the event loop per response, and
/// the requests of a batch are no longer answered together.
const RELEASE_AFTER: Duration = Duration::from_millis(5);

/// Buffers that are no longer in use, until their JS thread releases them
struct Returned {
  buffers: Mutex<Vec<Buffer>>,
  /// How often the JS thread came for them
  taken: AtomicU32,
  /// A task is running that asks the JS thread to come (`Lender::remind`)
  reminding: AtomicBool,
}

impl Returned {
  /// JS thread only
  fn release(&self) {
    let buffers = std::mem::take(&mut *self.buffers.lock().unwrap());
    self.taken.fetch_add(1, Ordering::Relaxed);
    drop(buffers);
  }

  fn is_empty(&self) -> bool {
    self.buffers.lock().unwrap().is_empty()
  }
}

impl Drop for Returned {
  fn drop(&mut self) {
    // Their thread did not come for them: its environment is going away
    // (or is gone), and this may be another thread. Not released at all,
    // which is the only safe thing left to do.
    for buffer in self.buffers.get_mut().unwrap().drain(..) {
      std::mem::forget(buffer);
    }
  }
}

type Wake = ThreadsafeFunction<(), (), (), Status, false, true>;

/// The JS function behind `Wake`: the work is done before it is called
unsafe extern "C" fn noop(
  env: napi::sys::napi_env,
  _info: napi::sys::napi_callback_info,
) -> napi::sys::napi_value {
  let mut undefined = std::ptr::null_mut();
  unsafe { napi::sys::napi_get_undefined(env, &mut undefined) };
  undefined
}

pub(crate) struct Lender {
  home: ThreadId,
  returned: Arc<Returned>,
  /// Asks the JS thread to release what was returned. It does not keep the
  /// event loop alive.
  wake: Wake,
}

impl Lender {
  /// On the JS thread whose Buffers are lent
  pub(crate) fn new(env: &Env) -> Result<Arc<Self>> {
    let returned = Arc::new(Returned {
      buffers: Mutex::new(Vec::new()),
      taken: AtomicU32::new(0),
      reminding: AtomicBool::new(false),
    });
    let release = returned.clone();
    let noop = env.create_function::<(), ()>("release", noop)?;
    let wake = noop
      .build_threadsafe_function::<()>()
      .callee_handled::<false>()
      .weak::<true>()
      .build_callback(move |_| {
        release.release();
        Ok(())
      })?;
    Ok(Arc::new(Lender {
      home: std::thread::current().id(),
      returned,
      wake,
    }))
  }

  /// The bytes of `buffer`, not copied: it stays referenced until they are
  /// dropped, on any thread
  pub(crate) fn lend(self: &Arc<Self>, buffer: Buffer) -> Bytes {
    Bytes::from_owner(Lent {
      buffer: Some(buffer),
      lender: self.clone(),
    })
  }

  /// Releases the Buffers that came back; on the JS thread they were lent
  /// on, which is where the next ones are lent
  pub(crate) fn take_back(&self) {
    debug_assert_eq!(std::thread::current().id(), self.home);
    self.returned.release();
  }

  fn give_back(self: &Arc<Self>, buffer: Buffer) {
    if std::thread::current().id() == self.home {
      // Where it came from: released here and now
      drop(buffer);
      return;
    }
    self.returned.buffers.lock().unwrap().push(buffer);
    if self.returned.reminding.swap(true, Ordering::AcqRel) {
      return;
    }
    // The JS thread is not woken for it: it takes them back when it lends
    // again, and is asked to come only if it did not for a while
    match tokio::runtime::Handle::try_current() {
      Ok(runtime) => drop(runtime.spawn(self.clone().remind())),
      // Not on a thread of the runtime, so no timer: asked right away. If
      // the environment is closing the call fails, and the Buffers stay
      // where they are (see Returned::drop).
      Err(_) => {
        self.returned.reminding.store(false, Ordering::Release);
        let _ = self.wake.call((), ThreadsafeFunctionCallMode::NonBlocking);
      }
    }
  }

  /// Runs while Buffers wait for the JS thread: asks it to come for them
  /// once it has not, by itself, for RELEASE_AFTER
  async fn remind(self: Arc<Self>) {
    let returned = &self.returned;
    // What `taken` was when the JS thread was last asked
    let mut asked = None;
    loop {
      let taken = returned.taken.load(Ordering::Relaxed);
      tokio::time::sleep(RELEASE_AFTER).await;
      if returned.is_empty() {
        returned.reminding.store(false, Ordering::Release);
        // One that came back since then saw this task still running
        if returned.is_empty() || returned.reminding.swap(true, Ordering::AcqRel) {
          return;
        }
        continue;
      }
      if returned.taken.load(Ordering::Relaxed) != taken || asked == Some(taken) {
        // It came by on its own, or it was asked and has not run yet
        continue;
      }
      let status = self.wake.call((), ThreadsafeFunctionCallMode::NonBlocking);
      if status != Status::Ok {
        // The environment is closing: nobody comes any more
        return;
      }
      asked = Some(taken);
    }
  }
}

struct Lent {
  buffer: Option<Buffer>,
  lender: Arc<Lender>,
}

impl AsRef<[u8]> for Lent {
  fn as_ref(&self) -> &[u8] {
    self.buffer.as_deref().unwrap_or(&[])
  }
}

impl Drop for Lent {
  fn drop(&mut self) {
    if let Some(buffer) = self.buffer.take() {
      self.lender.give_back(buffer);
    }
  }
}

/// A Buffer of JS that tokio's threads write into (a read buffer), on its
/// way back to the JS thread it came from: released there by `release()`,
/// and nowhere else. Dropped anywhere, it is not released at all (the
/// environment is closing).
pub(crate) struct Borrowed(Option<Buffer>);

impl Borrowed {
  pub(crate) fn new(buffer: Buffer) -> Self {
    Borrowed(Some(buffer))
  }

  pub(crate) fn bytes(&mut self) -> &mut [u8] {
    match &mut self.0 {
      Some(buffer) => buffer.as_mut(),
      None => &mut [],
    }
  }

  /// On the JS thread the Buffer came from
  pub(crate) fn release(mut self) {
    drop(self.0.take());
  }
}

impl Drop for Borrowed {
  fn drop(&mut self) {
    if let Some(buffer) = self.0.take() {
      std::mem::forget(buffer);
    }
  }
}

/// A Buffer with a copy of `data`
pub(crate) unsafe fn js_buffer(env: sys::napi_env, data: &[u8]) -> sys::napi_value {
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

/// A Buffer over the memory of `bytes`, which lives until the Buffer is
/// collected. Where the runtime does not take memory it did not allocate
/// (a V8 with the memory sandbox, as in Electron), a copy.
///
/// JS can write to a Buffer, and does (`ws` unmasks a frame where it
/// lies), and nothing makes one read-only: `bytes` must be the last handle
/// to its part of the memory, or the only one that is read from now on.
/// It is for what is lent today, the chunks of a request body and of a raw
/// connection: each is a part of a read buffer that was split off it, and
/// is handed over here without a clone being kept.
pub(crate) unsafe fn js_buffer_of(env: sys::napi_env, bytes: Bytes) -> sys::napi_value {
  unsafe extern "C" fn release(_env: sys::napi_env, _data: *mut c_void, hint: *mut c_void) {
    drop(Box::from_raw(hint.cast::<Bytes>()));
  }
  let (data, len) = (bytes.as_ptr(), bytes.len());
  let hint = Box::into_raw(Box::new(bytes));
  let mut out = ptr::null_mut();
  let status = sys::napi_create_external_buffer(
    env,
    len,
    data.cast_mut().cast(),
    Some(release),
    hint.cast(),
    &mut out,
  );
  if status == sys::Status::napi_ok {
    return out;
  }
  // Not taken: `release` is not called for it
  let bytes = Box::from_raw(hint);
  js_buffer(env, &bytes)
}

/// An array of them, in this order
pub(crate) unsafe fn js_buffers_of(
  env: sys::napi_env,
  all: impl ExactSizeIterator<Item = Bytes>,
) -> sys::napi_value {
  let mut array = ptr::null_mut();
  sys::napi_create_array_with_length(env, all.len(), &mut array);
  for (index, bytes) in all.enumerate() {
    sys::napi_set_element(env, array, index as u32, js_buffer_of(env, bytes));
  }
  array
}
