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
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

use bytes::Bytes;
use napi::bindgen_prelude::*;
use napi::sys;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};

/// Buffers that are no longer in use, until their JS thread releases them
struct Returned(Mutex<Vec<Buffer>>);

impl Returned {
  /// JS thread only
  fn release(&self) {
    let buffers = std::mem::take(&mut *self.0.lock().unwrap());
    drop(buffers);
  }
}

impl Drop for Returned {
  fn drop(&mut self) {
    // Their thread did not come for them: its environment is going away
    // (or is gone), and this may be another thread. Not released at all,
    // which is the only safe thing left to do.
    for buffer in self.0.get_mut().unwrap().drain(..) {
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
    let returned = Arc::new(Returned(Mutex::new(Vec::new())));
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

  fn give_back(&self, buffer: Buffer) {
    if std::thread::current().id() == self.home {
      // Where it came from: released here and now
      drop(buffer);
      return;
    }
    let first = {
      let mut returned = self.returned.0.lock().unwrap();
      returned.push(buffer);
      returned.len() == 1
    };
    // One call for all that is returned until the JS thread runs it. If
    // the environment is closing the call fails, and the Buffers stay
    // where they are (see Returned::drop).
    if first {
      let _ = self.wake.call((), ThreadsafeFunctionCallMode::NonBlocking);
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
