//! Batched mode: batched.js's binary protocol on the LocalEventLoop.
//!
//! hyper tasks serialize request heads and body chunks (same format and same
//! serializers as the exchange path) into one thread-local outbox and wake
//! the flusher task. The flusher runs later in the same drive, after every
//! connection woken by this turn, and hands the whole outbox to JS in one
//! call. JS answers with one `localApply`, whose wakes land on the local run
//! queue because they happen inside `drive()`.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::poll_fn;
use std::task::{Poll, Waker};

use bytes::{Bytes, BytesMut};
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
type BodyItem = std::result::Result<Bytes, crate::ConnectionReset>;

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
  static OUTBOX: RefCell<Outbox> = RefCell::new(Outbox::default());
  static PENDING: RefCell<HashMap<u64, Pending>> = RefCell::new(HashMap::new());
  /// Streaming responses whose head was delivered and body is still open
  static STREAMS: RefCell<HashMap<u64, mpsc::UnboundedSender<BodyItem>>> = RefCell::new(HashMap::new());
  static NEXT_ID: Cell<u64> = const { Cell::new(1) };
}

/// Writes into the outbox and wakes the flusher (once per batch).
fn with_outbox(f: impl FnOnce(&mut Outbox)) {
  let waker = OUTBOX.with(|o| {
    let mut o = o.borrow_mut();
    f(&mut o);
    o.flusher.take()
  });
  if let Some(waker) = waker {
    waker.wake();
  }
}

/// The task that hands each batch to JS.
pub(super) async fn flusher() {
  loop {
    poll_fn(|cx| {
      OUTBOX.with(|o| {
        let mut o = o.borrow_mut();
        if o.heads.is_empty() && o.bodies.is_empty() {
          o.flusher = Some(cx.waker().clone());
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
    })
    .await;
    flush();
  }
}

fn flush() {
  let (mut heads, mut bodies) = OUTBOX.with(|o| {
    let mut o = o.borrow_mut();
    (std::mem::take(&mut o.heads), std::mem::take(&mut o.bodies))
  });

  // onBatch(headsLen, headsOverflow, bodies)
  call_js(
    |js| js.on_batch,
    |js| unsafe {
      let env = js.env;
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
      vec![js_u32(env, heads_len), heads_overflow, bodies]
    },
  );

  // Hand the allocations back for the next batch. Connection tasks cannot
  // run during the JS call, so the outbox is still empty.
  heads.clear();
  bodies.clear();
  OUTBOX.with(|o| {
    let mut o = o.borrow_mut();
    if o.heads.is_empty() {
      o.heads = heads;
    }
    if o.bodies.is_empty() {
      o.bodies = bodies;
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
  req: Request<Incoming>,
) -> std::result::Result<Response<LocalBody>, crate::ConnectionReset> {
  let id = NEXT_ID.with(|n| {
    let id = n.get();
    n.set(id + 1);
    id
  });
  PENDING.with(|p| p.borrow_mut().insert(id, Pending::default()));
  let _guard = PendingGuard(id);

  let has_body = !HttpBody::is_end_stream(req.body());
  with_outbox(|o| serialize_request_header_into(&mut o.heads, id, has_body, &req));

  let (_parts, mut body) = req.into_parts();
  let mut body_done = !has_body;
  let mut msg = None;
  loop {
    tokio::select! {
      biased;

      m = wait_response(id), if msg.is_none() => match m {
        Some(m) => {
          msg = Some(m);
          if body_done {
            break;
          }
        }
        None => return Ok(status_only(StatusCode::INTERNAL_SERVER_ERROR)),
      },

      frame = body.frame(), if !body_done => match frame {
        Some(Ok(frame)) => {
          if let Some(data) = frame.data_ref() {
            if !data.is_empty() {
              with_outbox(|o| serialize_request_body_into(&mut o.bodies, id, data));
            }
          }
        }
        Some(Err(_)) | None => {
          with_outbox(|o| serialize_request_body_into(&mut o.bodies, id, &[]));
          body_done = true;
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
        rx.recv().await.map(|item| (item.map(Frame::data), rx))
      });
      (head, StreamBody::new(stream).boxed_unsync())
    }
  };
  let mut res = Response::new(body);
  *res.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
  let res_headers = res.headers_mut();
  for (name, value) in headers {
    res_headers.append(name, value);
  }
  Ok(res)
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
  for chunk in body.chunks {
    let _ = tx.send(Ok(chunk));
  }
  if body.end == BodyEnd::Reset {
    let _ = tx.send(Err(crate::ConnectionReset));
  }
}

pub(super) fn clear() {
  OUTBOX.with(|o| *o.borrow_mut() = Outbox::default());
  PENDING.with(|p| p.borrow_mut().clear());
  STREAMS.with(|s| s.borrow_mut().clear());
}
