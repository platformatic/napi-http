//! The responses to pipelined requests, sent together.
//!
//! hyper answers the requests of a pipeline one at a time: it writes a
//! response, flushes it, and only then looks at the next request in its
//! read buffer. Sixteen requests that came in one packet leave in sixteen,
//! each with a system call of its own, which costs more than everything
//! else the server does for them. (hyper's `pipeline_flush` avoids it by
//! copying every body, however large, and by keeping a response back for as
//! long as the requests behind it take.)
//!
//! So on a connection whose client pipelines, small writes are held here
//! instead of going to the socket, and they leave together when:
//!
//! - hyper reads from the socket with no request to answer. It reads when
//!   its read buffer holds no further request, so nothing more is about to
//!   be written. (It also reads while the last request of a pipeline is
//!   with the handler, to notice a client that left: the response to that
//!   one is still to join the others.)
//! - the request after them is not answered right away. The connection's
//!   task looks again once the requests of this turn went through JS, and
//!   what is still held then leaves (see `Pipeline::after_poll`).
//! - a write is too large to be held, or the connection shuts down.
//!
//! A connection that never pipelines writes straight through, as before.

use std::cell::Cell;
use std::io::IoSlice;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{ready, Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::batch::ConnectionPeer;

/// The largest write that is held: larger ones are written as they are,
/// with their buffers, after what was held
const HELD_WRITE_MAX: usize = 16 * 1024;
/// The most bytes held at a time
const HELD_MAX: usize = 64 * 1024;
/// The largest buffer a connection keeps for its next pipeline
const KEPT_MAX: usize = 16 * 1024;

/// The client sent a request before the response to the one before it was
/// written. It stays: a client that pipelines once does it again.
const PIPELINES: u8 = 1;
/// Something was written, and nothing was read since: a request that
/// reaches the handler now was already here
const WRITTEN: u8 = 2;
/// Bytes are held
const HELD: u8 = 4;
/// Bytes were added to the held ones since the task last looked
const ADDED: u8 = 8;
/// The task wants the held bytes written with the next flush
const RELEASE: u8 = 16;
/// A request is with the handler, and nothing of its response was written
const AWAITED: u8 = 32;
/// The request with the handler is HTTP/1.0. hyper answers in the version
/// of the request; node:http always writes `HTTP/1.1`, and so does the
/// first write of the response here.
const HTTP_1_0: u8 = 64;
/// The writer has something to do that it rarely does: what, is in the
/// ConnectionPeer (`rare`)
const RARE: u8 = 128;

/// What a connection's writer, its service and its task know of its
/// pipeline: a byte in the ConnectionPeer every request touches
#[derive(Default)]
pub(super) struct Pipeline(Cell<u8>);

/// What the connection's task does after a poll of the connection
#[derive(Debug, PartialEq)]
pub(super) enum AfterPoll {
  /// Nothing is held
  Nothing,
  /// Bytes are held and more came with this poll: look again in a turn,
  /// when the request behind them had its chance to be answered
  LookAgain,
  /// Bytes are held and nothing came for a turn: poll the connection once
  /// more, its flush writes them
  Release,
}

impl Pipeline {
  fn has(&self, flags: u8) -> bool {
    self.0.get() & flags != 0
  }

  fn set(&self, flags: u8) {
    self.0.set(self.0.get() | flags);
  }

  fn clear(&self, flags: u8) {
    self.0.set(self.0.get() & !flags);
  }

  /// A request reaches the handler
  pub(super) fn request(&self) {
    let flags = self.0.get() & !HTTP_1_0;
    self.0.set(if flags & WRITTEN != 0 {
      flags | AWAITED | PIPELINES
    } else {
      flags | AWAITED
    });
  }

  /// The request that just reached the handler is HTTP/1.0
  pub(super) fn http10(&self) {
    self.set(HTTP_1_0);
  }

  /// Whether the ConnectionPeer has something rare for the writer
  pub(super) fn rare(&self, rare: bool) {
    if rare {
      self.set(RARE);
    } else {
      self.clear(RARE);
    }
  }

  pub(super) fn is_rare(&self) -> bool {
    self.has(RARE)
  }

  /// Something is written
  fn written(&self) {
    self.0.set((self.0.get() | WRITTEN) & !AWAITED);
  }

  /// The connection was polled and is not done
  pub(super) fn after_poll(&self) -> AfterPoll {
    if !self.has(HELD) {
      AfterPoll::Nothing
    } else if self.has(ADDED) {
      self.clear(ADDED);
      AfterPoll::LookAgain
    } else {
      self.set(RELEASE);
      AfterPoll::Release
    }
  }
}

/// A connection's stream, as hyper sees it
pub(super) struct Cork<S> {
  io: S,
  /// What was written and not sent, from `sent` on
  held: Vec<u8>,
  sent: usize,
  peer: Rc<ConnectionPeer>,
}

// SAFETY: a Cork never leaves the thread it was made on. The local loop
// runs on the JS thread alone: its connections, their tasks and what they
// hold (an `Rc` here) are created, polled and dropped there. hyper asks
// for `Send` to hand a connection over after an upgrade, because the
// `Upgraded` it comes in is `Send`; that one is awaited, taken apart and
// dropped by a task of the same thread (batch::HandOver).
unsafe impl<S> Send for Cork<S> {}

impl<S> Cork<S> {
  /// The stream, once hyper gave the connection away. Nothing is held
  /// then: the writer was flushed before (RARE_WANT_FLUSH).
  pub(super) fn into_inner(self) -> S {
    self.io
  }
}

impl<S: AsyncWrite + Unpin> Cork<S> {
  pub(super) fn new(io: S, peer: Rc<ConnectionPeer>) -> Self {
    Cork {
      io,
      held: Vec::new(),
      sent: 0,
      peer,
    }
  }

  /// What a flush does for the ConnectionPeer's `rare` flags: interim
  /// responses join what is held; a service that waits for everything to
  /// be sent (to hand the connection over) hears of it. Returns whether
  /// the flush is over with that.
  #[inline(never)]
  fn poll_rare_flush(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<bool>> {
    use super::batch::{RARE_FLUSHED, RARE_REFUSAL, RARE_RELEASE, RARE_WANT_FLUSH};
    let rare = self.peer.rare();
    if rare & RARE_REFUSAL != 0 {
      if rare & RARE_RELEASE == 0 {
        // Kept until the connection's task has looked
        return Poll::Ready(Ok(true));
      }
      self.unrefuse();
    }
    self.take_interim(cx);
    if self.peer.rare() & (RARE_WANT_FLUSH | RARE_FLUSHED) != RARE_WANT_FLUSH {
      return Poll::Ready(Ok(false));
    }
    // hyper flushes when it has written all it had: what is held leaves
    // too, and then nothing of the responses before is on its way
    ready!(self.poll_release(cx))?;
    ready!(Pin::new(&mut self.io).poll_flush(cx))?;
    self.peer.set_rare(RARE_FLUSHED);
    cx.waker().wake_by_ref();
    Poll::Ready(Ok(true))
  }

  /// Whether a write of `len` bytes is held: on a pipeline, when it is
  /// small and there is room for it
  fn holds(&self, len: usize) -> bool {
    self.peer.pipeline.has(PIPELINES)
      && len <= HELD_WRITE_MAX
      && self.held.len() - self.sent + len <= HELD_MAX
  }

  fn hold(&mut self, bufs: &[IoSlice<'_>]) {
    for buf in bufs {
      self.held.extend_from_slice(buf);
    }
    self.peer.pipeline.set(HELD | ADDED);
  }

  /// Writes what is held
  #[inline(never)]
  fn poll_release(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    while self.sent < self.held.len() {
      let written = ready!(Pin::new(&mut self.io).poll_write(cx, &self.held[self.sent..]))?;
      if written == 0 {
        return Poll::Ready(Err(std::io::ErrorKind::WriteZero.into()));
      }
      self.sent += written;
    }
    self.sent = 0;
    if self.held.capacity() > KEPT_MAX {
      self.held = Vec::new();
    } else {
      self.held.clear();
    }
    self.peer.pipeline.clear(HELD | ADDED | RELEASE);
    Poll::Ready(Ok(()))
  }

  /// What was kept as hyper's answer to a refused request was none: it
  /// joins what is held, and leaves with the next flush
  fn unrefuse(&mut self) {
    use super::batch::{RARE_REFUSAL, RARE_RELEASE};
    let peer = &self.peer;
    let mut refusal = peer.refusal.borrow_mut();
    self.held.extend_from_slice(&refusal);
    refusal.clear();
    peer.clear_rare(RARE_REFUSAL | RARE_RELEASE);
    peer.pipeline.set(HELD | RELEASE);
  }

  /// A write while no request is being answered, on a server that wants
  /// its client errors: hyper's own answer to what it refuses as a
  /// request, if it starts like one. JS is to answer instead, so it is
  /// kept from the client (ConnectionPeer::refusal), after what was held
  /// left. The connection's task looks at it after the poll: the
  /// connection ended with a parse error and it goes to JS without those
  /// bytes; or it did not, they were part of a response after all, and
  /// the next flush writes them. Returns the bytes kept (None: none).
  #[inline(never)]
  fn poll_keep(
    &mut self,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
    unawaited: bool,
  ) -> Poll<std::io::Result<Option<usize>>> {
    use super::batch::{RARE_REFUSAL, RARE_RELEASE};
    let rare = if self.peer.pipeline.has(RARE) {
      self.peer.rare()
    } else {
      0
    };
    if rare & RARE_REFUSAL != 0 {
      if rare & RARE_RELEASE != 0 {
        // A write before the flush that was to release them
        self.unrefuse();
        return Poll::Ready(Ok(None));
      }
    } else {
      let starts = bufs
        .iter()
        .find(|buf| !buf.is_empty())
        .is_some_and(|buf| buf.starts_with(crate::REFUSAL_START));
      if !unawaited || !starts || !self.peer.may_refuse() {
        return Poll::Ready(Ok(None));
      }
      // The responses before it are not hyper's to take back
      self.peer.pipeline.set(RELEASE);
      ready!(self.poll_release(cx))?;
    }
    let mut refusal = self.peer.refusal.borrow_mut();
    let before = refusal.len();
    for buf in bufs {
      refusal.extend_from_slice(buf);
    }
    self.peer.set_rare(RARE_REFUSAL);
    Poll::Ready(Ok(Some(refusal.len() - before)))
  }

  /// Interim responses (102, 103) wait to be written, and hyper flushes:
  /// it has written all it had, so they come next. They join what is held
  /// and leave with this flush; the response behind them is written after.
  #[inline(never)]
  fn take_interim(&mut self, cx: &mut Context<'_>) {
    let peer = &self.peer;
    if peer.rare() & super::batch::RARE_INTERIM == 0 {
      return;
    }
    let mut interim = peer.interim.borrow_mut();
    self.held.extend_from_slice(&interim);
    interim.clear();
    peer.clear_rare(super::batch::RARE_INTERIM);
    peer.pipeline.set(HELD | RELEASE);
    // The response waits for this
    cx.waker().wake_by_ref();
  }

  /// The first write of the response to an HTTP/1.0 request, if this is
  /// it: its status line leaves as `HTTP/1.1`. The bytes go through the
  /// held ones, where they can be changed: all of a small write, the start
  /// of the status line otherwise. Returns how many bytes it took.
  fn hold_http10(&mut self, bufs: &[IoSlice<'_>]) -> Option<usize> {
    const LINE: &[u8] = b"HTTP/1.0 ";
    let first = bufs.iter().find(|buf| !buf.is_empty())?;
    // Not the head yet (hyper's `100 Continue` says 1.1 by itself)
    if !first.starts_with(LINE) {
      return None;
    }
    self.peer.pipeline.clear(HTTP_1_0);
    let version_at = self.held.len() + LINE.len() - 2;
    let len: usize = bufs.iter().map(|buf| buf.len()).sum();
    let taken = if len <= HELD_WRITE_MAX {
      for buf in bufs {
        self.held.extend_from_slice(buf);
      }
      len
    } else {
      self.held.extend_from_slice(LINE);
      LINE.len()
    };
    self.held[version_at] = b'1';
    self.peer.pipeline.set(HELD | ADDED);
    Some(taken)
  }

  /// A write on a connection that pipelines, or the first one of a
  /// response to an HTTP/1.0 request
  #[inline(never)]
  fn poll_write_held(
    &mut self,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
    unawaited: bool,
  ) -> Poll<std::io::Result<usize>> {
    if self.peer.pipeline.has(RARE) && self.peer.rare() & super::batch::RARE_SWALLOW != 0 {
      // The response that makes hyper hand the connection over
      return Poll::Ready(Ok(bufs.iter().map(|buf| buf.len()).sum()));
    }
    if unawaited || self.peer.pipeline.has(RARE) {
      if let Some(kept) = ready!(self.poll_keep(cx, bufs, unawaited))? {
        return Poll::Ready(Ok(kept));
      }
    }
    if self.peer.pipeline.has(HTTP_1_0) {
      if let Some(taken) = self.hold_http10(bufs) {
        if !self.peer.pipeline.has(PIPELINES) {
          // Nothing waits for the responses behind this one: it leaves
          // now, or with hyper's flush if the socket is full
          self.peer.pipeline.set(RELEASE);
          if let Poll::Ready(Err(error)) = self.poll_release(cx) {
            return Poll::Ready(Err(error));
          }
        }
        return Poll::Ready(Ok(taken));
      }
    }
    let len = bufs.iter().map(|buf| buf.len()).sum();
    if self.holds(len) {
      self.hold(bufs);
      return Poll::Ready(Ok(len));
    }
    // After what was written before it
    ready!(self.poll_release(cx))?;
    if self.holds(len) {
      self.hold(bufs);
      return Poll::Ready(Ok(len));
    }
    Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
  }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for Cork<S> {
  #[inline]
  fn poll_read(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
    if this.peer.pipeline.0.get() & (HELD | AWAITED) == HELD {
      // hyper has no request left to answer: nothing joins what is held
      ready!(this.poll_release(cx))?;
    }
    let before = buf.filled().len();
    let read = Pin::new(&mut this.io).poll_read(cx, buf);
    if buf.filled().len() > before {
      this.peer.pipeline.clear(WRITTEN);
    }
    read
  }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Cork<S> {
  #[inline]
  fn poll_write(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<std::io::Result<usize>> {
    let this = self.get_mut();
    let pipeline = &this.peer.pipeline;
    let unawaited = !pipeline.has(AWAITED) && this.peer.may_refuse();
    pipeline.written();
    if !pipeline.has(PIPELINES | HELD | HTTP_1_0 | RARE) && !unawaited {
      return Pin::new(&mut this.io).poll_write(cx, buf);
    }
    this.poll_write_held(cx, &[IoSlice::new(buf)], unawaited)
  }

  #[inline]
  fn poll_write_vectored(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
  ) -> Poll<std::io::Result<usize>> {
    let this = self.get_mut();
    let pipeline = &this.peer.pipeline;
    let unawaited = !pipeline.has(AWAITED) && this.peer.may_refuse();
    pipeline.written();
    if !pipeline.has(PIPELINES | HELD | HTTP_1_0 | RARE) && !unawaited {
      return Pin::new(&mut this.io).poll_write_vectored(cx, bufs);
    }
    this.poll_write_held(cx, bufs, unawaited)
  }

  fn is_write_vectored(&self) -> bool {
    self.io.is_write_vectored()
  }

  /// hyper flushes after every response: what is held stays, unless the
  /// connection's task asked for it
  #[inline]
  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
    if this.peer.pipeline.has(HELD | RARE) {
      if this.peer.pipeline.has(RARE) && ready!(this.poll_rare_flush(cx))? {
        return Poll::Ready(Ok(()));
      }
      let pipeline = &this.peer.pipeline;
      if pipeline.has(HELD) {
        if !pipeline.has(RELEASE) {
          return Poll::Ready(Ok(()));
        }
        ready!(this.poll_release(cx))?;
      }
    }
    Pin::new(&mut this.io).poll_flush(cx)
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
    // hyper shuts the connection down before it reports the error it
    // answered: with a refusal kept, that is for the connection's task
    if this.peer.keeps_refusal() {
      return Poll::Ready(Ok(()));
    }
    if this.peer.pipeline.has(HELD) {
      ready!(this.poll_release(cx))?;
    }
    Pin::new(&mut this.io).poll_shutdown(cx)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures::task::noop_waker;

  /// A stream that records what it is asked to write
  #[derive(Default)]
  struct Recorder {
    /// Each write: its buffers, one after the other
    writes: Vec<Vec<u8>>,
    /// How many buffers each write had
    buffers: Vec<usize>,
    /// The most bytes a write takes (0: all of them)
    takes: usize,
    /// Writes are refused: the socket is full
    full: bool,
    /// The bytes it takes before it is full (0: no limit)
    room: usize,
    /// What a read brings (nothing: no bytes are waiting)
    incoming: Vec<u8>,
    reads: usize,
    shutdowns: usize,
  }

  impl Recorder {
    fn answer(&mut self, bufs: &[&[u8]]) -> Poll<std::io::Result<usize>> {
      if self.full {
        return Poll::Pending;
      }
      let all = bufs.concat();
      let mut taken = if self.takes == 0 {
        all.len()
      } else {
        all.len().min(self.takes)
      };
      if self.room > 0 {
        taken = taken.min(self.room);
        self.room -= taken;
        self.full = self.room == 0;
      }
      self.writes.push(all[..taken].to_vec());
      self.buffers.push(bufs.len());
      Poll::Ready(Ok(taken))
    }
  }

  impl AsyncRead for Recorder {
    fn poll_read(
      mut self: Pin<&mut Self>,
      _cx: &mut Context<'_>,
      buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
      self.reads += 1;
      if self.incoming.is_empty() {
        return Poll::Pending;
      }
      let incoming = std::mem::take(&mut self.incoming);
      buf.put_slice(&incoming);
      Poll::Ready(Ok(()))
    }
  }

  impl AsyncWrite for Recorder {
    fn poll_write(
      mut self: Pin<&mut Self>,
      _cx: &mut Context<'_>,
      buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
      self.answer(&[buf])
    }

    fn poll_write_vectored(
      mut self: Pin<&mut Self>,
      _cx: &mut Context<'_>,
      bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
      let bufs: Vec<&[u8]> = bufs.iter().map(|buf| &**buf).collect();
      self.answer(&bufs)
    }

    fn is_write_vectored(&self) -> bool {
      true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
      Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
      self.shutdowns += 1;
      Poll::Ready(Ok(()))
    }
  }

  fn cork() -> Cork<Recorder> {
    Cork::new(Recorder::default(), ConnectionPeer::new(None))
  }

  fn poll<T>(f: impl FnOnce(&mut Context<'_>) -> Poll<std::io::Result<T>>) -> Poll<T> {
    let waker = noop_waker();
    match f(&mut Context::from_waker(&waker)) {
      Poll::Ready(result) => Poll::Ready(result.expect("no error")),
      Poll::Pending => Poll::Pending,
    }
  }

  fn write(cork: &mut Cork<Recorder>, bufs: &[&[u8]]) -> Poll<usize> {
    let slices: Vec<IoSlice<'_>> = bufs.iter().map(|buf| IoSlice::new(buf)).collect();
    poll(|cx| Pin::new(cork).poll_write_vectored(cx, &slices))
  }

  fn flush(cork: &mut Cork<Recorder>) -> Poll<()> {
    poll(|cx| Pin::new(cork).poll_flush(cx))
  }

  /// A read by hyper: the bytes it got
  fn read(cork: &mut Cork<Recorder>) -> Poll<Vec<u8>> {
    let mut bytes = [0u8; 256];
    let mut buf = ReadBuf::new(&mut bytes);
    match poll(|cx| Pin::new(cork).poll_read(cx, &mut buf)) {
      Poll::Ready(()) => Poll::Ready(buf.filled().to_vec()),
      Poll::Pending => Poll::Pending,
    }
  }

  /// What hyper does with a response: it writes it and flushes
  fn respond(cork: &mut Cork<Recorder>, response: &[u8]) {
    assert_eq!(write(cork, &[response]), Poll::Ready(response.len()));
    assert_eq!(flush(cork), Poll::Ready(()));
  }

  /// A request arrives from the socket and reaches the handler
  fn request_from_the_socket(cork: &mut Cork<Recorder>) {
    cork.io.incoming = b"GET / HTTP/1.1\r\n\r\n".to_vec();
    assert!(read(cork).is_ready());
    cork.peer.pipeline.request();
  }

  /// A request hyper already had reaches the handler
  fn request_from_the_buffer(cork: &mut Cork<Recorder>) {
    cork.peer.pipeline.request();
  }

  /// A connection whose client pipelined: the first response went out,
  /// the second request is with the handler
  fn pipelining() -> Cork<Recorder> {
    let mut cork = cork();
    request_from_the_socket(&mut cork);
    respond(&mut cork, b"first");
    request_from_the_buffer(&mut cork);
    assert_eq!(cork.io.writes, [b"first".to_vec()]);
    cork.io.writes.clear();
    cork.io.buffers.clear();
    cork
  }

  #[test]
  fn one_request_at_a_time_is_written_straight_through() {
    let mut cork = cork();
    for response in [&b"one"[..], b"two", b"three"] {
      request_from_the_socket(&mut cork);
      assert_eq!(
        write(&mut cork, &[b"head ", response]),
        Poll::Ready(5 + response.len())
      );
      assert_eq!(flush(&mut cork), Poll::Ready(()));
      assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::Nothing);
      // hyper waits for the next request
      assert_eq!(read(&mut cork), Poll::Pending);
    }
    assert_eq!(
      cork.io.writes,
      [
        b"head one".to_vec(),
        b"head two".to_vec(),
        b"head three".to_vec()
      ]
    );
    // With the buffers they came in
    assert_eq!(cork.io.buffers, [2, 2, 2]);
    assert!(cork.held.is_empty());
  }

  #[test]
  fn the_responses_of_a_pipeline_leave_together_when_hyper_reads() {
    let mut cork = pipelining();
    for response in [&b"second "[..], b"third ", b"fourth"] {
      respond(&mut cork, response);
      assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::LookAgain);
      request_from_the_buffer(&mut cork);
    }
    assert!(cork.io.writes.is_empty());
    respond(&mut cork, b" last");
    // No request is left in hyper's buffer: it reads
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes, [b"second third fourth last".to_vec()]);
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::Nothing);

    // The next pipeline of the connection, from its first response on
    request_from_the_socket(&mut cork);
    respond(&mut cork, b"a");
    request_from_the_buffer(&mut cork);
    respond(&mut cork, b"b");
    assert_eq!(cork.io.writes.len(), 1);
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes[1], b"ab");
  }

  #[test]
  fn a_read_while_a_request_is_with_the_handler_releases_nothing() {
    let mut cork = pipelining();
    respond(&mut cork, b"second ");
    // The last request of the pipeline: hyper's buffer is empty, and it
    // reads to notice a client that left
    request_from_the_buffer(&mut cork);
    assert_eq!(read(&mut cork), Poll::Pending);
    assert!(cork.io.writes.is_empty());
    respond(&mut cork, b"third");
    assert!(cork.io.writes.is_empty());
    // Now it reads for the next request
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes, [b"second third".to_vec()]);

    // Once a part of a response is written, a read releases it: the rest
    // may take a while
    request_from_the_socket(&mut cork);
    assert_eq!(write(&mut cork, &[b"a piece"]), Poll::Ready(7));
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes.len(), 1);
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes[1], b"a piece");
  }

  #[test]
  fn what_is_held_leaves_when_nothing_joins_it_for_a_turn() {
    let mut cork = pipelining();
    respond(&mut cork, b"second");
    request_from_the_buffer(&mut cork);
    // The poll that wrote it: the request behind it may be answered next
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::LookAgain);
    assert!(cork.io.writes.is_empty());
    // It was not: the task polls the connection again, which flushes
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::Release);
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes, [b"second".to_vec()]);
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::Nothing);

    // The slow response joins nothing, and is held for the next turn only
    respond(&mut cork, b"slow");
    request_from_the_buffer(&mut cork);
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::LookAgain);
    respond(&mut cork, b" quick");
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::LookAgain);
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::Release);
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes[1], b"slow quick");
  }

  #[test]
  fn a_large_write_goes_out_as_it_is_after_what_was_held() {
    let mut cork = pipelining();
    respond(&mut cork, b"small");
    request_from_the_buffer(&mut cork);
    let body = vec![7u8; HELD_WRITE_MAX];
    assert_eq!(
      write(&mut cork, &[b"head", &body]),
      Poll::Ready(4 + body.len())
    );
    assert_eq!(cork.io.writes.len(), 2);
    assert_eq!(cork.io.writes[0], b"small");
    assert_eq!(cork.io.writes[1], [&b"head"[..], &body].concat());
    // The large one with its two buffers: it was not copied
    assert_eq!(cork.io.buffers, [1, 2]);
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::Nothing);

    // The most that is held in one write
    request_from_the_buffer(&mut cork);
    let body = vec![8u8; HELD_WRITE_MAX - 4];
    assert_eq!(
      write(&mut cork, &[b"head", &body]),
      Poll::Ready(HELD_WRITE_MAX)
    );
    assert_eq!(cork.io.writes.len(), 2);
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::LookAgain);
  }

  #[test]
  fn no_more_is_held_than_fits() {
    let mut cork = pipelining();
    let response = vec![1u8; HELD_WRITE_MAX];
    let fit = HELD_MAX / HELD_WRITE_MAX;
    for _ in 0..fit {
      respond(&mut cork, &response);
      request_from_the_buffer(&mut cork);
    }
    assert!(cork.io.writes.is_empty());
    // One more: what was held leaves, and it takes its place
    respond(&mut cork, b"one more");
    assert_eq!(cork.io.writes.len(), 1);
    assert_eq!(cork.io.writes[0].len(), HELD_MAX);
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes[1], b"one more");
    // A connection does not keep a large buffer for its next pipeline
    assert!(cork.held.capacity() <= KEPT_MAX);
  }

  #[test]
  fn a_full_socket_keeps_what_is_held_until_it_takes_it() {
    let mut cork = pipelining();
    respond(&mut cork, b"second ");
    request_from_the_buffer(&mut cork);
    respond(&mut cork, b"third");
    cork.io.full = true;
    let reads = cork.io.reads;
    // hyper wants to read: not before the responses left
    cork.io.incoming = b"GET /next HTTP/1.1\r\n\r\n".to_vec();
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.reads, reads);
    // It takes a part, then the rest
    cork.io.full = false;
    cork.io.takes = 9;
    assert!(read(&mut cork).is_ready());
    assert_eq!(cork.io.writes, [b"second th".to_vec(), b"ird".to_vec()]);
    assert_eq!(cork.io.reads, reads + 1);
  }

  #[test]
  fn what_is_written_after_a_part_left_follows_the_rest() {
    let mut cork = pipelining();
    respond(&mut cork, b"second third ");
    // The socket takes 5 bytes and is full
    cork.io.room = 5;
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes, [b"secon".to_vec()]);
    // Meanwhile the next response is written
    respond(&mut cork, b"fourth");
    assert_eq!(cork.io.writes.len(), 1);
    cork.io.full = false;
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes[1], b"d third fourth");

    // And a large one waits for what is held, which is not written twice
    request_from_the_buffer(&mut cork);
    respond(&mut cork, b"fifth ");
    cork.io.room = 2;
    let large = vec![9u8; HELD_WRITE_MAX + 1];
    assert_eq!(write(&mut cork, &[&large]), Poll::Pending);
    cork.io.full = false;
    assert_eq!(write(&mut cork, &[&large]), Poll::Ready(large.len()));
    assert_eq!(cork.io.writes[2], b"fi");
    assert_eq!(cork.io.writes[3], b"fth ");
    assert_eq!(cork.io.writes[4], large);
    assert_eq!(cork.io.writes.len(), 5);
  }

  #[test]
  fn a_large_write_waits_for_a_full_socket_with_nothing_lost() {
    let mut cork = pipelining();
    respond(&mut cork, b"held");
    request_from_the_buffer(&mut cork);
    cork.io.full = true;
    let large = vec![5u8; HELD_WRITE_MAX * 2];
    assert_eq!(write(&mut cork, &[&large]), Poll::Pending);
    assert!(cork.io.writes.is_empty());
    cork.io.full = false;
    cork.io.takes = 1000;
    // hyper writes it again: what was held first, then as much as fits
    assert_eq!(write(&mut cork, &[&large]), Poll::Ready(1000));
    assert_eq!(cork.io.writes[0], b"held");
    assert_eq!(cork.io.writes[1], &large[..1000]);
  }

  #[test]
  fn shutdown_writes_what_is_held_first() {
    let mut cork = pipelining();
    respond(&mut cork, b"the last response");
    assert!(cork.io.writes.is_empty());
    cork.io.full = true;
    assert_eq!(
      poll(|cx| Pin::new(&mut cork).poll_shutdown(cx)),
      Poll::Pending
    );
    assert_eq!(cork.io.shutdowns, 0);
    cork.io.full = false;
    assert_eq!(
      poll(|cx| Pin::new(&mut cork).poll_shutdown(cx)),
      Poll::Ready(())
    );
    assert_eq!(cork.io.writes, [b"the last response".to_vec()]);
    assert_eq!(cork.io.shutdowns, 1);
  }

  #[test]
  fn a_request_sent_while_a_response_is_written_is_a_pipeline() {
    let mut cork = cork();
    request_from_the_socket(&mut cork);
    // A response in two pieces, and the next request between them
    assert_eq!(write(&mut cork, &[b"piece"]), Poll::Ready(5));
    cork.io.incoming = b"GET /next HTTP/1.1\r\n\r\n".to_vec();
    assert!(read(&mut cork).is_ready());
    assert_eq!(write(&mut cork, &[b" end"]), Poll::Ready(4));
    request_from_the_buffer(&mut cork);
    assert_eq!(cork.io.writes.len(), 2);
    // From here on its responses are held
    respond(&mut cork, b"next");
    assert_eq!(cork.io.writes.len(), 2);
    assert_eq!(read(&mut cork), Poll::Pending);
    assert_eq!(cork.io.writes[2], b"next");
  }

  /// An HTTP/1.0 request reaches the handler
  fn http10_request(cork: &mut Cork<Recorder>) {
    request_from_the_socket(cork);
    cork.peer.pipeline.http10();
  }

  #[test]
  fn the_answer_to_an_http10_request_says_http11() {
    let mut cork = cork();
    http10_request(&mut cork);
    respond(&mut cork, b"HTTP/1.0 200 OK\r\ncontent-length: 2\r\n\r\nok");
    assert_eq!(
      cork.io.writes,
      vec![b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok".to_vec()]
    );
    assert_eq!(cork.peer.pipeline.after_poll(), AfterPoll::Nothing);

    // The next request is HTTP/1.1: its answer is written as it is
    request_from_the_socket(&mut cork);
    respond(&mut cork, b"HTTP/1.1 204 No Content\r\n\r\n");
    assert_eq!(cork.io.writes.len(), 2);
    assert_eq!(
      cork.io.writes[1],
      b"HTTP/1.1 204 No Content\r\n\r\n".to_vec()
    );
  }

  #[test]
  fn an_http10_answer_in_several_buffers_or_writes_is_changed_once() {
    let mut cork = cork();
    http10_request(&mut cork);
    // hyper's head and a body chunk, then another chunk that looks like a
    // status line
    assert_eq!(
      write(&mut cork, &[b"HTTP/1.0 200 OK\r\n\r\n", b"HTTP/1.0 "]),
      Poll::Ready(28)
    );
    assert_eq!(write(&mut cork, &[b"HTTP/1.0 again"]), Poll::Ready(14));
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(
      cork.io.writes.concat(),
      b"HTTP/1.1 200 OK\r\n\r\nHTTP/1.0 HTTP/1.0 again".to_vec()
    );
  }

  #[test]
  fn a_large_http10_answer_keeps_its_buffers() {
    let mut cork = cork();
    http10_request(&mut cork);
    let head = b"HTTP/1.0 200 OK\r\n\r\n";
    let body = vec![b'x'; HELD_WRITE_MAX + 1];
    // The start of the status line is taken, changed; hyper writes the rest
    assert_eq!(write(&mut cork, &[head, &body]), Poll::Ready(9));
    assert_eq!(
      write(&mut cork, &[&head[9..], &body]),
      Poll::Ready(head.len() - 9 + body.len())
    );
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    let mut expected = b"HTTP/1.1 200 OK\r\n\r\n".to_vec();
    expected.extend_from_slice(&body);
    assert_eq!(cork.io.writes.concat(), expected);
  }

  #[test]
  fn an_http10_answer_waits_for_a_full_socket() {
    let mut cork = cork();
    http10_request(&mut cork);
    cork.io.full = true;
    // Taken all the same: it is held, and leaves with the flush
    assert_eq!(
      write(&mut cork, &[b"HTTP/1.0 200 OK\r\n\r\n"]),
      Poll::Ready(19)
    );
    assert_eq!(flush(&mut cork), Poll::Pending);
    cork.io.full = false;
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes, vec![b"HTTP/1.1 200 OK\r\n\r\n".to_vec()]);
  }

  /// JS asked for an interim response ahead of the response it owes
  fn interim(cork: &mut Cork<Recorder>, bytes: &[u8]) {
    cork.peer.interim.borrow_mut().extend_from_slice(bytes);
    cork.peer.set_rare(crate::local_loop::batch::RARE_INTERIM);
  }

  fn interim_waits(cork: &Cork<Recorder>) -> bool {
    cork.peer.rare() & crate::local_loop::batch::RARE_INTERIM != 0
  }

  #[test]
  fn interim_responses_leave_with_hypers_flush() {
    let mut cork = cork();
    request_from_the_socket(&mut cork);
    interim(&mut cork, b"HTTP/1.1 103 Early Hints\r\n\r\n");
    assert!(interim_waits(&cork));
    assert!(cork.io.writes.is_empty());
    // hyper flushes each time it is polled: it has nothing of its own
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert!(!interim_waits(&cork));
    assert_eq!(
      cork.io.writes,
      vec![b"HTTP/1.1 103 Early Hints\r\n\r\n".to_vec()]
    );
    // The response follows as it would have
    respond(&mut cork, b"HTTP/1.1 200 OK\r\n\r\n");
    assert_eq!(
      cork.io.writes.concat(),
      b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\n\r\n".to_vec()
    );
    assert!(!cork.peer.pipeline.is_rare());
  }

  #[test]
  fn interim_responses_leave_after_the_held_responses_of_a_pipeline() {
    let mut cork = pipelining();
    // The response to the request before is held for this one's
    respond(&mut cork, b"second");
    request_from_the_buffer(&mut cork);
    let sent = cork.io.writes.len();
    interim(&mut cork, b"HTTP/1.1 102 Processing\r\n\r\n");
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(
      cork.io.writes[sent..].concat(),
      b"secondHTTP/1.1 102 Processing\r\n\r\n".to_vec()
    );
    assert!(!interim_waits(&cork));
  }

  use crate::local_loop::batch::{RARE_FLUSHED, RARE_RELEASE, RARE_SWALLOW, RARE_WANT_FLUSH};

  const REFUSAL: &[u8] = b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n";

  /// A connection of a server that wants its client errors
  fn refusing() -> Cork<Recorder> {
    Cork::new(Recorder::default(), ConnectionPeer::refusing())
  }

  fn shutdown(cork: &mut Cork<Recorder>) -> Poll<()> {
    poll(|cx| Pin::new(cork).poll_shutdown(cx))
  }

  #[test]
  fn hypers_answer_to_what_it_refuses_is_kept_from_the_client() {
    let mut cork = refusing();
    // Bytes that are no request arrive: no request reaches the handler,
    // and hyper answers by itself, flushes and shuts down
    cork.io.incoming = b"garbage\r\n\r\n".to_vec();
    assert!(read(&mut cork).is_ready());
    assert_eq!(write(&mut cork, &[REFUSAL]), Poll::Ready(REFUSAL.len()));
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(shutdown(&mut cork), Poll::Ready(()));
    assert!(cork.io.writes.is_empty());
    assert_eq!(cork.io.shutdowns, 0);
    // The connection's task finds it, with the connection for JS
    assert!(cork.peer.keeps_refusal());
    assert_eq!(*cork.peer.refusal.borrow(), REFUSAL);
  }

  #[test]
  fn what_was_kept_and_was_no_refusal_leaves_with_the_next_flush() {
    let mut cork = refusing();
    assert_eq!(write(&mut cork, &[REFUSAL]), Poll::Ready(REFUSAL.len()));
    // More of it joins it
    assert_eq!(write(&mut cork, &[b"body"]), Poll::Ready(4));
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert!(cork.io.writes.is_empty());
    // The connection goes on: its task says so and polls it again
    cork.peer.set_rare(RARE_RELEASE);
    cork.io.full = true;
    assert_eq!(flush(&mut cork), Poll::Pending);
    cork.io.full = false;
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes.concat(), [REFUSAL, b"body"].concat());
    assert!(!cork.peer.keeps_refusal());
    assert!(cork.peer.refusal.borrow().is_empty());
    assert!(!cork.peer.pipeline.is_rare());
    // And is as it was
    request_from_the_socket(&mut cork);
    respond(&mut cork, b"HTTP/1.1 200 OK\r\n\r\n");
    assert_eq!(shutdown(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.shutdowns, 1);
  }

  #[test]
  fn a_response_is_never_taken_for_a_refusal() {
    // The handler's answer, whatever its status
    let mut cork = refusing();
    request_from_the_socket(&mut cork);
    respond(&mut cork, REFUSAL);
    assert_eq!(cork.io.writes, vec![REFUSAL.to_vec()]);
    assert!(!cork.peer.keeps_refusal());
    // What hyper writes without a request, and is no answer of its own
    let mut cork = refusing();
    respond(&mut cork, b"HTTP/1.1 100 Continue\r\n\r\n");
    assert_eq!(
      cork.io.writes,
      vec![b"HTTP/1.1 100 Continue\r\n\r\n".to_vec()]
    );
    // A server that did not ask for its client errors
    let mut cork = super::tests::cork();
    respond(&mut cork, REFUSAL);
    assert_eq!(cork.io.writes, vec![REFUSAL.to_vec()]);
  }

  #[test]
  fn the_responses_of_a_pipeline_leave_before_a_refusal_is_kept() {
    let mut cork = Cork::new(Recorder::default(), ConnectionPeer::refusing());
    request_from_the_socket(&mut cork);
    respond(&mut cork, b"first");
    request_from_the_buffer(&mut cork);
    // Held for the response after it, which is hyper's refusal of what
    // came behind the second request
    respond(&mut cork, b"second");
    assert_eq!(cork.io.writes, vec![b"first".to_vec()]);
    cork.io.full = true;
    assert_eq!(write(&mut cork, &[REFUSAL]), Poll::Pending);
    cork.io.full = false;
    assert_eq!(write(&mut cork, &[REFUSAL]), Poll::Ready(REFUSAL.len()));
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes.concat(), b"firstsecond".to_vec());
    assert_eq!(*cork.peer.refusal.borrow(), REFUSAL);
  }

  #[test]
  fn a_service_that_waits_for_the_flush_hears_of_it_once_what_is_held_left() {
    let mut cork = pipelining();
    // The response to the request before is held for this one's, which is
    // an upgrade: its service wants the connection, with nothing on its way
    respond(&mut cork, b"second");
    request_from_the_buffer(&mut cork);
    let sent = cork.io.writes.len();
    cork.peer.set_rare(RARE_WANT_FLUSH);
    cork.io.full = true;
    assert_eq!(flush(&mut cork), Poll::Pending);
    assert_eq!(cork.peer.rare() & RARE_FLUSHED, 0);
    cork.io.full = false;
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes[sent..].concat(), b"second".to_vec());
    assert_ne!(cork.peer.rare() & RARE_FLUSHED, 0);
    // Told once: later flushes are plain ones
    assert_eq!(flush(&mut cork), Poll::Ready(()));
    assert_eq!(cork.io.writes[sent..].concat(), b"second".to_vec());
  }

  #[test]
  fn the_response_that_hands_a_connection_over_is_not_sent() {
    for mut cork in [cork(), pipelining()] {
      request_from_the_buffer(&mut cork);
      let sent = cork.io.writes.len();
      cork.peer.set_rare(RARE_SWALLOW);
      assert_eq!(
        write(
          &mut cork,
          &[b"HTTP/1.1 101 Switching Protocols\r\n", b"\r\n"]
        ),
        Poll::Ready(36)
      );
      assert_eq!(flush(&mut cork), Poll::Ready(()));
      assert_eq!(cork.io.writes.len(), sent);
      // The stream is as it was for who takes it
      assert!(cork.held.is_empty());
      let _ = cork.into_inner();
    }
  }

  #[test]
  fn interim_responses_wait_for_a_full_socket_and_stay_ahead_of_the_response() {
    let mut cork = cork();
    request_from_the_socket(&mut cork);
    interim(&mut cork, b"HTTP/1.1 103 Early Hints\r\n\r\n");
    cork.io.full = true;
    assert_eq!(flush(&mut cork), Poll::Pending);
    // They are with what the writer holds: a response written now goes
    // behind them
    assert!(!interim_waits(&cork));
    assert_eq!(
      write(&mut cork, &[b"HTTP/1.1 200 OK\r\n\r\n"]),
      Poll::Pending
    );
    cork.io.full = false;
    respond(&mut cork, b"HTTP/1.1 200 OK\r\n\r\n");
    assert_eq!(
      cork.io.writes.concat(),
      b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\n\r\n".to_vec()
    );
  }

  #[test]
  fn an_interim_response_before_an_http10_answer_is_left_alone() {
    let mut cork = cork();
    http10_request(&mut cork);
    respond(&mut cork, b"HTTP/1.1 100 Continue\r\n\r\n");
    respond(&mut cork, b"HTTP/1.0 200 OK\r\n\r\n");
    assert_eq!(
      cork.io.writes.concat(),
      b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n\r\n".to_vec()
    );
  }
}
