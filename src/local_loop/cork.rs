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
    let flags = self.0.get();
    self.0.set(if flags & WRITTEN != 0 {
      flags | AWAITED | PIPELINES
    } else {
      flags | AWAITED
    });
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

impl<S: AsyncWrite + Unpin> Cork<S> {
  pub(super) fn new(io: S, peer: Rc<ConnectionPeer>) -> Self {
    Cork {
      io,
      held: Vec::new(),
      sent: 0,
      peer,
    }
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

  /// A write on a connection that pipelines
  #[inline(never)]
  fn poll_write_held(
    &mut self,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
  ) -> Poll<std::io::Result<usize>> {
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
    pipeline.written();
    if !pipeline.has(PIPELINES | HELD) {
      return Pin::new(&mut this.io).poll_write(cx, buf);
    }
    this.poll_write_held(cx, &[IoSlice::new(buf)])
  }

  #[inline]
  fn poll_write_vectored(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
  ) -> Poll<std::io::Result<usize>> {
    let this = self.get_mut();
    let pipeline = &this.peer.pipeline;
    pipeline.written();
    if !pipeline.has(PIPELINES | HELD) {
      return Pin::new(&mut this.io).poll_write_vectored(cx, bufs);
    }
    this.poll_write_held(cx, bufs)
  }

  fn is_write_vectored(&self) -> bool {
    self.io.is_write_vectored()
  }

  /// hyper flushes after every response: what is held stays, unless the
  /// connection's task asked for it
  #[inline]
  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
    let pipeline = &this.peer.pipeline;
    if pipeline.has(HELD) {
      if !pipeline.has(RELEASE) {
        return Poll::Ready(Ok(()));
      }
      ready!(this.poll_release(cx))?;
    }
    Pin::new(&mut this.io).poll_flush(cx)
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    let this = self.get_mut();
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
}
