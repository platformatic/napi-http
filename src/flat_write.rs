//! Small vectored writes as one write.
//!
//! hyper hands a response to its connection as several buffers (the head,
//! the body, the framing of a chunk), which a socket writes with writev().
//! For a small response that costs more in the kernel than the response
//! itself: about half a microsecond over send(), on a request that takes
//! nine. So the buffers of a small write are copied one after the other
//! and written at once. Large ones go out as they are: copying them would
//! cost more than writev() does.

use std::cell::RefCell;
use std::io::IoSlice;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The most bytes that are copied to be written at once
pub(crate) const FLAT_MAX: usize = 4096;

thread_local! {
  /// Where they are copied: writes do not overlap on a thread
  static FLAT: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(FLAT_MAX));
}

pub(crate) struct FlatWrite<S>(pub(crate) S);

impl<S: AsyncRead + Unpin> AsyncRead for FlatWrite<S> {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<std::io::Result<()>> {
    Pin::new(&mut self.0).poll_read(cx, buf)
  }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for FlatWrite<S> {
  fn poll_write(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<std::io::Result<usize>> {
    Pin::new(&mut self.0).poll_write(cx, buf)
  }

  fn poll_write_vectored(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
  ) -> Poll<std::io::Result<usize>> {
    let mut len = 0;
    let mut filled = 0;
    let mut last = 0;
    for (at, buf) in bufs.iter().enumerate() {
      if !buf.is_empty() {
        len += buf.len();
        filled += 1;
        last = at;
      }
    }
    // One buffer: a write of it, which a socket does with send()
    if filled <= 1 {
      let buf: &[u8] = if filled == 1 { &bufs[last] } else { &[] };
      return Pin::new(&mut self.0).poll_write(cx, buf);
    }
    if len > FLAT_MAX {
      return Pin::new(&mut self.0).poll_write_vectored(cx, bufs);
    }
    // What is not written stays in hyper's buffers: it comes back with
    // the rest, and nothing is kept here
    FLAT.with_borrow_mut(|flat| {
      flat.clear();
      for buf in bufs {
        flat.extend_from_slice(buf);
      }
      Pin::new(&mut self.0).poll_write(cx, flat)
    })
  }

  /// hyper queues its buffers for a writer that takes several, and copies
  /// them all, however large, for one that does not
  fn is_write_vectored(&self) -> bool {
    true
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    Pin::new(&mut self.0).poll_flush(cx)
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    Pin::new(&mut self.0).poll_shutdown(cx)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures::task::noop_waker;

  /// What a writer was asked to write, and what it answers
  #[derive(Default)]
  struct Recorder {
    /// Each write, and each buffer of a vectored one
    writes: Vec<Vec<Vec<u8>>>,
    vectored: Vec<bool>,
    /// The most bytes a write takes (0: all of them)
    takes: usize,
    pending: bool,
  }

  impl Recorder {
    fn answer(&mut self, bufs: Vec<Vec<u8>>, vectored: bool) -> Poll<std::io::Result<usize>> {
      if self.pending {
        return Poll::Pending;
      }
      let len: usize = bufs.iter().map(Vec::len).sum();
      self.writes.push(bufs);
      self.vectored.push(vectored);
      Poll::Ready(Ok(if self.takes == 0 {
        len
      } else {
        len.min(self.takes)
      }))
    }
  }

  impl AsyncWrite for Recorder {
    fn poll_write(
      mut self: Pin<&mut Self>,
      _cx: &mut Context<'_>,
      buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
      self.answer(vec![buf.to_vec()], false)
    }

    fn poll_write_vectored(
      mut self: Pin<&mut Self>,
      _cx: &mut Context<'_>,
      bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
      self.answer(bufs.iter().map(|buf| buf.to_vec()).collect(), true)
    }

    fn is_write_vectored(&self) -> bool {
      true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
      Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
      Poll::Ready(Ok(()))
    }
  }

  fn write(writer: &mut FlatWrite<Recorder>, bufs: &[&[u8]]) -> Poll<std::io::Result<usize>> {
    let waker = noop_waker();
    let slices: Vec<IoSlice<'_>> = bufs.iter().map(|buf| IoSlice::new(buf)).collect();
    Pin::new(writer).poll_write_vectored(&mut Context::from_waker(&waker), &slices)
  }

  fn written(poll: Poll<std::io::Result<usize>>) -> usize {
    match poll {
      Poll::Ready(Ok(written)) => written,
      other => panic!("not written: {other:?}"),
    }
  }

  #[test]
  fn the_buffers_of_a_small_write_go_out_as_one() {
    let mut writer = FlatWrite(Recorder::default());
    let head = b"HTTP/1.1 200 OK\r\ncontent-length: 11\r\n\r\n";
    assert_eq!(
      written(write(&mut writer, &[head, b"Hello World"])),
      head.len() + 11
    );
    assert_eq!(writer.0.vectored, [false]);
    assert_eq!(
      writer.0.writes,
      [vec![[&head[..], b"Hello World"].concat()]]
    );

    // Each write is its own: nothing is left of the one before
    assert_eq!(
      written(write(&mut writer, &[b"5\r\n", b"later", b"\r\n", b""])),
      10
    );
    assert_eq!(writer.0.writes[1], vec![b"5\r\nlater\r\n".to_vec()]);
    assert_eq!(writer.0.vectored, [false, false]);
  }

  #[test]
  fn one_buffer_is_written_as_it_is() {
    let mut writer = FlatWrite(Recorder::default());
    assert_eq!(written(write(&mut writer, &[b"alone"])), 5);
    // Whatever its size, and whatever is empty around it
    let large = vec![7u8; FLAT_MAX * 3];
    assert_eq!(
      written(write(&mut writer, &[b"", &large, b""])),
      large.len()
    );
    assert_eq!(writer.0.vectored, [false, false]);
    assert_eq!(writer.0.writes, [vec![b"alone".to_vec()], vec![large]]);
  }

  #[test]
  fn a_large_write_keeps_its_buffers() {
    let mut writer = FlatWrite(Recorder::default());
    let body = vec![1u8; FLAT_MAX];
    assert_eq!(written(write(&mut writer, &[b"head", &body])), FLAT_MAX + 4);
    assert_eq!(writer.0.vectored, [true]);
    assert_eq!(writer.0.writes, [vec![b"head".to_vec(), body]]);

    // The most that is copied
    let body = vec![2u8; FLAT_MAX - 4];
    assert_eq!(written(write(&mut writer, &[b"head", &body])), FLAT_MAX);
    assert_eq!(writer.0.vectored, [true, false]);
    assert_eq!(writer.0.writes[1], vec![[&b"head"[..], &body].concat()]);
  }

  #[test]
  fn a_write_cut_short_says_how_much_was_written() {
    let mut writer = FlatWrite(Recorder {
      takes: 6,
      ..Recorder::default()
    });
    // hyper comes back with the rest
    assert_eq!(written(write(&mut writer, &[b"head", b"body"])), 6);
    assert_eq!(written(write(&mut writer, &[b"dy"])), 2);
    assert_eq!(
      writer.0.writes,
      [vec![b"headbody".to_vec()], vec![b"dy".to_vec()]]
    );
  }

  #[test]
  fn a_writer_that_is_not_ready_is_waited_for() {
    let mut writer = FlatWrite(Recorder {
      pending: true,
      ..Recorder::default()
    });
    assert!(write(&mut writer, &[b"head", b"body"]).is_pending());
    assert!(write(&mut writer, &[b"alone"]).is_pending());
    writer.0.pending = false;
    assert_eq!(written(write(&mut writer, &[b"head", b"body"])), 8);
    assert_eq!(writer.0.writes, [vec![b"headbody".to_vec()]]);
  }

  #[test]
  fn nothing_to_write_writes_nothing() {
    let mut writer = FlatWrite(Recorder::default());
    assert_eq!(written(write(&mut writer, &[])), 0);
    assert_eq!(written(write(&mut writer, &[b"", b""])), 0);
    assert!(writer.0.writes.iter().flatten().all(Vec::is_empty));
  }

  #[test]
  fn hyper_is_told_to_queue_its_buffers() {
    assert!(FlatWrite(Recorder::default()).is_write_vectored());
  }
}
