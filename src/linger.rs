//! A connection the server ends is closed in two steps.
//!
//! close() on a socket that holds bytes nobody read, or that gets some
//! afterwards, resets the connection instead of ending it. A client that
//! is still sending (the body of a request answered 413, frames after a
//! GOAWAY) then gets an error, and on Windows it loses what it had not
//! read yet: the answer that said why. So when the server's side was shut
//! down and the client's was not, the socket can stay open for a moment:
//! what the client sends is read and dropped, until the client is done.
//! nginx calls this a lingering close.
//!
//! It costs a task, a timer and one more event from the socket, which is
//! a tenth of a `Connection: close` hello world. So it is done where a
//! client has a reason to be sending:
//!
//! - the socket holds bytes that were not read, whatever the protocol;
//! - the body of a request is still to come: the response went out before
//!   it, and closes the connection. What the client is sending may not be
//!   in the socket yet;
//! - HTTP/2, where a client sends frames of its own accord (h2c is known
//!   by its preface);
//! - TLS, where a client answers the close with an alert.
//!
//! A plain HTTP/1 connection whose request was read whole is closed at
//! once: its client has nothing left to send but another request. Which
//! request that is, the connection knows (`Client`): the socket only has
//! what arrived of it.
//!
//! A connection that is dropped without a shutdown (destroy(),
//! closeAllConnections(), a timeout) is closed at once too, like before.

use std::io::IoSlice;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};

/// How long the client has to be done
const LINGER: Duration = Duration::from_secs(1);

/// How an HTTP/2 connection without TLS starts
const PREFACE: &[u8] = b"PRI ";

/// What a connection knows of its client that its socket does not
pub(crate) trait Client: Unpin {
  /// A request reached the handler and its body did not come to its end:
  /// the client has bytes to send
  fn sending(&self) -> bool;
}

pub(crate) struct Lingering<S: AsyncRead + Unpin + Send + 'static, C: Client> {
  /// None once it was dropped
  io: Option<S>,
  client: C,
  /// The server's side was shut down
  shut: bool,
  /// The client's side was, or the connection failed
  ended: bool,
  /// The client may send at any time (HTTP/2, TLS): the close waits for
  /// it even when nothing is there to read
  eager: bool,
  /// Nothing was read yet
  first: bool,
}

impl<S: AsyncRead + Unpin + Send + 'static, C: Client> Lingering<S, C> {
  /// `eager`: the connection is one of TLS
  pub(crate) fn new(io: S, eager: bool, client: C) -> Self {
    Self {
      io: Some(io),
      client,
      shut: false,
      ended: false,
      eager,
      first: true,
    }
  }

  #[inline]
  fn io(&mut self) -> Pin<&mut S> {
    Pin::new(self.io.as_mut().expect("only drop takes it"))
  }
}

// Inlined into what hyper calls: as functions of their own these cost a
// keep-alive request 110 instructions (callgrind)
impl<S: AsyncRead + Unpin + Send + 'static, C: Client> AsyncRead for Lingering<S, C> {
  #[inline(always)]
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<std::io::Result<()>> {
    let before = buf.filled().len();
    let poll = self.io().poll_read(cx, buf);
    match &poll {
      Poll::Ready(Ok(())) if buf.filled().len() == before => {
        if buf.remaining() > 0 {
          self.ended = true
        }
      }
      Poll::Ready(Ok(())) if self.first => {
        self.first = false;
        self.eager |= buf.filled()[before..].starts_with(PREFACE);
      }
      Poll::Ready(Err(_)) => self.ended = true,
      _ => {}
    }
    poll
  }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static, C: Client> AsyncWrite for Lingering<S, C> {
  #[inline]
  fn poll_write(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<std::io::Result<usize>> {
    self.io().poll_write(cx, buf)
  }

  #[inline]
  fn poll_write_vectored(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
  ) -> Poll<std::io::Result<usize>> {
    self.io().poll_write_vectored(cx, bufs)
  }

  #[inline]
  fn is_write_vectored(&self) -> bool {
    self.io.as_ref().is_some_and(|io| io.is_write_vectored())
  }

  #[inline]
  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    self.io().poll_flush(cx)
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
    let poll = self.io().poll_shutdown(cx);
    match &poll {
      Poll::Ready(Ok(())) => self.shut = true,
      Poll::Ready(Err(_)) => self.ended = true,
      Poll::Pending => {}
    }
    poll
  }
}

impl<S: AsyncRead + Unpin + Send + 'static, C: Client> Drop for Lingering<S, C> {
  fn drop(&mut self) {
    if !self.shut || self.ended {
      return;
    }
    let Some(mut io) = self.io.take() else {
      return;
    };
    // What is there to read right now, without waiting for it
    let mut some = [0u8; 64];
    let mut some = ReadBuf::new(&mut some);
    let waiting = Pin::new(&mut io).poll_read(&mut Context::from_waker(Waker::noop()), &mut some);
    let linger = match waiting {
      Poll::Ready(Ok(())) => !some.filled().is_empty(),
      Poll::Ready(Err(_)) => false,
      Poll::Pending => self.eager || self.client.sending(),
    };
    // Outside of a runtime (the process is exiting): closed at once
    let (true, Ok(runtime)) = (linger, tokio::runtime::Handle::try_current()) else {
      return;
    };
    runtime.spawn(async move {
      let mut dropped = [0u8; 8192];
      let _ = tokio::time::timeout(LINGER, async {
        while matches!(io.read(&mut dropped).await, Ok(read) if read > 0) {}
      })
      .await;
    });
  }
}
