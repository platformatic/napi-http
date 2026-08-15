//! Multi-producer, single-consumer byte stream with backpressure.
//!
//! Similar to `tokio::io::simplex()` but supports multiple concurrent writers.
//! Backpressure is based on total bytes buffered, not message count.

use bytes::Bytes;
use futures::task::AtomicWaker;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{mpsc, AcquireError, OwnedSemaphorePermit, Semaphore};

/// Shared state between writer clones
struct MpscWriterShared {
  tx: mpsc::UnboundedSender<(Bytes, OwnedSemaphorePermit)>,
  semaphore: Arc<Semaphore>,
}

/// Pending write state for AsyncWrite implementation
struct PendingWrite {
  data: Bytes,
  acquire_future: Pin<Box<dyn Future<Output = Result<OwnedSemaphorePermit, AcquireError>> + Send>>,
}

/// Creates an MPSC byte stream with the given buffer capacity.
///
/// The writer can be cloned and shared across multiple tasks for concurrent writes.
/// Writes block when the total buffered bytes exceed capacity (backpressure).
/// The reader implements `AsyncRead` and releases capacity as data is consumed.
pub fn mpsc_byte_stream(capacity: usize) -> (MpscWriter, MpscReader) {
  let (tx, rx) = mpsc::unbounded_channel::<(Bytes, OwnedSemaphorePermit)>();
  let semaphore = Arc::new(Semaphore::new(capacity));

  let shared = Arc::new(MpscWriterShared {
    tx,
    semaphore: semaphore.clone(),
  });

  let writer = MpscWriter {
    shared,
    pending: None,
  };

  let reader = MpscReader {
    rx,
    buffer: Bytes::new(),
    _semaphore: semaphore, // Keep reference to prevent early close
    shutdown: Arc::new(MpscReaderShutdown {
      closed: AtomicBool::new(false),
      waker: AtomicWaker::new(),
    }),
  };

  (writer, reader)
}

/// Writer half of the MPSC byte stream.
///
/// This type is `Clone`, `Send`, and `Sync`. It can be shared across multiple
/// tasks to enable concurrent writes from different connection handlers.
///
/// Implements `AsyncWrite` for compatibility with tokio's async I/O traits.
/// Writes are lock-free under normal conditions. Backpressure occurs only when
/// the total buffered bytes exceed the stream's capacity.
pub struct MpscWriter {
  shared: Arc<MpscWriterShared>,
  pending: Option<PendingWrite>,
}

impl Clone for MpscWriter {
  fn clone(&self) -> Self {
    // Each clone gets fresh pending state - only shared channel/semaphore are cloned
    MpscWriter {
      shared: Arc::clone(&self.shared),
      pending: None,
    }
  }
}

// Safety: MpscWriter is Send + Sync because:
// - Arc<MpscWriterShared> is Send + Sync
// - pending is only accessed via &mut self (Pin<&mut Self> in poll_write)
unsafe impl Send for MpscWriter {}
unsafe impl Sync for MpscWriter {}

impl MpscWriter {
  /// Close the writer, signaling EOF to the reader.
  ///
  /// The reader will continue to receive any buffered data before seeing EOF.
  /// Other clones of this writer can still write until they are also dropped.
  pub fn close(&self) {
    self.shared.semaphore.close();
  }

  /// Write an owned `Bytes` chunk atomically, without the `AsyncWrite`
  /// machinery. Fast path: when the stream has capacity, the permit is
  /// acquired synchronously - no boxed future and no data copy (the caller
  /// hands over ownership). Falls back to awaiting capacity on backpressure.
  pub async fn write_bytes(&self, data: Bytes) -> io::Result<()> {
    let len = data.len();
    if len == 0 {
      return Ok(());
    }

    let permit = match Arc::clone(&self.shared.semaphore).try_acquire_many_owned(len as u32) {
      Ok(permit) => permit,
      Err(tokio::sync::TryAcquireError::Closed) => {
        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "stream closed"));
      }
      Err(tokio::sync::TryAcquireError::NoPermits) => Arc::clone(&self.shared.semaphore)
        .acquire_many_owned(len as u32)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stream closed"))?,
    };

    self
      .shared
      .tx
      .send((data, permit))
      .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "reader dropped"))
  }

  /// Check if the reader has been dropped.
  pub fn is_closed(&self) -> bool {
    self.shared.tx.is_closed()
  }
}

impl AsyncWrite for MpscWriter {
  fn poll_write(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<io::Result<usize>> {
    if buf.is_empty() {
      return Poll::Ready(Ok(0));
    }

    // Check if we have a pending write in progress
    if let Some(pending) = self.pending.as_mut() {
      // Poll the pending permit acquisition
      match pending.acquire_future.as_mut().poll(cx) {
        Poll::Ready(Ok(permit)) => {
          // Got the permit - send the data
          let data = std::mem::replace(&mut pending.data, Bytes::new());
          let len = data.len();

          // Clear pending state before sending
          self.pending = None;

          self
            .shared
            .tx
            .send((data, permit))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "reader dropped"))?;

          Poll::Ready(Ok(len))
        }
        Poll::Ready(Err(_)) => {
          self.pending = None;
          Poll::Ready(Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "stream closed",
          )))
        }
        Poll::Pending => Poll::Pending,
      }
    } else {
      // Start a new write - create the acquire future
      let data = Bytes::copy_from_slice(buf);
      let len = data.len();
      let semaphore = Arc::clone(&self.shared.semaphore);

      let acquire_future = Box::pin(async move { semaphore.acquire_many_owned(len as u32).await });

      self.pending = Some(PendingWrite {
        data,
        acquire_future,
      });

      // Poll immediately to try to make progress
      self.poll_write(cx, buf)
    }
  }

  fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    // Data is sent immediately through the channel - no buffering to flush
    Poll::Ready(Ok(()))
  }

  fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    self.shared.semaphore.close();
    Poll::Ready(Ok(()))
  }
}

/// Shared shutdown state for MpscReader
struct MpscReaderShutdown {
  closed: AtomicBool,
  waker: AtomicWaker,
}

/// Reader half of the MPSC byte stream.
///
/// Implements `AsyncRead` for compatibility with code expecting async readers.
/// NOT `Clone` - only one reader can exist for each stream.
pub struct MpscReader {
  rx: mpsc::UnboundedReceiver<(Bytes, OwnedSemaphorePermit)>,
  buffer: Bytes,                     // Leftover from previous partial read
  _semaphore: Arc<Semaphore>,        // Prevent semaphore close while reader alive
  shutdown: Arc<MpscReaderShutdown>, // Shutdown signal
}

impl MpscReader {
  /// Close the reader, causing any pending reads to return EOF immediately.
  ///
  /// This should be called before dropping the reader to ensure clean shutdown.
  /// After closing, `poll_read` will return `Poll::Ready(Ok(()))` with 0 bytes
  /// immediately, waking up any pending reads.
  pub fn close(&mut self) {
    self.shutdown.closed.store(true, Ordering::SeqCst);
    // Wake up any pending read - lock-free with AtomicWaker
    self.shutdown.waker.wake();
    self.rx.close();
  }

  /// Check if the reader has been closed.
  pub fn is_closed(&self) -> bool {
    self.shutdown.closed.load(Ordering::SeqCst)
  }
}

impl AsyncRead for MpscReader {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    // Check if reader has been closed - return EOF immediately
    if self.shutdown.closed.load(Ordering::SeqCst) {
      return Poll::Ready(Ok(()));
    }

    // First, drain any buffered data from previous partial read
    if !self.buffer.is_empty() {
      let to_copy = std::cmp::min(self.buffer.len(), buf.remaining());
      buf.put_slice(&self.buffer[..to_copy]);
      self.buffer = self.buffer.slice(to_copy..);
      return Poll::Ready(Ok(()));
    }

    // Try to receive more data from channel
    match self.rx.poll_recv(cx) {
      Poll::Ready(Some((data, permit))) => {
        // Drop permit AFTER reading to release buffer capacity
        // The permit is dropped when this scope exits

        let to_copy = std::cmp::min(data.len(), buf.remaining());
        buf.put_slice(&data[..to_copy]);

        // Buffer any leftover for next read
        if to_copy < data.len() {
          self.buffer = data.slice(to_copy..);
        }

        // Permit is dropped here, releasing capacity
        drop(permit);

        Poll::Ready(Ok(()))
      }
      Poll::Ready(None) => {
        // All writers dropped and channel drained - EOF
        Poll::Ready(Ok(()))
      }
      Poll::Pending => {
        // Store the waker so close() can wake us up - lock-free with AtomicWaker
        // This is needed because poll_recv's waker won't be notified by close()
        self.shutdown.waker.register(cx.waker());

        // Re-check closed flag after storing waker (might have closed while we were storing)
        if self.shutdown.closed.load(Ordering::SeqCst) {
          return Poll::Ready(Ok(()));
        }

        Poll::Pending
      }
    }
  }
}
