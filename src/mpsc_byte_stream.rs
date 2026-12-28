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

/// What a write puts on the stream: bytes of the stream, the chunk that
/// travels with them without being part of it (write_apart), and the
/// capacity both take until they are read
type Item = (Bytes, Option<Bytes>, OwnedSemaphorePermit);

/// Shared state between writer clones
struct MpscWriterShared {
  tx: mpsc::UnboundedSender<Item>,
  semaphore: Arc<Semaphore>,
  /// The permits of the semaphore: a write larger than this takes them all
  /// (it would wait forever for more)
  capacity: u32,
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
  let (tx, rx) = mpsc::unbounded_channel::<Item>();
  let capacity = capacity.clamp(1, Semaphore::MAX_PERMITS.min(u32::MAX as usize));
  let semaphore = Arc::new(Semaphore::new(capacity));

  let shared = Arc::new(MpscWriterShared {
    tx,
    semaphore: semaphore.clone(),
    capacity: capacity as u32,
  });

  let writer = MpscWriter {
    shared,
    pending: None,
  };

  let reader = MpscReader {
    rx,
    buffer: Bytes::new(),
    apart: Vec::new(),
    apart_bytes: 0,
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
    let permit = self.acquire(len).await?;
    self
      .shared
      .tx
      .send((data, None, permit))
      .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "reader dropped"))
  }

  /// Writes `data` like write_bytes, with a chunk that is not copied into
  /// the stream: the reader that takes the first byte of `data` gets
  /// `chunk` as it is (MpscReader::take_apart), in the order of the
  /// writes. The chunk counts against the capacity like bytes of the
  /// stream do, until then.
  pub async fn write_apart(&self, data: Bytes, chunk: Bytes) -> io::Result<()> {
    debug_assert!(!data.is_empty());
    let permit = self.acquire(data.len() + chunk.len()).await?;
    self
      .shared
      .tx
      .send((data, Some(chunk), permit))
      .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "reader dropped"))
  }

  /// Capacity for `len` bytes. Fast path: when the stream has it, the
  /// permit is acquired synchronously - no boxed future. Falls back to
  /// awaiting capacity on backpressure.
  async fn acquire(&self, len: usize) -> io::Result<OwnedSemaphorePermit> {
    let permits = len.min(self.shared.capacity as usize) as u32;
    match Arc::clone(&self.shared.semaphore).try_acquire_many_owned(permits) {
      Ok(permit) => Ok(permit),
      Err(tokio::sync::TryAcquireError::Closed) => {
        Err(io::Error::new(io::ErrorKind::BrokenPipe, "stream closed"))
      }
      Err(tokio::sync::TryAcquireError::NoPermits) => Arc::clone(&self.shared.semaphore)
        .acquire_many_owned(permits)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stream closed")),
    }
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
            .send((data, None, permit))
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
      let permits = len.min(self.shared.capacity as usize) as u32;

      let acquire_future = Box::pin(async move { semaphore.acquire_many_owned(permits).await });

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
  rx: mpsc::UnboundedReceiver<Item>,
  buffer: Bytes, // Leftover from previous partial read
  /// The chunks that came with what was read since take_apart, in order
  apart: Vec<Bytes>,
  apart_bytes: usize,
  _semaphore: Arc<Semaphore>, // Prevent semaphore close while reader alive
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

  /// The chunks of the writes (write_apart) whose first byte was read
  /// since the last call, in the order of those writes
  pub fn take_apart(&mut self) -> Vec<Bytes> {
    self.apart_bytes = 0;
    std::mem::take(&mut self.apart)
  }

  /// How many bytes take_apart() would hand over
  pub fn apart_bytes(&self) -> usize {
    self.apart_bytes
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
      Poll::Ready(Some((data, apart, permit))) => {
        // Drop permit AFTER reading to release buffer capacity
        // The permit is dropped when this scope exits

        if let Some(chunk) = apart {
          self.apart_bytes += chunk.len();
          self.apart.push(chunk);
        }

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

#[cfg(test)]
mod tests {
  use super::*;
  use tokio::io::AsyncReadExt;

  fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
      .enable_time()
      .build()
      .unwrap()
  }

  #[test]
  fn chunks_apart_come_with_the_bytes_they_were_written_with_in_order() {
    runtime().block_on(async {
      let (writer, mut reader) = mpsc_byte_stream(1024);
      writer
        .write_bytes(Bytes::from_static(b"one"))
        .await
        .unwrap();
      writer
        .write_apart(Bytes::from_static(b"[a]"), Bytes::from_static(b"first"))
        .await
        .unwrap();
      writer
        .write_bytes(Bytes::from_static(b"two"))
        .await
        .unwrap();
      writer
        .write_apart(Bytes::from_static(b"[b]"), Bytes::from_static(b"second!"))
        .await
        .unwrap();

      // One write at a time: the chunk is there with its bytes, not before
      let mut buf = [0u8; 64];
      let n = reader.read(&mut buf).await.unwrap();
      assert_eq!(&buf[..n], b"one");
      assert_eq!(reader.apart_bytes(), 0);
      assert!(reader.take_apart().is_empty());

      let n = reader.read(&mut buf).await.unwrap();
      assert_eq!(&buf[..n], b"[a]");
      assert_eq!(reader.apart_bytes(), 5);
      let n = reader.read(&mut buf).await.unwrap();
      assert_eq!(&buf[..n], b"two");
      let n = reader.read(&mut buf).await.unwrap();
      assert_eq!(&buf[..n], b"[b]");
      assert_eq!(reader.apart_bytes(), 12);
      assert_eq!(
        reader.take_apart(),
        vec![Bytes::from_static(b"first"), Bytes::from_static(b"second!")]
      );
      assert_eq!(reader.apart_bytes(), 0);
      assert!(reader.take_apart().is_empty());
    });
  }

  #[test]
  fn a_chunk_apart_comes_with_the_first_byte_of_its_write() {
    runtime().block_on(async {
      let (writer, mut reader) = mpsc_byte_stream(1024);
      writer
        .write_apart(Bytes::from_static(b"marker"), Bytes::from_static(b"chunk"))
        .await
        .unwrap();
      // A read that takes only part of the write
      let mut buf = [0u8; 4];
      let n = reader.read(&mut buf).await.unwrap();
      assert_eq!(&buf[..n], b"mark");
      assert_eq!(reader.take_apart(), vec![Bytes::from_static(b"chunk")]);
      let n = reader.read(&mut buf).await.unwrap();
      assert_eq!(&buf[..n], b"er");
      assert!(reader.take_apart().is_empty());
    });
  }

  #[test]
  fn a_chunk_apart_takes_capacity_until_it_is_read() {
    runtime().block_on(async {
      let (writer, mut reader) = mpsc_byte_stream(100);
      writer
        .write_apart(Bytes::from_static(b"m"), Bytes::from(vec![1u8; 90]))
        .await
        .unwrap();
      // 91 of 100 are taken: 20 more wait for the reader
      let blocked = writer.write_bytes(Bytes::from(vec![2u8; 20]));
      tokio::pin!(blocked);
      assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut blocked)
          .await
          .is_err()
      );
      let mut buf = [0u8; 64];
      assert_eq!(reader.read(&mut buf).await.unwrap(), 1);
      blocked.await.unwrap();
      assert_eq!(reader.read(&mut buf).await.unwrap(), 20);
    });
  }

  #[test]
  fn a_write_larger_than_the_capacity_goes_through() {
    runtime().block_on(async {
      let (writer, mut reader) = mpsc_byte_stream(16);
      // It would wait forever for permits the stream does not have
      let write = async {
        writer
          .write_bytes(Bytes::from(vec![3u8; 40]))
          .await
          .unwrap();
        writer
          .write_apart(Bytes::from_static(b"m"), Bytes::from(vec![4u8; 1000]))
          .await
          .unwrap();
      };
      let read = async {
        let mut all = Vec::new();
        let mut buf = [0u8; 64];
        while all.len() < 41 {
          let n = reader.read(&mut buf).await.unwrap();
          all.extend_from_slice(&buf[..n]);
        }
        all
      };
      let (_, all) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(write, read)
      })
      .await
      .expect("the writes complete");
      assert_eq!(all.len(), 41);
      assert_eq!(reader.take_apart().len(), 1);
    });
  }
}
