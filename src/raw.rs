//! Connections taken from hyper: JS reads and writes their bytes itself.
//!
//! Two kinds use this:
//!
//! - the socket of an `'upgrade'` or `'connect'` event (a WebSocket, a
//!   tunnel): bytes go both ways;
//! - the socket of a `'clientError'`: JS only writes (a raw response).
//!
//! JS writes through commands. What the connection receives goes to JS
//! through a [`RawSink`], which is the body stream of the transport that
//! owns the connection.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

/// What JS asks of a raw connection, in the order it asked
pub(crate) enum RawCommand {
  Write(Bytes),
  /// Ends the writes once those before it are sent; reads go on
  End,
  /// Closes the connection, after the writes already queued
  Destroy,
}

/// What JS and the connection's task tell each other outside the commands
#[derive(Default)]
pub(crate) struct RawFlow {
  /// Bytes JS wrote that are not with the kernel yet
  queued: AtomicUsize,
  /// JS waits to hear that `queued` reached zero
  want_drain: AtomicBool,
  /// JS does not want more of what the connection receives for now
  paused: AtomicBool,
  resume: tokio::sync::Notify,
}

/// JS's end of a raw connection
pub(crate) struct RawHandle {
  commands: UnboundedSender<RawCommand>,
  flow: Arc<RawFlow>,
}

/// The connection's end
pub(crate) struct RawEnd {
  commands: UnboundedReceiver<RawCommand>,
  flow: Arc<RawFlow>,
}

pub(crate) fn raw_channel() -> (RawHandle, RawEnd) {
  let (sender, commands) = unbounded_channel();
  let flow = Arc::new(RawFlow::default());
  (
    RawHandle {
      commands: sender,
      flow: flow.clone(),
    },
    RawEnd { commands, flow },
  )
}

impl RawHandle {
  /// Queues a write. Returns the bytes that are queued with it: JS stops
  /// writing when they are many (see `want_drain`).
  pub(crate) fn write(&self, data: Bytes) -> usize {
    let len = data.len();
    let queued = self.flow.queued.fetch_add(len, Ordering::SeqCst) + len;
    if self.commands.send(RawCommand::Write(data)).is_err() {
      self.flow.queued.fetch_sub(len, Ordering::SeqCst);
      return 0;
    }
    queued
  }

  pub(crate) fn end(&self) {
    let _ = self.commands.send(RawCommand::End);
  }

  pub(crate) fn destroy(&self) {
    let _ = self.commands.send(RawCommand::Destroy);
  }

  /// JS wants to hear when everything it wrote is sent. Returns whether it
  /// is already: then nothing is told.
  pub(crate) fn want_drain(&self) -> bool {
    self.flow.want_drain.store(true, Ordering::SeqCst);
    self.flow.queued.load(Ordering::SeqCst) == 0
      && self.flow.want_drain.swap(false, Ordering::SeqCst)
  }

  /// Stops or resumes the reads
  pub(crate) fn pause(&self, paused: bool) {
    self.flow.paused.store(paused, Ordering::SeqCst);
    if !paused {
      self.flow.resume.notify_one();
    }
  }
}

/// Where what a raw connection receives goes
pub(crate) trait RawSink {
  /// Bytes arrived (not empty)
  fn data(&self, id: u64, data: Bytes) -> impl std::future::Future<Output = ()>;
  /// The client ended its side. Like a socket of node:http that stopped
  /// reading, the connection no longer keeps its server from closing
  /// (nor the process from ending): the sink lets go of what does.
  fn end(&self, id: u64) -> impl std::future::Future<Output = ()>;
  /// Everything JS wrote is sent, and it asked to hear of it
  fn drained(&self, id: u64) -> impl std::future::Future<Output = ()>;
  /// The connection is gone
  fn closed(&self, id: u64) -> impl std::future::Future<Output = ()>;
}

/// For connections JS only writes to
pub(crate) struct NoSink;

impl RawSink for NoSink {
  async fn data(&self, _id: u64, _data: Bytes) {}
  async fn end(&self, _id: u64) {}
  async fn drained(&self, _id: u64) {}
  async fn closed(&self, _id: u64) {}
}

/// The most a read takes
const READ_SIZE: usize = 64 * 1024;

/// How long a connection JS only wrote to waits for its client to close
const LINGER: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(PartialEq)]
enum Side {
  /// Ended in order: the other side goes on
  Ended,
  /// The connection is to close now
  Over,
}

/// Serves a raw connection until both of its sides are done, or JS
/// destroys it, or it fails. `reads`: whether JS gets what it receives;
/// `first` is what hyper had already read of it.
pub(crate) async fn run_raw<IO, S>(io: IO, id: u64, end: RawEnd, sink: S, reads: bool, first: Bytes)
where
  IO: AsyncRead + AsyncWrite + Unpin,
  S: RawSink,
{
  let RawEnd { mut commands, flow } = end;
  let (mut reader, mut writer) = tokio::io::split(io);

  let write_side = async {
    while let Some(command) = commands.recv().await {
      match command {
        RawCommand::Write(data) => {
          let len = data.len();
          if writer.write_all(&data).await.is_err() {
            return Side::Over;
          }
          // TLS keeps what it is given until it is flushed
          if commands.is_empty() && writer.flush().await.is_err() {
            return Side::Over;
          }
          let queued = flow.queued.fetch_sub(len, Ordering::SeqCst) - len;
          if queued == 0 && flow.want_drain.swap(false, Ordering::SeqCst) {
            sink.drained(id).await;
          }
        }
        RawCommand::End => {
          let _ = writer.shutdown().await;
          return Side::Ended;
        }
        RawCommand::Destroy => return Side::Over,
      }
    }
    // Its server is gone
    Side::Over
  };

  let read_side = async {
    if !reads {
      return Side::Ended;
    }
    if !first.is_empty() {
      sink.data(id, first).await;
    }
    let mut buf = BytesMut::new();
    loop {
      while flow.paused.load(Ordering::SeqCst) {
        flow.resume.notified().await;
      }
      buf.reserve(READ_SIZE);
      match reader.read_buf(&mut buf).await {
        Ok(0) => {
          sink.end(id).await;
          return Side::Ended;
        }
        Ok(_) => sink.data(id, buf.split().freeze()).await,
        Err(_) => return Side::Over,
      }
    }
  };

  {
    tokio::pin!(write_side);
    tokio::pin!(read_side);
    let mut writes_ended = false;
    let mut reads_ended = false;
    while !(writes_ended && reads_ended) {
      let side = tokio::select! {
        side = &mut write_side, if !writes_ended => {
          writes_ended = true;
          side
        }
        side = &mut read_side, if !reads_ended => {
          reads_ended = true;
          side
        }
      };
      if side == Side::Over {
        break;
      }
    }
  }
  if reads {
    sink.closed(id).await;
    return;
  }
  // JS answered a client that sent what is no request, and that may have
  // sent more, or still be sending. A connection that is closed with
  // bytes nobody read is reset, and a reset can take the answer with it
  // before the client reads it. So the writes end, and what the client
  // sends is read, and dropped, until it closes too (or for a while).
  let _ = writer.shutdown().await;
  let _ = tokio::time::timeout(LINGER, async {
    let mut dropped = [0u8; 4096];
    while matches!(reader.read(&mut dropped).await, Ok(read) if read > 0) {}
  })
  .await;
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::sync::Mutex;
  use tokio::io::duplex;

  /// What a connection told JS
  #[derive(Default, Clone)]
  struct Seen(Arc<Mutex<Vec<String>>>);

  impl Seen {
    fn all(&self) -> Vec<String> {
      self.0.lock().unwrap().clone()
    }
  }

  impl RawSink for Seen {
    async fn data(&self, _id: u64, data: Bytes) {
      let mut seen = self.0.lock().unwrap();
      let text = String::from_utf8_lossy(&data).into_owned();
      // Reads split where they like
      match seen.last_mut() {
        Some(last) if last.starts_with("data ") => last.push_str(&text),
        _ => seen.push(format!("data {text}")),
      }
    }
    async fn end(&self, _id: u64) {
      self.0.lock().unwrap().push("end".into());
    }
    async fn drained(&self, _id: u64) {
      self.0.lock().unwrap().push("drained".into());
    }
    async fn closed(&self, _id: u64) {
      self.0.lock().unwrap().push("closed".into());
    }
  }

  async fn read_all(client: &mut (impl AsyncRead + Unpin)) -> String {
    let mut received = Vec::new();
    client.read_to_end(&mut received).await.unwrap();
    String::from_utf8(received).unwrap()
  }

  #[tokio::test]
  async fn bytes_go_both_ways_until_both_sides_end() {
    let (mut client, server) = duplex(1024);
    let (handle, end) = raw_channel();
    let seen = Seen::default();
    let task = tokio::spawn(run_raw(
      server,
      7,
      end,
      seen.clone(),
      true,
      Bytes::from_static(b"head "),
    ));

    client.write_all(b"from the client").await.unwrap();
    handle.write(Bytes::from_static(b"from the server"));
    let mut received = [0u8; 15];
    client.read_exact(&mut received).await.unwrap();
    assert_eq!(&received, b"from the server");

    // The client ends its side: JS hears of it, and can still write
    client.shutdown().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(seen.all(), ["data head from the client", "end"]);
    handle.write(Bytes::from_static(b" and more"));
    handle.end();
    assert_eq!(read_all(&mut client).await, " and more");
    task.await.unwrap();
    assert_eq!(seen.all(), ["data head from the client", "end", "closed"]);
  }

  #[tokio::test]
  async fn destroy_closes_after_the_queued_writes() {
    let (mut client, server) = duplex(1024);
    let (handle, end) = raw_channel();
    let seen = Seen::default();
    let task = tokio::spawn(run_raw(server, 7, end, seen.clone(), true, Bytes::new()));

    handle.write(Bytes::from_static(b"last words"));
    handle.destroy();
    assert_eq!(read_all(&mut client).await, "last words");
    task.await.unwrap();
    assert_eq!(seen.all(), ["closed"]);
  }

  #[tokio::test]
  async fn paused_reads_wait_and_resume() {
    let (mut client, server) = duplex(1024);
    let (handle, end) = raw_channel();
    let seen = Seen::default();
    handle.pause(true);
    let task = tokio::spawn(run_raw(server, 7, end, seen.clone(), true, Bytes::new()));

    client.write_all(b"waiting").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(seen.all().is_empty());
    handle.pause(false);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(seen.all(), ["data waiting"]);
    handle.destroy();
    task.await.unwrap();
  }

  #[tokio::test]
  async fn writes_are_counted_until_they_are_sent_and_a_drain_is_told_once() {
    // A client that reads nothing: the pipe holds 16 bytes
    let (mut client, server) = duplex(16);
    let (handle, end) = raw_channel();
    let seen = Seen::default();
    let task = tokio::spawn(run_raw(server, 7, end, seen.clone(), true, Bytes::new()));

    assert_eq!(handle.write(Bytes::from(vec![b'a'; 100])), 100);
    assert_eq!(handle.write(Bytes::from(vec![b'b'; 50])), 150);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    // Still queued: JS will be told
    assert!(!handle.want_drain());
    assert!(seen.all().is_empty());

    let mut received = vec![0u8; 150];
    client.read_exact(&mut received).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(seen.all(), ["drained"]);
    // Nothing is queued now: no need to wait, and nothing more is told
    assert_eq!(handle.write(Bytes::from_static(b"c")), 1);
    client.read_exact(&mut received[..1]).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(handle.want_drain());
    assert_eq!(seen.all(), ["drained"]);
    handle.destroy();
    task.await.unwrap();
  }

  #[tokio::test]
  async fn a_connection_js_only_writes_to_tells_nothing_and_ends_with_its_writes() {
    let (mut client, server) = duplex(1024);
    let (handle, end) = raw_channel();
    let task = tokio::spawn(run_raw(server, 7, end, NoSink, false, Bytes::new()));

    client.write_all(b"ignored").await.unwrap();
    handle.write(Bytes::from_static(b"HTTP/1.1 408 Request Timeout\r\n\r\n"));
    handle.end();
    assert_eq!(
      read_all(&mut client).await,
      "HTTP/1.1 408 Request Timeout\r\n\r\n"
    );
    drop(client);
    task.await.unwrap();
  }

  #[tokio::test]
  async fn a_connection_js_only_writes_to_stays_until_its_client_has_read_the_answer() {
    let (mut client, server) = duplex(1024);
    let (handle, end) = raw_channel();
    let task = tokio::spawn(run_raw(server, 7, end, NoSink, false, Bytes::new()));

    handle.write(Bytes::from_static(b"HTTP/1.1 400 Bad Request\r\n\r\n"));
    handle.destroy();
    // The client is still sending: nothing of it is left unread
    client.write_all(&[b'x'; 8000]).await.unwrap();
    // The writes ended, the connection is still there
    assert_eq!(
      read_all(&mut client).await,
      "HTTP/1.1 400 Bad Request\r\n\r\n"
    );
    assert!(!task.is_finished());
    // Until the client closes
    drop(client);
    task.await.unwrap();
  }

  #[tokio::test]
  async fn a_client_that_is_gone_closes_the_connection() {
    let (client, server) = duplex(1024);
    let (handle, end) = raw_channel();
    let seen = Seen::default();
    let task = tokio::spawn(run_raw(server, 7, end, seen.clone(), true, Bytes::new()));

    drop(client);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    // Its end was told; writes to it fail, which closes
    assert_eq!(seen.all(), ["end"]);
    handle.write(Bytes::from_static(b"too late"));
    task.await.unwrap();
    assert_eq!(seen.all(), ["end", "closed"]);
  }
}
