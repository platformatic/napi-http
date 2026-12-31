//! HTTP/3: h3 over quinn's QUIC.
//!
//! A server with `http3` listens on the UDP port of the same number as its
//! TCP port. Requests go through the handler of the HTTP/1.1 and HTTP/2
//! requests (`handle_request_simplex`): what differs is where the request
//! body comes from (`RequestBody`) and where the response goes (`respond`).
//!
//! The server here is the thread transport's. The local transport's is in
//! `local_loop/http3.rs`, and shares `read_request` and `respond` with it.
//!
//! Also here: a small HTTP/3 client (`http3Connect`), which the tests use.
//! Node.js has none.

use std::future::{poll_fn, Future};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use http_body_util::BodyExt;
use hyper::body::{Body as HttpBody, Frame};
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::{Request, Response, StatusCode};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::sync::watch;
use tokio_rustls::rustls;
use tokio_rustls::rustls::client::danger::{
  HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::WebPkiSupportedAlgorithms;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};

use crate::{
  handle_request_simplex, ActiveConnection, ConnectionPeer, ConnectionReset, ServerContext,
  CLOSE_ALL, CLOSE_IDLE,
};

/// How long after its last response a connection that was told to go away
/// (GOAWAY) waits for the client to close it. Closing from here at once
/// could cut the end of that response: QUIC drops what a closed connection
/// has not delivered. A connection that was idle for this long closes at
/// once.
pub(crate) const GOAWAY_LINGER: Duration = Duration::from_secs(1);

/// H3_NO_ERROR, as a QUIC application error code
pub(crate) const NO_ERROR: u32 = 0x100;

/// Headers of an HTTP/1.1 connection, which HTTP/3 forbids (RFC 9114, 4.2)
const CONNECTION_HEADERS: [HeaderName; 5] = [
  header::CONNECTION,
  HeaderName::from_static("keep-alive"),
  HeaderName::from_static("proxy-connection"),
  header::TRANSFER_ENCODING,
  header::UPGRADE,
];

/// QUIC settings of a server: TLS 1.3 with its certificate, HTTP/3 only
pub(crate) fn server_config(
  certs: Vec<CertificateDer<'static>>,
  key: PrivateKeyDer<'static>,
) -> Result<quinn::ServerConfig> {
  let mut tls = rustls::ServerConfig::builder_with_provider(crate::crypto_provider())
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {e}")))?
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {e}")))?;
  tls.alpn_protocols = vec![b"h3".to_vec()];
  let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration for QUIC: {e}")))?;
  Ok(quinn::ServerConfig::with_crypto(Arc::new(crypto)))
}

/// What a response over TCP says about the HTTP/3 server on `port`
pub(crate) fn alt_svc(port: u16) -> HeaderValue {
  HeaderValue::from_str(&format!("h3=\":{port}\"; ma=86400")).expect("a valid header value")
}

/// Serves HTTP/3 on `socket` until `stop` changes (or its sender is
/// gone). `done` is dropped once the socket is closed.
pub(crate) async fn serve(
  socket: std::net::UdpSocket,
  config: quinn::ServerConfig,
  context: Arc<ServerContext>,
  max_head: u64,
  mut stop: watch::Receiver<bool>,
  done: tokio::sync::oneshot::Sender<()>,
) {
  let _done = done;
  let Ok(endpoint) = quinn::Endpoint::new(
    quinn::EndpointConfig::default(),
    Some(config),
    socket,
    Arc::new(quinn::TokioRuntime),
  ) else {
    return;
  };
  loop {
    let incoming = tokio::select! {
      incoming = endpoint.accept() => incoming,
      _ = stop.changed() => break,
    };
    let Some(incoming) = incoming else {
      break;
    };
    let shard =
      (context.next_shard.fetch_add(1, Ordering::Relaxed) as usize) % context.shards.len();
    let active = ActiveConnection::new(&context);
    crate::outlined::spawn(serve_connection(
      incoming,
      context.clone(),
      shard,
      max_head,
      active,
    ));
  }
  // Like http.Server.close(): no new connection; the open ones end as the
  // server closes them (see serve_connection)
  endpoint.set_server_config(None);
  endpoint.wait_idle().await;
}

async fn serve_connection(
  incoming: quinn::Incoming,
  context: Arc<ServerContext>,
  shard: usize,
  max_head: u64,
  active: ActiveConnection,
) {
  let _active = active;
  let dropped = context.dropped.load(Ordering::SeqCst);
  let mut shutdown = context.connection_shutdown.subscribe();
  let Ok(connection) = incoming.await else {
    return;
  };
  let mut builder = h3::server::builder();
  builder.max_field_section_size(max_head);
  let Ok(mut h3) = builder
    .build::<_, Bytes>(h3_quinn::Connection::new(connection.clone()))
    .await
  else {
    return;
  };
  let peer = ConnectionPeer::new(Some(connection.remote_address()));
  let scratch = Arc::new(std::sync::Mutex::new(BytesMut::with_capacity(8192)));
  let mut requests = tokio::task::JoinSet::new();

  // GOAWAY was sent: the requests in flight finish, no new one is taken
  let mut going_away = false;
  let mut last_response: Option<tokio::time::Instant> = None;
  if context.closing.load(Ordering::SeqCst) {
    going_away = h3.shutdown(0).await.is_ok();
  }
  loop {
    if going_away && requests.is_empty() {
      // Everything is answered. The client closes a connection it was
      // told to leave; this end closes it once the last response had
      // its time to arrive
      if let Some(last) = last_response {
        let _ = tokio::time::timeout_at(last + GOAWAY_LINGER, connection.closed()).await;
      }
      break;
    }
    tokio::select! {
      accepted = h3.accept() => match accepted {
        Ok(Some(resolver)) => {
          requests.spawn(crate::outlined::Outlined(serve_request(
            resolver,
            context.clone(),
            shard,
            scratch.clone(),
            peer.clone(),
          )));
        }
        // The client closed the connection, or broke the protocol
        Ok(None) | Err(_) => break,
      },
      Some(_) = requests.join_next(), if !requests.is_empty() => {
        last_response = Some(tokio::time::Instant::now());
      }
      changed = shutdown.changed() => {
        if changed.is_err() {
          break;
        }
        let mode = *shutdown.borrow_and_update();
        if mode == CLOSE_ALL || context.dropped.load(Ordering::SeqCst) != dropped {
          break;
        }
        // An idle connection closes; so does a busy one of a server that
        // is closing, once its requests are answered
        if mode == CLOSE_IDLE
          && !going_away
          && (context.closing.load(Ordering::SeqCst) || !peer.busy(&context))
        {
          going_away = h3.shutdown(0).await.is_ok();
          if !going_away {
            break;
          }
        }
      }
    }
  }
  // The requests still in flight are dropped: JS hears that they aborted
  requests.shutdown().await;
  peer.close(&context);
  connection.close(NO_ERROR.into(), b"");
}

type RecvHalf = h3::server::RequestStream<h3_quinn::RecvStream, Bytes>;
pub(crate) type SendHalf = h3::server::RequestStream<h3_quinn::SendStream<Bytes>, Bytes>;

/// The body of an HTTP/3 request, for the request handler
pub(crate) struct RequestBody {
  recv: RecvHalf,
  /// A chunk read before the handler asked (see serve_request)
  first: Option<Bytes>,
  done: bool,
}

impl HttpBody for RequestBody {
  type Data = Bytes;
  type Error = h3::error::StreamError;

  fn poll_frame(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
  ) -> Poll<Option<std::result::Result<Frame<Bytes>, Self::Error>>> {
    let this = &mut *self;
    if let Some(first) = this.first.take() {
      return Poll::Ready(Some(Ok(Frame::data(first))));
    }
    if this.done {
      return Poll::Ready(None);
    }
    match ready!(this.recv.poll_recv_data(cx)) {
      Ok(Some(mut data)) => {
        let bytes = data.copy_to_bytes(data.remaining());
        Poll::Ready(Some(Ok(Frame::data(bytes))))
      }
      // Trailers of a request, if any, are not read
      Ok(None) => {
        this.done = true;
        Poll::Ready(None)
      }
      Err(error) => {
        this.done = true;
        Poll::Ready(Some(Err(error)))
      }
    }
  }

  fn is_end_stream(&self) -> bool {
    self.done && self.first.is_none()
  }
}

/// A request as it arrives on a connection: its head is not read yet
pub(crate) type Resolver = h3::server::RequestResolver<h3_quinn::Connection, Bytes>;

/// Reads the head of a request: the request for the handler, the stream
/// its response goes on, and whether that response has no body (HEAD).
/// None if the client gave up on it.
pub(crate) async fn read_request(
  resolver: Resolver,
) -> Option<(Request<RequestBody>, SendHalf, bool)> {
  let Ok((request, stream)) = resolver.resolve_request().await else {
    return None;
  };
  let (send, recv) = stream.split();
  let head_only = request.method() == hyper::Method::HEAD;
  let mut body = RequestBody {
    recv,
    first: None,
    done: false,
  };
  // HTTP/3 does not say in the head whether a body follows. A request
  // without one usually ends in the packet of its head: one look tells,
  // and such a request costs JS no body event (see `has_body`).
  let peek = poll_fn(|cx| Poll::Ready(Pin::new(&mut body).poll_frame(cx))).await;
  match peek {
    Poll::Ready(Some(Ok(frame))) => body.first = frame.into_data().ok(),
    Poll::Ready(Some(Err(_))) => return None,
    Poll::Ready(None) | Poll::Pending => {}
  }
  let (parts, ()) = request.into_parts();
  Some((Request::from_parts(parts, body), send, head_only))
}

async fn serve_request(
  resolver: Resolver,
  context: Arc<ServerContext>,
  shard: usize,
  scratch: Arc<std::sync::Mutex<BytesMut>>,
  peer: Arc<ConnectionPeer>,
) {
  let Some((request, mut send, head_only)) = read_request(resolver).await else {
    return;
  };
  let response = handle_request_simplex(request, context, shard, scratch, peer).await;
  respond(&mut send, response, head_only).await
}

/// Sends what the request handler answered on an HTTP/3 stream. hyper does
/// for HTTP/1.1 and HTTP/2 what is done to the head here. `B` is the
/// response body of either transport.
pub(crate) async fn respond<B>(
  send: &mut SendHalf,
  response: std::result::Result<Response<B>, ConnectionReset>,
  head_only: bool,
) where
  B: HttpBody<Data = Bytes, Error = ConnectionReset> + Unpin,
{
  let response = match response {
    Ok(response) => response,
    // JS destroyed the response before its head
    Err(ConnectionReset) => return send.stop_stream(h3::error::Code::H3_INTERNAL_ERROR),
  };
  let (mut parts, mut body) = response.into_parts();
  for name in &CONNECTION_HEADERS {
    parts.headers.remove(name);
  }
  let status = parts.status;
  let bodiless = head_only
    || status.is_informational()
    || status == StatusCode::NO_CONTENT
    || status == StatusCode::NOT_MODIFIED;
  if !parts.headers.contains_key(header::DATE) {
    let date = httpdate::fmt_http_date(std::time::SystemTime::now());
    if let Ok(date) = HeaderValue::from_str(&date) {
      parts.headers.insert(header::DATE, date);
    }
  }
  if !bodiless && !parts.headers.contains_key(header::CONTENT_LENGTH) {
    if let Some(length) = body.size_hint().exact() {
      parts
        .headers
        .insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    }
  }
  parts.version = hyper::Version::HTTP_3;
  if send
    .send_response(Response::from_parts(parts, ()))
    .await
    .is_err()
  {
    // The client is gone: dropping the body tells JS
    return;
  }
  loop {
    match body.frame().await {
      Some(Ok(frame)) => match frame.into_data() {
        // The body of a response that has none is read to its end, and
        // dropped: for JS the response went out
        Ok(data) => {
          if !bodiless && !data.is_empty() && send.send_data(data).await.is_err() {
            return;
          }
        }
        Err(frame) => {
          if let Ok(trailers) = frame.into_trailers() {
            if !bodiless && send.send_trailers(trailers).await.is_err() {
              return;
            }
          }
        }
      },
      // JS destroyed the response in the middle of its body
      Some(Err(ConnectionReset)) => {
        send.stop_stream(h3::error::Code::H3_INTERNAL_ERROR);
        return;
      }
      None => break,
    }
  }
  let _ = send.finish().await;
}

// ============================================================================
// Client
// ============================================================================

#[napi(object)]
pub struct Http3ConnectOptions {
  pub host: String,
  pub port: u32,
  /// TLS server name, when it is not the host
  pub servername: Option<String>,
  /// PEM certificates to trust
  pub ca: Option<String>,
  /// false: any certificate is accepted
  pub reject_unauthorized: Option<bool>,
  /// Milliseconds the connection may take to open (default 10000)
  pub timeout: Option<u32>,
}

/// The head of a response, and what of its body came with it
#[napi(object)]
pub struct Http3ResponseHead {
  pub status: u32,
  /// Names and values, in turn
  pub headers: Vec<String>,
  /// The start of the body, when some of it was there already
  pub body: Option<Buffer>,
  /// true: `body` is the whole body
  pub ended: bool,
}

/// A response whose request was sent in one call: its head, and the
/// exchange when there is more of its body to read
#[napi(object, object_from_js = false)]
pub struct Http3Answer {
  pub status: u32,
  /// Names and values, in turn
  pub headers: Vec<String>,
  /// The start of the body, when some of it was there already
  pub body: Option<Buffer>,
  /// To read the rest of the body with. None: `body` is the whole body.
  pub exchange: Option<Http3Exchange>,
}

/// An HTTP/3 connection to a server. Its requests run at the same time.
#[napi]
pub struct Http3Session {
  send: std::sync::Mutex<Option<h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>>>,
  connection: quinn::Connection,
  endpoint: quinn::Endpoint,
  authority: Arc<str>,
}

type ClientSend = h3::client::RequestStream<h3_quinn::SendStream<Bytes>, Bytes>;
type ClientRecv = h3::client::RequestStream<h3_quinn::RecvStream, Bytes>;

/// About how much of a response body one read gives: what has come is
/// taken together up to this, so that a body is not handed over packet
/// by packet
const READ_SIZE: usize = 256 * 1024;

/// A request body is handed to the connection in parts of this size at
/// most, and the time a server has to take more of a body is the time it
/// has for one of them
const WRITE_SIZE: usize = 64 * 1024;

/// One request of a session and its response. The two bodies go their own
/// way: `write()` and `end()` send the request's, `read()` takes the
/// response's as far as it has come, and nothing is asked of the server
/// between two reads, so what is not read stays with it (the stream's
/// flow control window is not opened again).
#[napi]
pub struct Http3Exchange {
  /// What the request is sent with, and then what keeps the connection
  /// open for the exchange: the connection of a session that nobody holds
  /// any more (the session object was collected) closes with the last of
  /// these, and the bodies that are still read or sent would fail with it.
  /// None while the request is being sent, and once the exchange is given
  /// up.
  sender: std::sync::Mutex<Option<h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>>>,
  /// The request was sent, or is being sent
  opened: AtomicBool,
  authority: Arc<str>,
  /// While the request body is not over
  send: tokio::sync::Mutex<Option<ClientSend>>,
  /// While the response is not over
  recv: tokio::sync::Mutex<Option<ClientRecv>>,
  cancelled: tokio::sync::watch::Sender<bool>,
}

/// Accepts any certificate: `rejectUnauthorized: false`
#[derive(Debug)]
struct AcceptAnyCertificate(WebPkiSupportedAlgorithms);

impl ServerCertVerifier for AcceptAnyCertificate {
  fn verify_server_cert(
    &self,
    _end_entity: &CertificateDer<'_>,
    _intermediates: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    _now: UnixTime,
  ) -> std::result::Result<ServerCertVerified, rustls::Error> {
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &rustls::DigitallySignedStruct,
  ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
    rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &rustls::DigitallySignedStruct,
  ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
    rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0)
  }

  fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
    self.0.supported_schemes()
  }
}

fn client_config(options: &Http3ConnectOptions) -> Result<quinn::ClientConfig> {
  let provider = crate::crypto_provider();
  let algorithms = provider.signature_verification_algorithms;
  let builder = rustls::ClientConfig::builder_with_provider(provider)
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration: {e}")))?;
  let mut tls = if options.reject_unauthorized == Some(false) {
    builder
      .dangerous()
      .with_custom_certificate_verifier(Arc::new(AcceptAnyCertificate(algorithms)))
      .with_no_client_auth()
  } else {
    let pem = options
      .ca
      .as_deref()
      .ok_or_else(|| Error::from_reason("The root certificates are missing"))?;
    let certificates: Vec<_> = rustls_pemfile::certs(&mut pem.as_bytes())
      .collect::<std::result::Result<_, _>>()
      .map_err(|e| Error::from_reason(format!("Invalid CA certificate: {e}")))?;
    let mut roots = rustls::RootCertStore::empty();
    let (added, _) = roots.add_parsable_certificates(certificates);
    if added == 0 {
      return Err(Error::from_reason("No CA certificate found"));
    }
    builder.with_root_certificates(roots).with_no_client_auth()
  };
  tls.alpn_protocols = vec![b"h3".to_vec()];
  let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
    .map_err(|e| Error::from_reason(format!("Invalid TLS configuration for QUIC: {e}")))?;
  Ok(quinn::ClientConfig::new(Arc::new(crypto)))
}

/// Opens an HTTP/3 connection
#[napi]
pub async fn http3_connect(options: Http3ConnectOptions) -> Result<Http3Session> {
  let port = u16::try_from(options.port)
    .map_err(|_| Error::from_reason(format!("Invalid port: {}", options.port)))?;
  let config = client_config(&options)?;
  let servername = options
    .servername
    .clone()
    .unwrap_or_else(|| options.host.clone());
  let limit = Duration::from_millis(options.timeout.unwrap_or(10_000).max(1) as u64);

  let connect = async {
    let address: SocketAddr = tokio::net::lookup_host((options.host.as_str(), port))
      .await
      .map_err(|e| Error::from_reason(format!("Cannot resolve {}: {e}", options.host)))?
      .next()
      .ok_or_else(|| Error::from_reason(format!("Cannot resolve {}", options.host)))?;
    let local: SocketAddr = if address.is_ipv4() {
      ([0, 0, 0, 0], 0).into()
    } else {
      ([0u16; 8], 0).into()
    };
    let endpoint = quinn::Endpoint::client(local)
      .map_err(|e| Error::from_reason(format!("Cannot open a UDP socket: {e}")))?;
    let connection = endpoint
      .connect_with(config, address, &servername)
      .map_err(|e| Error::from_reason(format!("Cannot connect: {e}")))?
      .await
      .map_err(|e| Error::from_reason(format!("Cannot connect: {e}")))?;
    // No grease frames: every clone of the request sender would send one
    // with its first request, and a server only ignores so many of them
    // (h3: 4,096 a second on a connection)
    let mut builder = h3::client::builder();
    builder.send_grease(false);
    let (mut driver, send) = builder
      .build::<_, _, Bytes>(h3_quinn::Connection::new(connection.clone()))
      .await
      .map_err(|e| Error::from_reason(format!("Cannot open the HTTP/3 connection: {e}")))?;
    // The connection's own streams. It ends when the connection does, or
    // when the server said to leave (GOAWAY) and nothing is in flight:
    // the connection is then closed from here.
    let driven = connection.clone();
    crate::outlined::spawn(async move {
      let _ = poll_fn(|cx| driver.poll_close(cx)).await;
      driven.close(NO_ERROR.into(), b"");
    });
    Ok::<_, Error>((endpoint, connection, send))
  };
  let (endpoint, connection, send) = tokio::time::timeout(limit, connect)
    .await
    .map_err(|_| Error::from_reason("Cannot connect: timed out"))??;
  Ok(Http3Session {
    send: std::sync::Mutex::new(Some(send)),
    connection,
    endpoint,
    authority: format!("{servername}:{port}").into(),
  })
}

/// The sending half of a request whose body is not whole yet. Dropped as
/// it is, with the call that was sending, it is reset: quinn ends a
/// stream that is dropped, and that end would come in the middle of a
/// frame, which is an error of the connection for the server
/// (H3_FRAME_ERROR), or after a part of the body that the server would
/// take for all of it.
struct Unfinished(Option<ClientSend>);

impl Unfinished {
  fn stream(&mut self) -> &mut ClientSend {
    self.0.as_mut().expect("taken only by finished()")
  }

  /// The body is whole, or goes on with `write()`
  fn finished(mut self) -> ClientSend {
    self.0.take().expect("taken only here")
  }
}

impl Drop for Unfinished {
  fn drop(&mut self) {
    if let Some(mut send) = self.0.take() {
      send.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
    }
  }
}

fn failed(error: h3::error::StreamError) -> Error {
  Error::from_reason(format!("Request failed: {error}"))
}

/// Takes what of a body is there without waiting, after `data`, up to
/// about `READ_SIZE`. true: the body is over.
async fn available(recv: &mut ClientRecv, data: &mut Vec<u8>) -> Result<bool> {
  poll_fn(|cx| {
    while data.len() < READ_SIZE {
      match recv.poll_recv_data(cx) {
        Poll::Ready(Ok(Some(mut chunk))) => {
          while chunk.has_remaining() {
            let part = chunk.chunk();
            data.extend_from_slice(part);
            let length = part.len();
            chunk.advance(length);
          }
        }
        Poll::Ready(Ok(None)) => return Poll::Ready(Ok(true)),
        Poll::Ready(Err(error)) => return Poll::Ready(Err(failed(error))),
        // The next read waits for it
        Poll::Pending => break,
      }
    }
    Poll::Ready(Ok(false))
  })
  .await
}

#[napi]
impl Http3Exchange {
  /// Gives up both halves that no call is using: the server is told to
  /// stop sending, and that the request body will not come
  fn give_up(&self) {
    self.sender.lock().unwrap().take();
    if let Ok(mut send) = self.send.try_lock() {
      if let Some(mut send) = send.take() {
        send.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
      }
    }
    if let Ok(mut recv) = self.recv.try_lock() {
      if let Some(mut recv) = recv.take() {
        recv.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
      }
    }
  }

  /// `work`, unless the exchange is cancelled first: the half that `work`
  /// was using is then given up from here
  async fn unless_cancelled<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
    let mut cancelled = self.cancelled.subscribe();
    let done = tokio::select! {
      biased;
      _ = cancelled.wait_for(|cancelled| *cancelled) => None,
      done = work => Some(done),
    };
    // A cancel() that came while `work` was being polled for the last time
    // found its half taken, and `work` did not see it: the half is free
    // now, and it is given up here. Without this nobody would stop the
    // stream, and it would stay open until the connection idles out.
    match done {
      Some(done) if !*self.cancelled.borrow() => done,
      _ => {
        self.give_up();
        Err(Error::from_reason("The request was cancelled"))
      }
    }
  }

  /// Sends the head of the request, `body` after it, and with `end`
  /// nothing more
  async fn begin(
    &self,
    method: String,
    path: String,
    headers: Vec<String>,
    body: Option<Buffer>,
    end: bool,
  ) -> Result<()> {
    if self.opened.swap(true, Ordering::Relaxed) {
      return Err(Error::from_reason("The request was sent already"));
    }
    let mut sender = self
      .sender
      .lock()
      .unwrap()
      .take()
      .ok_or_else(|| Error::from_reason("The request was cancelled"))?;
    // Anything else at the start of a path would be read with the
    // authority: `@other.example/` names another server
    if !path.starts_with('/') {
      return Err(Error::from_reason(
        "Invalid request: the path must start with '/'",
      ));
    }
    let mut request = Request::builder()
      .method(method.as_str())
      .uri(format!("https://{}{}", self.authority, path));
    for [name, value] in headers.as_chunks::<2>().0 {
      request = request.header(name.as_str(), value.as_str());
    }
    let request = request
      .body(())
      .map_err(|e| Error::from_reason(format!("Invalid request: {e}")))?;

    let (send, recv) = sender.send_request(request).await.map_err(failed)?.split();
    let mut send = Unfinished(Some(send));
    // Until the exchange is given up (see `sender`)
    *self.sender.lock().unwrap() = Some(sender);
    // From here on there is a response to wait for, whatever becomes of
    // the request body
    *self.recv.lock().await = Some(recv);
    if let Some(body) = body {
      if !body.is_empty() {
        send
          .stream()
          .send_data(Bytes::copy_from_slice(&body))
          .await
          .map_err(failed)?;
      }
    }
    let mut send = send.finished();
    if end {
      send.finish().await.map_err(failed)
    } else {
      *self.send.lock().await = Some(send);
      Ok(())
    }
  }

  async fn head(&self) -> Result<Http3ResponseHead> {
    let mut slot = self.recv.lock().await;
    let recv = slot
      .as_mut()
      .ok_or_else(|| Error::from_reason("The request was not sent"))?;
    let response = recv.recv_response().await.map_err(failed)?;
    let mut data = Vec::new();
    let ended = available(recv, &mut data).await?;
    if ended {
      slot.take();
    }
    let mut headers = Vec::with_capacity(response.headers().len() * 2);
    for (name, value) in response.headers() {
      headers.push(name.as_str().to_string());
      headers.push(String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
    Ok(Http3ResponseHead {
      status: response.status().as_u16() as u32,
      headers,
      body: (!data.is_empty()).then(|| data.into()),
      ended,
    })
  }

  /// Sends a request whose body is `body`, or that has none, and waits for
  /// the head of its response
  async fn whole(
    &self,
    method: String,
    path: String,
    headers: Vec<String>,
    body: Option<Buffer>,
  ) -> Result<Http3ResponseHead> {
    let sent = self.begin(method, path, headers, body, true).await;
    let opened = self.recv.lock().await.is_some();
    match sent {
      Err(sending) if !opened => Err(sending),
      // A server may answer a request it has not read to its end, and say
      // that it will not: the response is what counts then
      sent => match (self.head().await, sent) {
        (Ok(head), _) => Ok(head),
        (Err(_), Err(sending)) => Err(sending),
        (Err(receiving), Ok(())) => Err(receiving),
      },
    }
  }

  /// Sends the head of a request whose body comes with `write()` and
  /// `end()`
  #[napi]
  pub async fn open(&self, method: String, path: String, headers: Vec<String>) -> Result<()> {
    self
      .unless_cancelled(self.begin(method, path, headers, None, false))
      .await
  }

  /// Sends more of the request body. Resolves when it was handed to the
  /// connection, which takes no more than the server lets it send.
  ///
  /// `timeout`: the most milliseconds the connection may take none of it
  /// (0 or none: no limit). false: that time is over. The request is then
  /// reset; a server that reads nothing would hold it for ever.
  #[napi]
  pub async fn write(&self, chunk: Buffer, timeout: Option<u32>) -> Result<bool> {
    let limit = timeout
      .filter(|timeout| *timeout > 0)
      .map(|timeout| Duration::from_millis(timeout as u64));
    self
      .unless_cancelled(async {
        let mut slot = self.send.lock().await;
        let send = slot
          .as_mut()
          .ok_or_else(|| Error::from_reason("The request body is over"))?;
        // In parts, so that the time is the time of a part: how long a
        // chunk of any size may take, nobody knows
        for part in chunk.chunks(WRITE_SIZE) {
          let sending = send.send_data(Bytes::copy_from_slice(part));
          let sent = match limit {
            Some(limit) => match tokio::time::timeout(limit, sending).await {
              Ok(sent) => sent,
              Err(_) => {
                if let Some(mut send) = slot.take() {
                  send.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                }
                return Ok(false);
              }
            },
            None => sending.await,
          };
          if let Err(error) = sent {
            slot.take();
            return Err(failed(error));
          }
        }
        Ok(true)
      })
      .await
  }

  /// Ends the request body
  #[napi]
  pub async fn end(&self) -> Result<()> {
    self
      .unless_cancelled(async {
        match self.send.lock().await.take() {
          Some(mut send) => send.finish().await.map_err(failed),
          None => Err(Error::from_reason("The request body is over")),
        }
      })
      .await
  }

  /// Resolves with the head of the response, after `open()`
  #[napi]
  pub async fn response(&self) -> Result<Http3ResponseHead> {
    self.unless_cancelled(self.head()).await
  }

  /// Resolves with more of the response body, as soon as there is some,
  /// or with null at its end
  #[napi]
  pub async fn read(&self) -> Result<Option<Buffer>> {
    self
      .unless_cancelled(async {
        let mut slot = self.recv.lock().await;
        let Some(recv) = slot.as_mut() else {
          return Ok(None);
        };
        let mut data = Vec::new();
        match recv.recv_data().await.map_err(failed)? {
          Some(mut chunk) => {
            data.reserve(chunk.remaining());
            while chunk.has_remaining() {
              let part = chunk.chunk();
              data.extend_from_slice(part);
              let length = part.len();
              chunk.advance(length);
            }
          }
          None => {
            slot.take();
            return Ok(None);
          }
        }
        if available(recv, &mut data).await? {
          slot.take();
        }
        Ok(Some(data.into()))
      })
      .await
  }

  /// Gives the exchange up: the calls in flight fail, the server is told
  /// to stop sending and that no more of the request will come. Nothing
  /// happens to an exchange that is over.
  #[napi]
  pub fn cancel(&self) {
    self.cancelled.send_replace(true);
    self.give_up();
  }
}

impl Drop for Http3Exchange {
  fn drop(&mut self) {
    self.give_up();
  }
}

#[napi]
impl Http3Session {
  /// A request to send on this connection, with a body that comes in
  /// parts: `open()`, `write()`, `end()` and `response()`
  #[napi]
  pub fn exchange(&self) -> Result<Http3Exchange> {
    let sender = self
      .send
      .lock()
      .unwrap()
      .clone()
      .ok_or_else(|| Error::from_reason("The connection is closed"))?;
    Ok(Http3Exchange {
      sender: std::sync::Mutex::new(Some(sender)),
      opened: AtomicBool::new(false),
      authority: self.authority.clone(),
      send: tokio::sync::Mutex::new(None),
      recv: tokio::sync::Mutex::new(None),
      cancelled: tokio::sync::watch::Sender::new(false),
    })
  }

  /// Sends a request whose body is `body`, or that has none, and resolves
  /// with the head of its response and what of its body came with it: a
  /// small response takes this one call. `headers`: names and values, in
  /// turn. `timeout`: the most milliseconds the head may take (0 or none:
  /// no limit); the request fails after that, and its stream is given up.
  #[napi]
  pub async fn request(
    &self,
    method: String,
    path: String,
    headers: Vec<String>,
    body: Option<Buffer>,
    timeout: Option<u32>,
  ) -> Result<Http3Answer> {
    let exchange = self.exchange()?;
    let answer = exchange.whole(method, path, headers, body);
    let head = match timeout.filter(|timeout| *timeout > 0) {
      Some(timeout) => tokio::time::timeout(Duration::from_millis(timeout as u64), answer)
        .await
        .map_err(|_| {
          Error::from_reason(format!(
            "Response timed out after {timeout} ms (headersTimeout)"
          ))
        })?,
      None => answer.await,
    }?;
    Ok(Http3Answer {
      status: head.status,
      headers: head.headers,
      body: head.body,
      exchange: (!head.ended).then_some(exchange),
    })
  }

  /// Closes the connection. Requests in flight fail.
  #[napi]
  pub async fn close(&self) -> Result<()> {
    self.send.lock().unwrap().take();
    self.connection.close(NO_ERROR.into(), b"");
    // Until the server has heard, or will not
    self.endpoint.wait_idle().await;
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  const KEY: &str = include_str!("../__test__/fixtures/leaf-key.pem");
  const CERT: &str = include_str!("../__test__/fixtures/leaf-cert.pem");
  const CA: &str = include_str!("../__test__/fixtures/ca-cert.pem");

  fn options(ca: Option<&str>, reject_unauthorized: Option<bool>) -> Http3ConnectOptions {
    Http3ConnectOptions {
      host: "localhost".to_string(),
      port: 443,
      servername: None,
      ca: ca.map(str::to_string),
      reject_unauthorized,
      timeout: None,
    }
  }

  #[test]
  fn alt_svc_names_the_port() {
    assert_eq!(alt_svc(8443), "h3=\":8443\"; ma=86400");
  }

  #[test]
  fn a_server_config_from_a_key_and_a_certificate() {
    let (certs, key) = crate::tls_identity(KEY, CERT).unwrap();
    assert!(server_config(certs, key).is_ok());
  }

  #[test]
  fn a_server_config_needs_the_key_of_the_certificate() {
    let other = include_str!("../__test__/fixtures/localhost-key.pem");
    let (certs, key) = crate::tls_identity(other, CERT).unwrap();
    assert!(server_config(certs, key).is_err());
  }

  #[test]
  fn a_client_needs_roots_unless_it_accepts_any_certificate() {
    assert!(client_config(&options(Some(CA), None)).is_ok());
    assert!(client_config(&options(None, Some(false))).is_ok());
    assert!(client_config(&options(None, None)).is_err());
    assert!(client_config(&options(Some("not a certificate"), None)).is_err());
  }

  /// A request body, as the handler reads it: a chunk read ahead comes
  /// first, and the end is the end
  #[tokio::test]
  async fn a_server_and_a_client_exchange_a_request() {
    let (certs, key) = crate::tls_identity(KEY, CERT).unwrap();
    let endpoint = quinn::Endpoint::server(
      server_config(certs, key).unwrap(),
      ([127, 0, 0, 1], 0).into(),
    )
    .unwrap();
    let port = endpoint.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
      let connection = endpoint.accept().await.unwrap().await.unwrap();
      let mut h3 = h3::server::builder()
        .build::<_, Bytes>(h3_quinn::Connection::new(connection))
        .await
        .unwrap();
      let resolver = h3.accept().await.unwrap().unwrap();
      let (request, stream) = resolver.resolve_request().await.unwrap();
      let (mut send, recv) = stream.split();
      let mut body = RequestBody {
        recv,
        first: Some(Bytes::from_static(b"ahead:")),
        done: false,
      };
      assert!(!body.is_end_stream());
      let mut received = Vec::new();
      while let Some(frame) = body.frame().await {
        received.extend_from_slice(&frame.unwrap().into_data().unwrap());
      }
      assert!(body.is_end_stream());
      let response = Response::builder()
        .status(201)
        .header("connection", "keep-alive")
        .header("x-path", request.uri().path())
        .body(BodyExt::boxed(
          http_body_util::Full::new(Bytes::from(received)).map_err(|never| match never {}),
        ))
        .unwrap();
      respond(&mut send, Ok(response), false).await;
      // Until the client has it all
      let _ = h3.accept().await;
    });

    let mut connect = options(Some(CA), None);
    connect.host = "127.0.0.1".to_string();
    connect.port = port as u32;
    connect.servername = Some("localhost".to_string());
    let session = http3_connect(connect).await.unwrap();
    let response = session
      .request(
        "POST".to_string(),
        "/thing".to_string(),
        vec!["x-test".to_string(), "1".to_string()],
        Some(b"a body".to_vec().into()),
        Some(10_000),
      )
      .await
      .unwrap();
    assert_eq!(response.status, 201);
    // What came with the head, and the rest when there is one
    let mut body = response.body.map(|body| body.to_vec()).unwrap_or_default();
    if let Some(exchange) = &response.exchange {
      while let Some(more) = exchange.read().await.unwrap() {
        body.extend_from_slice(&more);
      }
    }
    assert_eq!(body, b"ahead:a body");
    let headers: Vec<_> = response
      .headers
      .chunks(2)
      .map(|h| (h[0].as_str(), h[1].as_str()))
      .collect();
    assert!(headers.contains(&("x-path", "/thing")));
    assert!(headers.contains(&("content-length", "12")));
    assert!(headers.iter().any(|(name, _)| *name == "date"));
    assert!(!headers.iter().any(|(name, _)| *name == "connection"));
    session.close().await.unwrap();
    server.await.unwrap();
  }

  /// A request that is given up while its body is being sent is reset. A
  /// stream that ended there would end in the middle of a frame, which is
  /// an error of the whole connection (H3_FRAME_ERROR): the other requests
  /// of the session would fail with it.
  #[tokio::test]
  async fn a_request_given_up_while_its_body_is_sent_is_reset() {
    let (certs, key) = crate::tls_identity(KEY, CERT).unwrap();
    let mut config = server_config(certs, key).unwrap();
    // A server that lets a client send a kilobyte of what it does not read
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window(1024u32.into());
    config.transport_config(Arc::new(transport));
    let endpoint = quinn::Endpoint::server(config, ([127, 0, 0, 1], 0).into()).unwrap();
    let port = endpoint.local_addr().unwrap().port();
    let (given_up, when_given_up) = tokio::sync::oneshot::channel::<()>();

    // → how the body of the first request ended
    let server = tokio::spawn(async move {
      let connection = endpoint.accept().await.unwrap().await.unwrap();
      let mut h3 = h3::server::builder()
        .build::<_, Bytes>(h3_quinn::Connection::new(connection))
        .await
        .unwrap();
      let resolver = h3.accept().await.unwrap().unwrap();
      let (_request, stream) = resolver.resolve_request().await.unwrap();
      let (_send, mut recv) = stream.split();
      when_given_up.await.unwrap();
      let body = loop {
        match recv.recv_data().await {
          Ok(Some(_)) => {}
          Ok(None) => break "whole".to_string(),
          Err(error) => break error.to_string(),
        }
      };
      // The connection goes on with the next request
      if let Ok(Some(resolver)) = h3.accept().await {
        let (_request, stream) = resolver.resolve_request().await.unwrap();
        let (mut send, _recv) = stream.split();
        let response = Response::builder()
          .status(204)
          .body(BodyExt::boxed(
            http_body_util::Empty::<Bytes>::new().map_err(|never| match never {}),
          ))
          .unwrap();
        respond(&mut send, Ok(response), false).await;
        // Until the client has it all
        let _ = h3.accept().await;
      }
      body
    });

    let mut connect = options(Some(CA), None);
    connect.host = "127.0.0.1".to_string();
    connect.port = port as u32;
    connect.servername = Some("localhost".to_string());
    let session = http3_connect(connect).await.unwrap();
    let answer = session
      .request(
        "POST".to_string(),
        "/".to_string(),
        Vec::new(),
        Some(vec![b'b'; 60_000].into()),
        Some(300),
      )
      .await;
    assert!(answer.err().unwrap().reason.contains("headersTimeout"));
    given_up.send(()).unwrap();
    let next = session
      .request(
        "GET".to_string(),
        "/".to_string(),
        Vec::new(),
        None,
        Some(5000),
      )
      .await;
    assert_eq!(
      next.map(|answer| answer.status).map_err(|e| e.reason),
      Ok(204)
    );
    session.close().await.unwrap();
    let body = server.await.unwrap();
    assert!(
      body.contains("H3_REQUEST_CANCELLED"),
      "the body ended with: {body}"
    );
  }
}
