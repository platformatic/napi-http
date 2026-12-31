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

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::Ordering;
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

#[napi(object)]
pub struct Http3Response {
  pub status: u32,
  /// Names and values, in turn
  pub headers: Vec<String>,
  pub body: Buffer,
}

/// An HTTP/3 connection to a server. Its requests run at the same time.
#[napi]
pub struct Http3Session {
  send: std::sync::Mutex<Option<h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>>>,
  connection: quinn::Connection,
  endpoint: quinn::Endpoint,
  authority: String,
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
    authority: format!("{servername}:{port}"),
  })
}

#[napi]
impl Http3Session {
  /// Sends a request and resolves with the whole response. `headers`:
  /// names and values, in turn.
  ///
  /// The response is read into memory, and the server says how much of
  /// it there is and when: `timeout` is the most milliseconds the whole
  /// exchange may take, and `max_response_size` the most bytes of the
  /// response body (0 or none: no limit). The request fails over either,
  /// and its stream is given up; the connection goes on.
  #[napi]
  pub async fn request(
    &self,
    method: String,
    path: String,
    headers: Vec<String>,
    body: Option<Buffer>,
    timeout: Option<u32>,
    max_response_size: Option<f64>,
  ) -> Result<Http3Response> {
    let exchange = self.exchange(method, path, headers, body, max_response_size);
    match timeout.filter(|timeout| *timeout > 0) {
      // Dropping the exchange resets its stream
      Some(timeout) => tokio::time::timeout(Duration::from_millis(timeout as u64), exchange)
        .await
        .map_err(|_| Error::from_reason(format!("Request timed out after {timeout} ms")))?,
      None => exchange.await,
    }
  }

  async fn exchange(
    &self,
    method: String,
    path: String,
    headers: Vec<String>,
    body: Option<Buffer>,
    max_response_size: Option<f64>,
  ) -> Result<Http3Response> {
    let limit = max_response_size
      .filter(|limit| *limit > 0.0)
      .map_or(u64::MAX, |limit| limit as u64);
    let too_large = || {
      Error::from_reason(format!(
        "Response body larger than maxResponseSize ({limit} bytes)"
      ))
    };
    let mut send = self
      .send
      .lock()
      .unwrap()
      .clone()
      .ok_or_else(|| Error::from_reason("The connection is closed"))?;
    let failed = |e: h3::error::StreamError| Error::from_reason(format!("Request failed: {e}"));

    let mut request = Request::builder()
      .method(method.as_str())
      .uri(format!("https://{}{}", self.authority, path));
    for [name, value] in headers.as_chunks::<2>().0 {
      request = request.header(name.as_str(), value.as_str());
    }
    let request = request
      .body(())
      .map_err(|e| Error::from_reason(format!("Invalid request: {e}")))?;

    let mut stream = send.send_request(request).await.map_err(failed)?;
    if let Some(body) = body {
      if !body.is_empty() {
        stream
          .send_data(Bytes::copy_from_slice(&body))
          .await
          .map_err(failed)?;
      }
    }
    stream.finish().await.map_err(failed)?;

    let response = stream.recv_response().await.map_err(failed)?;
    // What the server says it will send is enough to refuse it
    let announced = response
      .headers()
      .get(hyper::header::CONTENT_LENGTH)
      .and_then(|value| value.to_str().ok())
      .and_then(|value| value.parse::<u64>().ok());
    if announced.is_some_and(|length| length > limit) {
      stream.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
      return Err(too_large());
    }
    let mut received = BytesMut::new();
    while let Some(mut chunk) = stream.recv_data().await.map_err(failed)? {
      if (received.len() + chunk.remaining()) as u64 > limit {
        // The server stops sending, and what came is dropped
        stream.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
        return Err(too_large());
      }
      while chunk.has_remaining() {
        let part = chunk.chunk();
        received.extend_from_slice(part);
        let length = part.len();
        chunk.advance(length);
      }
    }
    let mut headers = Vec::with_capacity(response.headers().len() * 2);
    for (name, value) in response.headers() {
      headers.push(name.as_str().to_string());
      headers.push(String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
    Ok(Http3Response {
      status: response.status().as_u16() as u32,
      headers,
      body: received.to_vec().into(),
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
        Some(1024.0),
      )
      .await
      .unwrap();
    assert_eq!(response.status, 201);
    assert_eq!(&response.body[..], b"ahead:a body");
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
}
