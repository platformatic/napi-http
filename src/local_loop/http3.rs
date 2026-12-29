//! HTTP/3 for the local transport: h3 over quinn's QUIC, on the thread's
//! event loop.
//!
//! quinn's endpoint and its connections are tasks of the loop, like the TCP
//! connections: the UDP socket wakes it through the same event fd. A
//! request goes to JS through `batch::handle`, the way of the HTTP/1.1 and
//! HTTP/2 requests, and its response comes back the same way: what differs
//! is where the request body comes from and where the response goes
//! (crate::http3, shared with the thread transport).

use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::watch;

use super::{batch, ActiveConnection, ConnectionSettings, Shutdown};
use crate::http3::{read_request, respond, Resolver, GOAWAY_LINGER, NO_ERROR};

/// The QUIC endpoint of a server on `socket`. Called inside the runtime's
/// context: the socket is registered with it, and quinn's driver spawned.
pub(super) fn endpoint(
  socket: std::net::UdpSocket,
  config: quinn::ServerConfig,
) -> std::io::Result<quinn::Endpoint> {
  quinn::Endpoint::new(
    quinn::EndpointConfig::default(),
    Some(config),
    socket,
    Arc::new(quinn::TokioRuntime),
  )
}

/// Serves HTTP/3 on `endpoint` until server `server` closes.
///
/// localClose() counts the endpoint as one more connection of the server
/// (see `Server::http3`): the server is closed for JS once the UDP socket
/// is, after the last HTTP/3 connection ended.
pub(super) async fn serve(
  endpoint: quinn::Endpoint,
  server: u32,
  mut shutdown: watch::Receiver<Shutdown>,
  settings: ConnectionSettings,
) {
  let closed = loop {
    let incoming = tokio::select! {
      incoming = endpoint.accept() => incoming,
      closing = shutdown.wait_for(|shutdown| shutdown.closing) => break closing.is_ok(),
    };
    let Some(incoming) = incoming else {
      // The endpoint is gone: nothing is left for localClose() to wait for
      super::http3_ended(server);
      return;
    };
    let active = ActiveConnection::new(server);
    tokio::task::spawn_local(serve_connection(
      incoming,
      server,
      shutdown.clone(),
      settings,
      active,
    ));
  };
  if !closed {
    // The server is gone without having closed: the runtime is going
    return;
  }
  // What localClose() counted, released when this returns
  let _counted = ActiveConnection(server);
  // Like http.Server.close(): no new connection; the open ones end as the
  // server closes them (see serve_connection)
  endpoint.set_server_config(None);
  endpoint.wait_idle().await;
  drop(endpoint);
  // quinn's driver closes the socket when it runs next, and dropping the
  // endpoint woke it: after that the port is free
  tokio::task::yield_now().await;
  tokio::task::yield_now().await;
}

async fn serve_connection(
  incoming: quinn::Incoming,
  server: u32,
  mut closed: watch::Receiver<Shutdown>,
  settings: ConnectionSettings,
  active: ActiveConnection,
) {
  let _active = active;
  let Shutdown {
    closing,
    drop_all: dropped,
  } = *closed.borrow_and_update();
  let Ok(connection) = incoming.await else {
    return;
  };
  let mut builder = h3::server::builder();
  if settings.max_header_size != 0 {
    builder.max_field_section_size(settings.max_header_size as u64);
  }
  let Ok(mut h3) = builder
    .build::<_, Bytes>(h3_quinn::Connection::new(connection.clone()))
    .await
  else {
    return;
  };
  // h3 holds a head to maxHeaderSize itself, as hyper does for HTTP/2
  let peer = batch::ConnectionPeer::with_limits(
    Some(connection.remote_address()),
    settings.max_requests,
    0,
    settings.max_body,
    None,
  );
  let mut requests = tokio::task::JoinSet::new();

  // GOAWAY was sent: the requests in flight finish, no new one is taken
  let mut going_away = false;
  let mut last_response: Option<tokio::time::Instant> = None;
  if closing {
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
          requests.spawn_local(serve_request(resolver, server, peer.clone()));
        }
        // The client closed the connection, or broke the protocol
        Ok(None) | Err(_) => break,
      },
      Some(_) = requests.join_next(), if !requests.is_empty() => {
        last_response = Some(tokio::time::Instant::now());
      }
      changed = closed.changed() => {
        if changed.is_err() {
          break;
        }
        let Shutdown { closing, drop_all } = *closed.borrow_and_update();
        // closeAllConnections(): the connection goes with its requests
        if drop_all != dropped {
          break;
        }
        // The server closed: the connection does too, once its requests
        // are answered
        if closing && !going_away {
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
  peer.close();
  connection.close(NO_ERROR.into(), b"");
}

async fn serve_request(resolver: Resolver, server: u32, peer: Rc<batch::ConnectionPeer>) {
  let Some((request, mut send, head_only)) = read_request(resolver).await else {
    return;
  };
  let request = request.map(|body| batch::RequestBody::Http3(Box::new(body)));
  let response = batch::handle(server, peer, request).await;
  respond(&mut send, response, head_only).await
}
