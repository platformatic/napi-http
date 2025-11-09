#![deny(clippy::all)]

// V3: Polling-based architecture - eliminates ThreadsafeFunction overhead
//
// JavaScript explicitly polls for requests instead of being called back.
// This removes cross-thread callback overhead entirely.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::{Mutex, Notify, oneshot, watch};

// Helper function to intern common HTTP methods
fn intern_method(method: &hyper::Method) -> String {
  match method {
    &hyper::Method::GET => "GET".to_string(),
    &hyper::Method::POST => "POST".to_string(),
    &hyper::Method::PUT => "PUT".to_string(),
    &hyper::Method::DELETE => "DELETE".to_string(),
    &hyper::Method::HEAD => "HEAD".to_string(),
    &hyper::Method::OPTIONS => "OPTIONS".to_string(),
    &hyper::Method::PATCH => "PATCH".to_string(),
    _ => method.as_str().to_string(),
  }
}

#[napi]
pub fn plus_100(input: u32) -> u32 {
  input + 100
}

// Response data structure
struct ResponseData {
  status_code: u16,
  headers: HashMap<String, String>,
  body: Bytes,
}

// Pending request waiting in queue
struct PendingRequest {
  method: String,
  url: String,
  headers_vec: Vec<(String, String)>,
  response_tx: oneshot::Sender<ResponseData>,
}

// HttpRequest represents a request pulled from the queue
#[napi]
pub struct HttpRequest {
  method: String,
  url: String,
  headers_vec: Vec<(String, String)>,
  response_tx: Arc<Mutex<Option<oneshot::Sender<ResponseData>>>>,
}

#[napi]
impl HttpRequest {
  #[napi(getter)]
  pub fn method(&self) -> String {
    self.method.clone()
  }

  #[napi(getter)]
  pub fn url(&self) -> String {
    self.url.clone()
  }

  #[napi(getter)]
  pub fn headers(&self) -> HashMap<String, String> {
    self.headers_vec.iter()
      .map(|(k, v)| (k.clone(), v.clone()))
      .collect()
  }

  // JavaScript calls this to send the response
  #[napi]
  pub async fn respond(
    &self,
    status: u32,
    body: String,
    headers: Option<HashMap<String, String>>,
  ) -> Result<()> {
    let response_data = ResponseData {
      status_code: status as u16,
      headers: headers.unwrap_or_default(),
      body: Bytes::from(body),
    };

    let mut tx_lock = self.response_tx.lock().await;
    if let Some(tx) = tx_lock.take() {
      tx.send(response_data)
        .map_err(|_| Error::from_reason("Failed to send response"))?;
      Ok(())
    } else {
      Err(Error::from_reason("Response already sent"))
    }
  }
}

// ServerAddress represents the address information
#[napi(object)]
pub struct ServerAddress {
  pub port: u32,
  pub address: String,
  pub family: String,
}

// HttpServer manages the server and request queue
#[napi]
pub struct HttpServer {
  runtime: Arc<Runtime>,
  listener: Arc<Mutex<Option<TcpListener>>>,
  address: Arc<Mutex<Option<SocketAddr>>>,
  request_queue: Arc<Mutex<VecDeque<PendingRequest>>>,
  notify: Arc<Notify>,
  shutdown_tx: Arc<Mutex<Option<watch::Sender<bool>>>>,
  closed: Arc<Mutex<bool>>,
}

#[napi]
impl HttpServer {
  #[napi]
  pub async fn listen(
    &self,
    port: u32,
    host: Option<String>,
  ) -> Result<()> {
    let host = host.unwrap_or_else(|| "127.0.0.1".to_string());
    let addr = format!("{}:{}", host, port);

    let listener = TcpListener::bind(&addr)
      .await
      .map_err(|e| Error::from_reason(format!("Failed to bind to {}: {}", addr, e)))?;

    let bound_addr = listener
      .local_addr()
      .map_err(|e| Error::from_reason(format!("Failed to get local address: {}", e)))?;

    {
      let mut address_lock = self.address.lock().await;
      *address_lock = Some(bound_addr);
    }

    {
      let mut listener_lock = self.listener.lock().await;
      *listener_lock = Some(listener);
    }

    // Create shutdown channel
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    {
      let mut shutdown_lock = self.shutdown_tx.lock().await;
      *shutdown_lock = Some(shutdown_tx);
    }

    // Start accepting connections
    let listener_clone = self.listener.clone();
    let request_queue = self.request_queue.clone();
    let notify = self.notify.clone();
    let runtime = self.runtime.clone();

    runtime.spawn(async move {
      loop {
        let listener_guard = listener_clone.lock().await;
        let listener = match listener_guard.as_ref() {
          Some(l) => l,
          None => break,
        };

        let accept_result = tokio::select! {
          result = listener.accept() => result,
          _ = shutdown_rx.changed() => {
            drop(listener_guard);
            break;
          }
        };
        drop(listener_guard);

        match accept_result {
          Ok((stream, _)) => {
            let io = TokioIo::new(stream);
            let queue = request_queue.clone();
            let notify = notify.clone();

            tokio::spawn(async move {
              let service = service_fn(move |req: Request<Incoming>| {
                let queue = queue.clone();
                let notify = notify.clone();

                async move {
                  let method = intern_method(req.method());
                  let uri = req.uri().to_string();

                  let mut headers_vec = Vec::new();
                  for (name, value) in req.headers() {
                    if let Ok(value_str) = value.to_str() {
                      headers_vec.push((name.to_string(), value_str.to_string()));
                    }
                  }

                  // Create response channel
                  let (response_tx, response_rx) = oneshot::channel();

                  // Push to queue
                  {
                    let mut queue_guard = queue.lock().await;
                    queue_guard.push_back(PendingRequest {
                      method,
                      url: uri,
                      headers_vec,
                      response_tx,
                    });
                  }

                  // Notify JavaScript that a request is ready
                  notify.notify_one();

                  // Wait for JavaScript to respond
                  let response_data = match response_rx.await {
                    Ok(data) => data,
                    Err(_) => {
                      // Response channel closed, return 500 error
                      return Ok(Response::builder()
                        .status(500)
                        .body(Full::new(Bytes::from("Internal Server Error")))
                        .unwrap());
                    }
                  };

                  // Build response
                  let mut response = Response::builder()
                    .status(response_data.status_code);

                  for (name, value) in response_data.headers {
                    response = response.header(name, value);
                  }

                  Ok::<_, hyper::Error>(response.body(Full::new(response_data.body)).unwrap())
                }
              });

              if let Err(err) = http1::Builder::new().serve_connection(io, service).await {
                eprintln!("Error serving connection: {:?}", err);
              }
            });
          }
          Err(e) => {
            eprintln!("Failed to accept connection: {}", e);
            break;
          }
        }
      }
    });

    Ok(())
  }

  // JavaScript polls this to get the next request
  #[napi]
  pub async fn next_request(&self) -> Result<Option<HttpRequest>> {
    loop {
      // Check if server is closed
      {
        let closed = self.closed.lock().await;
        if *closed {
          return Ok(None);
        }
      }

      // Try to get a request from the queue
      {
        let mut queue = self.request_queue.lock().await;
        if let Some(pending) = queue.pop_front() {
          return Ok(Some(HttpRequest {
            method: pending.method,
            url: pending.url,
            headers_vec: pending.headers_vec,
            response_tx: Arc::new(Mutex::new(Some(pending.response_tx))),
          }));
        }
      }

      // Wait for notification
      self.notify.notified().await;
    }
  }

  #[napi]
  pub fn address(&self) -> Result<ServerAddress> {
    let runtime = self.runtime.clone();
    let address_clone = self.address.clone();

    runtime.block_on(async move {
      let address_lock = address_clone.lock().await;
      match *address_lock {
        Some(addr) => Ok(ServerAddress {
          port: addr.port() as u32,
          address: addr.ip().to_string(),
          family: if addr.is_ipv4() {
            "IPv4".to_string()
          } else {
            "IPv6".to_string()
          },
        }),
        None => Err(Error::from_reason("Server is not listening")),
      }
    })
  }

  #[napi]
  pub async fn close(&self) -> Result<()> {
    // Mark as closed
    {
      let mut closed = self.closed.lock().await;
      *closed = true;
    }

    // Send shutdown signal
    {
      let mut shutdown_lock = self.shutdown_tx.lock().await;
      if let Some(tx) = shutdown_lock.take() {
        let _ = tx.send(true);
      }
    }

    // Notify any waiting next_request() calls
    self.notify.notify_waiters();

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    {
      let mut listener_lock = self.listener.lock().await;
      *listener_lock = None;
    }

    {
      let mut address_lock = self.address.lock().await;
      *address_lock = None;
    }

    Ok(())
  }
}

// Create a server instance
#[napi(js_name = "createServer")]
pub fn create_server() -> Result<HttpServer> {
  let runtime = Arc::new(
    tokio::runtime::Builder::new_multi_thread()
      .enable_all()
      .build()
      .map_err(|e| Error::from_reason(format!("Failed to create tokio runtime: {}", e)))?,
  );

  Ok(HttpServer {
    runtime,
    listener: Arc::new(Mutex::new(None)),
    address: Arc::new(Mutex::new(None)),
    request_queue: Arc::new(Mutex::new(VecDeque::new())),
    notify: Arc::new(Notify::new()),
    shutdown_tx: Arc::new(Mutex::new(None)),
    closed: Arc::new(Mutex::new(false)),
  })
}
