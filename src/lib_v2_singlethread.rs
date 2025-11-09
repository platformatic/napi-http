#![deny(clippy::all)]

// EXPERIMENTAL: Single-threaded architecture to eliminate ThreadsafeFunction overhead
//
// Architecture:
// - Run entire HTTP server on Node.js event loop thread
// - Use tokio::runtime::Builder::new_current_thread()
// - No thread spawning = no ThreadsafeFunction overhead
// - Direct JavaScript function calls on same thread
//
// This matches uWebSockets.js architecture (single-threaded by default)

use std::collections::HashMap;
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
use tokio::sync::{Mutex, watch};
use parking_lot::Mutex as BlockingMutex;

// Helper function to intern common HTTP methods (avoid allocations)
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

// HttpRequest represents an incoming HTTP request
#[napi]
pub struct HttpRequest {
  method: String,
  url: String,
  headers_vec: Vec<(String, String)>,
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
    // Lazy conversion: only create HashMap when accessed
    self.headers_vec.iter()
      .map(|(k, v)| (k.clone(), v.clone()))
      .collect()
  }
}

// ResponseState holds all mutable response data in a single lock
struct ResponseState {
  status_code: u16,
  headers: HashMap<String, String>,
  body: Option<Bytes>,
  completed: bool,
}

// HttpResponse represents an outgoing HTTP response
#[napi]
pub struct HttpResponse {
  state: Arc<BlockingMutex<ResponseState>>,
}

#[napi]
impl HttpResponse {
  fn new() -> Self {
    Self {
      state: Arc::new(BlockingMutex::new(ResponseState {
        status_code: 200,
        headers: HashMap::new(),
        body: None,
        completed: false,
      })),
    }
  }

  #[napi(setter)]
  pub fn set_status_code(&self, status: u16) {
    let mut state = self.state.lock();
    state.status_code = status;
  }

  #[napi]
  pub fn set_header(&self, name: String, value: String) {
    let mut state = self.state.lock();
    state.headers.insert(name.to_lowercase(), value);
  }

  #[napi]
  pub fn end(&self, data: Option<String>) {
    let mut state = self.state.lock();
    state.body = data.map(Bytes::from);
    state.completed = true;
  }

  fn is_completed(&self) -> bool {
    let state = self.state.lock();
    state.completed
  }

  fn build(&self) -> Response<Full<Bytes>> {
    let state = self.state.lock();
    let mut response = Response::builder().status(state.status_code);

    // Iterate headers directly without cloning HashMap
    for (name, value) in &state.headers {
      response = response.header(name, value);
    }

    // Use Bytes directly - clone is cheap (Arc clone internally)
    let body_bytes = state.body.clone().unwrap_or_default();

    response.body(Full::new(body_bytes)).unwrap()
  }
}

impl Clone for HttpResponse {
  fn clone(&self) -> Self {
    Self {
      state: Arc::clone(&self.state),
    }
  }
}

// ServerAddress represents the address information of a listening server
#[napi(object)]
pub struct ServerAddress {
  pub port: u32,
  pub address: String,
  pub family: String,
}

// HttpServer manages the HTTP server instance
#[napi]
pub struct HttpServer {
  runtime: Arc<Runtime>,
  listener: Arc<Mutex<Option<TcpListener>>>,
  address: Arc<Mutex<Option<SocketAddr>>>,
  callback: Arc<BlockingMutex<Option<JsFunction>>>,
  shutdown_tx: Arc<Mutex<Option<watch::Sender<bool>>>>,
}

#[napi]
impl HttpServer {
  #[napi]
  pub async fn listen(
    &self,
    env: Env,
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

    // Start accepting connections - NO spawning to other threads!
    let listener_clone = self.listener.clone();
    let callback = self.callback.clone();

    // Handle connections on CURRENT thread (Node.js event loop)
    loop {
      let listener_guard = listener_clone.lock().await;
      let listener = match listener_guard.as_ref() {
        Some(l) => l,
        None => break,
      };

      // Use tokio::select to listen for both connections and shutdown signal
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
          let callback_ref = callback.clone();
          let env_ref = env.clone();

          // Handle connection on SAME thread - no spawning!
          tokio::task::spawn_local(async move {
            let service = service_fn(move |req: Request<Incoming>| {
              let callback_ref = callback_ref.clone();
              let env_ref = env_ref.clone();

              async move {
                let method = intern_method(req.method());
                let uri = req.uri().to_string();

                // Store headers as Vec
                let mut headers_vec = Vec::new();
                for (name, value) in req.headers() {
                  if let Ok(value_str) = value.to_str() {
                    headers_vec.push((name.to_string(), value_str.to_string()));
                  }
                }

                let http_request = HttpRequest {
                  method,
                  url: uri,
                  headers_vec,
                };

                let http_response = HttpResponse::new();
                let response_for_handler = http_response.clone();

                // Call JavaScript DIRECTLY - no ThreadsafeFunction!
                // We're on the Node.js event loop thread, so this is safe
                {
                  let callback_guard = callback_ref.lock();
                  if let Some(cb) = callback_guard.as_ref() {
                    let req_instance = HttpRequest::into_instance(http_request, &env_ref)?;
                    let res_instance = HttpResponse::into_instance(response_for_handler, &env_ref)?;

                    // Direct call - no queuing, no scheduling overhead!
                    cb.call(None, &[req_instance, res_instance])?;
                  }
                }

                // Wait for response completion (polling - not ideal but simple)
                while !http_response.is_completed() {
                  tokio::time::sleep(tokio::time::Duration::from_micros(10)).await;
                }

                Ok::<_, hyper::Error>(http_response.build())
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

    Ok(())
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
    // Send shutdown signal
    {
      let mut shutdown_lock = self.shutdown_tx.lock().await;
      if let Some(tx) = shutdown_lock.take() {
        let _ = tx.send(true);
      }
    }

    // Give the accept loop a moment to exit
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

// Helper function to create a server
#[napi(js_name = "createServer")]
pub fn create_server(callback: JsFunction) -> Result<HttpServer> {
  // Use CURRENT THREAD runtime - no thread spawning!
  let runtime = Arc::new(
    tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .map_err(|e| Error::from_reason(format!("Failed to create tokio runtime: {}", e)))?,
  );

  Ok(HttpServer {
    runtime,
    listener: Arc::new(Mutex::new(None)),
    address: Arc::new(Mutex::new(None)),
    callback: Arc::new(BlockingMutex::new(Some(callback))),
    shutdown_tx: Arc::new(Mutex::new(None)),
  })
}
