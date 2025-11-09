#![deny(clippy::all)]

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
use napi::threadsafe_function::ThreadsafeFunctionCallMode;
use napi_derive::napi;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::{Mutex, watch, oneshot};

// Type alias for the request handler function
type RequestHandlerFn = Box<dyn Fn(HttpRequest, HttpResponse) + Send + Sync>;

// Data structure to pass through ThreadsafeFunction
struct RequestData {
  method: String,
  url: String,
  headers: HashMap<String, String>,
  response: HttpResponse,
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
  headers: HashMap<String, String>,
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
    self.headers.clone()
  }
}

// HttpResponse represents an outgoing HTTP response
#[napi]
pub struct HttpResponse {
  status_code: Arc<Mutex<u16>>,
  headers: Arc<Mutex<HashMap<String, String>>>,
  body: Arc<Mutex<Option<String>>>,
  done_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

#[napi]
impl HttpResponse {
  fn new() -> Self {
    Self {
      status_code: Arc::new(Mutex::new(200)),
      headers: Arc::new(Mutex::new(HashMap::new())),
      body: Arc::new(Mutex::new(None)),
      done_tx: Arc::new(Mutex::new(None)),
    }
  }

  #[napi(setter)]
  pub fn set_status_code(&self, status: u16) {
    let mut status_code = self.status_code.blocking_lock();
    *status_code = status;
  }

  #[napi]
  pub fn set_header(&self, name: String, value: String) {
    let mut headers = self.headers.blocking_lock();
    headers.insert(name.to_lowercase(), value);
  }

  #[napi]
  pub fn end(&self, data: Option<String>) {
    let mut body = self.body.blocking_lock();
    *body = data;
    drop(body);

    // Signal that the response is complete
    let mut done_tx = self.done_tx.blocking_lock();
    if let Some(tx) = done_tx.take() {
      let _ = tx.send(());
    }
  }

  async fn build(&self) -> Response<Full<Bytes>> {
    let status_code = *self.status_code.lock().await;
    let headers = self.headers.lock().await.clone();
    let body = self.body.lock().await.clone();

    let mut response = Response::builder().status(status_code);

    for (name, value) in headers {
      response = response.header(name, value);
    }

    let body_bytes = body.unwrap_or_default();
    response.body(Full::new(Bytes::from(body_bytes))).unwrap()
  }
}

impl Clone for HttpResponse {
  fn clone(&self) -> Self {
    Self {
      status_code: Arc::clone(&self.status_code),
      headers: Arc::clone(&self.headers),
      body: Arc::clone(&self.body),
      done_tx: Arc::clone(&self.done_tx),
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
  request_handler: Arc<RequestHandlerFn>,
  shutdown_tx: Arc<Mutex<Option<watch::Sender<bool>>>>,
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

    // Start accepting connections in the background
    let listener_clone = self.listener.clone();
    let request_handler = self.request_handler.clone();
    let runtime = self.runtime.clone();

    runtime.spawn(async move {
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
            let handler = request_handler.clone();

            tokio::spawn(async move {
              let service = service_fn(move |req: Request<Incoming>| {
                let handler = handler.clone();
                async move {
                  let method = req.method().to_string();
                  let uri = req.uri().to_string();

                  let mut headers = HashMap::new();
                  for (name, value) in req.headers() {
                    if let Ok(value_str) = value.to_str() {
                      headers.insert(name.to_string(), value_str.to_string());
                    }
                  }

                  let http_request = HttpRequest {
                    method,
                    url: uri,
                    headers,
                  };

                  let http_response = HttpResponse::new();
                  let response_clone = http_response.clone();

                  // Create oneshot channel for callback completion
                  let (done_tx, done_rx) = oneshot::channel();

                  // Set the done channel on the response before calling handler
                  {
                    let mut done_tx_lock = http_response.done_tx.lock().await;
                    *done_tx_lock = Some(done_tx);
                  }

                  // Call JavaScript handler via the closure
                  (*handler)(http_request, http_response);

                  // Wait for callback to complete (signaled when res.end() is called)
                  let _ = done_rx.await;

                  Ok::<_, hyper::Error>(response_clone.build().await)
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
pub fn create_server(#[napi(ts_arg_type = "(...args: [HttpRequest, HttpResponse]) => void")] callback: Function<'static>) -> Result<HttpServer> {
  let runtime = Arc::new(
    tokio::runtime::Builder::new_multi_thread()
      .enable_all()
      .build()
      .map_err(|e| Error::from_reason(format!("Failed to create tokio runtime: {}", e)))?,
  );

  let tsfn = callback
    .build_threadsafe_function()
    .build_callback(|ctx: napi::threadsafe_function::ThreadsafeCallContext<RequestData>|  {
      let data = ctx.value;
      // Create class instances with the proper env lifetime
      let req = HttpRequest {
        method: data.method,
        url: data.url,
        headers: data.headers,
      };
      let req_instance = HttpRequest::into_instance(req, &ctx.env)?;
      let res_instance = HttpResponse::into_instance(data.response, &ctx.env)?;

      // Use unsafe to get raw values and create Unknown instances
      let req_raw = req_instance.raw();
      let res_raw = res_instance.raw();

      unsafe {
        let raw_env = ctx.env.raw();
        let req_unknown = napi::bindgen_prelude::Unknown::from_raw_unchecked(raw_env, req_raw);
        let res_unknown = napi::bindgen_prelude::Unknown::from_raw_unchecked(raw_env, res_raw);
        Ok(vec![req_unknown, res_unknown])
      }
    })?;

  let handler: RequestHandlerFn = Box::new(move |req: HttpRequest, res: HttpResponse| {
    let data = RequestData {
      method: req.method,
      url: req.url,
      headers: req.headers,
      response: res,
    };
    tsfn.call(data, ThreadsafeFunctionCallMode::Blocking);
  });

  Ok(HttpServer {
    runtime,
    listener: Arc::new(Mutex::new(None)),
    address: Arc::new(Mutex::new(None)),
    request_handler: Arc::new(handler),
    shutdown_tx: Arc::new(Mutex::new(None)),
  })
}
