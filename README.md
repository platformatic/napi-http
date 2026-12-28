# napi-http

![CI](https://github.com/platformatic/napi-http/workflows/CI/badge.svg)

An experimental high-performance HTTP server for Node.js, written in Rust on
[tokio](https://tokio.rs) and [hyper](https://hyper.rs) and exposed through
[napi-rs](https://napi.rs). It keeps the familiar `createServer((req, res) => ...)`
programming model while moving HTTP parsing, connection handling, and I/O off
the JavaScript thread.

On a 4-core machine a single napi-http process serves **~4x the throughput of
`node:http`** (~110k vs ~25k req/s hello world) and keeps scaling with cores,
where `node:http` and uWebSockets.js are each pinned to one event loop. See
[benchmarks/README.md](./benchmarks/README.md) for methodology and full
numbers, including single-core results against Bun and uWebSockets.js.

## Usage

```js
const { createServer } = require('napi-http')

const server = createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

await server.listen(3000, '127.0.0.1')
console.log(server.address())

// later
await server.close()
```

For HTTPS, pass node:https-style PEM options: `createServer(handler, { key, cert })`.
Clients that offer HTTP/2 get HTTP/2. With `http3: true` as well, the server
also speaks HTTP/3 (see below).

Runnable examples are in [examples/](./examples/): streaming, HTTPS, HTTP/3,
WebSockets, graceful shutdown, and an unchanged `node:http` application.

`req` exposes `method`, `url`, `headers`, `rawHeaders`, and emits `'data'` /
`'end'` for request bodies. `res` supports `statusCode`, `setHeader()`,
`getHeader()`, `removeHeader()`, `write()` for streaming, and `end()`.
`write()` returns false when the client is not keeping up (more than about
1 MiB of the response is still to be sent), and `'drain'` says when to go on:
a handler that waits for it holds a bounded part of a large response in
memory, however slowly it is read.
Differences from `node:http`: `listen()` and `close()` return promises, and
the request/response objects implement the common subset above rather than the
full Node API surface.

A Buffer of 8 KiB or more given to `res.write()` or `res.end()` (16 KiB on
the local transport) is sent from where it is, without a copy. As with
`node:http`, do not write to it again until the response has been sent.

## HTTP/3

```js
const server = createServer(handler, { key, cert, http3: true })
await server.listen(443, '0.0.0.0')
```

The server listens on the UDP port of the same number as its TCP port
([h3](https://github.com/hyperium/h3) over [quinn](https://github.com/quinn-rs/quinn)).
Handlers do not change: `req.httpVersion` is `'3.0'`. Clients find HTTP/3
through the `Alt-Svc: h3=":<port>"; ma=86400` header that the HTTP/1.1 and
HTTP/2 responses of such a server carry, unless the handler sets its own
`Alt-Svc`. Clients without QUIC keep using TCP on the same port.

Node.js has no HTTP/3 client, so the package has a small one for tests and
health checks:

```js
const { connect } = require('napi-http/http3.js')

const session = await connect({ host: 'localhost', port: 443 }) // also: servername, ca, rejectUnauthorized, timeout
const { status, headers, body } = await session.request({ method: 'POST', path: '/', headers: {}, body: 'hi' })
await session.close()
```

What HTTP/3 does not do here: the local transport does not serve it, a
request's trailers are not read, and there is no 0-RTT, server push,
WebTransport or extended `CONNECT`.

## `node:http` compatibility

`napi-http/compat` has the whole `node:http` server API on top of the same
transports, and a preload serves an existing application through it without
changes:

```bash
node -r napi-http/compat/register app.js
NAPI_HTTP_TRANSPORT=local node -r napi-http/compat/register app.js   # one event loop, Unix only
```

Express, Fastify, Next.js, `ws` and socket.io run this way; their own test
suites run against it in CI (`npm run test:frameworks`, see
[frameworks/](./frameworks/)). [compat/README.md](./compat/README.md) lists the
differences from `node:http` that remain.

## How it works

All traffic between Rust and JavaScript is multiplexed over a small set of
shared byte streams instead of crossing the native boundary per request:

- Incoming request headers and bodies are serialized into per-shard streams
  and delivered to JS in batches; batch size and flush timing are tunable.
- The JS side drains a batch, dispatches all requests synchronously, and sends
  the responses generated during dispatch back on the **same** native call
  (`exchange`), so a synchronously completed response costs zero standalone
  round trips.
- Responses that complete in one exchange are served by hyper as a plain
  buffer; a per-request streaming channel is only created when a handler
  actually streams.
- Bodyless requests (GET/HEAD) produce no body-stream traffic at all; `'end'`
  is emitted synchronously after the handler runs.
- Large Buffers of a response body (8 KiB and up; 16 KiB on the local
  transport) stay out of the batches: Rust holds a reference to each and
  sends its memory as it is.
- Async handlers fall back to pipelined native writes, so slow responses never
  stall the batch pipeline.

This amortizes the JS boundary cost across whole batches, which is why
throughput grows with concurrency and why the process scales with cores: the
tokio pool does connection work while the JS thread only runs handlers.

## Options

```js
createServer(handler, {
  shards: 1,               // independent stream pairs; raise on many-core hosts
  collectStats: false,     // opt-in batching statistics (server.getStatsSummary())
  requestTimeoutMs: 60000, // handler response deadline; 503 + close after (0 disables)
  headersTimeoutMs: 60000, // request-head deadline, also caps idle keep-alive (0 disables)
  maxHeaderSize: 16384,    // max request head bytes
  maxBodyBytes: 0,         // request body limit; 413 + close over it (0 = unlimited)
  key: undefined,          // PEM private key - with cert, enables HTTPS
  cert: undefined,         // PEM certificate chain
  http3: false,            // with key and cert: HTTP/3 too, on the UDP port of the same number
  // batching thresholds - see DEFAULT_OPTIONS in batched.js for the full list
})
```

## Development

```bash
npm install
npm run build        # release build (napi build --platform --release)
npm run build:debug  # fast unoptimized build
npm test             # Node.js test runner, __test__/*.spec.ts
npm run lint         # oxlint
cargo clippy && cargo fmt
```

Building needs a C compiler besides the Rust toolchain: the TLS library,
aws-lc, is C and assembly.

Rust sources live in `src/lib.rs` (server, protocol, exchange fast path),
`src/http3.rs` (HTTP/3 server and client), `src/local_loop/` (the local
transport) and `src/mpsc_byte_stream.rs` (lock-free multi-producer byte
stream). The JavaScript layer is `batched.js`, with `local-batched.js` for
the local transport and `compat/` for the `node:http` API; `index.js` and `index.d.ts` are generated by
napi-rs — do not edit them by hand.

Benchmarks: see [benchmarks/](./benchmarks/) and its README for the wrk-based
workflow. Do not benchmark with a single autocannon process — it caps out
around 50k req/s and will measure the client, not the server.

## Status

Experimental. HTTP/1.1, HTTP/2 (h2c prior knowledge on plain TCP, ALPN over
TLS) and HTTP/3 (opt-in), with TLS via rustls and aws-lc-rs, which includes
the post-quantum key exchange X25519MLKEM768. `req.httpVersion` reports the
negotiated protocol. The plain server's API intentionally covers the common
`node:http` subset; `napi-http/compat` has the rest. Request/headers
timeouts, header/body size limits, and node-style status-code validation are
built in (see Options).

Known limits of the plain server: a server cannot `listen()` again after
`close()` (create a new one), and `res.setHeader()` with an array sends one
header with the values joined by commas (use the compat server for several
`Set-Cookie` headers).

## License

MIT
