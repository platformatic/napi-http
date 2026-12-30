# napi-http

![CI](https://github.com/platformatic/napi-http/workflows/CI/badge.svg)

An experimental high-performance HTTP server for Node.js, written in Rust on
[tokio](https://tokio.rs) and [hyper](https://hyper.rs) and exposed through
[napi-rs](https://napi.rs). It keeps the familiar `createServer((req, res) => ...)`
programming model while HTTP parsing, TLS, connection handling, and I/O are
done in Rust.

## Performance

**4x the throughput of `node:http`. Faster than uWebSockets.js under load.
Express and Fastify more than twice as fast, without changing a line of the
application.**

A hello world on one core, 64 keep-alive connections, requests per second:

| Server | Requests/s | |
| --- | --- | --- |
| **napi-http** | **116,900** | **4.1x** |
| uWebSockets.js | 106,700 | 3.8x |
| `node:http` | 28,300 | 1x |

The frameworks you already run, started with
`node -r napi-http/compat/register app.js`, 256 connections:

| Framework | On `node:http` | On napi-http | |
| --- | --- | --- | --- |
| Express 5 | 19,100 | **44,700** | **2.3x** |
| Fastify 5 | 29,400 | **79,800** | **2.7x** |

Next.js serves a prerendered page 2.2x as fast and a server-rendered one
2.1x.

Measured with `wrk` on Linux (Intel i7-7700, Node.js 24.18, uWebSockets.js
20.72), server and client on separate cores, medians of nine alternating
runs for the first table and averages of three for the second. The binaries
are profile-guided builds (`npm run build:pgo`), as the ones CI builds for
Linux (glibc), Windows and macOS on Apple silicon are. Where napi-http does
not lead: with one or two connections uWebSockets.js is 10% ahead, and
Express or Fastify on a single connection, one request after the other, are
level with `node:http`, not faster. See
[benchmarks/README.md](./benchmarks/README.md) for the method and every
number, including HTTP/2, HTTP/3, TLS, uploads and Bun.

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

The package has TypeScript declarations for `napi-http`, `napi-http/compat`
(the types of `node:http`) and `napi-http/http3.js`; they need `@types/node`.

`req` exposes `method`, `url`, `headers`, `rawHeaders`, and emits `'data'` /
`'end'` for request bodies. `res` supports `statusCode`, `setHeader()`,
`getHeader()`, `removeHeader()`, `write()` for streaming, and `end()`.
`write()` returns false when the client is not keeping up (more than about
1 MiB of the response is still to be sent), and `'drain'` says when to go on:
a handler that waits for it holds a bounded part of a large response in
memory, however slowly it is read.
A handler may answer before the request body is in (a 401 for an upload):
the rest of the body still arrives as `'data'` events, then `'end'`, and
nothing is kept of it once it ended or its connection is gone.
Differences from `node:http`: `listen()` and `close()` return promises, and
the request/response objects implement the common subset above rather than the
full Node API surface.

A Buffer of 8 KiB or more given to `res.write()` or `res.end()` (16 KiB on
the local transport) is sent from where it is, without a copy. As with
`node:http`, do not write to it again until the response has been sent.

## Transports

A server runs on one of two transports. Handlers, options and protocols are
the same on both.

- **`local`**, the default on Linux and macOS: tokio runs on the JavaScript
  thread's own event loop, so a request and its response cross no thread.
  One server uses one core, like `node:http`; use a process (or worker) per
  core for more.
- **`thread`**, the default on Windows, where the local transport does not
  exist: tokio runs on threads of its own and hands requests to the
  JavaScript thread in batches. Connection work (TLS above all) uses other
  cores, but each request costs more: in our measurements it does not catch
  up with the local transport, even with a spare core.

```js
createServer(handler, { transport: 'thread' }) // this server
```

`NAPI_HTTP_TRANSPORT=thread` (or `local`) sets it for a process, also under
the `node:http` preload. `server.transport` says which one a server is on;
`createThreadServer` and `createLocalServer` are the two by name.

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

What HTTP/3 does not do here: a request's trailers are not read, and there
is no 0-RTT, server push, WebTransport or extended `CONNECT`.

## `node:http` compatibility

`napi-http/compat` has the whole `node:http` server API on top of the same
transports, and a preload serves an existing application through it without
changes:

```bash
node -r napi-http/compat/register app.js
NAPI_HTTP_TRANSPORT=thread node -r napi-http/compat/register app.js   # the thread transport
```

Express, Fastify, Next.js, `ws` and socket.io run this way; their own test
suites run against it in CI (`npm run test:frameworks`, see
[frameworks/](./frameworks/)). [compat/README.md](./compat/README.md) lists the
differences from `node:http` that remain.

## How it works

All traffic between Rust and JavaScript is multiplexed over a small set of
shared byte streams instead of crossing the native boundary per request.
On the thread transport:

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
throughput grows with concurrency: the tokio pool does connection work while
the JS thread only runs handlers.

The local transport has the same batches without the threads: libuv waits on
tokio's event loop, a turn of it reads what the connections sent, calls
JavaScript once with all the requests, and writes the responses before it
returns to libuv.

## Options

```js
createServer(handler, {
  transport: undefined,    // 'local' or 'thread' (see Transports)
  shards: 1,               // thread transport: independent stream pairs; raise on many-core hosts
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
npm run build:pgo    # release build, profile-guided (see below)
npm test             # Node.js test runner, __test__/*.spec.ts
npm run lint         # oxlint
cargo clippy && cargo fmt
```

Building needs a C compiler besides the Rust toolchain: the TLS library,
aws-lc, is C and assembly.

`npm run build:pgo` builds the addon twice: once instrumented, to serve the
load of `benchmarks/pgo-train.mjs` and count what runs, and once with those
counts, which tell the compiler what belongs together. It takes three
minutes, needs `rustup component add llvm-tools`, and a hello world is 10 to
30% faster for it (see [benchmarks/](./benchmarks/README.md)). It takes the
options of `npm run build`; the target must be one this machine can run.
It fails when the second build did not use the counts of the first: a
compiler that does not find its functions in the profile says nothing and
makes a plain build, so the script asks it (`scripts/pgo-check.mjs`).

Rust sources live in `src/lib.rs` (server, protocol, exchange fast path),
`src/http3.rs` (HTTP/3 server and client), `src/local_loop/` (the local
transport) and `src/mpsc_byte_stream.rs` (lock-free multi-producer byte
stream). The JavaScript layer is `server.js` (the package's entry, which
picks the transport; `server.d.ts`, `compat/index.d.ts` and `http3.d.ts` are
its types, written by hand and checked by `__test__/types.spec.ts`), `batched.js` for the thread transport, `local-batched.js`
for the local one and `compat/` for the `node:http` API; `index.js` and `index.d.ts` are generated by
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
