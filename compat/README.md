# `node:http` on napi-http

`napi-http/compat` has the `node:http` server API (`createServer`, `Server`, `IncomingMessage`, `ServerResponse`, sockets, `'upgrade'`, `'connect'`, `'clientError'`, interim responses) on the napi-http transports. The preload serves an existing application through it without changes:

```bash
node -r napi-http/compat/register app.js
NAPI_HTTP_TRANSPORT=thread node -r napi-http/compat/register app.js   # the thread transport
```

The servers run on the local transport (one event loop, like `node:http`) on Linux and macOS, and on the thread transport on Windows, where the local one does not exist. `createServer({ transport: 'thread' }, handler)`, `createThreadServer` and `createLocalServer` pick one for a server.

Express, Fastify, Next.js, `ws` and socket.io run this way, and their own test suites run against it in CI: see [`frameworks/README.md`](../frameworks/README.md). Each behaviour has a spec in `__test__/compat*.spec.ts` that runs against `node:http` as the reference, next to both transports.

## Differences from `node:http` that stay

These are known and accepted. [`frameworks/known-failures.json`](../frameworks/known-failures.json) names them by their number for the framework tests that depend on them (`A1` to `A6`; no test depends on `A7` or `A8`).

### A1. Pipelined requests are handled one at a time

hyper reads the next request of a pipeline once the previous response is complete. `node:http` parses pipelined requests as they arrive and runs their handlers concurrently, then orders the responses.

Fastify's `Should return 503 while closing - pipelining` depends on this: the handler of the first request calls `close()`, and on `node:http` the second request is already running, so it gets `200`. Here it arrives after `close()` and gets `503`.

Matching Node.js would take our own HTTP/1 parser in place of hyper's. Responses arrive in the same order either way, and on the local transport they leave in one write (PR #38).

### A2. `Content-Length` instead of chunked

A response written and ended in one go leaves with a `Content-Length`, where `node:http` sends `Transfer-Encoding: chunked`. Bodies are identical. It is faster and every client accepts it. The Next.js checks report how often it happens and do not count it.

It is the same on both transports, and whenever the handler answers: while the request is dispatched, or later, after a timer, a promise or I/O. `res.end(body)` on a response that sent nothing yet leaves in one write with a `Content-Length`, as on `node:http`.

### A3. An HTTP/2 request with a malformed `:authority` is refused

`http2.connect('http://[::1]:3000')` of Node.js sends `:authority: ::1:3000`, without the brackets that an IPv6 address needs there. `node:http2` servers take it. The `h2` crate refuses the request with `PROTOCOL_ERROR`, and neither it nor hyper has a setting for it. With `:authority: [::1]:3000`, or a host name, the request works.

It shows where a server is reached through an IPv6 literal by Node's own HTTP/2 client. Where `localhost` resolves to `::1` first, Fastify's tests do that: two tests of `test/http2/closing.test.js` fail, and that file, `test/http2/secure-with-fallback.test.js` and `test/reply-early-hints.test.js` do not end.

The fix belongs upstream: brackets in the client of Node.js, or a lenient mode in `h2`. Carrying a patched `h2` for it is not worth it.

### A4. A connection that said `Connection: close` is closed

With `maxRequestsPerSocket`, Node.js writes `Connection: close` on the last allowed response and leaves the connection open, so a later request on it gets `503`. hyper closes the connection after such a response, which is what the header says. A `503` is only possible for requests already pipelined behind the last allowed one.

Fastify's `test/max-requests-per-socket.test.js` sends a third request after `Connection: close` and waits for the `503`, so the file does not end.

### A5. No interim responses on HTTP/2

hyper has no server API for interim responses on HTTP/2 (checked in 1.7.0, which we use, and in 1.13.1). `h2` has `SendResponse::send_informational()`, but hyper does not expose it. `res.writeEarlyHints()` on an HTTP/2 stream sends nothing; the response is unaffected. Fastify's `sends early hints (http2)` stays on the list until hyper exposes it.

### A6. Upgraded sockets do not hold the server open after the client ends its side

An upgraded plain-TCP socket can stay half-open, as on `node:http`. Once the client has ended its side, the connection no longer counts for `server.close()`, and what is left of it is closed when the server finishes closing.

### A7. `write()` returns false later

On `node:http`, `res.write()` returns false once `writableHighWaterMark` bytes wait in the response, and with a client that keeps up `'drain'` follows on the next tick: a stream piped to the response is paused and resumed for every chunk. Here the transport takes 1 MiB of a response as it comes, the way the kernel takes what fits the send buffer of a socket, and only what is over that counts as waiting (`writableLength`). `write()` returns false once `writableHighWaterMark` waits, and `'drain'` comes when the client has taken enough for the transport to have room again.

So a client that keeps up never makes `write()` return false, and a client that reads slowly holds the handler back as on `node:http`, with up to 1 MiB plus the high water mark of the response in memory. `pipe()`, `pipeline()` and code that waits for `'drain'` work unchanged.

### A8. An upgrade request with a head over `maxHeaderSize` skips `'clientError'` on the local transport

On `node:http` every request head over `maxHeaderSize` is a parse error: `'clientError'` with `HPE_HEADER_OVERFLOW`, or a 431 without a listener. On the local transport a request that asks for an upgrade (or `CONNECT`) with such a head gets the 431 and the connection is closed, also when the server has a `'clientError'` listener: the listener does not hear of it. The `'upgrade'` listener is not called either. The thread transport tells the listener, as `node:http` does.
