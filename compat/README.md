# Differences from `node:http`

`napi-http/compat` has the server API of `node:http` on the napi-http transports. This page lists the behaviours that are known not to match Node.js, and are accepted. Anything else that differs is a bug: please report it.

- To use the layer: [How to run an existing application on napi-http](../docs/how-to/run-existing-apps.md).
- Its exports and options: [The compatibility layer](../docs/reference/compat.md).
- Why the differences are a list, and not zero: [The two servers and the two transports](../docs/explanation/servers-and-transports.md#how-close-the-compatibility-layer-is).

Each difference has a number. [`frameworks/known-failures.json`](../frameworks/known-failures.json) names the framework tests that depend on one by that number (`A1` to `A5` today; no test depends on `A6` to `A13`).

|                                                                                                      | Difference                                                                                       | Affects                                                      |
| ---------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ | ------------------------------------------------------------ |
| [A1](#a1-pipelined-requests-are-handled-one-at-a-time)                                               | Pipelined requests are handled one at a time                                                     | HTTP/1.1 pipelining                                          |
| [A2](#a2-content-length-instead-of-chunked)                                                          | `Content-Length` instead of chunked                                                              | Responses ended in one go                                    |
| [A3](#a3-an-http2-request-with-a-malformed-authority-is-refused)                                     | An HTTP/2 request with a malformed `:authority` is refused                                       | Node's HTTP/2 client to an IPv6 literal                      |
| [A4](#a4-a-connection-that-said-connection-close-is-closed)                                          | A connection that said `Connection: close` is closed                                             | `maxRequestsPerSocket`                                       |
| [A5](#a5-no-interim-responses-on-http2)                                                              | No interim responses on HTTP/2                                                                   | `res.writeEarlyHints()` on HTTP/2                            |
| [A6](#a6-upgraded-sockets-do-not-hold-the-server-open-after-the-client-ends-its-side)                | Upgraded sockets do not hold the server open after the client ends its side                      | `server.close()` with WebSockets                             |
| [A7](#a7-write-returns-false-later)                                                                  | `write()` returns false later                                                                    | Backpressure                                                 |
| [A8](#a8-an-upgrade-request-with-a-head-over-maxheadersize-skips-clienterror-on-the-local-transport) | An upgrade request with a head over `maxHeaderSize` skips `'clientError'` on the local transport | `'clientError'` listeners                                    |
| [A9](#a9-a-response-head-has-limits)                                                                 | A response head has limits                                                                       | Header names over 65,535 bytes, more than 16,384 headers     |
| [A10](#a10-headerstimeout-also-bounds-tls-handshakes-and-idle-http2-connections)                     | `headersTimeout` also bounds TLS handshakes and idle HTTP/2 connections                          | Slow TLS clients, HTTP/2 sessions kept open without requests |
| [A11](#a11-a-connection-that-starts-with-http2-is-closed-without-clienterror)                        | A connection that starts with HTTP/2 is closed without `'clientError'`                           | HTTP/2 clients of an HTTP/1.1 server                         |
| [A12](#a12-a-line-feed-alone-ends-a-header-line)                                                     | A line feed alone ends a header line                                                             | Servers behind a proxy that forwards one as it came          |
| [A13](#a13-one-async-id-for-the-requests-of-a-server)                                                | One async id for the requests of a server                                                        | Code that tells connections apart by `executionAsyncId()`    |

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

### A9. A response head has limits

`node:http` writes a header name of any length and any number of headers. Here a header name can be 65,535 bytes long, and a response can have 16,384 headers (the ones the layer adds, such as `Connection`, count), as can its trailers. `setHeader()`, `appendHeader()`, `writeHead()` and `addTrailers()` throw a `RangeError` with the code `ERR_OUT_OF_RANGE` for more, and so do `write()` and `end()` when they are what sends a head with too many headers. Nothing of such a head is sent: the handler can catch the error and answer something else. Header values have no limit of their own.

A head written to the socket as bytes (`res.socket.write('HTTP/1.1 ...')`) that is over one of these limits is not sent, and its connection is reset.

### A10. `headersTimeout` also bounds TLS handshakes and idle HTTP/2 connections

On Node.js a TLS handshake has `handshakeTimeout` (120 seconds), and an HTTP/2 session stays open without requests until `session.setTimeout()` or the application closes it. Here both have `server.headersTimeout` (60 seconds by default), or `server.keepAliveTimeout` when `headersTimeout` is 0:

- A TLS connection whose handshake is not done by then is closed. There is no `'tlsClientError'` event for it, and no `handshakeTimeout` option.
- An HTTP/2 connection that had no request and no response under way for that long is closed with a `GOAWAY` (`NO_ERROR`): the session of a `node:http2` server emits `'close'`, and a client opens a new connection for its next request. This is checked once per timeout, so a connection closes after one to two of them without a request. A client that does not answer the ping the server sends after a timeout without a frame from it is closed within that time again (20 seconds at most).

With `headersTimeout` and `keepAliveTimeout` both 0 there is no bound, as before. `requestTimeout` and `'clientError'` are of HTTP/1.1 connections only, on both transports.

### A11. A connection that starts with HTTP/2 is closed without `'clientError'`

`createServer()` speaks HTTP/1.1 only, like `http.createServer()` and `https.createServer()`: HTTP/2 is not offered over TLS, and it is what `createHttp2Server()` speaks. A client that starts with HTTP/2 without TLS (prior knowledge) is no HTTP/1.1 client. On `node:http` that is a parse error: `'clientError'` with `HPE_PAUSED_H2_UPGRADE`, or a 400 without a listener. Here the connection is closed, without an answer and without the event.

### A12. A line feed alone ends a header line

hyper's parser takes a line feed without a carriage return before it as the end of the request line or of a header line. HTTP/1.1 lets a recipient do that ([RFC 9112, section 2.2](https://www.rfc-editor.org/rfc/rfc9112#section-2.2)). `node:http` does not: such a request is a parse error there, `'clientError'` with `HPE_CR_EXPECTED` or a 400 without a listener, unless the server has `insecureHTTPParser`. Here the request is served, on both transports and on the plain server too.

This matters behind a proxy that forwards a line feed inside a header value as it came, and does not take it for the end of a line itself. The proxy and the server then disagree on where the headers end, and with that on where the request ends: what the proxy sends next on the connection, which may be the request of another client, can be read as the body of this one (request smuggling). A proxy that refuses such a request, or writes it again with its own line ends, is not affected: check what yours does before putting a server on this layer behind it.

Matching Node.js takes a change in httparse, the parser hyper uses, which has no strict mode for this.

### A13. One async id for the requests of a server

On `node:http` a handler runs in the async resource of its connection (`HTTPINCOMINGMESSAGE`), so `executionAsyncId()` in a handler tells connections apart. Here the requests come in batches and there is one resource for a server, made in `listen()`: every handler of that server has the same `executionAsyncId()`. With Node.js 22, where `AsyncLocalStorage` keeps its stores on the resource, each request gets a resource of its own.

What applications use the async context for works as on `node:http`: see [Async context and diagnostics channels](../docs/reference/compat.md#async-context-and-diagnostics-channels). `net.server.socket` is not published on `diagnostics_channel`: there is no `net.Socket`.
