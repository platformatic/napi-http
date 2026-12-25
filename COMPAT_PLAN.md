# Compat layer: what was fixed and what still differs

The `node:http` compat layer (`compat/`, preload `compat/register.js`) runs Express, Fastify, Next.js, `ws` and socket.io. This plan listed nine fixes, C1 to C9. All nine are done. This file now records how each one works and which differences from `node:http` remain on purpose.

Measured on 2026-12-24, Node.js 24.18, with `npm run test:frameworks` (see [`frameworks/README.md`](frameworks/README.md)).

## Where we are

| What runs                         | Thread transport                    | Local transport |
| --------------------------------- | ----------------------------------- | --------------- |
| Express suite (commit `43fca52`)  | 1290 of 1290 pass                   | 1290 of 1290    |
| Fastify 5.12.5 suite              | 2355 pass, 3 accepted (see below)   | the same        |
| Next.js 16.5.3, `start` and `dev` | 59 of 59 checks match plain Node.js | 59 of 59        |
| `ws` 8.23.4 and socket.io 4.8.4   | 18 of 18 checks match plain Node.js | 18 of 18        |

The three Fastify tests are accepted differences: A1, A4 and A5 below. Two more Fastify tests fail on plain Node.js 24.18 as well (`fastify.all should add all the methods to the same url`, and the constrained HEAD route test): they are not ours.

These numbers are from a machine where `localhost` resolves to `127.0.0.1` alone. Where it resolves to `::1` first, five more entries of [`frameworks/known-failures.json`](frameworks/known-failures.json) apply, all of them A3. The list marks them with `when`.

## What was fixed

| #   | Fix                                                        | Spec                                   |
| --- | ---------------------------------------------------------- | -------------------------------------- |
| C1  | `'upgrade'` and `'connect'`: WebSockets and tunnels        | `__test__/compat-upgrade.spec.ts`      |
| C2  | `res.destroy(err)` reaches the socket's listeners          | `__test__/compat.spec.ts`              |
| C3  | An explicit `Content-Length` is not corrected (local)      | `__test__/compat.spec.ts`              |
| C4  | `'clientError'` for requests hyper refuses                 | `__test__/compat-client-error.spec.ts` |
| C5  | `maxRequestsPerSocket` on the local transport              | `__test__/compat.spec.ts`              |
| C6  | Interim responses: 103, 102, and the `Expect` events       | `__test__/compat-interim.spec.ts`      |
| C7  | `HTTP/1.1` status line for HTTP/1.0 requests               | `__test__/compat.spec.ts`              |
| C8  | A response built by hand on the compat class (`inject()`)  | `__test__/compat-standalone.spec.ts`   |
| C9  | `closeAllConnections()` drops requests in flight           | `__test__/compat.spec.ts`              |
| C10 | The handler is a `'request'` listener (engine.io needs it) | `__test__/compat-listeners.spec.ts`    |

Each spec runs against `node:http` as the reference, next to both compat transports. C10 was not on the first list: the socket.io check found it.

### C1. `'upgrade'` and `'connect'`

A server with an `'upgrade'` or `'connect'` listener tells the addon so (a feature bit, set when the listener is added: other servers pay nothing). For such a server, a request with `Connection: upgrade` and `Upgrade`, or a `CONNECT`, does not go to the handler:

- hyper serves connections with upgrades enabled. The service answers the request with a `101` (or a `200` for `CONNECT`) that the writer under hyper drops, after hyper has flushed the responses before it. hyper then hands the connection over, with the bytes it had read past the head.
- `src/raw.rs` pumps the connection from then on: bytes from the client go to JavaScript on the stream that carries request bodies, with back-pressure; writes come back through `_rawWrite`.
- JavaScript emits `'upgrade'` or `'connect'` with `(req, socket, head)`. The socket is an `UpgradedSocket`, a `stream.Duplex`. The listener writes its own `101`, or any other raw response.
- `CONNECT` without a listener closes the connection, as on `node:http`. An upgrade without a listener is a plain request.
- Over TLS the socket carries the decrypted stream.

Not covered: WebSockets over HTTP/2 (extended `CONNECT`, RFC 8441). `node:http2` leaves that to the application too.

### C2. `res.destroy(err)`

`res.destroy(err)` destroys `res.socket` with the error. The socket emits `'error'` and `'close'`, which is what `on-finished` (Express, `send`, `morgan`) listens for.

### C3. An explicit `Content-Length` with a shorter body

On the local transport the head goes out as declared and the connection ends shortly after, so the client sees an incomplete response. The thread transport already did this.

### C4. `'clientError'`

hyper answers a request it cannot parse with its own `400`, `431` or `414`. The writer under hyper (`SupervisedIo` on the thread transport, `Cork` on the local one) holds a reply that starts while no request is with the service. When the connection then ends with a parse error, the held reply is dropped and JavaScript gets the connection:

- With a `'clientError'` listener: it is called with an error that carries the llhttp code (`HPE_INVALID_METHOD`, `HPE_INVALID_CONTENT_LENGTH`, `HPE_HEADER_OVERFLOW`, `HPE_INVALID_EOF_STATE`, `HPE_INVALID_VERSION`, `HPE_INVALID_URL`, `HPE_INVALID_HEADER_TOKEN`, `HPE_INVALID_TRANSFER_ENCODING`, else `HPE_INTERNAL`) and a socket to answer on.
- Without one: Node's own reply, `400 Bad Request` (or `431`) with `Connection: close`.

The connection is closed with a short linger, so that the reply is not lost to a reset when the client had sent more than was read.

What differs from `node:http`:

- `err.rawPacket` is undefined. Keeping the bytes would cost a copy on every request.
- hyper accepts any token as a method, and a head larger than `maxHeaderSize` up to its own limit. Those requests reach JavaScript as requests, and the compat server answers them `400` or `431` through the response path. The listener is called; the bytes of the default reply have hyper's header lines.
- A request cut short in the middle of a pipeline is not reported.

### C5. `maxRequestsPerSocket` on the local transport

The local transport counts the requests of a connection, as the thread transport does: the last allowed response says `Connection: close`, and pipelined requests beyond it get `503` without reaching JavaScript. What remains is A4.

### C6. Interim responses

- `res.writeEarlyHints()` and `res.writeProcessing()` send their head as raw bytes through the writer under hyper, ahead of the response. A held pipeline is released first, so the order holds.
- `'checkContinue'`: with a listener, the body is not read until `res.writeContinue()`, which sends `100 Continue`. Without one, hyper sends it when the body is first read, as before.
- `'checkExpectation'` is emitted for any other `Expect` value, or the request is answered `417`.

On HTTP/2 nothing is sent: see A5.

### C7. HTTP/1.0 requests

The response's status line says `HTTP/1.1`, like on `node:http`. hyper writes `HTTP/1.0`; the writer under it rewrites the version of the first write for a connection that had an HTTP/1.0 request.

### C8. A response built by hand

The preload replaces `http.ServerResponse` with the compat class. A response created with no compat server behind it (light-my-request, which is Fastify's `inject()`) now behaves like node's own: it frames its head and body itself and writes to the socket it was given. `NAPI_HTTP_COMPAT_CLASSES=0` is no longer needed for Fastify, and the Fastify run no longer sets it.

### C9. `closeAllConnections()`

It drops connections with a request in flight, on both transports, before or after `close()`. On the local transport `'close'` is emitted once the last connection is gone.

### C10. The handler is a `'request'` listener

`createServer(handler)` registers the handler with `server.on('request')`, as `node:http` does, where it used to call it apart. engine.io takes the server's `'request'` listeners off and calls them itself for the requests that are not its own. Before this fix, both engine.io and the application answered a polling request, and socket.io's long polling crashed the server.

## Accepted differences

### A1. Pipelined requests are handled one at a time

hyper reads the next request of a pipeline once the previous response is complete. `node:http` parses pipelined requests as they arrive and runs their handlers concurrently, then orders the responses.

Fastify's `Should return 503 while closing - pipelining` depends on this: the handler of the first request calls `close()`, and on `node:http` the second request is already running, so it gets `200`. Here it arrives after `close()` and gets `503`.

Matching Node.js would take our own HTTP/1 parser in place of hyper's. Responses arrive in the same order either way, and on the local transport they leave in one write (PR #38).

### A2. `Content-Length` instead of chunked

A response written and ended in one go leaves with a `Content-Length`, where `node:http` sends `Transfer-Encoding: chunked`. Bodies are identical. It is faster and every client accepts it. The Next.js checks report how often it happens and do not count it.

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

## Test infrastructure

- `frameworks/run.mjs` and `npm run test:frameworks`: the Express suite, the Fastify suite, the Next.js checks and the `ws` and socket.io checks on both transports, compared with `frameworks/known-failures.json`.
- CI job `test-frameworks`: one job per framework (Fastify split by transport), on the Linux binary of the build job.
- `__test__/frameworks.spec.ts`: unit tests for the logic that decides whether a run is green.

Ideas that are not planned work:

| What                                                                                | When              |
| ----------------------------------------------------------------------------------- | ----------------- |
| A weekly run against the newest Express, Fastify and Next.js, to see breakage early | When wanted       |
| More frameworks: Koa, Hono's Node.js server, NestJS                                 | When someone asks |
| A browser check of `next dev` hot reload                                            | If needed         |
