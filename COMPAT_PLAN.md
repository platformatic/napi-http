# Compat layer: what is left to fix

The `node:http` compat layer (`compat/`, preload `compat/register.js`) runs Express, Fastify and Next.js in production mode. This plan lists what still differs from `node:http`, why, and how to fix it.

Measured on 2026-12-24 at `626ef1a`, Node.js 24.18, with `npm run test:frameworks` (see [`frameworks/README.md`](frameworks/README.md)).

## Where we are

| Framework                        | Thread transport                    | Local transport   |
| -------------------------------- | ----------------------------------- | ----------------- |
| Express suite (commit `43fca52`) | 1289 of 1290 pass                   | 1288 of 1290 pass |
| Fastify 5.12.5 suite             | 2349 pass, 9 do not (see below)     | 2353 pass, 9 fail |
| Next.js 16.5.3, `next start`     | 52 of 53 checks match plain Node.js | 52 of 53 match    |
| Next.js 16.5.3, `next dev`       | 5 of 6 checks match                 | 5 of 6 match      |

On the thread transport one of the nine Fastify tests hangs instead of failing, and the four tests after it in the same file never run. That is why fewer tests pass there.

These numbers are from a machine where `localhost` resolves to `127.0.0.1` alone. Where it resolves to `::1` as well, as on GitHub's runners, Fastify listens on two addresses and its servers answer on `::1`. More of its tests run there and seven more entries of the list apply: see C1, C9 and A3. The list marks them with `when`.

Every failing test is in [`frameworks/known-failures.json`](frameworks/known-failures.json) with the item below that fixes it. Two more Fastify tests fail on plain Node.js 24.18 as well (`fastify.all should add all the methods to the same url`, and the constrained HEAD route test): they are not ours.

## The fixes, in order

| #   | Fix                                                        | Who needs it                                   | Size   |
| --- | ---------------------------------------------------------- | ---------------------------------------------- | ------ |
| C1  | `'upgrade'` and `'connect'`: WebSockets and tunnels        | `next dev`, `ws`, socket.io, any WebSocket app | Large  |
| C2  | `res.destroy(err)` must reach the socket's listeners       | Express `sendFile`/`download` callbacks        | Small  |
| C3  | An explicit `Content-Length` must not be corrected (local) | Express `sendFile`, anything that ends early   | Small  |
| C4  | `'clientError'` for requests hyper refuses                 | Fastify `clientErrorHandler`, custom 400 pages | Medium |
| C5  | `maxRequestsPerSocket` on the local transport              | Fastify option, servers behind load balancers  | Small  |
| C6  | Interim responses: 103, 102, and the `Expect` events       | Fastify `reply.writeEarlyHints()`              | Medium |
| C7  | `HTTP/1.1` status line for HTTP/1.0 requests               | Old clients and health checks, two test suites | Small  |
| C8  | The compat classes break `inject()` (light-my-request)     | Fastify tests under the preload                | Medium |
| C9  | `closeAllConnections()` must drop requests in flight       | Fastify `forceCloseConnections`, fast shutdown | Small  |

Not planned, see [Accepted differences](#accepted-differences): pipelined requests handled one at a time (A1), `Content-Length` instead of chunked (A2).

C1 comes first because it is the only gap that stops an application from working. C2 and C3 are next because they are real bugs with small fixes. The rest follows the number of applications affected.

## How to work on an item

The project rules apply (`CLAUDE.md`): the test comes first and must fail.

1. Write the spec in `__test__/`, with `node:http` as the reference implementation next to the compat servers, as `__test__/compat.spec.ts` and `__test__/pipelining.spec.ts` do. Run it on both transports, and over TLS where the item touches the connection.
2. Watch it fail on the compat servers and pass on `node:http`.
3. Fix it.
4. Remove the item's entries from `frameworks/known-failures.json` and run `npm run test:frameworks`. The run is red while a listed test passes, so a forgotten entry cannot survive.
5. Benchmark. None of these items may cost the plain servers anything: check `local-batched` hello at 64 connections against uWebSockets.js (`benchmarks/local-vs-batched.mjs`) and the frameworks (`npm run bench:frameworks`) before and after. Anything on the path of every request needs an instruction count, as in the earlier rounds.

---

## C1. `'upgrade'` and `'connect'`: WebSockets and tunnels

**What happens today.** The server never emits `'upgrade'` or `'connect'`. An upgrade request is dispatched as a plain request (`compat/server.js` sets `req.upgrade = false`), and so is a `CONNECT`:

| Request                                | `node:http`                               | Compat, both transports     |
| -------------------------------------- | ----------------------------------------- | --------------------------- |
| `Connection: Upgrade`, with a listener | `'upgrade'`, the listener owns the socket | `'request'`, answered `200` |
| `CONNECT`, with a listener             | `'connect'`, the listener owns the socket | `'request'`, answered `200` |

**Seen in.** `next dev`: the hot-reload WebSocket (`/_next/hmr`) gets `404 Not Found` where plain Node.js answers `101 Switching Protocols`. Pages still render; they do not reload. The same holds for `ws`, socket.io and every WebSocket server attached to an `http.Server`.

**What `node:http` does.**

- With an `'upgrade'` listener (or when `shouldUpgradeCallback` says so), the server emits `'upgrade'` with `(req, socket, head)`. The socket is the connection itself, a duplex stream. The listener writes the `101` response as raw bytes, and may write any other raw response instead (`ws` answers `400` or `401` this way).
- Without a listener the request is handled as a normal request. This part already matches.
- `CONNECT` emits `'connect'` with the same arguments. Without a listener the connection is closed.

**Fix.** Give the listener the raw connection, as the request-timeout path already does.

- A connection can already be taken back from hyper: `SupervisedIo` (`src/lib.rs`, `src/local_loop.rs`) hands the stream to the transport, and JavaScript gets a `RawSocket` that writes raw bytes (`_rawWrite`, `_rawEnd`, `_rawDestroy`). That socket is write-only today.
- Rust: when a request head carries `Connection: upgrade` and `Upgrade`, or the method is `CONNECT`, and the server said it has a listener (a flag set when the listener is added, so other servers pay nothing), mark the head event as an upgrade and take the connection from hyper before a response is produced. The bytes hyper read past the head become `head`.
- Rust: add the read direction. Bytes read from a taken connection go to JavaScript on the stream that carries request bodies, with a marker and the connection id, and with back-pressure: stop reading while JavaScript has paused.
- JavaScript: make `RawSocket` a `stream.Duplex` (`readable`, `pause`/`resume`, `'data'`, `'end'`, `setTimeout`, `setNoDelay`, `remoteAddress`), set `req.upgrade = true`, and emit `'upgrade'` or `'connect'` in place of `'request'`.
- TLS: check that the takeover hands over the TLS stream and not the TCP stream under it.

An alternative keeps hyper in charge: `http1::Builder::serve_connection(..).with_upgrades()` and `hyper::upgrade::on()`. hyper then needs a real `101` response from the service, so the raw response the listener writes would have to be parsed first (the `RawResponse` class does this for hijacked replies). It cannot express `CONNECT` replies or a refusal written as raw bytes as directly. Prefer the takeover; fall back to this if the takeover cannot recover the bytes hyper already read.

Out of scope: WebSockets over HTTP/2 (extended `CONNECT`, RFC 8441). `node:http2` leaves that to the application too.

**Tests to write first** (`__test__/compat-upgrade.spec.ts`, each against `node:http` as reference):

- A raw upgrade handshake, then bytes echoed both ways.
- A `ws` server (add `ws` as a dev dependency) attached to the server: text and binary echo, a 10 MB message each way, close from each side.
- No `'upgrade'` listener: the request reaches `'request'`.
- The listener answers with a raw `400` and ends the socket.
- `head` holds the bytes sent together with the request.
- The client disappears: the socket emits `'close'`. `socket.destroy()` resets the connection.
- A paused socket stops the reads (back-pressure), then resumes.
- `CONNECT` with a listener that pipes to a TCP server; `CONNECT` without one.
- `server.close()` and `closeAllConnections()` with an upgraded socket open: do what the `node:http` server of the same test does.
- All of it on the thread transport, the local transport, and both over TLS.

**Turns green.** `next dev > WebSocket upgrade /_next/hmr` on both transports. Add a `ws` check and a socket.io check to `frameworks/` once this lands.

---

## C2. `res.destroy(err)` must reach the socket's listeners

**What happens today.** `OutgoingMessage.prototype.destroy(err)` (`compat/outgoing.js`) aborts the response and emits `'close'` on it. It does not destroy `res.socket`. On `node:http`, `res.destroy(err)` destroys the socket with the error, and the socket emits `'error'` and `'close'`.

`on-finished`, which Express, `send`, `morgan` and `finalhandler` use, listens on the socket for exactly those events. So the callback of `res.sendFile(path, fn)` is never called:

| Case (reduced from the Express test) | `node:http`              | Compat, both transports |
| ------------------------------------ | ------------------------ | ----------------------- |
| `res.destroy(err)` while piping      | callback called with err | callback never called   |

The client sees a reset in both cases, so only the server side is wrong.

**Fix.** In `destroy(err)`, also call `this.socket.destroy(err)` when a socket is attached. `FakeSocket.destroy()` already emits `'error'` (when someone listens) and `'close'`, and already guards against the response calling back into it.

Checked with a spike: that one line makes the test pass on both transports, and the rest of the Express suite stays as it is (1290 of 1290 on the thread transport). The spike was not kept, because the spec comes first.

**Tests to write first** (`__test__/compat.spec.ts`): `res.destroy(err)` before and after the head is sent, and with no error. Assert the events on `res` and on `res.socket` and their order, with `node:http` as reference. One test with `on-finished` itself would need the dependency; the events are enough.

**Turns green.** Express: `res .sendFile(path, fn) should invoke the callback once on a socket error during transfer`, on both transports.

---

## C3. An explicit `Content-Length` must not be corrected (local transport)

**What happens today.** On the local transport, a response that sets `Content-Length: N` and then ends with fewer bytes goes out as a complete response with the length corrected:

| Case (reduced from the Express test)                          | `node:http`          | Thread transport     | Local transport                      |
| ------------------------------------------------------------- | -------------------- | -------------------- | ------------------------------------ |
| `Content-Length` set by `send`, then `res.end()` with no body | client gets an error | client gets an error | `200`, `content-length: 0`, complete |

The client cannot tell that the file never arrived.

**Fix.** Find where the single-send path of the local transport computes the length (`compat/server.js`, `_transportHead` and `_transportEnd`, and the head encoding in `local-batched.js`). When the response carries its own `Content-Length` and the body is shorter, send the declared head and abort the connection, as hyper does on the thread transport. A body longer than the declared length is the mirror case: check what `node:http` does and add it to the test.

**Tests to write first** (`__test__/response-bodies.spec.ts` or `compat.spec.ts`): a declared length with a shorter body, with a longer body, and with `end()` and no body, on every server, comparing what the client sees with `node:http`.

**Turns green.** Express: `res .sendFile(path, fn) should invoke the callback once when a stream error follows response finish`, on the local transport.

---

## C4. `'clientError'` for requests hyper refuses

**What happens today.** hyper answers a request it cannot parse by itself, with an empty `400 Bad Request`, or just closes when the connection ends inside a request head. JavaScript never hears about it, so `'clientError'` listeners do not run. Only requests that hyper accepts and `node:http` would refuse (an unknown method, a head over `maxHeaderSize`) reach `_compatClientError`.

| Request                         | `node:http` with Fastify         | Compat                             |
| ------------------------------- | -------------------------------- | ---------------------------------- |
| `oooops!`, then the client ends | Fastify's `400` with a JSON body | nothing, the connection closes     |
| `Content-Length: abc`           | Fastify's `400` with a JSON body | hyper's `400`, `content-length: 0` |

**Fix.** Hold hyper's own reply back and let JavaScript answer.

- The wrapper between hyper and the socket (`Cork` on the local transport, `SupervisedIo` on the thread transport) knows whether a request is with the service. Bytes that hyper writes while none is are hyper's own error reply: hold them instead of sending them.
- When the connection future ends with a parse error (`hyper::Error::is_parse()`, and an incomplete message after at least one byte of a head), drop the held bytes and take the connection, as for a request timeout.
- With a `'clientError'` listener: emit it with an error that carries the closest llhttp code (`HPE_INVALID_METHOD`, `HPE_INVALID_CONTENT_LENGTH`, `HPE_HEADER_OVERFLOW`, `HPE_INVALID_EOF_STATE`, else `HPE_INTERNAL`) and a `RawSocket`. Without one: write `400 Bad Request` with `Connection: close` from Rust and close, without calling JavaScript.
- `err.rawPacket` stays undefined: keeping the bytes would cost a copy on every request. Say so in the README.

This shares the takeover and the raw socket with C1; do it after C1.

**Tests to write first** (`__test__/compat.spec.ts`): garbage then end; a bad `Content-Length`; a bad header line; a request line over the limit. With a listener that writes its own response, with a listener that destroys the socket, and without a listener. Assert that a keep-alive connection that already served a request gets the same treatment.

**Turns green.** Fastify: `Should reply 400 on client error`, `Should set the response from client error handler`, `non-numeric content-length is rejected before Fastify body parsing`.

---

## C5. `maxRequestsPerSocket` (local transport)

**What happens today.** With `server.maxRequestsPerSocket = 2`, three requests sent one after the other on one connection:

| Request | `node:http`                | Thread transport         | Local transport            |
| ------- | -------------------------- | ------------------------ | -------------------------- |
| 1       | `200`, `keep-alive, max=2` | same                     | same                       |
| 2       | `200`, `Connection: close` | same                     | `200`, `keep-alive, max=2` |
| 3       | `503`, `Connection: close` | the connection is closed | `200`, `keep-alive, max=2` |

The thread transport counts the requests of a connection in Rust (`src/lib.rs`, in the request handler: the last allowed response gets `Connection: close`, pipelined requests beyond it get `503` without reaching JavaScript). The local transport advertises the limit and does not apply it.

**Fix.** Port the thread transport's logic to the local transport: a counter in `ConnectionPeer` (`src/local_loop/batch.rs`), the limit passed at `listen()`, `Connection: close` on the last allowed response, and `503` for requests beyond it. With no limit set, nothing is counted.

One difference stays on both transports. Node.js writes `Connection: close` and leaves the connection open, so a later request on it gets `503`. hyper closes the connection after such a response, which is what the header says. A `503` is then only possible for requests already pipelined behind the last allowed one.

**Tests to write first** (`__test__/keep-alive.spec.ts`, every server): a limit of 2: the first response keeps the connection, the second says `close`; three pipelined requests: `200`, `200` with `close`, `503`; a limit of 0 means no limit.

**Turns green.** Fastify: `maxRequestsPerSocket` on the local transport, up to its last step. That step sends a third request after `Connection: close` and waits for a `503`, so the file still does not end on either transport and its `(did not end)` entry stays, as an accepted difference. Change the entry's `plan` to say so when this lands.

---

## C6. Interim responses: 103, 102, and the `Expect` events

**What happens today.**

- `res.writeEarlyHints()`, `res.writeProcessing()` and `res.writeContinue()` validate their arguments, call back, and send nothing.
- `Expect: 100-continue`: hyper sends `100 Continue` by itself when the body is first read. The server never emits `'checkContinue'`, so a listener cannot refuse the body. `node:http` emits `'checkContinue'` in place of `'request'` and sends `100 Continue` only when the listener calls `res.writeContinue()`.
- Any other `Expect` value: `node:http` emits `'checkExpectation'`, or answers `417` when nobody listens. The compat server emits `'request'`.

**Why.** hyper has no server API for interim responses on HTTP/1 (checked in 1.7.0, which we use, and in 1.13.1). `h2` 0.4.21 has `SendResponse::send_informational()`, but hyper does not expose it.

**Fix.**

- HTTP/1, 102 and 103: write the interim head as raw bytes through the wrapper between hyper and the socket, ahead of the response. hyper has written nothing for this response yet, so the order holds. A held pipeline (`Cork`) must be released first, so that the bytes stay in order.
- `'checkContinue'`: stop hyper from sending `100 Continue` on its own (do not read the body until JavaScript asks for it), emit the event when someone listens, and send the `100` head through the same raw write from `writeContinue()`. Without a listener, keep today's behaviour.
- `'checkExpectation'`: emit it, or answer `417`, in `compat/server.js`. No Rust needed.
- HTTP/2: needs `send_informational` through hyper. Check the hyper release at the time; otherwise propose it upstream and leave the HTTP/2 test on the list.

**Tests to write first** (`__test__/compat.spec.ts`, raw socket client): the bytes of a `103` with two `Link` headers followed by the response; `102`; several interim responses; an interim response after the head was sent throws, as on `node:http`; a `103` in the middle of a pipeline; `'checkContinue'` accepted and refused; `'checkExpectation'` with and without a listener.

**Turns green.** Fastify: `sends early hints`. `sends early hints (http2)` stays until hyper can send interim responses on HTTP/2.

---

## C7. `HTTP/1.1` status line for HTTP/1.0 requests

**What happens today.** hyper answers an HTTP/1.0 request with `HTTP/1.0 200 OK`. `node:http` always writes `HTTP/1.1`. Both close the connection, and clients accept either. Test suites compare the line.

**Fix.** hyper sets the version from the request and offers no switch. The service knows the request's version, so set a flag on the connection (a bit of `Pipeline` on the local transport, a field of `SupervisedIo` on the thread transport) and let the wrapper rewrite the eighth byte of the response's first write. The flag is only set for HTTP/1.0 requests, so HTTP/1.1 pays one already-loaded bit test at most. Measure it, as this is the write path of every response.

Decide first whether it is worth doing: the behaviour is legal, and the cost is a special case in the hottest function. If not, move this to the accepted differences.

**Tests to write first** (`__test__/compat.spec.ts`): the status line, `Connection` header and closing behaviour for an HTTP/1.0 request, with and without `Connection: keep-alive`.

**Turns green.** Fastify: `Return 200 when Host header is missing using HTTP/1.0` and `... with trust proxy using HTTP/1.0`. Next.js: `next start > HTTP/1.0 request`.

---

## C8. The compat classes break `inject()` (light-my-request)

**What happens today.** The preload replaces `http.IncomingMessage`, `http.OutgoingMessage` and `http.ServerResponse` with the compat classes, so that Express builds its prototypes on them. light-my-request, which is Fastify's `inject()`, extends `http.ServerResponse` and drives it by hand on a mock socket. On the compat class that fails: 23 of the 85 tests of Fastify's `test/internals/reply.test.js` fail.

The way around is `NAPI_HTTP_COMPAT_CLASSES=0`, which the Fastify run uses. A Fastify server itself works either way; it is `inject()`, so mostly test suites, that needs the variable. It is easy to miss, and an application that uses Express and `inject()`-style tools together has no good setting.

**Fix.** Spike two options and pick one.

- A. The compat response falls back to node's behaviour when a compat server did not create it. The methods that touch the transport (`_send`, `_writeRaw`, `write`, `end`, `writeHead`, `_implicitHeader`, `assignSocket`, `detachSocket`) check a brand and call node's implementation otherwise. Cost: one property check in hot methods; measure Express and Fastify.
- B. Do not replace the classes. Since 8888b65 the compat server builds `req` and `res` on the handler's own prototypes (`app.request`, `app.response`), which is what Express needed the replacement for. Check what still depends on it (`cookies` and others call `http.OutgoingMessage.prototype` methods directly) by running the Express suite with the classes left alone.

**Tests to write first** (`__test__/compat.spec.ts`): under the preload with default settings, a response built by hand on `http.ServerResponse` with a mock socket produces the bytes it produces on plain Node.js; `light-my-request` against a plain handler (dev dependency, already installed with Fastify).

**Turns green.** Nothing on the list. It removes `NAPI_HTTP_COMPAT_CLASSES=0` from `frameworks/fastify.mjs`, and the Fastify suite must stay as it is without it.

---

## C9. `closeAllConnections()` must drop requests in flight

**What happens today.** A handler answers after one second. 250 ms in, the server is told to close and to drop its connections:

| Calls                                   | `node:http`                    | Thread transport               | Local transport                 |
| --------------------------------------- | ------------------------------ | ------------------------------ | ------------------------------- |
| `closeAllConnections()`, then `close()` | client: `ECONNRESET` at 265 ms | client: `ECONNRESET` at 257 ms | client: `200` after one second  |
| `close()`, then `closeAllConnections()` | client: `ECONNRESET` at 265 ms | client: `200` after one second | client: `200` after one second  |
| `'close'` is emitted                    | once the connection is gone    | once the connection is gone    | at 254 ms, the request still on |

- Thread transport: `closeAllConnections()` is forwarded to the addon (`close_all_connections` in `src/lib.rs`), but does nothing once `close()` has started the shutdown.
- Local transport: there is no `closeAllConnections` on the native server, so the compat method does nothing. `'close'` is emitted while a request is still running.

Fastify calls `close()` first and `closeAllConnections()` after it on the second server it opens when `localhost` has two addresses.

**Fix.**

- Thread transport: make `CLOSE_ALL` win over a shutdown already in progress, so that the order of the two calls does not matter.
- Local transport: add `closeAllConnections()` to the native server. It runs on the JavaScript thread, like the connections, so it can walk them and drop each one, with its request aborted the way a client disconnect aborts it.
- Local transport: emit `'close'` once the last connection is gone, as `node:http` does.

**Tests to write first** (`__test__/compat.spec.ts`, both transports): the three rows of the table, plus `req` and `res` of the dropped request emitting `'close'`.

**Turns green.** Fastify, where `localhost` has two addresses: `#5180 - preClose should be called before closing secondary server`.

---

## Accepted differences

### A1. Pipelined requests are handled one at a time

hyper reads the next request of a pipeline once the previous response is complete. `node:http` parses pipelined requests as they arrive and runs their handlers concurrently, then orders the responses.

Fastify's `Should return 503 while closing - pipelining` depends on this: the handler of the first request calls `close()`, and on `node:http` the second request is already running, so it gets `200`. Here it arrives after `close()` and gets `503`.

Matching Node.js would take our own HTTP/1 parser in place of hyper's. Responses arrive in the same order either way, and on the local transport they leave in one write (PR #38). The test stays on the list.

### A2. `Content-Length` instead of chunked

A response written and ended in one go leaves with a `Content-Length`, where `node:http` sends `Transfer-Encoding: chunked`. Bodies are identical. It is faster and every client accepts it. The Next.js checks report how often it happens and do not count it.

### A3. An HTTP/2 request with a malformed `:authority` is refused

`http2.connect('http://[::1]:3000')` of Node.js sends `:authority: ::1:3000`, without the brackets that an IPv6 address needs there. `node:http2` servers take it. The `h2` crate refuses the request with `PROTOCOL_ERROR`, and neither it nor hyper has a setting for it. With `:authority: [::1]:3000`, or a host name, the request works.

It shows where a server is reached through an IPv6 literal by Node's own HTTP/2 client. Where `localhost` resolves to `::1` first, Fastify's tests do that: two tests of `test/http2/closing.test.js` fail, and that file, `test/http2/secure-with-fallback.test.js` and `test/reply-early-hints.test.js` do not end.

The fix belongs upstream: brackets in the client of Node.js, or a lenient mode in `h2`. Carrying a patched `h2` for it is not worth it.

---

## Test infrastructure

Added with this plan:

- `frameworks/run.mjs` and `npm run test:frameworks`: the Express suite, the Fastify suite and the Next.js checks on both transports, compared with `frameworks/known-failures.json`.
- CI job `test-frameworks`: one job per framework (Fastify split by transport), on the Linux binary of the build job.
- `__test__/frameworks.spec.ts`: unit tests for the logic that decides whether a run is green.

Follow-ups:

| What                                                                                | When                    |
| ----------------------------------------------------------------------------------- | ----------------------- |
| A `ws` check and a socket.io check                                                  | With C1                 |
| Remove `NAPI_HTTP_COMPAT_CLASSES=0` from the Fastify run                            | With C8                 |
| A weekly run against the newest Express, Fastify and Next.js, to see breakage early | After the list is short |
| More frameworks: Koa, Hono's Node.js server, NestJS                                 | When someone asks       |
| A browser check of `next dev` hot reload                                            | After C1, if needed     |
