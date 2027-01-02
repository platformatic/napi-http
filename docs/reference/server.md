# The server API

The exports of `napi-http`: the plain server. Its `req` and `res` have the
common part of the `node:http` API; for the whole of it, see
[the compatibility layer](./compat.md).

```js
const { createServer, createThreadServer, createLocalServer } = require('napi-http')
```

TypeScript declarations come with the package (`server.d.ts`); they need
`@types/node`.

## `createServer(handler[, options])`

Returns a [`Server`](#server) on the transport of the platform, or on the
one `options.transport` names.

- `handler` _(function)_: `(req, res) => void`, called for every request
  with a [`Request`](#request) and a [`Response`](#response). It is also
  what the `'request'` event of the server calls.
- `options` _(object, optional)_: see [Options](#options).

Throws a `TypeError` for an unknown transport, and an `Error` for
`transport: 'local'` on Windows.

## `createThreadServer(handler[, options])`

A server on the thread transport, whatever the platform and the
environment say.

## `createLocalServer(handler[, options])`

A server on the local transport. Throws on Windows, where it does not
exist.

## Options

| Option             | Type                    | Default                                                                                   | Description                                                                                                                                                                                                                                                                                                                                                |
| ------------------ | ----------------------- | ----------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `transport`        | `'local'` \| `'thread'` | `NAPI_HTTP_TRANSPORT`, or `'local'` where it exists (Linux, macOS), `'thread'` on Windows | Where the server runs                                                                                                                                                                                                                                                                                                                                      |
| `key`              | string \| Buffer        | none                                                                                      | PEM private key. With `cert`, the server speaks HTTPS, and HTTP/2 with the clients that offer it                                                                                                                                                                                                                                                           |
| `cert`             | string \| Buffer        | none                                                                                      | PEM certificate chain                                                                                                                                                                                                                                                                                                                                      |
| `http3`            | boolean                 | `false`                                                                                   | With `key` and `cert`: HTTP/3 too, on the UDP port of the same number as the TCP port                                                                                                                                                                                                                                                                      |
| `http2`            | `false`                 | HTTP/2 is spoken                                                                          | `false`: HTTP/1.1 only. HTTP/2 is not offered over TLS, and a connection that starts with it is closed                                                                                                                                                                                                                                                     |
| `requestTimeoutMs` | number                  | `60000`                                                                                   | Milliseconds a handler has to start its response. After that: 503, and the connection is closed. `0` disables it                                                                                                                                                                                                                                           |
| `headersTimeoutMs` | number                  | `60000`                                                                                   | Milliseconds a request head has to arrive, which is also how long an idle keep-alive connection stays open, how long a TLS handshake may take, and how long an HTTP/2 connection stays open without a request (see [Connections that send nothing](#connections-that-send-nothing)). After that the connection is closed. `0` disables it                  |
| `maxHeaderSize`    | number                  | `16384`                                                                                   | The most bytes of a request head. Over it: 431, and an HTTP/1.1 connection is closed. The thread transport takes no less than 8192                                                                                                                                                                                                                         |
| `maxBodyBytes`     | number                  | `0`                                                                                       | The most bytes of a request body. Over it: 413, and the connection is closed. `0`: no limit                                                                                                                                                                                                                                                                |
| `reusePort`        | boolean                 | `false`                                                                                   | Shares the port with the other servers that listen on it with `reusePort` too, in this thread, a worker thread or another process of the same user (`SO_REUSEPORT`): the system gives each new connection to one of them. Linux only, and not with `http3`: `listen()` rejects otherwise. See [How to use more than one core](../how-to/use-more-cores.md) |
| `shards`           | number                  | `1`                                                                                       | Thread transport: independent request streams between Rust and JavaScript                                                                                                                                                                                                                                                                                  |
| `collectStats`     | boolean                 | `false`                                                                                   | Collects batching statistics for `getStats()` and `getStatsSummary()`                                                                                                                                                                                                                                                                                      |

The thread transport also takes the batching thresholds below. They are for
experiments; the defaults are the ones that are measured.

| Option                          | Default             |
| ------------------------------- | ------------------- |
| `requestHeadersBufferSize`      | `131072`            |
| `requestHeadersBatchMinBytes`   | `8192`              |
| `requestHeadersBatchMaxWaitUs`  | `50`                |
| `requestBodiesBufferSize`       | `262144`            |
| `requestBodiesBatchMinBytes`    | `8192`              |
| `requestBodiesBatchMaxWaitUs`   | `75`                |
| `responseHeadersBufferSize`     | `131072`            |
| `responseHeadersBatchMinBytes`  | `1024`              |
| `responseHeadersBatchMaxWaitUs` | `30`                |
| `responseBodiesBufferSize`      | `262144`            |
| `responseBodiesBatchMinBytes`   | `8192`              |
| `responseBodiesBatchMaxWaitUs`  | `80`                |
| `bodyBufferSize`                | accepted and unused |

## `Server`

An `EventEmitter`.

### `server.listen([port[, host]][, callback])`

- `port` _(number or string, default `0`)_: `0` lets the system pick one;
  read it from `address()`. A string of digits is taken as a number, so
  `server.listen(process.env.PORT)` works.
- `host` _(string, default `'127.0.0.1'`)_.
- `callback` _(function)_: added as a listener of `'listening'` for this
  call. It is called before the promise resolves, and not at all when the
  address cannot be bound.
- Returns a `Promise` of the server. The port is bound when it resolves.
  This is not `node:http`, whose `listen()` returns the server.

It rejects when the address cannot be bound, for instance because another
process listens on it. A server that was closed cannot listen again.

It also rejects for an argument it cannot use:

| Argument                                      | Error        | `code`                 |
| --------------------------------------------- | ------------ | ---------------------- |
| A port that is not an integer from 0 to 65535 | `RangeError` | `ERR_SOCKET_BAD_PORT`  |
| A host that is not a string                   | `TypeError`  | `ERR_INVALID_ARG_TYPE` |

### `server.address()`

Returns `{ address, family, port }`, with `family` `'IPv4'` or `'IPv6'`, or
`null` before `listen()`.

### `server.close()`

Stops listening, lets the requests in flight finish and closes the idle
connections. Returns a `Promise` that resolves when that is done; the port
is free then.

### `server.transport`

`'local'` or `'thread'`. Read-only.

### `server.getStats()`, `server.getStatsSummary()`, `server.resetStats()`

Batching statistics: an object (`null` without `collectStats`), a text, and
a reset.

### Events

| Event         | Arguments    | When                                                                         |
| ------------- | ------------ | ---------------------------------------------------------------------------- |
| `'request'`   | `req`, `res` | A request arrived. The handler given to `createServer()` is a listener of it |
| `'listening'` |              | `listen()` bound the port                                                    |
| `'close'`     |              | `close()` is done                                                            |

### Async context

A handler starts in the async context of the call to `listen()`: an `AsyncLocalStorage` store that was active there is the store of every handler. The handlers of the requests that arrive together run one after the other, each in a scope of its own, so a store that one enters with `AsyncLocalStorage.enterWith()` is not there for the next. The same holds for the listeners of the events of a request body.

## `Request`

What a handler gets as `req`. An `EventEmitter`, not a stream.

| Property      | Type     | Description                                                                                                |
| ------------- | -------- | ---------------------------------------------------------------------------------------------------------- |
| `method`      | string   | `'GET'`, `'POST'`, ...                                                                                     |
| `url`         | string   | The request target, as sent: the path and the query                                                        |
| `httpVersion` | string   | `'1.0'`, `'1.1'`, `'2.0'` or `'3.0'`                                                                       |
| `headers`     | object   | Names in lower case, each with one string. See [Headers sent more than once](#headers-sent-more-than-once) |
| `rawHeaders`  | string[] | `[name, value, name, value, ...]`, as sent                                                                 |

| Event       | Arguments        | When                                                                     |
| ----------- | ---------------- | ------------------------------------------------------------------------ |
| `'data'`    | `chunk` (Buffer) | A part of the body arrived                                               |
| `'end'`     |                  | The body is complete. Also emitted for a request without a body          |
| `'aborted'` |                  | The client went away before the response was complete; `'close'` follows |
| `'close'`   |                  | The request is over                                                      |

### Headers sent more than once

`req.headers` has one string per name. For a header that a request carries
more than once, it is what `node:http` makes of it:

| Header                                                                                                                                                                                                                                                        | Value in `req.headers`                 |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| `age`, `authorization`, `content-length`, `content-type`, `etag`, `expires`, `from`, `host`, `if-modified-since`, `if-unmodified-since`, `last-modified`, `location`, `max-forwards`, `proxy-authorization`, `referer`, `retry-after`, `server`, `user-agent` | The first one; the others are left out |
| `cookie`                                                                                                                                                                                                                                                      | All of them, joined with `'; '`        |
| Any other                                                                                                                                                                                                                                                     | All of them, joined with `', '`        |

Unlike on `node:http`, `set-cookie` is no exception and is joined like any
other header: every value of `req.headers` is a string. `req.rawHeaders` has
every header as it came, in order.

## `Response`

What a handler gets as `res`. An `EventEmitter`.

| Property                | Type    | Description                                                                          |
| ----------------------- | ------- | ------------------------------------------------------------------------------------ |
| `statusCode`            | number  | An integer from 100 to 999. Default `200`. Setting it after the head was sent throws |
| `writableHighWaterMark` | number  | Read-only                                                                            |
| `writableLength`        | number  | Bytes written that the transport has no room for yet. Read-only                      |
| `writableNeedDrain`     | boolean | `write()` returned `false` and `'drain'` has not come yet. Read-only                 |

### `res.setHeader(name, value)`

Sets a header of the response. `value` is a string or a number; anything
else is sent as the string it converts to. A value is sent as UTF-8. Throws
once the head was sent.

It throws for what cannot be sent, where the handler can catch it, with the
errors of `node:http`:

| Error (`code`)                                | When                                                                                |
| --------------------------------------------- | ----------------------------------------------------------------------------------- |
| `TypeError` (`ERR_INVALID_HTTP_TOKEN`)        | `name` is not a string, is empty, or has a character that a header name cannot have |
| `TypeError` (`ERR_HTTP_INVALID_HEADER_VALUE`) | `value` is `undefined`                                                              |
| `TypeError` (`ERR_INVALID_CHAR`)              | `value` has a control character other than a tab: a line break, a NUL, a DEL        |
| `RangeError` (`ERR_OUT_OF_RANGE`)             | `name` is longer than 65,535 bytes, or the response has 16,384 headers already      |

A value can be of any length. Unlike on `node:http`, the characters above
`U+00FF` are allowed: they are sent as UTF-8 like the rest.

### `res.getHeader(name)`

The value set for `name`, whatever its case, or `undefined`.

### `res.removeHeader(name)`

Throws once the head was sent.

### `res.write(chunk)`

Sends a part of the body, and the head with the first one. `chunk` is a
string or a `Uint8Array`. Returns `false` when the client is not keeping up
(more than about 1 MiB of the response is still to be sent); `'drain'` says
when to go on.

### `res.end([data])`

Ends the response, with `data` (a string or a `Uint8Array`) as the last or
only part of its body.

A response that is ended without a `write()` before is sent in one piece,
with a `Content-Length`. A Buffer of 8 KiB or more (16 KiB on the local
transport) given to `write()` or `end()` is sent without a copy: do not
write into it until the response has been sent.

### Events

| Event      | When                                                                  |
| ---------- | --------------------------------------------------------------------- |
| `'drain'`  | There is room again after `write()` returned `false`                  |
| `'finish'` | `end()` was called and the whole response was handed to the transport |
| `'close'`  | The client went away before the response was complete                 |

## Responses the server sends on its own

| Status | When                                                                                       |
| ------ | ------------------------------------------------------------------------------------------ |
| 400    | The request could not be parsed                                                            |
| 413    | The body is larger than `maxBodyBytes`                                                     |
| 431    | The head is larger than `maxHeaderSize`                                                    |
| 500    | The handler threw before it answered                                                       |
| 503    | The handler did not start its response within `requestTimeoutMs`. The connection is closed |

On HTTP/1.1 and HTTP/2, the responses of a server with `http3: true` carry
`Alt-Svc: h3=":<port>"; ma=86400`, unless the handler sets `Alt-Svc`.

## Connections that send nothing

A connection is closed when it does not send, within `headersTimeoutMs`,
what the server waits for:

| Connection                        | Closed when                                                                                                                                                                             |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| New, or HTTP/1.1 between requests | No request head arrived in `headersTimeoutMs`                                                                                                                                           |
| TLS                               | The handshake is not done in `headersTimeoutMs`                                                                                                                                         |
| HTTP/2 with a client that answers | It had no request and no response under way for `headersTimeoutMs` (checked once per timeout, so within two of them). The client gets a `GOAWAY`, and its next request a new connection |
| HTTP/2 with a client that is gone | It does not answer the ping the server sends after `headersTimeoutMs` without a frame from it, within that time again (20 seconds at most)                                              |
| HTTP/3                            | Nothing came from the client for 30 seconds (QUIC's idle timeout, which also bounds its handshake)                                                                                      |

With `headersTimeoutMs: 0` none of the first four is closed.

## Limits of the plain server

- A server cannot `listen()` again after `close()`.
- `res.setHeader()` takes one value per name: an array is sent as one
  header, its values joined by commas. For several `Set-Cookie` headers,
  use [the compatibility layer](./compat.md).
- There is no `'upgrade'` event (WebSockets), no `writeHead()`, no trailers
  and no interim responses: those are in the compatibility layer.
- Two servers cannot listen on the same port, in one process or in several,
  unless all of them have `reusePort` (Linux).
