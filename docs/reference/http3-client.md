# The HTTP/3 client

`napi-http/http3.js` is a small HTTP/3 client. Node.js has none, and a
server with `http3: true` needs one for its tests and its health checks. It
is not a general-purpose client: there is no redirect, cookie or connection
pool. Bodies are streams in both directions.

```js
const { connect } = require('napi-http/http3.js')

const session = await connect({ host: 'localhost', port: 443 })
const { status, headers, body } = await session.request({ method: 'POST', path: '/', body: 'hi' })
console.log(status, await body.text())
await session.close()
```

TypeScript declarations come with the package (`http3.d.ts`).

## `connect([options])`

Opens a QUIC connection. Returns a `Promise` of an
[`Http3Session`](#http3session).

| Option               | Type                              | Default                                       | Description                                                                                                                |
| -------------------- | --------------------------------- | --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `host`               | string                            | `'localhost'`                                 | The host to connect to                                                                                                     |
| `port`               | number                            | `443`                                         | The UDP port                                                                                                               |
| `servername`         | string                            | `host`                                        | The TLS server name, when it is not the host                                                                               |
| `ca`                 | string \| Buffer \| array of them | The root certificates of Node.js              | PEM certificates to trust, in place of the defaults                                                                        |
| `rejectUnauthorized` | boolean                           | `true`                                        | `false`: any certificate is accepted. For tests only                                                                       |
| `timeout`            | number                            | `10000`                                       | Milliseconds the connection may take to open                                                                               |
| `headersTimeout`     | number                            | `30000`                                       | Milliseconds a server may take to start its response, once the request was sent. `0`: no limit                             |
| `bodyTimeout`        | number                            | `30000`                                       | Milliseconds a server may take to send more of a body that is being read, or to take more of a request body. `0`: no limit |
| `maxResponseSize`    | number                            | See [the size of a body](#the-size-of-a-body) | The most bytes of a response body. `0`: no limit                                                                           |

`headersTimeout`, `bodyTimeout` and `maxResponseSize` are the defaults of
the session's requests.

A time is counted up to 2^31 − 1 ms (24.8 days): a longer one is taken for
that.

## `Http3Session`

One QUIC connection. Its requests run at the same time.

### `session.request([options])`

Sends a request. Returns a `Promise` of the response, which resolves as soon
as the head of the response is there: the body comes after, as a stream.

| Option            | Type                                                   | Default                         | Description                                                                                                   |
| ----------------- | ------------------------------------------------------ | ------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `method`          | string                                                 | `'GET'`                         |                                                                                                               |
| `path`            | string                                                 | `'/'`                           | The path and the query string. It starts with `/`                                                             |
| `headers`         | object                                                 | none                            | A header to send more than once takes an array of values                                                      |
| `body`            | string \| Uint8Array \| async iterable of them \| null | none                            | See [request bodies](#request-bodies)                                                                         |
| `headersTimeout`  | number                                                 | The session's `headersTimeout`  | Milliseconds the server may take to start its response. `0`: no limit                                         |
| `bodyTimeout`     | number                                                 | The session's `bodyTimeout`     | Milliseconds the server may take to send more of the body, or to take more of the request body. `0`: no limit |
| `maxResponseSize` | number                                                 | The session's `maxResponseSize` | The most bytes of the response body. `0`: no limit                                                            |

The response:

| Property     | Type                      | Description                                                                                                     |
| ------------ | ------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `status`     | number                    |                                                                                                                 |
| `headers`    | object                    | Names in lower case. A header sent more than once is joined with `', '`, except `set-cookie`, which is an array |
| `rawHeaders` | string[]                  | `[name, value, name, value, ...]`                                                                               |
| `body`       | [`Http3Body`](#http3body) | The body, as a stream                                                                                           |

The promise is rejected, and the connection goes on, when:

- the head of the response did not come within `headersTimeout`
  (`Response timed out after <n> ms (headersTimeout)`). The time counts
  while the client waits for the server: not while a request body that is
  a stream is being sent;
- the response announces, with its `Content-Length`, a body larger than
  `maxResponseSize`
  (`Response body larger than maxResponseSize (<n> bytes)`);
- the server took none of the request body for `bodyTimeout`
  (`Request body timed out after <n> ms (bodyTimeout)`). The time counts
  for each 64 KiB of the body, and not while the source is asked for more;
- the request body is a stream that failed: the rejection is its error;
- the server reset the request, or the session was closed.

A request body that fails, or that the server stops taking, once the
response was returned fails the [body of the response](#http3body).

A response whose headers take more than 1 MiB is a connection error
(`H3_EXCESSIVE_LOAD`): the request is rejected and the session is closed.

The limits are integers that are not negative: `connect()` and `request()`
reject with a `TypeError` for anything else. So does `request()` for a
`path` that does not start with `/`.

#### Request bodies

A string or bytes are sent as they are. An async iterable of strings or
bytes (a `Readable`, an async generator) is sent chunk by chunk, each one
when the server took the one before: what the server does not read is not
asked of the source.

The response can come before the end of such a body, when the server
answers a request it did not read whole. The source is then closed once the
response is over, or at once when it is over already.

The source is also closed when the request is rejected, whatever the
reason, including before anything was asked of it. Closing a source
destroys a `Readable`, and calls `return()` on another iterator.

### `session.close()`

Closes the connection. Returns a `Promise`. Requests in flight fail, and so
do the bodies that are not over.

## `Http3Body`

The body of a response: a
[`Readable`](https://nodejs.org/api/stream.html#class-streamreadable) of
`Buffer`s.

```js
const { body } = await session.request({ path: '/large' })
for await (const chunk of body) process.stdout.write(chunk)
```

The server sends no more than is read: a body that nobody reads stays with
it, held back by the flow control of QUIC, and about a megabyte and a half
of it waits in the client. Other requests of the session are not held back
with it. Read a body to its end, or call `body.destroy()`, which tells the
server to stop: until one of the two the request stays open, and a server
lets a session have only so many open requests (100 with a napi-http
server; the next ones wait, and fail after `headersTimeout`).

| Method         | Returns            | Description                                |
| -------------- | ------------------ | ------------------------------------------ |
| `body.text()`  | `Promise<string>`  | Reads the whole body into memory, as UTF-8 |
| `body.json()`  | `Promise<unknown>` | The same, parsed as JSON                   |
| `body.bytes()` | `Promise<Buffer>`  | Reads the whole body into memory           |

These three hold the whole body in memory, up to
[its size limit](#the-size-of-a-body). A body is read once: they reject for
a body that was read already, as a stream or by one of them, or that was
destroyed.

The stream fails (an `'error'` event, a rejection of the methods above),
and the connection goes on, when:

- nothing came for `bodyTimeout` after more was asked for
  (`Response body timed out after <n> ms (bodyTimeout)`). The time a reader
  takes between two reads does not count;
- the bytes that came are more than `maxResponseSize`
  (`Response body larger than maxResponseSize (<n> bytes)`);
- the request body failed, or the server took none of it for `bodyTimeout`,
  after the response was returned: the error is the one of the request
  body. It comes with the read in flight or with the next one, so a body
  that nobody reads emits no `'error'`;
- the server reset the response, or the session was closed.

`bodyTimeout` is the time between two parts of a body, not the time of the
whole: a server that sends a few bytes now and then keeps a body open for as
long as it does. To limit the whole, call `body.destroy()` from a timer.

A body that is not over keeps its connection open, also when nothing refers
to its session any more.

### The size of a body

| `maxResponseSize` | As a stream     | With `text()`, `json()` or `bytes()` |
| ----------------- | --------------- | ------------------------------------ |
| not given         | No limit        | 64 MiB                               |
| `0`               | No limit        | No limit                             |
| a number of bytes | That many bytes | That many bytes                      |

Without the option a body that is read as a stream has no limit, since its
reader says how much of it is held, and one that is read whole is refused
over 64 MiB (`Response body larger than 67108864 bytes, ...`): the methods
reject and the body is destroyed.
