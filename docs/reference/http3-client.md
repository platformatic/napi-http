# The HTTP/3 client

`napi-http/http3.js` is a small HTTP/3 client. Node.js has none, and a
server with `http3: true` needs one for its tests and its health checks. It
is not a general-purpose client: a response is read whole into memory (up
to [`maxResponseSize`](#connectoptions)), and there is no redirect, cookie
or connection pool.

```js
const { connect } = require('napi-http/http3.js')

const session = await connect({ host: 'localhost', port: 443 })
const { status, headers, body } = await session.request({ method: 'POST', path: '/', body: 'hi' })
await session.close()
```

TypeScript declarations come with the package (`http3.d.ts`).

## `connect([options])`

Opens a QUIC connection. Returns a `Promise` of an
[`Http3Session`](#http3session).

| Option               | Type                              | Default                          | Description                                                                                               |
| -------------------- | --------------------------------- | -------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `host`               | string                            | `'localhost'`                    | The host to connect to                                                                                    |
| `port`               | number                            | `443`                            | The UDP port                                                                                              |
| `servername`         | string                            | `host`                           | The TLS server name, when it is not the host                                                              |
| `ca`                 | string \| Buffer \| array of them | The root certificates of Node.js | PEM certificates to trust, in place of the defaults                                                       |
| `rejectUnauthorized` | boolean                           | `true`                           | `false`: any certificate is accepted. For tests only                                                      |
| `timeout`            | number                            | `10000`                          | Milliseconds the connection may take to open                                                              |
| `requestTimeout`     | number                            | `30000`                          | Milliseconds a request of the session may take, from sending it to the end of its response. `0`: no limit |
| `maxResponseSize`    | number                            | `67108864` (64 MiB)              | The most bytes of a response body. `0`: no limit                                                          |

## `Http3Session`

One QUIC connection. Its requests run at the same time.

### `session.request([options])`

Sends a request. Returns a `Promise` of the whole response.

| Option            | Type                         | Default                         | Description                                              |
| ----------------- | ---------------------------- | ------------------------------- | -------------------------------------------------------- |
| `method`          | string                       | `'GET'`                         |                                                          |
| `path`            | string                       | `'/'`                           |                                                          |
| `headers`         | object                       | none                            | A header to send more than once takes an array of values |
| `body`            | string \| Uint8Array \| null | none                            |                                                          |
| `timeout`         | number                       | The session's `requestTimeout`  | Milliseconds this request may take. `0`: no limit        |
| `maxResponseSize` | number                       | The session's `maxResponseSize` | The most bytes of the response body. `0`: no limit       |

The response:

| Property     | Type     | Description                                                                                                     |
| ------------ | -------- | --------------------------------------------------------------------------------------------------------------- |
| `status`     | number   |                                                                                                                 |
| `headers`    | object   | Names in lower case. A header sent more than once is joined with `', '`, except `set-cookie`, which is an array |
| `rawHeaders` | string[] | `[name, value, name, value, ...]`                                                                               |
| `body`       | Buffer   | The whole body                                                                                                  |

The promise is rejected, and the connection goes on, when:

- the request took longer than its timeout (`Request timed out after <n> ms`);
- the response body is larger than `maxResponseSize`, by its
  `Content-Length` or by the bytes that came
  (`Response body larger than maxResponseSize (<n> bytes)`). Nothing of the
  body is returned.

A response whose headers take more than 1 MiB is a connection error
(`H3_EXCESSIVE_LOAD`): the request is rejected and the session is closed.

The limits are integers that are not negative: `connect()` and `request()`
reject with a `TypeError` for anything else.

### `session.close()`

Closes the connection. Returns a `Promise`. Requests in flight fail.
