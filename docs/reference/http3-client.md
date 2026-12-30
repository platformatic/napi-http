# The HTTP/3 client

`napi-http/http3.js` is a small HTTP/3 client. Node.js has none, and a
server with `http3: true` needs one for its tests and its health checks. It
is not a general-purpose client: a response is read whole into memory, and
there is no redirect, cookie or connection pool.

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

| Option               | Type                              | Default                          | Description                                          |
| -------------------- | --------------------------------- | -------------------------------- | ---------------------------------------------------- |
| `host`               | string                            | `'localhost'`                    | The host to connect to                               |
| `port`               | number                            | `443`                            | The UDP port                                         |
| `servername`         | string                            | `host`                           | The TLS server name, when it is not the host         |
| `ca`                 | string \| Buffer \| array of them | The root certificates of Node.js | PEM certificates to trust, in place of the defaults  |
| `rejectUnauthorized` | boolean                           | `true`                           | `false`: any certificate is accepted. For tests only |
| `timeout`            | number                            | `10000`                          | Milliseconds the connection may take to open         |

## `Http3Session`

One QUIC connection. Its requests run at the same time.

### `session.request([options])`

Sends a request. Returns a `Promise` of the whole response.

| Option    | Type                         | Default | Description                                              |
| --------- | ---------------------------- | ------- | -------------------------------------------------------- |
| `method`  | string                       | `'GET'` |                                                          |
| `path`    | string                       | `'/'`   |                                                          |
| `headers` | object                       | none    | A header to send more than once takes an array of values |
| `body`    | string \| Uint8Array \| null | none    |                                                          |

The response:

| Property     | Type     | Description                                                                                                     |
| ------------ | -------- | --------------------------------------------------------------------------------------------------------------- |
| `status`     | number   |                                                                                                                 |
| `headers`    | object   | Names in lower case. A header sent more than once is joined with `', '`, except `set-cookie`, which is an array |
| `rawHeaders` | string[] | `[name, value, name, value, ...]`                                                                               |
| `body`       | Buffer   | The whole body                                                                                                  |

### `session.close()`

Closes the connection. Returns a `Promise`. Requests in flight fail.
