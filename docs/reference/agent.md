# The HTTP client (`Agent`)

`napi-http/agent.js` exports `Agent`, an HTTP/1.1 client with the interface
of [undici](https://undici.nodejs.org)'s `Agent`. It is a `Dispatcher`:
`request()`, `stream()`, `pipeline()` and `fetch()` take it as their
`dispatcher`, and `setGlobalDispatcher()` takes it for all of them.

```js
const { request } = require('undici')
const { Agent } = require('napi-http/agent.js')

const agent = new Agent()
const { statusCode, body } = await request('http://127.0.0.1:3000/', { dispatcher: agent })
console.log(statusCode, await body.text())
await agent.close()
```

TypeScript declarations come with the package (`agent.d.ts`).

## Requirements

| Requirement | Value                                                                                                  |
| ----------- | ------------------------------------------------------------------------------------------------------ |
| Platform    | Linux and macOS. On Windows `new Agent()` throws undici's `NotSupportedError`                          |
| `undici`    | `^8.14.1`, installed by the application: an optional peer dependency of napi-http                      |
| Thread      | The thread that creates the agent uses it. A worker thread makes its own                               |
| Protocols   | HTTP/1.1, over TCP, TLS or a unix socket. No HTTP/2 or HTTP/3 (for HTTP/3 see [the HTTP/3 client][h3]) |

[h3]: ./http3-client.md

## `new Agent([options])`

Options that are not listed are ignored. An option with a value that
cannot be one throws undici's `InvalidArgumentError`.

| Option                      | Type   | Default  | Description                                                                                            |
| --------------------------- | ------ | -------- | ------------------------------------------------------------------------------------------------------ |
| `connections`               | number | `0`      | The most connections to one origin. `0`: no limit                                                      |
| `keepAliveTimeout`          | number | `4000`   | Milliseconds a connection stays open with no request                                                   |
| `keepAliveMaxTimeout`       | number | `600000` | The most a server's `Keep-Alive: timeout=` may ask for, in milliseconds                                |
| `keepAliveTimeoutThreshold` | number | `2000`   | Milliseconds taken off a server's `Keep-Alive: timeout=`, to stop using a connection before the server |
| `headersTimeout`            | number | `300000` | Milliseconds to wait for the head of a response. `0`: no limit                                         |
| `bodyTimeout`               | number | `300000` | Milliseconds between two pieces of a response body. `0`: no limit                                      |
| `connectTimeout`            | number | `10000`  | The same as `connect.timeout`                                                                          |
| `socketPath`                | string | none     | The same as `connect.socketPath`                                                                       |
| `connect`                   | object | none     | How to connect: the table below. A function, which undici accepts, throws                              |

### `connect`

| Option               | Type                              | Default                          | Description                                                               |
| -------------------- | --------------------------------- | -------------------------------- | ------------------------------------------------------------------------- |
| `timeout`            | number                            | `10000`                          | Milliseconds a connection may take to open, TLS handshake included        |
| `socketPath`         | string                            | none                             | Connect to this unix socket, whatever the host and the port of the origin |
| `servername`         | string                            | The host of the origin           | The TLS server name                                                       |
| `ca`                 | string \| Buffer \| array of them | The root certificates of Node.js | PEM certificates to trust, in place of the defaults                       |
| `cert`               | string \| Buffer \| array of them | none                             | PEM client certificate chain, with `key`                                  |
| `key`                | string \| Buffer \| array of them | none                             | PEM private key of `cert`                                                 |
| `rejectUnauthorized` | boolean                           | `true`                           | `false`: any certificate is accepted. For tests only                      |

## Methods

The agent has the methods of undici's
[`Dispatcher`](https://undici.nodejs.org/#/docs/api/Dispatcher).

| Method                             | Description                                                                               |
| ---------------------------------- | ----------------------------------------------------------------------------------------- |
| `agent.dispatch(options, handler)` | Sends a request. What `request()`, `stream()`, `pipeline()` and `fetch()` call            |
| `agent.close()`                    | Returns a `Promise` that resolves once the requests in flight are done. New requests fail |
| `agent.destroy([error])`           | Fails the requests in flight and closes the connections. Returns a `Promise`              |
| `agent.compose(...interceptors)`   | undici's interceptors                                                                     |

An agent that is collected without `close()` or `destroy()` gives its
connections back. An agent with no request in flight does not keep the
process alive.

## Requests

| What                 | Behaviour                                                                                                             |
| -------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Origins              | `http:` and `https:`. Connections are pooled for each origin and reused (keep-alive)                                  |
| Request bodies       | Strings, Buffers, typed arrays, `Readable` streams, async iterables, `FormData` and the other bodies of `fetch()`     |
| Response bodies      | Streamed. A consumer that stops reading stops the agent from reading the socket                                       |
| `signal`             | An `AbortSignal` aborts the request, in flight or waiting for a connection                                            |
| `reset: true`        | The connection is not reused after the request                                                                        |
| `upgrade`, `CONNECT` | Not supported: `dispatch()` throws undici's `NotSupportedError`. So no WebSocket client and no tunnel through a proxy |
| Redirects, retries   | undici's interceptors, with `agent.compose()`                                                                         |
| Pipelining           | None: one request at a time on a connection                                                                           |

## Errors

The errors are undici's, from `require('undici').errors`:

| Error                    | When                                                                          |
| ------------------------ | ----------------------------------------------------------------------------- |
| `ConnectTimeoutError`    | The connection did not open within `connect.timeout`                          |
| `HeadersTimeoutError`    | The head of the response did not come within `headersTimeout`                 |
| `BodyTimeoutError`       | Nothing of the body came for `bodyTimeout`                                    |
| `SocketError`            | The connection closed before the response, or in the middle of it             |
| `HTTPParserError`        | The response is not HTTP/1.1                                                  |
| `RequestAbortedError`    | The request was aborted                                                       |
| `InvalidArgumentError`   | An option or a request that cannot be sent                                    |
| `NotSupportedError`      | `upgrade`, `CONNECT`, or an agent on Windows                                  |
| An `Error` with a `code` | The connection failed: `ECONNREFUSED`, `ENOTFOUND` and the other system codes |

## TLS

TLS is [rustls](https://github.com/rustls/rustls) with aws-lc-rs, TLS 1.2
and 1.3. One difference from OpenSSL: a certificate that is a certificate
authority (`CA:TRUE`) is refused as the certificate of a server.
