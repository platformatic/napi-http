# How to set limits and timeouts

This guide shows how to bound what a client can make a server wait for or
hold: the size of a request head, the size of a body, and the time a
request may take. It assumes a working server that is reachable from an
untrusted network.

## On the plain server

Pass the limits as options. These are the defaults:

```js
createServer(handler, {
  headersTimeoutMs: 60_000, // a request head must arrive within this
  requestTimeoutMs: 60_000, // a handler must start its response within this
  maxHeaderSize: 16_384, // bytes of a request head
  maxBodyBytes: 0, // bytes of a request body; 0: no limit
})
```

| To bound                    | Set                | What the client gets                                                                                                                                                                       |
| --------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Slow or idle connections    | `headersTimeoutMs` | The connection is closed. It is also how long an idle keep-alive connection stays open, how long a TLS handshake may take, and how long an HTTP/2 connection stays open without a request. |
| Handlers that do not answer | `requestTimeoutMs` | 503, and the connection is closed.                                                                                                                                                         |
| Large request heads         | `maxHeaderSize`    | 431, and the connection is closed.                                                                                                                                                         |
| Large uploads               | `maxBodyBytes`     | 413, and the connection is closed.                                                                                                                                                         |

1. Set `maxBodyBytes` if your handlers keep bodies in memory. It has no
   limit by default, because the server itself does not keep a body: it
   hands each chunk to the handler.
2. Lower `headersTimeoutMs` on a server that faces the internet directly, so
   that idle connections cost less. Keep it above the keep-alive timeout of
   a proxy in front of the server, or the proxy will reuse connections that
   the server has just closed.
3. Leave the timeouts on. `0` disables one.

## On the compatibility layer

The servers of `napi-http/compat` take the options and properties of
`node:http`, with its defaults:

```js
const server = createServer({ requestTimeout: 30_000, maxHeaderSize: 8192 }, handler)
server.headersTimeout = 20_000
server.keepAliveTimeout = 5_000
server.maxRequestsPerSocket = 1000
```

| `node:http` setting    | Default                              |
| ---------------------- | ------------------------------------ |
| `headersTimeout`       | 60 s (or `requestTimeout`, if lower) |
| `requestTimeout`       | 300 s                                |
| `keepAliveTimeout`     | 5 s                                  |
| `maxRequestsPerSocket` | 0 (no limit)                         |
| `maxHeadersCount`      | no limit                             |

A request that times out gets `408`, through `'clientError'` when the server
has a listener for it, as on `node:http`. There is no option of `node:http`
for the size of a body: check `Content-Length` and count the chunks in the
application, or with the body parser of your framework.

A body that the handler does not read is not read from its connection
either, as on `node:http`: a request holds its high water mark of it, and
the rest stays with the client until the handler reads. So a handler that
reads an upload at its own pace, or pipes it somewhere slow, keeps a bounded
part of it in memory. `headersTimeout` also bounds the TLS handshake and an
HTTP/2 connection without requests (see
[the differences](../../compat/README.md#a10-headerstimeout-also-bounds-tls-handshakes-and-idle-http2-connections)).

## Related

- [Options](../reference/server.md#options) in the reference.
- [The security policy](../../SECURITY.md), for what counts as a
  vulnerability when a limit can be got around.
