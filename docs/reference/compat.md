# The compatibility layer

`napi-http/compat` has the server API of `node:http` and `node:http2` on the
napi-http transports. The servers, requests and responses have the types and
the behaviour of Node.js; [Differences from `node:http`](../../compat/README.md)
lists what does not match.

```js
const { createServer, createHttp2Server } = require('napi-http/compat')
```

TypeScript declarations come with the package (`compat/index.d.ts`): the
types are those of `node:http` and `node:http2`, from `@types/node`.

## The preload

```bash
node -r napi-http/compat/register app.js
```

Replaces, for the whole process:

| Of Node.js                                                            | With                                                               |
| --------------------------------------------------------------------- | ------------------------------------------------------------------ |
| `http.createServer()`, `https.createServer()`, `new http.Server()`    | `createServer()` of this module                                    |
| `http2.createServer()`, `http2.createSecureServer()`                  | `createHttp2Server()` of this module                               |
| `http.IncomingMessage`, `http.OutgoingMessage`, `http.ServerResponse` | The classes of this module (not with `NAPI_HTTP_COMPAT_CLASSES=0`) |

The client side of `node:http` (`http.request()`, `http.get()`, agents) is
not touched.

## `createServer([options][, listener])`

Like `http.createServer()`. Returns a server of `node:http`'s API on the
transport of the platform, or on the one `options.transport` names. It
speaks HTTP/1.1 only, as on Node.js: HTTP/2 is for `createHttp2Server()`.

`options` takes those of `http.createServer()` (`requestTimeout`,
`headersTimeout`, `keepAliveTimeout`, `maxHeaderSize`,
`maxRequestsPerSocket`, `connectionsCheckingInterval`, ...) and:

| Option      | Type                    | Default                                                                    | Description                                                                     |
| ----------- | ----------------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `transport` | `'local'` \| `'thread'` | `NAPI_HTTP_TRANSPORT`, or `'local'` where it exists, `'thread'` on Windows | Where the server runs                                                           |
| `key`       | string \| Buffer        | none                                                                       | PEM private key. With `cert`, the server speaks HTTPS, like one of `node:https` |
| `cert`      | string \| Buffer        | none                                                                       | PEM certificate chain                                                           |
| `http3`     | boolean                 | `false`                                                                    | With `key` and `cert`: HTTP/3 too, on the UDP port of the same number           |

The server has everything a `http.Server` has (`listen()` with a callback,
`close()`, `closeIdleConnections()`, `closeAllConnections()`, the
`'request'`, `'upgrade'`, `'connect'`, `'clientError'`, `'checkContinue'`
events, the timeout properties), and:

- `server.transport`: `'local'` or `'thread'`. Read-only.

`listen()` takes the `reusePort` option of `net.Server` (Linux):
`server.listen({ port, reusePort: true })` shares the port with the other
servers that listen on it the same way. See
[How to use more than one core](../how-to/use-more-cores.md).

`req.socket` is an object with the part of `net.Socket` that applications
use (`remoteAddress`, `remotePort`, `encrypted`, `destroy()`, events). It
has no file descriptor: the connection belongs to Rust. After an upgrade,
the socket given to `'upgrade'` carries the bytes of the connection both
ways.

## `createThreadServer([options][, listener])`, `createLocalServer([options][, listener])`

`createServer()` on the transport they name. `createLocalServer()` throws on
Windows.

## `createHttp2Server([options][, listener])`

Like `http2.createServer()`, or `http2.createSecureServer()` with `key` and
`cert`, with the compatibility API of `node:http2`
(`Http2ServerRequest`, `Http2ServerResponse`). Takes the same four options
as above. `createThreadHttp2Server()` and `createLocalHttp2Server()` name
the transport.

## Classes

| Export                                                 | What it is                                                                      |
| ------------------------------------------------------ | ------------------------------------------------------------------------------- |
| `IncomingMessage`, `OutgoingMessage`, `ServerResponse` | The classes of the requests and responses, with the API of the `node:http` ones |
| `STATUS_CODES`                                         | `http.STATUS_CODES`                                                             |
| `CompatServer`, `LocalCompatServer`                    | The classes of the servers of the thread and of the local transport             |
| `serverClass([transport])`                             | The class of the servers of a transport; by default, the one of the process     |
| `FakeSocket`                                           | The class of `req.socket`                                                       |

## Async context and diagnostics channels

A batch brings many requests at once, and each is still handled in an async scope of its own:

- A handler starts in the async context of the call to `listen()`, as on `node:http`: an `AsyncLocalStorage` store that was active there is the store of every handler.
- What a handler does to the context ends with it. A store entered with `AsyncLocalStorage.enterWith()` in one handler, or in a listener of a request body, is not there for another request.
- A store follows its request: through what the handler awaits, into the callbacks of `res.write()` and `res.end()`, and into the `'finish'` and `'close'` listeners of the response.

The server publishes these channels of `node:diagnostics_channel`, with the messages of `node:http`:

| Channel                        | Message                                 | When                                    |
| ------------------------------ | --------------------------------------- | --------------------------------------- |
| `http.server.response.created` | `{ request, response }`                 | The response object of a request exists |
| `http.server.request.start`    | `{ request, response, socket, server }` | Before the `'request'` listeners run    |
| `http.server.response.finish`  | `{ request, response, socket, server }` | The response was handed to the system   |

What differs from `node:http` is [A13](../../compat/README.md#a13-one-async-id-for-the-requests-of-a-server).

## Environment variables

| Variable                   | Values            | Effect                                                                                                                                                                     |
| -------------------------- | ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NAPI_HTTP_TRANSPORT`      | `local`, `thread` | The transport of the servers that do not name one                                                                                                                          |
| `NAPI_HTTP_COMPAT_CLASSES` | `0`               | The preload leaves `http.IncomingMessage`, `http.OutgoingMessage` and `http.ServerResponse` as they are. Frameworks that build on those classes (Express) do not work then |

## What it is tested against

Each behaviour has a test in `__test__/compat*.spec.ts` that runs against
`node:http` as the reference and against both transports. The test suites
of Express and Fastify, and checks for Next.js, `ws` and socket.io, run on
it in CI: see [The framework suites](./framework-suites.md).
