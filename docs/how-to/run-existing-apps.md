# How to run an existing application on napi-http

This guide shows how to serve an application written for `node:http`, or
for a framework built on it, through napi-http. It assumes the application
runs on Node.js today and that `napi-http` is installed in it.

## With the preload

Start the application with the preload. Nothing in its code changes:

```bash
node -r napi-http/compat/register app.js
```

`http.createServer()`, `https.createServer()`, `http2.createServer()` and
`http2.createSecureServer()` now return servers of napi-http with the API of
Node.js. This is the way that works for every framework.

| Application                   | Command                                                                    |
| ----------------------------- | -------------------------------------------------------------------------- |
| Express, Fastify, `node:http` | `node -r napi-http/compat/register app.js`                                 |
| Next.js                       | `NODE_OPTIONS='--require napi-http/compat/register' npx next start`        |
| `ws`, socket.io               | the same preload: they attach to the `node:http` server of the application |

To check that it is in effect, look at the server: a server of napi-http has
a `transport` property (`'local'` or `'thread'`), a server of Node.js has
none.

## Without the preload

`napi-http/compat` exports `createServer` with the signature of
`http.createServer([options], listener)`. Use it where you create the
server yourself:

```js
const { createServer } = require('napi-http/compat')

const server = createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' })
  res.end('ok')
})
server.listen(3000)
```

Fastify takes it as its server factory:

```js
const { createServer } = require('napi-http/compat')

const fastify = require('fastify')({
  serverFactory: (handler) => createServer(handler),
})
```

Express needs the preload. It builds its `req` and `res` on the classes of
`node:http` when it loads, and only the preload replaces those classes
before that happens.

## Picking the transport

The servers run on the local transport on Linux and macOS and on the thread
transport on Windows. To choose:

```bash
NAPI_HTTP_TRANSPORT=thread node -r napi-http/compat/register app.js
```

or, for one server, `createServer({ transport: 'thread' }, handler)`.

## If something behaves differently

- [Differences from `node:http`](../../compat/README.md) lists the
  behaviours that are known not to match, and why.
- `NAPI_HTTP_COMPAT_CLASSES=0` makes the preload leave
  `http.IncomingMessage`, `http.OutgoingMessage` and `http.ServerResponse`
  alone. Use it to find out whether a problem comes from a module that
  patches those classes. Express does not work with it.

## Related

- [The compatibility layer](../reference/compat.md) in the reference.
- [How to use WebSockets](./use-websockets.md).
