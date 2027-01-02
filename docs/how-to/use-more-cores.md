# How to use more than one core

This guide shows the ways to put more than one core to work for a napi-http
server. It assumes a server that is CPU-bound on one core.

One server on the local transport uses one core. More cores means more
servers, and the options below differ in how the connections reach them.

## Option 1: one port for several threads or processes (Linux)

With `reusePort: true`, several servers listen on the same port, and Linux
gives each new connection to one of them (`SO_REUSEPORT`). Start one server
in each worker thread:

```js
const { Worker, isMainThread, threadId } = require('node:worker_threads')
const { availableParallelism } = require('node:os')

if (isMainThread) {
  for (let i = 0; i < availableParallelism(); i++) new Worker(__filename)
} else {
  const { createServer } = require('napi-http')

  const server = createServer(
    (req, res) => {
      res.setHeader('Content-Type', 'text/plain')
      res.end(`Hello from thread ${threadId}\n`)
    },
    { reusePort: true },
  )

  server.listen(3000, '127.0.0.1')
}
```

Ask it a few times: the answers come from different threads.

```bash
curl http://127.0.0.1:3000/
```

```
Hello from thread 2
```

Each thread has its own event loop and its own server on the local
transport, and they share nothing. Two threads on two cores serve about
twice the requests of one.
[`examples/worker-threads.js`](../../examples/worker-threads.js) is a
version that runs from a checkout.

The same option shares a port between processes: start the same program
several times, each with `reusePort: true` on the same port. The processes
must belong to the same user.

With the compatibility layer, it is the option of `listen()`, as on
`node:http`:

```js
server.listen({ port: 3000, host: '127.0.0.1', reusePort: true })
```

What to know before you choose it:

- Every server on the port must ask for `reusePort`. A server without it
  has the port to itself: its `listen()`, or the `listen()` of the ones
  that come after it, fails with `Address already in use`.
- The system picks the server of a connection, not of a request: all the
  requests of a keep-alive connection are handled by the same thread. A
  few long connections can land on the same thread.
- It is not available with `http3: true`, on macOS or on Windows:
  `listen()` rejects. Use option 2 there.
- Stop the traffic before you stop a server: by default, the connections
  that Linux had queued for a server that closes are reset, they do not
  move to the others.

## Option 2: several processes behind a proxy

Run one process per core, each on a port of its own, and put a reverse
proxy or a load balancer in front (nginx, HAProxy, a Kubernetes Service
with one pod per core).

```bash
PORT=3001 node app.js &
PORT=3002 node app.js &
PORT=3003 node app.js &
PORT=3004 node app.js &
```

Each process uses the local transport, and they share nothing. It works on
every platform and with HTTP/3, and the proxy decides how requests are
spread. A `Worker` per port, in one process, works the same way.

`node:cluster` does not share a port between napi-http servers: the server
opens its own socket, so the primary has none to hand to its workers. In a
cluster, give every worker `reusePort: true` (option 1) or a port of its
own.

## Option 3: the thread transport

On the thread transport one process uses several cores: the connections,
TLS and HTTP parsing run on a pool of threads, and the handlers on the
JavaScript thread.

```js
const server = createServer(handler, { transport: 'thread' })
```

or `NAPI_HTTP_TRANSPORT=thread` for the whole process.

Choose it when the work around your handlers is heavy and the handlers are
light: TLS with many new connections, large uploads. The handlers still run
on one thread, and each request costs more than on the local transport, so
measure before you keep it. On machines with many cores, raise `shards`
(the number of independent request streams between the threads and
JavaScript); 1 is right up to about four cores.

## Related

- [`createServer()` options](../reference/server.md#options), for
  `reusePort`.
- [The two servers and the two transports](../explanation/servers-and-transports.md),
  for why the local transport is the default and what the thread transport
  trades.
