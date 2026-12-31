# How to shut a server down gracefully

This guide shows how to stop a server on `SIGTERM` (what `docker stop` and
Kubernetes send) without dropping the requests that are being answered. It
assumes a working server.

## Steps

1. Call `server.close()` when the signal arrives. It stops accepting
   connections, lets the requests in flight finish, closes the idle
   connections, and resolves when all of that is done:

   ```js
   async function shutdown(signal) {
     console.log(`${signal}: closing`)
     await server.close()
     console.log('closed')
   }

   process.once('SIGTERM', () => shutdown('SIGTERM'))
   process.once('SIGINT', () => shutdown('SIGINT'))
   ```

   The process then exits by itself, once nothing else keeps it alive (a
   database pool, a timer): close those after the server.

2. Bound how long a request may hold the shutdown. A handler that never
   answers would keep `close()` waiting; `requestTimeoutMs` answers such a
   request with 503 and closes its connection:

   ```js
   const server = createServer(handler, { requestTimeoutMs: 10_000 })
   ```

   Give your orchestrator a grace period longer than that (Kubernetes:
   `terminationGracePeriodSeconds`).

3. Check it: start a slow request, send the signal, and see the request
   complete before the process exits.

   ```bash
   curl http://127.0.0.1:3000/slow &
   kill -TERM <pid>
   ```

## With the compatibility layer

`server.close(callback)` of `napi-http/compat` behaves like the one of
`node:http`: it takes a callback, not a promise, and
`server.closeIdleConnections()` and `server.closeAllConnections()` exist.
An upgraded connection (a WebSocket) counts for `close()` until its client
has ended its side (see
[difference A6](../../compat/README.md#a6-upgraded-sockets-do-not-hold-the-server-open-after-the-client-ends-its-side)):
close your WebSocket server first.

## Notes

- The port is free when `close()` resolves: a new server can listen on it
  at once.
- A server of the plain API cannot `listen()` again after `close()`. Create
  a new one.

## Related

- [`examples/graceful-shutdown.js`](../../examples/graceful-shutdown.js),
  which runs.
