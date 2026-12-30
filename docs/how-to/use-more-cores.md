# How to use more than one core

This guide shows the ways to put more than one core to work for a napi-http
server. It assumes a server that is CPU-bound on one core.

First, what does not work: two processes cannot listen on the same port
with napi-http. The server opens its own socket, so `node:cluster` does not
share it between workers, and the second `listen()` on a port fails.

## Option 1: several processes behind a proxy

Run one process per core, each on a port of its own, and put a reverse
proxy or a load balancer in front (nginx, HAProxy, a Kubernetes Service
with one pod per core).

```bash
PORT=3001 node app.js &
PORT=3002 node app.js &
PORT=3003 node app.js &
PORT=3004 node app.js &
```

Each process uses the local transport, the faster of the two, and they
share nothing. This is the option that scales the handlers themselves:
choose it when your JavaScript is what uses the CPU.

## Option 2: the thread transport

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

## Option 3: worker threads

A `Worker` can run a server of its own, on its own port and its own event
loop. It is option 1 inside one process, and it needs the same proxy in
front.

## Related

- [The two servers and the two transports](../explanation/servers-and-transports.md),
  for why the local transport is the default and what the thread transport
  trades.
