# The two servers and the two transports

napi-http offers two APIs and runs each on two transports. This page
explains why there are two of each, and how to think about the choice. For
the steps, see [How to run an existing application](../how-to/run-existing-apps.md)
and [How to use more than one core](../how-to/use-more-cores.md).

## Two servers: plain and compatible

The API of `node:http` is large. A request is a readable stream with a
socket; a response is a writable stream with dozens of methods, implicit
headers, trailers, interim responses; the server emits a dozen events.
Frameworks use nearly all of it. Each part has a cost on every request,
whether a given handler uses it or not: objects to allocate, state to
track, events to emit in the order Node.js emits them.

So there are two servers:

- **The plain server** (`napi-http`) has the part that a handler needs:
  the method, the URL, the headers, body events, a status code, headers and
  `write()`/`end()`. It is the fastest way to serve a request from
  JavaScript with this package, and its API is small enough to read in a
  minute.
- **The compatibility layer** (`napi-http/compat`) has the whole server
  API of `node:http`, built on the plain machinery. It is what Express,
  Fastify and Next.js run on. It costs some of the speed, and what is left
  is still about twice `node:http` under load.

The rule of thumb: a service you write from scratch and want as fast as
possible goes on the plain server; anything that exists already, or uses a
framework, goes on the compatibility layer, usually through the preload so
that not a line changes.

## How close the compatibility layer is

Close enough that the frameworks' own test suites pass on it: Express's
whole suite, Fastify's but for three tests, and byte-for-byte checks of
Next.js, `ws` and socket.io against plain Node.js. They run in CI on both
transports.

It is not identical, and it does not pretend to be. The behaviours that
differ are a short, numbered list
([Differences from `node:http`](../../compat/README.md)), each with its
reason. Most come from a deliberate decision: HTTP is parsed by hyper, not
by the parser of Node.js, and where the two disagree on something that no
correct client depends on (how pipelined requests are scheduled, whether a
connection that announced `Connection: close` really closes), napi-http
keeps hyper's behaviour instead of carrying a patched parser. A list that
is short, explicit and tested is easier to live with than a claim of full
compatibility that is nearly true.

## Two transports: local and thread

The transport is where the Rust side runs (see
[How napi-http works](./architecture.md#two-transports)).

The thread transport came first, and it looks like the obvious design: put
the I/O on other cores and keep the JavaScript thread for handlers. It does
use those cores. But every request then crosses between two threads twice,
and a crossing means a queue, a wake-up and cache lines that move from one
core to the other. In measurements, that costs more than the parsing it
moves away: the thread transport does not catch up with the local one even
when it has a spare core to itself.

The local transport gives up the extra cores and gets rid of the crossing.
One server uses one core, exactly like `node:http`, and that core does
nothing but useful work. It is the default wherever it exists.

What follows from that:

- **Scaling is by server.** More cores means more servers, each in a
  worker thread or a process of its own. The server owns its socket, so
  `node:cluster` cannot hand it one: on Linux the servers share a port
  with `reusePort` and the system spreads the connections, elsewhere each
  needs a port and something in front.
- **The thread transport is for work that is not the handler's.** TLS
  handshakes for many new connections, large bodies: there, the pool of
  threads earns its crossing. And it is the transport of Windows.
- **Handlers, options and protocols are the same on both.** The choice can
  be made, and changed, with an environment variable.
