# napi-http

![CI](https://github.com/platformatic/napi-http/workflows/CI/badge.svg)

An experimental high-performance HTTP server for Node.js, written in Rust on
[tokio](https://tokio.rs) and [hyper](https://hyper.rs) and exposed through
[napi-rs](https://napi.rs). It keeps the familiar `createServer((req, res) => ...)`
programming model while HTTP parsing, TLS, connection handling, and I/O are
done in Rust.

- **Your application runs on it as it is.** napi-http has the server API of
  `node:http` and `node:http2`: Express, Fastify, Next.js, `ws` and
  socket.io run on it unchanged.
- **It is a Node-API addon.** `npm install` fetches a prebuilt binary for
  your platform, and the same binary serves every supported version of
  Node.js.

## Performance

**Express and Fastify more than twice as fast, without changing a line of
the application. On a hello world, about 3x the throughput of `node:http`,
and level with uWebSockets.js or ahead of it from four connections up.**

The frameworks you already run, started with
`node -r napi-http/compat/register app.js`, 256 connections, requests per
second:

| Framework | Node.js | On `node:http` | On napi-http | |
| --- | --- | --- | --- | --- |
| Express 5 | 24.24 | 21,200 | **47,200** | **2.2x** |
| Express 5 | 26.15 | 20,600 | **48,700** | **2.4x** |
| Fastify 5 | 24.24 | 35,900 | **83,200** | **2.3x** |
| Fastify 5 | 26.15 | 39,000 | **79,900** | **2.1x** |

Next.js serves a prerendered page twice as fast, and a server-rendered one
1.8 to 1.9x.

A hello world on one core, 64 keep-alive connections, requests per second:

| Server | Node.js 24.24 | | Node.js 26.15 | |
| --- | --- | --- | --- | --- |
| **napi-http** | **137,000** | **3.2x** | **134,900** | **2.8x** |
| uWebSockets.js | 120,900 | 2.8x | 124,500 | 2.6x |
| `node:http` | 43,000 | 1x | 47,600 | 1x |

`node:http` gets faster with Node.js: on 24.18 the same hello world was at
31,400, and napi-http at 4.1x.

uWebSockets.js is in this table as the measure of what is possible from
Node.js. On a hello world, over the runs of the measurement log, napi-http
is level with it from four connections up or ahead of it (by up to 26%,
depending on the client), and 3 to 12% behind at one or two (15 to 36%
behind when the requests are pipelined). The 12% is Node.js 26, where it
is also 4% behind at four. So nothing is given up under
load, and that is all the comparison is for. The reason to use napi-http
is another: uWebSockets.js has an API of its own, and an application is
written for it. napi-http runs the applications written for `node:http`,
and installs as a Node-API addon.

Measured with `wrk` on Linux (Intel i7-7700, Node.js 24.24.0 and 26.15.1,
uWebSockets.js 20.72), server and client on separate cores, medians of
nine alternating runs for the hello world and averages of three for
Express, Fastify and Next.js (Next.js with 64 connections). The binaries
are profile-guided builds (`npm run build:pgo`), as the ones CI builds for
Linux (glibc), Windows and macOS on Apple silicon are. Express or Fastify
on a single connection, one request after the other, are level with
`node:http`, not faster. A large part of what a framework gains comes from
the order in which a batch runs the handlers, which suits the caches of
the processor: expect less on a processor with a large second-level cache
than on this one (256 KiB).
[Where the speed comes from](./docs/explanation/performance.md) explains
the numbers, and [the measurement log](./benchmarks/README.md) has the
method and every result, including HTTP/2, HTTP/3, TLS, uploads and Bun.

## Install

```bash
npm install napi-http
```

Prebuilt binaries for Linux (x64 and arm64, glibc and musl), macOS (arm64
and x64) and Windows (x64 and arm64). Node.js 22 or later; 22, 24 and 26
are tested.

## Use

A server of your own:

```js
const { createServer } = require('napi-http')

const server = createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

server.listen(3000, '127.0.0.1').then(() => console.log(server.address()))
```

An application you already have (Express, Fastify, Next.js, `ws`,
socket.io, plain `node:http`), without changing it:

```bash
node -r napi-http/compat/register app.js
```

HTTPS and HTTP/2 with `{ key, cert }`, HTTP/3 with `http3: true` on top.

## Documentation

The [documentation](./docs/README.md) is in four parts:

| | |
| --- | --- |
| **Tutorials**: learn by building | [Build your first server](./docs/tutorials/first-server.md), [Run an Express application on napi-http](./docs/tutorials/existing-app.md), [Build a Fastify API](./docs/tutorials/fastify.md), [Serve a Next.js application](./docs/tutorials/nextjs.md) |
| **How-to guides**: get something done | [Run an existing application](./docs/how-to/run-existing-apps.md), [HTTPS and HTTP/2](./docs/how-to/serve-https.md), [HTTP/3](./docs/how-to/enable-http3.md), [WebSockets](./docs/how-to/use-websockets.md), [streaming](./docs/how-to/stream-bodies.md), [limits and timeouts](./docs/how-to/set-limits-and-timeouts.md), [graceful shutdown](./docs/how-to/shut-down-gracefully.md), [more than one core](./docs/how-to/use-more-cores.md), [throughput](./docs/how-to/tune-for-throughput.md), [HTTP requests with the Agent](./docs/how-to/make-requests.md) |
| **Reference**: look something up | [The server API](./docs/reference/server.md), [the compatibility layer](./docs/reference/compat.md), [differences from `node:http`](./compat/README.md), [the HTTP client (`Agent`)](./docs/reference/agent.md), [the HTTP/3 client](./docs/reference/http3-client.md), [platforms, protocols and environment](./docs/reference/platforms.md) |
| **Explanation**: understand why | [How napi-http works](./docs/explanation/architecture.md), [the two servers and the two transports](./docs/explanation/servers-and-transports.md), [where the speed comes from](./docs/explanation/performance.md) |

Runnable examples are in [examples/](./examples/README.md). To work on
napi-http itself, start with
[How to build napi-http from source](./docs/how-to/build-from-source.md).

## Status

Experimental. The API of the plain server is small on purpose and may
still change; the compatibility layer follows `node:http`. One server uses
one core on the default transport; on Linux, several share a port with
`reusePort`: see
[How to use more than one core](./docs/how-to/use-more-cores.md).

## Security

To report a vulnerability, see [SECURITY.md](./SECURITY.md). Please do not
open a public issue for it.

## License

[Apache-2.0](./LICENSE). Copyright Platformatic Inc.
