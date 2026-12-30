# napi-http

![CI](https://github.com/platformatic/napi-http/workflows/CI/badge.svg)

An experimental high-performance HTTP server for Node.js, written in Rust on
[tokio](https://tokio.rs) and [hyper](https://hyper.rs) and exposed through
[napi-rs](https://napi.rs). It keeps the familiar `createServer((req, res) => ...)`
programming model while HTTP parsing, TLS, connection handling, and I/O are
done in Rust.

## Performance

**4x the throughput of `node:http`. Faster than uWebSockets.js under load.
Express and Fastify more than twice as fast, without changing a line of the
application.**

A hello world on one core, 64 keep-alive connections, requests per second:

| Server | Requests/s | |
| --- | --- | --- |
| **napi-http** | **116,900** | **4.1x** |
| uWebSockets.js | 106,700 | 3.8x |
| `node:http` | 28,300 | 1x |

The frameworks you already run, started with
`node -r napi-http/compat/register app.js`, 256 connections:

| Framework | On `node:http` | On napi-http | |
| --- | --- | --- | --- |
| Express 5 | 19,100 | **44,700** | **2.3x** |
| Fastify 5 | 29,400 | **79,800** | **2.7x** |

Next.js serves a prerendered page 2.2x as fast and a server-rendered one
2.1x.

Measured with `wrk` on Linux (Intel i7-7700, Node.js 24.18, uWebSockets.js
20.72), server and client on separate cores, medians of nine alternating
runs for the first table and averages of three for the second. The binaries
are profile-guided builds (`npm run build:pgo`), as the ones CI builds for
Linux (glibc), Windows and macOS on Apple silicon are. Where napi-http does
not lead: with one or two connections uWebSockets.js is 10% ahead, and
Express or Fastify on a single connection, one request after the other, are
level with `node:http`, not faster.
[Where the speed comes from](./docs/explanation/performance.md) explains
the numbers, and [the measurement log](./benchmarks/README.md) has the
method and every result, including HTTP/2, HTTP/3, TLS, uploads and Bun.

## Install

```bash
npm install napi-http
```

Prebuilt binaries for Linux (x64 and arm64, glibc and musl), macOS (arm64
and x64) and Windows (x64 and arm64). Node.js 22 or later; 22 and 24 are
tested.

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
one port and, on the default transport, one core: see
[How to use more than one core](./docs/how-to/use-more-cores.md).

## Security

To report a vulnerability, see [SECURITY.md](./SECURITY.md). Please do not
open a public issue for it.

## License

MIT
