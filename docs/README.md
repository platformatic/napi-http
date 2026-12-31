# napi-http documentation

The documentation is in four parts, after what you are here to do.

## Tutorials: learn by building

Start here if napi-http is new to you.

- [Build your first server](./tutorials/first-server.md)
- [Run an Express application on napi-http](./tutorials/existing-app.md)
- [Build a Fastify API on napi-http](./tutorials/fastify.md)
- [Serve a Next.js application with napi-http](./tutorials/nextjs.md)

## How-to guides: get something done

For users of the package:

- [How to run an existing application on napi-http](./how-to/run-existing-apps.md)
- [How to serve HTTPS and HTTP/2](./how-to/serve-https.md)
- [How to enable HTTP/3](./how-to/enable-http3.md)
- [How to use WebSockets](./how-to/use-websockets.md)
- [How to stream request and response bodies](./how-to/stream-bodies.md)
- [How to set limits and timeouts](./how-to/set-limits-and-timeouts.md)
- [How to shut a server down gracefully](./how-to/shut-down-gracefully.md)
- [How to use more than one core](./how-to/use-more-cores.md)
- [How to get the most throughput](./how-to/tune-for-throughput.md)
- [How to make HTTP requests with the Agent](./how-to/make-requests.md)

For contributors:

- [How to build napi-http from source](./how-to/build-from-source.md)
- [How to benchmark](./how-to/benchmark.md)
- [How to run the framework test suites](./how-to/run-framework-suites.md)
- [How to release napi-http](./how-to/release.md)

## Reference: look something up

- [The server API](./reference/server.md): `napi-http`
- [The compatibility layer](./reference/compat.md): `napi-http/compat` and
  the preload
- [Differences from `node:http`](../compat/README.md)
- [The HTTP client (`Agent`)](./reference/agent.md): `napi-http/agent.js`
- [The HTTP/3 client](./reference/http3-client.md): `napi-http/http3.js`
- [Platforms, protocols and environment](./reference/platforms.md)
- [The examples](../examples/README.md)
- [The framework suites](./reference/framework-suites.md)

## Explanation: understand why

- [How napi-http works](./explanation/architecture.md)
- [The two servers and the two transports](./explanation/servers-and-transports.md)
- [Where the speed comes from](./explanation/performance.md)

## Elsewhere

- [The measurement log](../benchmarks/README.md): every benchmark result,
  dated, with its method.
- [The security policy](../SECURITY.md): how to report a vulnerability.
