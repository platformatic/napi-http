# How to make HTTP requests with the Agent

This guide shows how to send HTTP requests through napi-http's `Agent`: with
undici's `request()`, with `fetch()`, for a whole process, over HTTPS and to
a unix socket. It assumes an application that uses
[undici](https://undici.nodejs.org) or `fetch()`, on Linux or macOS.

The agent is an HTTP/1.1 client. If you need HTTP/2, a WebSocket client or
a proxy tunnel, keep undici's own `Agent` for those requests.

## Install undici

The agent is a dispatcher of undici, and uses the undici of your
application:

```bash
npm install napi-http undici
```

## Pass the agent to a request

```js
const { request } = require('undici')
const { Agent } = require('napi-http/agent.js')

const agent = new Agent({ connections: 16 })

const { statusCode, headers, body } = await request('http://127.0.0.1:3000/items', { dispatcher: agent })
console.log(statusCode, headers['content-type'], await body.json())
```

Create one agent and keep it: it holds the connections, and a new agent for
each request opens a new connection each time.

## Use it with `fetch()`

Both the `fetch()` of undici and the one of Node.js take the agent as
`dispatcher`:

```js
const response = await fetch('http://127.0.0.1:3000/items', {
  dispatcher: agent,
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ name: 'tea' }),
})
console.log(response.status, await response.json())
```

## Use it for every request of the process

```js
const { setGlobalDispatcher } = require('undici')
const { Agent } = require('napi-http/agent.js')

setGlobalDispatcher(new Agent())
```

From there `fetch()` and undici's `request()`, `stream()` and `pipeline()`
go through the agent when they name no dispatcher. A request that the agent
does not support (`upgrade`, `CONNECT`) then fails: give that request
undici's `Agent` as its `dispatcher`.

## Connect over HTTPS with your own certificate authority

The agent trusts the root certificates of Node.js. For a server with a
private certificate authority, name it:

```js
const { readFileSync } = require('node:fs')

const agent = new Agent({
  connect: { ca: readFileSync('ca.pem') },
})
```

For mutual TLS add `cert` and `key` to `connect`. If the name on the
certificate is not the host of the URL, add `servername`.

## Connect to a unix socket

```js
const agent = new Agent({ connect: { socketPath: '/run/app.sock' } })
const { body } = await request('http://localhost/status', { dispatcher: agent })
```

The host of the URL becomes the `Host` header and nothing else.

## Limit the connections and the waiting

```js
const agent = new Agent({
  connections: 64, // to one origin
  headersTimeout: 10_000, // for the head of a response
  bodyTimeout: 10_000, // between two pieces of a body
  connect: { timeout: 2_000 },
})
```

A request beyond `connections` waits for a connection of its origin. To
stop a single request, pass it an `AbortSignal`:

```js
await request(url, { dispatcher: agent, signal: AbortSignal.timeout(5_000) })
```

## Close the agent

```js
await agent.close() // once the requests in flight are done
```

`agent.destroy()` does not wait: the requests in flight fail.

## Related

- [The HTTP client (`Agent`)](../reference/agent.md): every option, method
  and error.
- [The HTTP/3 client](../reference/http3-client.md), for requests over
  HTTP/3.
