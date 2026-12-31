# How to use WebSockets

This guide shows how to accept WebSocket connections on a napi-http server
with [`ws`](https://github.com/websockets/ws) or socket.io. It assumes you
know the library you use.

WebSocket libraries take over a connection through the `'upgrade'` event of
a `node:http` server. The plain server of `napi-http` does not have that
event: use the server of `napi-http/compat`, or the preload.

## With `ws`

```js
const { WebSocketServer } = require('ws')
const { createServer } = require('napi-http/compat')

const server = createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' })
  res.end('Open a WebSocket to this address\n')
})

const wss = new WebSocketServer({ server })
wss.on('connection', (ws) => {
  ws.on('message', (data, isBinary) => {
    ws.send(isBinary ? data : `echo: ${data}`, { binary: isBinary })
  })
})

server.listen(3000, '127.0.0.1')
```

Check it:

```bash
npx wscat -c ws://127.0.0.1:3000/
> hi
< echo: hi
```

## With socket.io

Give socket.io the same server: `new Server(server)`. Both of its
transports work, WebSocket and long polling, and so does the upgrade from
one to the other.

## With an application you do not want to change

Start it with the preload: `node -r napi-http/compat/register app.js`. The
`http.createServer()` that `ws`, socket.io or your framework call returns a
server that emits `'upgrade'`.

## Related

- [`examples/websocket.js`](../../examples/websocket.js), which runs.
- [Difference A6](../../compat/README.md#a6-upgraded-sockets-do-not-hold-the-server-open-after-the-client-ends-its-side):
  how an upgraded connection counts for `server.close()`.
