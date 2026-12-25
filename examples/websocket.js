'use strict'

// WebSockets with `ws` on the node:http compat server: the server emits
// 'upgrade' with the connection, as node:http does, and ws takes it from
// there. socket.io works the same way.
//
//   npm install ws
//   node examples/websocket.js
//   npx wscat -c ws://127.0.0.1:3000/

const { WebSocketServer } = require('ws')
const { createServer } = require('../compat/index.js') // require('napi-http/compat')

// node:http's signature: createServer([options], listener)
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

server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1', () => {
  const { address, port } = server.address()
  console.log(`listening on http://${address}:${port}`)
})
