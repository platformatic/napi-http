'use strict'

// One node:http server with what WebSocket applications put on it: a `ws`
// server that takes the upgrades of /ws, socket.io (engine.io) on its own
// path, an upgrade refused with a raw response, and plain requests.
const http = require('node:http')
const { WebSocketServer } = require('ws')
const { Server } = require('socket.io')

const server = http.createServer((req, res) => {
  res.setHeader('content-type', 'text/plain')
  res.end(`plain ${req.method} ${req.url}`)
})

const wss = new WebSocketServer({
  noServer: true,
  handleProtocols: (protocols) => (protocols.has('chat.v2') ? 'chat.v2' : false),
})
wss.on('connection', (ws, req) => {
  ws.on('message', (data, isBinary) => {
    const text = isBinary ? '' : data.toString()
    if (text === 'close me') ws.close(4001, 'as asked')
    else if (text === 'ping me') ws.ping('are you there')
    else if (text === 'who am I') ws.send(JSON.stringify({ url: req.url, protocol: ws.protocol }))
    else ws.send(data, { binary: isBinary })
  })
})

server.on('upgrade', (req, socket, head) => {
  const { pathname } = new URL(req.url, 'http://server.test')
  if (pathname === '/ws') {
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req))
  } else if (pathname === '/refused') {
    socket.end('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: 14\r\n\r\nnot for you :(')
  }
  // /socket.io/ is engine.io's, and what nobody takes stays unanswered
})

// destroyUpgrade: engine.io would close the upgrades that are not its own
const io = new Server(server, { destroyUpgrade: false, maxHttpBufferSize: 4e6 })
io.on('connection', (socket) => {
  socket.emit('welcome', { transport: socket.conn.transport.name })
  socket.on('echo', (data, ack) => ack(data))
  socket.on('transport', (ack) => ack(socket.conn.transport.name))
  socket.on('large', (size, ack) => ack(Buffer.alloc(size, 'z')))
  socket.on('join', (room, ack) => {
    socket.join(room)
    ack()
  })
  socket.on('shout', (room, message) => io.to(room).emit('shouted', message))
  socket.on('leave me', () => socket.disconnect(true))
})

server.listen(Number(process.env.PORT), '127.0.0.1', () => console.log('listening'))
process.on('SIGTERM', () => process.exit(0))
