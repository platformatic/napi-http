// What clients do with the ws and socket.io server (websockets-app/), on
// plain Node.js and on the compat layer. Each check records what a client
// saw; websockets.mjs compares the two sets.
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import http from 'node:http'
import net from 'node:net'

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const sha = (bytes) => createHash('sha1').update(bytes).digest('hex').slice(0, 12)

// A check that does not end is an answer too
async function within(ms, what) {
  let timer
  const late = new Promise((resolve) => {
    timer = setTimeout(() => resolve({ error: `no answer in ${ms} ms` }), ms)
  })
  try {
    return await Promise.race([what().catch((error) => ({ error: String(error?.message ?? error) })), late])
  } finally {
    clearTimeout(timer)
  }
}

// What a raw socket receives for `bytes` within `wait` ms, as text
function raw(port, bytes, wait = 400) {
  return new Promise((resolve) => {
    const socket = net.connect(port, '127.0.0.1')
    let text = ''
    let closed = false
    socket.on('data', (chunk) => (text += chunk.toString('latin1')))
    socket.on('close', () => (closed = true))
    socket.on('error', () => {})
    socket.write(bytes)
    setTimeout(() => {
      socket.destroy()
      resolve({ text, closed })
    }, wait)
  })
}

const upgrade = (path, extra = '') =>
  `GET ${path} HTTP/1.1\r\nHost: server.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n` +
  `Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n${extra}\r\n`

function get(port, path) {
  return new Promise((resolve) => {
    http
      .get({ port, host: '127.0.0.1', path, agent: false }, (res) => {
        const chunks = []
        res.on('data', (chunk) => chunks.push(chunk))
        res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString() }))
      })
      .on('error', (error) => resolve({ error: error.code }))
  })
}

// `modules`: ws and socket.io-client, as the application has them installed
export async function websocketChecks(port, { WebSocket, io }) {
  const results = {}
  const check = async (name, what, ms = 10_000) => {
    results[name] = await within(ms, what)
  }
  const url = `ws://127.0.0.1:${port}`

  const open = async (path, protocols) => {
    const ws = new WebSocket(`${url}${path}`, protocols)
    ws.on('error', () => {})
    await once(ws, 'open')
    return ws
  }
  const reply = async (ws, data) => {
    const answer = once(ws, 'message')
    ws.send(data)
    const [message, isBinary] = await answer
    return isBinary ? message : message.toString()
  }

  await check('ws: the handshake, byte for byte', async () => {
    const { text, closed } = await raw(port, upgrade('/ws?room=1'))
    return { text, closed }
  })
  await check('ws: a subprotocol is chosen', async () => {
    const { text } = await raw(port, upgrade('/ws', 'Sec-WebSocket-Protocol: chat.v1, chat.v2\r\n'))
    return { text }
  })
  await check('ws: text and binary messages come back', async () => {
    const ws = await open('/ws?room=2', ['chat.v2'])
    const who = JSON.parse(await reply(ws, 'who am I'))
    const text = await reply(ws, 'hello')
    const small = await reply(ws, Buffer.from([0, 1, 2, 255]))
    ws.terminate()
    return { who, text, small: [...small] }
  })
  await check(
    'ws: large messages come back whole',
    async () => {
      const ws = await open('/ws')
      const sizes = {}
      for (const size of [70_000, 1_000_000, 8_000_000]) {
        const sent = Buffer.alloc(size, size % 251)
        const received = await reply(ws, sent)
        sizes[size] = { length: received.length, same: sha(received) === sha(sent) }
      }
      const after = await reply(ws, 'still there')
      ws.terminate()
      return { sizes, after }
    },
    30_000,
  )
  await check('ws: many messages at once keep their order', async () => {
    const ws = await open('/ws')
    const received = []
    const all = new Promise((resolve) => {
      ws.on('message', (message) => {
        received.push(message.toString())
        if (received.length === 2000) resolve()
      })
    })
    for (let i = 0; i < 2000; i++) ws.send(`message ${i}`)
    await all
    ws.terminate()
    return { inOrder: received.every((message, i) => message === `message ${i}`) }
  })
  await check('ws: a ping from the server, and the pong it gets', async () => {
    const ws = await open('/ws')
    const ping = once(ws, 'ping')
    ws.send('ping me')
    const [payload] = await ping
    ws.terminate()
    return { ping: payload.toString() }
  })
  await check('ws: the server closes', async () => {
    const ws = await open('/ws')
    const closed = once(ws, 'close')
    ws.send('close me')
    const [code, reason] = await closed
    return { code, reason: reason.toString() }
  })
  await check('ws: the client closes', async () => {
    const ws = await open('/ws')
    const closed = once(ws, 'close')
    ws.close(4002, 'my own reasons')
    const [code, reason] = await closed
    return { code, reason: reason.toString() }
  })
  await check('ws: twenty connections at once', async () => {
    const sockets = await Promise.all(Array.from({ length: 20 }, (_, i) => open(`/ws?n=${i}`)))
    const answers = await Promise.all(sockets.map((ws, i) => reply(ws, `from ${i}`)))
    for (const ws of sockets) ws.terminate()
    return { answers }
  })
  await check('an upgrade refused with a raw response', async () => {
    const { text, closed } = await raw(port, upgrade('/refused'))
    return { text, closed }
  })
  await check('an upgrade nobody takes stays unanswered', async () => {
    const { text, closed } = await raw(port, upgrade('/nothing'))
    return { text, closed }
  })

  const connect = async (options) => {
    const socket = io(`http://127.0.0.1:${port}`, { reconnection: false, forceNew: true, ...options })
    const [welcome] = await once(socket, 'welcome')
    return { socket, welcome }
  }
  const ask = (socket, event, ...args) => new Promise((resolve) => socket.emit(event, ...args, resolve))

  await check(
    'socket.io: over a WebSocket',
    async () => {
      const { socket, welcome } = await connect({ transports: ['websocket'] })
      const echoed = await ask(socket, 'echo', { text: 'hello', list: [1, 2, 3], nested: { yes: true } })
      const binary = await ask(socket, 'echo', Buffer.from('binary payload'))
      const large = await ask(socket, 'large', 3_000_000)
      socket.disconnect()
      return { welcome, echoed, binary: Buffer.from(binary).toString(), large: Buffer.from(large).length }
    },
    30_000,
  )
  await check(
    'socket.io: long polling',
    async () => {
      const { socket, welcome } = await connect({ transports: ['polling'] })
      const echoed = await ask(socket, 'echo', 'polled')
      const large = await ask(socket, 'large', 300_000)
      const transport = await ask(socket, 'transport')
      socket.disconnect()
      return { welcome, echoed, large: Buffer.from(large).length, transport }
    },
    30_000,
  )
  await check(
    'socket.io: long polling, then the upgrade to a WebSocket',
    async () => {
      const { socket, welcome } = await connect({})
      if (socket.io.engine.transport.name !== 'websocket') await once(socket.io.engine, 'upgrade')
      const transport = await ask(socket, 'transport')
      const echoed = await ask(socket, 'echo', 'after the upgrade')
      socket.disconnect()
      return { welcome, transport, echoed }
    },
    30_000,
  )
  await check(
    'socket.io: a room hears what is shouted into it',
    async () => {
      const clients = await Promise.all([
        connect({ transports: ['websocket'] }),
        connect({ transports: ['polling'] }),
        connect({ transports: ['websocket'] }),
      ])
      const [a, b, outsider] = clients.map(({ socket }) => socket)
      await Promise.all([ask(a, 'join', 'the room'), ask(b, 'join', 'the room')])
      let stray = 0
      outsider.on('shouted', () => stray++)
      const heard = Promise.all([once(a, 'shouted'), once(b, 'shouted')])
      outsider.emit('shout', 'the room', 'anyone?')
      const messages = (await heard).map(([message]) => message)
      await sleep(100)
      for (const socket of [a, b, outsider]) socket.disconnect()
      return { messages, stray }
    },
    30_000,
  )
  await check('socket.io: the server disconnects a client', async () => {
    const { socket } = await connect({ transports: ['websocket'] })
    const gone = once(socket, 'disconnect')
    socket.emit('leave me')
    const [reason] = await gone
    return { reason }
  })

  await check('a plain request next to them', () => get(port, '/plain?x=1'))
  return results
}
