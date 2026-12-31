import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import http from 'node:http'
import http2 from 'node:http2'
import { connect } from 'node:net'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')
const { createServer } = require('../lib/batched.js')

// A handler that answers before the request body is in: a 401 or a 404
// for an upload. The rest of the body still arrives, and the server must
// not keep it, or the request, once the body ended or can no longer come.
const unixOnly = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const servers = {
  node: { create: (options, handler) => http.createServer(options, handler), plain: false, skip: false },
  thread: { create: (options, handler) => createServer(handler, options), plain: true, skip: false },
  local: {
    create: (options, handler) => require('../lib/local-batched.js').createLocalBatchedServer(handler, options),
    plain: true,
    skip: unixOnly,
  },
  'compat on thread': {
    create: compat.createThreadServer,
    http2: compat.createThreadHttp2Server,
    plain: false,
    skip: false,
  },
  'compat on local': {
    create: compat.createLocalServer,
    http2: compat.createLocalHttp2Server,
    plain: false,
    skip: unixOnly,
  },
}

const BODY = 400 * 1024

async function listen(server, plain) {
  if (plain) await server.listen(0, '127.0.0.1')
  else await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  return server.address().port
}

async function close(server, plain) {
  server.closeAllConnections?.()
  if (plain) await server.close()
  else await new Promise((resolve) => server.close(resolve))
}

// A POST of BODY bytes: its head and a quarter of the body, and once the
// answer is there what `after` does with the socket. Resolves with the
// socket when the answer arrived.
async function post(port, after) {
  const socket = connect(port, '127.0.0.1')
  socket.on('error', () => {})
  socket.write(`POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: ${BODY}\r\n\r\n`)
  socket.write(Buffer.alloc(BODY / 4, 'x'))
  let answer = ''
  while (!answer.includes('early')) {
    const [chunk] = await once(socket, 'data')
    answer += chunk
  }
  after(socket)
  return socket
}

// What the server still holds: requests, and body chunks kept for a
// request whose head has not come (nothing of node:http is looked at)
function held(server) {
  if (server._requests === undefined) return { requests: 0, chunks: 0 }
  return { requests: server._requests.size, chunks: server._pendingBodies.size }
}

async function settled(server) {
  for (let i = 0; i < 100; i++) {
    const { requests, chunks } = held(server)
    if (requests === 0 && chunks === 0) return
    await sleep(20)
  }
}

for (const [name, { create, http2: createHttp2 = create, plain, skip }] of Object.entries(servers)) {
  test(
    `${name}: a body that ends after the response ends the request, on a connection that stays open`,
    { skip },
    async (t) => {
      let ended
      const end = new Promise((resolve) => {
        ended = resolve
      })
      const server = create({}, (req, res) => {
        let bytes = 0
        req.on('data', (chunk) => {
          bytes += chunk.length
        })
        req.on('end', () => ended(bytes))
        res.end('early')
      })
      const port = await listen(server, plain)
      t.after(() => close(server, plain))

      // The connection is kept, and sends nothing after the body
      const socket = await post(port, (socket) => socket.write(Buffer.alloc((BODY * 3) / 4, 'y')))
      t.after(() => socket.destroy())
      const bytes = await Promise.race([end, sleep(2000).then(() => 'no end')])
      assert.strictEqual(bytes, BODY)
      await settled(server)
      assert.deepStrictEqual(held(server), { requests: 0, chunks: 0 })
    },
  )

  const scenarios = {
    'the body ends': [{}, false, (socket) => socket.write(Buffer.alloc((BODY * 3) / 4, 'y'))],
    'the client leaves in the middle of the body': [
      {},
      false,
      (socket) => socket.write(Buffer.alloc(BODY / 4, 'y'), () => socket.destroy()),
    ],
    'the response closes the connection': [{}, true, (socket) => socket.write(Buffer.alloc(BODY / 4, 'y'), () => {})],
    'the body goes over maxBodyBytes': [
      { maxBodyBytes: BODY / 2 },
      false,
      (socket) => socket.write(Buffer.alloc((BODY * 3) / 4, 'y'), () => {}),
    ],
  }
  for (const [scenario, [options, closes, after]] of Object.entries(scenarios)) {
    // node:http has no maxBodyBytes, and nothing of it is looked at
    test(
      `${name}: nothing is kept of requests answered before their body (${scenario})`,
      {
        skip: skip || (name === 'node' && 'napi-http only'),
      },
      async (t) => {
        const server = create(options, (req, res) => {
          if (closes) res.setHeader('connection', 'close')
          res.end('early')
        })
        const port = await listen(server, plain)
        t.after(() => close(server, plain))

        const sockets = []
        t.after(() => sockets.forEach((socket) => socket.destroy()))
        for (let i = 0; i < 5; i++) sockets.push(await post(port, after))
        await settled(server)
        assert.deepStrictEqual(held(server), { requests: 0, chunks: 0 })
      },
    )
  }

  test(
    `${name}: nothing is kept of HTTP/2 requests answered before their body`,
    {
      skip: skip || (name === 'node' && 'napi-http only'),
    },
    async (t) => {
      // The compat layer speaks HTTP/2 on the servers of node:http2 only
      const server = createHttp2({}, (req, res) => res.end('early'))
      const port = await listen(server, plain)
      t.after(() => close(server, plain))

      const session = http2.connect(`http://127.0.0.1:${port}`)
      t.after(() => session.destroy())
      session.on('error', () => {})
      // One stream whose body ends after the response, one that is reset
      for (const ends of [true, false]) {
        const stream = session.request({ ':method': 'POST', ':path': '/' })
        stream.on('error', () => {})
        stream.write(Buffer.alloc(1024, 'x'))
        await once(stream, 'response')
        stream.resume()
        if (ends) stream.end(Buffer.alloc(1024, 'y'))
        else stream.close(http2.constants.NGHTTP2_CANCEL)
        await once(stream, 'close')
      }
      await settled(server)
      assert.deepStrictEqual(held(server), { requests: 0, chunks: 0 })
    },
  )
}
