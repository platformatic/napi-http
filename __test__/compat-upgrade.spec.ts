import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { once } from 'node:events'
import { randomBytes } from 'node:crypto'
import http from 'node:http'
import https from 'node:https'
import net from 'node:net'
import tls from 'node:tls'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { Duplex } from 'node:stream'
import { setTimeout as sleep } from 'node:timers/promises'
import { WebSocket, WebSocketServer } from 'ws'

const require = createRequire(import.meta.url)
const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'))
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'))
const compat = require('../compat/index.js')

// 'upgrade' and 'connect': the listener gets the connection itself. On
// node:http and on both compat transports, over TCP and over TLS.
const transports = {
  node: { create: nodeServer, skip: false },
  thread: { create: compat.createThreadServer, skip: false },
  local: {
    create: compat.createLocalServer,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

function nodeServer(options, handler) {
  const server = (options.key ? https : http).createServer(options, handler)
  return {
    listen: (port, host) => new Promise((resolve) => server.listen(port, host, resolve)),
    close: (cb) => server.close(cb),
    closeAllConnections: () => server.closeAllConnections(),
    address: () => server.address(),
    on: (event, listener) => server.on(event, listener),
    raw: server,
  }
}

// A raw client: what the server sent so far, and promises for what comes
function client(port, secure) {
  const socket = secure
    ? tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false })
    : net.connect(port, '127.0.0.1')
  let text = ''
  let closed = false
  let waiters = []
  const check = () => {
    waiters = waiters.filter((waiter) => !waiter())
  }
  socket.on('data', (chunk) => {
    text += chunk.toString('latin1')
    check()
  })
  socket.on('close', () => {
    closed = true
    check()
  })
  socket.on('error', () => {})
  const wait = (what, done, ms) =>
    new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`${what} did not happen in ${ms} ms; received: ${JSON.stringify(text)}`)),
        ms,
      )
      const waiter = () => {
        if (!done()) return false
        clearTimeout(timer)
        resolve(text)
        return true
      }
      if (!waiter()) waiters.push(waiter)
    })
  return {
    socket,
    write: (data) => socket.write(data),
    // What arrived, which is forgotten
    take() {
      const taken = text
      text = ''
      return taken
    },
    until: (part, ms = 3000) => wait(`${JSON.stringify(part)} from the server`, () => text.includes(part), ms),
    closed: (ms = 3000) => wait('the end of the connection', () => closed, ms),
    isClosed: () => closed,
  }
}

const UPGRADE = 'GET /chat?room=1 HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n'
const SWITCHING = 'HTTP/1.1 101 Switching Protocols\r\nUpgrade: echo\r\nConnection: Upgrade\r\n\r\n'

async function eventually(check, what, ms = 3000) {
  const end = Date.now() + ms
  while (!check()) {
    if (Date.now() > end) assert.fail(`${what} did not happen in ${ms} ms`)
    await sleep(5)
  }
}

for (const [name, { create, skip }] of Object.entries(transports)) {
  for (const secure of [false, true]) {
    const test = (title, fn) => baseTest(`${name}${secure ? ' over TLS' : ''}: ${title}`, { skip }, fn)

    async function start(t, handler) {
      const server = create(secure ? { key, cert } : {}, handler)
      const clients = []
      await server.listen(0, '127.0.0.1')
      t.after(() => {
        for (const c of clients) c.socket.destroy()
        server.closeAllConnections()
        server.close()
      })
      const { port } = server.address()
      const connect = () => {
        const c = client(port, secure)
        clients.push(c)
        return c
      }
      return { server, port, connect }
    }

    test("an 'upgrade' request with a head over maxHeaderSize is refused", async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      let upgrades = 0
      server.on('upgrade', (req, socket) => {
        upgrades++
        socket.destroy()
      })
      const c = connect()
      c.write(UPGRADE.replace('\r\n\r\n', `\r\nX-Large: ${'x'.repeat(20_000)}\r\n\r\n`))
      await c.closed()
      assert.match(c.take(), /^HTTP\/1\.1 431 Request Header Fields Too Large\r\n/)
      assert.strictEqual(upgrades, 0)
      // And one under it is not
      const fine = connect()
      fine.write(UPGRADE.replace('\r\n\r\n', `\r\nX-Large: ${'x'.repeat(10_000)}\r\n\r\n`))
      await fine.closed()
      assert.strictEqual(upgrades, 1)
    })

    test("'upgrade' gives the listener the connection: bytes go both ways", async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      let seen
      server.on('upgrade', (req, socket, head) => {
        seen = {
          method: req.method,
          url: req.url,
          upgrade: req.upgrade,
          header: req.headers.upgrade,
          host: req.headers.host,
          head: head.length,
          buffer: Buffer.isBuffer(head),
          duplex: socket instanceof Duplex,
          encrypted: !!socket.encrypted,
          remote: socket.remoteAddress,
        }
        socket.write(SWITCHING)
        socket.on('data', (chunk) => socket.write(chunk.toString().toUpperCase()))
        socket.on('end', () => socket.end('bye'))
      })

      const c = connect()
      c.write(UPGRADE)
      await c.until('\r\n\r\n')
      assert.strictEqual(c.take(), SWITCHING)
      c.write('hello')
      await c.until('HELLO')
      c.write(' again')
      await c.until('HELLO AGAIN')
      c.socket.end()
      await c.until('bye')
      await c.closed()
      assert.strictEqual(c.take(), 'HELLO AGAINbye')
      assert.deepStrictEqual(seen, {
        method: 'GET',
        url: '/chat?room=1',
        upgrade: true,
        header: 'echo',
        host: 'example.test',
        head: 0,
        buffer: true,
        duplex: true,
        encrypted: secure,
        remote: '127.0.0.1',
      })
    })

    test("without an 'upgrade' listener the request is an ordinary one", async (t) => {
      const { connect } = await start(t, (req, res) => {
        res.end(`plain ${req.headers.upgrade} ${req.upgrade}`)
      })

      const c = connect()
      c.write(UPGRADE)
      await c.until('plain echo false')
      assert.match(c.take(), /^HTTP\/1\.1 200 OK\r\n/)
    })

    test("a server with an 'upgrade' listener serves its other requests as before", async (t) => {
      const { server, connect } = await start(t, (req, res) => {
        let body = ''
        req.on('data', (chunk) => (body += chunk))
        req.on('end', () => res.end(`${req.method} ${req.url} ${body}.`))
      })
      server.on('upgrade', (req, socket) => socket.end(SWITCHING))

      const c = connect()
      c.write('GET /a HTTP/1.1\r\nHost: x\r\n\r\n')
      await c.until('GET /a .')
      c.write('POST /b HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello')
      await c.until('POST /b hello.')
      // The same connection upgrades after them
      c.write(UPGRADE)
      await c.until(SWITCHING)
      await c.closed()
    })

    test('the listener can answer with any raw response and end the socket', async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      const refusal = 'HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 3\r\n\r\nbad'
      server.on('upgrade', (req, socket) => socket.end(refusal))

      const c = connect()
      c.write(UPGRADE)
      await c.closed()
      assert.strictEqual(c.take(), refusal)
    })

    test('head holds the bytes that came with the request', async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      const chunks = []
      server.on('upgrade', (req, socket, head) => {
        socket.write(`${SWITCHING}head: ${head}.`)
        socket.on('data', (chunk) => {
          chunks.push(chunk.toString())
          socket.write(`data: ${chunk}.`)
        })
      })

      const c = connect()
      c.write(`${UPGRADE}extra bytes`)
      await c.until('head: extra bytes.')
      c.write('more')
      await c.until('data: more.')
      assert.deepStrictEqual(chunks, ['more'])
    })

    test("the client leaves: the socket emits 'end', and 'close' once it is ended too", async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      const events = []
      server.on('upgrade', (req, socket) => {
        socket.write(SWITCHING)
        for (const event of ['end', 'close', 'error']) socket.on(event, () => events.push(event))
        // Over TCP the socket stays open for writes after the client's end
        socket.on('end', () => socket.end())
        socket.resume()
      })

      const c = connect()
      c.write(UPGRADE)
      await c.until(SWITCHING)
      c.socket.end()
      await eventually(() => events.includes('close'), "'close' on the server's socket")
      assert.deepStrictEqual(events, ['end', 'close'])
      await c.closed()
    })

    test('socket.destroy() drops the connection', async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      let upgraded
      const events = []
      server.on('upgrade', (req, socket) => {
        upgraded = socket
        socket.on('close', () => events.push('close'))
        socket.write(SWITCHING)
      })

      const c = connect()
      c.write(UPGRADE)
      await c.until(SWITCHING)
      upgraded.destroy()
      await c.closed()
      await eventually(() => events.length > 0, "'close' on the server's socket")
      assert.strictEqual(upgraded.destroyed, true)
      // Writes after it are refused, not thrown
      upgraded.write('late', () => {})
    })

    // On Windows the client's socket hands everything it is given to the
    // system at once, on node:http too: what was not taken cannot be seen
    test('a socket nobody reads stops taking bytes from the client, until it is read', async (t) => {
      if (process.platform === 'win32') return t.skip('the bytes a client still holds do not show on Windows')
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      let upgraded
      // Whatever fails below, nothing is left open to keep the process alive
      t.after(() => upgraded?.destroy())
      server.on('upgrade', (req, socket) => {
        upgraded = socket
        socket.write(SWITCHING)
      })

      const c = connect()
      t.after(() => c.socket.destroy())
      c.write(UPGRADE)
      await c.until(SWITCHING)
      const size = 48 * 1024 * 1024
      const sent = Buffer.alloc(size, 'x')
      c.socket.write(sent)
      await sleep(400)
      // What the kernel does not take stays with the client
      assert.ok(c.socket.writableLength > 0, `the client still holds bytes (${c.socket.writableLength})`)

      let received = 0
      upgraded.on('data', (chunk) => (received += chunk.length))
      await eventually(() => received === size, 'all the bytes at the server', 20_000)
      assert.strictEqual(c.socket.writableLength, 0)
    })

    test('what the listener writes reaches a slow client whole', async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      const size = 24 * 1024 * 1024
      server.on('upgrade', (req, socket) => {
        socket.write(SWITCHING)
        socket.end(Buffer.alloc(size, 'y'))
      })

      const c = connect()
      c.socket.pause()
      c.write(UPGRADE)
      await sleep(200)
      let received = 0
      c.socket.on('data', (chunk) => (received += chunk.length))
      c.socket.resume()
      await c.closed(20_000)
      assert.strictEqual(received, SWITCHING.length + size)
    })

    test("'connect' gives the listener the connection: a tunnel to a TCP server", async (t) => {
      const target = net.createServer((socket) => {
        socket.on('data', (chunk) => socket.write(chunk.toString().toUpperCase()))
        socket.on('end', () => socket.end())
      })
      await new Promise((resolve) => target.listen(0, '127.0.0.1', resolve))
      t.after(() => target.close())
      const authority = `127.0.0.1:${target.address().port}`

      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      let seen
      server.on('connect', (req, socket, head) => {
        seen = { method: req.method, url: req.url, head: head.length, duplex: socket instanceof Duplex }
        const upstream = net.connect(target.address().port, '127.0.0.1', () => {
          socket.write('HTTP/1.1 200 Connection Established\r\n\r\n')
          socket.pipe(upstream)
          upstream.pipe(socket)
        })
        upstream.on('error', () => socket.destroy())
      })

      const c = connect()
      c.write(`CONNECT ${authority} HTTP/1.1\r\nHost: ${authority}\r\n\r\n`)
      await c.until('\r\n\r\n')
      assert.strictEqual(c.take(), 'HTTP/1.1 200 Connection Established\r\n\r\n')
      c.write('ping')
      await c.until('PING')
      c.write(' pong')
      await c.until('PING PONG')
      c.socket.end()
      await c.closed()
      assert.deepStrictEqual(seen, { method: 'CONNECT', url: authority, head: 0, duplex: true })
    })

    test("CONNECT without a 'connect' listener closes the connection", async (t) => {
      const { connect } = await start(t, () => assert.fail("no 'request' expected"))

      const c = connect()
      c.write('CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\n\r\n')
      await c.closed()
      assert.strictEqual(c.take(), '')
    })

    test('close() waits for an upgraded socket, and closeAllConnections() leaves it alone', async (t) => {
      const { server, connect } = await start(t, () => assert.fail("no 'request' expected"))
      server.on('upgrade', (req, socket) => {
        socket.write(SWITCHING)
        socket.on('data', (chunk) => socket.write(chunk.toString().toUpperCase()))
        socket.on('end', () => socket.end())
      })

      const c = connect()
      c.write(UPGRADE)
      await c.until(SWITCHING)
      let closed = false
      server.close(() => (closed = true))
      server.closeAllConnections()
      await sleep(150)
      assert.strictEqual(closed, false)
      c.write('still here')
      await c.until('STILL HERE')
      c.socket.end()
      await c.closed()
      await eventually(() => closed, "the server's 'close'")
    })

    test('a ws server on the server: text, binary and large messages, and a close from each side', async (t) => {
      const { server, port } = await start(t, (req, res) => res.end('not a websocket'))
      const wss = new WebSocketServer({ server: server.raw ?? server })
      const seen = []
      wss.on('connection', (ws, req) => {
        seen.push(`connection ${req.url}`)
        ws.on('message', (data, isBinary) => {
          if (!isBinary && data.toString() === 'close me') ws.close(4001, 'as asked')
          else ws.send(data, { binary: isBinary })
        })
        ws.on('close', (code) => seen.push(`close ${code}`))
      })
      const open = async (path) => {
        const ws = new WebSocket(`${secure ? 'wss' : 'ws'}://127.0.0.1:${port}${path}`, { rejectUnauthorized: false })
        t.after(() => ws.terminate())
        await once(ws, 'open')
        return ws
      }
      const echo = async (ws, data) => {
        const reply = once(ws, 'message')
        ws.send(data)
        const [message, isBinary] = await reply
        return isBinary ? message : message.toString()
      }

      const ws = await open('/socket?x=1')
      assert.strictEqual(await echo(ws, 'hello'), 'hello')
      assert.deepStrictEqual(await echo(ws, Buffer.from([1, 2, 3])), Buffer.from([1, 2, 3]))
      const large = randomBytes(10 * 1024 * 1024)
      assert.ok(large.equals(await echo(ws, large)))
      assert.strictEqual(await echo(ws, 'after it'), 'after it')
      ws.close(1000)
      assert.strictEqual((await once(ws, 'close'))[0], 1000)
      // The server hears of it in its own time
      await eventually(() => seen.includes('close 1000'), 'the first close at the server')

      const second = await open('/second')
      second.send('close me')
      const [code, reason] = await once(second, 'close')
      assert.strictEqual(code, 4001)
      assert.strictEqual(reason.toString(), 'as asked')
      await eventually(() => seen.length === 4, 'both closes at the server')
      assert.deepStrictEqual(seen, ['connection /socket?x=1', 'close 1000', 'connection /second', 'close 4001'])

      // An ordinary request still gets its response
      const response = await (secure ? https : http)
        .get({ port, host: '127.0.0.1', path: '/', rejectUnauthorized: false, agent: false })
        .once('error', () => {})
      const [res] = await once(response, 'response')
      res.resume()
      assert.strictEqual(res.statusCode, 200)
    })
  }
}
