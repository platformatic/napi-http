import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import http2 from 'node:http2'
import { once } from 'node:events'
import net from 'node:net'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'))
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'))
const compat = require('../compat/index.js')

// node:http2's compat API (http2.createServer() with a request handler) on
// both batched transports, and on node:http2 itself to check the tests
// describe its behavior.
const transports = {
  node: {
    create: (options, handler) =>
      options.key ? http2.createSecureServer(options, handler) : http2.createServer(options, handler),
    skip: false,
  },
  thread: { create: compat.createThreadHttp2Server, skip: false },
  local: {
    create: compat.createLocalHttp2Server,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn, { only = null } = {}) =>
    baseTest(`${name}: ${title}`, { skip: skip || (only !== null && !only.includes(name) && `${only} only`) }, fn)

  const clientsOf = new WeakMap()

  async function start(t, handler, options = {}) {
    const server = create(options, handler)
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    // node:http2's close() waits for open sessions, so the test's clients
    // go first (Node 22 runs after hooks in the order they were added)
    const clients = []
    t.after(() => {
      for (const client of clients) client.destroy()
      return new Promise((resolve) => server.close(resolve))
    })
    clientsOf.set(t, clients)
    const scheme = options.key ? 'https' : 'http'
    return { server, url: `${scheme}://localhost:${server.address().port}` }
  }

  function connect(t, url, options = {}) {
    const client = http2.connect(url, options)
    client.on('error', () => {})
    clientsOf.get(t).push(client)
    return client
  }

  // A request's response headers, body and trailers
  async function request(client, headers, body) {
    const req = client.request(headers)
    req.end(body)
    const result = { headers: null, body: '', trailers: null }
    req.setEncoding('utf8')
    req.on('response', (h) => (result.headers = h))
    req.on('trailers', (h) => (result.trailers = h))
    req.on('data', (chunk) => (result.body += chunk))
    await once(req, 'end')
    return result
  }

  test('serves h2c requests with the Http2ServerRequest properties', async (t) => {
    let seen
    const { url } = await start(t, (req, res) => {
      seen = {
        httpVersion: req.httpVersion,
        method: req.method,
        url: req.url,
        authority: req.authority,
        scheme: req.scheme,
        path: req.headers[':path'],
        custom: req.headers['x-custom'],
        sameStream: req.stream === res.stream,
        streamId: req.stream.id,
        hasSession: typeof req.stream.session.close === 'function',
      }
      res.setHeader('content-type', 'text/plain')
      res.end('hello ' + req.url)
    })
    const client = connect(t, url)

    const response = await request(client, { ':path': '/a?b=1', 'x-custom': 'yes' })
    assert.strictEqual(response.headers[':status'], 200)
    assert.strictEqual(response.headers['content-type'], 'text/plain')
    assert.strictEqual(response.body, 'hello /a?b=1')
    assert.deepStrictEqual(seen, {
      httpVersion: '2.0',
      method: 'GET',
      url: '/a?b=1',
      authority: `localhost:${new URL(url).port}`,
      scheme: 'http',
      path: '/a?b=1',
      custom: 'yes',
      sameStream: true,
      streamId: 1,
      hasSession: true,
    })
  })

  test('negotiates HTTP/2 over TLS', async (t) => {
    const { url } = await start(t, (req, res) => res.end(`${req.httpVersion} ${req.scheme}`), { key, cert })
    const client = connect(t, url, { ca: cert })
    const response = await request(client, { ':path': '/' })
    assert.strictEqual(response.body, '2.0 https')
  })

  test('streams request bodies', async (t) => {
    const { url } = await start(t, (req, res) => {
      const chunks = []
      req.on('data', (chunk) => chunks.push(chunk))
      req.on('end', () => res.end(Buffer.concat(chunks).toString().toUpperCase()))
    })
    const client = connect(t, url)
    const response = await request(client, { ':path': '/', ':method': 'POST' }, 'hello body')
    assert.strictEqual(response.body, 'HELLO BODY')
  })

  test('sends trailers', async (t) => {
    const { url } = await start(t, (req, res) => {
      res.setHeader('trailer', 'x-checksum')
      res.write('hello ')
      res.addTrailers({ 'x-checksum': 'abc' })
      res.end('world')
    })
    const client = connect(t, url)
    const response = await request(client, { ':path': '/' })
    assert.strictEqual(response.body, 'hello world')
    assert.strictEqual(response.trailers['x-checksum'], 'abc')
  })

  test('accepts any method', async (t) => {
    const { url } = await start(t, (req, res) => res.end(req.method))
    const client = connect(t, url)
    const response = await request(client, { ':path': '/', ':method': 'UNKNOWN_METHOD' })
    assert.strictEqual(response.body, 'UNKNOWN_METHOD')
  })

  test("emits 'session' and 'connect' before the session's first request", async (t) => {
    const events = []
    const { server, url } = await start(t, (req, res) => {
      events.push('request')
      res.end()
    })
    server.on('session', (session) => {
      events.push('session')
      session.on('connect', () => events.push('connect'))
    })
    const client = connect(t, url)
    await request(client, { ':path': '/' })
    await request(client, { ':path': '/' })
    assert.deepStrictEqual(events, ['session', 'connect', 'request', 'request'])
  })

  test('session.close() refuses new streams and closes the session', async (t) => {
    let serverSession
    const { server, url } = await start(t, (req, res) => res.end('ok'))
    server.on('session', (session) => (serverSession = session))
    const client = connect(t, url)
    await request(client, { ':path': '/' })

    const closed = once(serverSession, 'close')
    serverSession.close()
    assert.strictEqual(serverSession.closed, true)
    const refused = client.request({ ':path': '/' })
    refused.end()
    // Its 'close' is awaited, not its 'error': node:http2's client ends a
    // stream without one when the connection is reset after GOAWAY, and
    // the test would wait for it forever. And it is read: a stream that is
    // answered instead of refused closes only once its response was read,
    // so without this the test would wait forever too, where it has to fail
    let err
    refused.on('error', (error) => (err = error))
    refused.resume()
    await new Promise((resolve) => refused.once('close', resolve))
    assert.strictEqual(err?.code, 'ERR_HTTP2_STREAM_ERROR')
    assert.match(err.message, /NGHTTP2_REFUSED_STREAM/)
    await closed
    assert.strictEqual(serverSession.destroyed, true)
  })

  // session.close() counts from where it is called, like node:http2's: a
  // stream that arrives after it is refused, also when the connection is
  // in the middle of reading at that moment. (The thread transport told the
  // connection's task, which could start the stream before it heard.)
  test(
    'session.close() refuses a stream that arrives while the connection is reading',
    async (t) => {
      const sessions = []
      const { server, url } = await start(t, (req, res) => res.end('ok'))
      server.on('session', (session) => sessions.push(session))
      const port = Number(new URL(url).port)

      const frame = (type, flags, stream, payload = Buffer.alloc(0)) => {
        const head = Buffer.alloc(9)
        head.writeUIntBE(payload.length, 0, 3)
        head[3] = type
        head[4] = flags
        head.writeUInt32BE(stream, 5)
        return Buffer.concat([head, payload])
      }
      const DATA = 0
      const HEADERS = 1
      const RST_STREAM = 3
      const SETTINGS = 4
      const PING = 6
      const WINDOW_UPDATE = 8
      const END_STREAM = 1
      const ACK = 1
      const REFUSED_STREAM = 7
      // GET http://localhost/ (static table entries, then :authority)
      const get = (stream) =>
        frame(
          HEADERS,
          0x05,
          stream,
          Buffer.concat([Buffer.from([0x82, 0x86, 0x84, 0x41, 0x09]), Buffer.from('localhost')]),
        )
      // What keeps the connection reading: frames it only has to count
      const busy = Buffer.concat(Array(2000).fill(frame(WINDOW_UPDATE, 0, 0, Buffer.from([0, 0, 0, 1]))))

      const outcomes = { refused: 0, answered: 0 }
      for (let round = 0; round < 25; round++) {
        const socket = net.connect(port, '127.0.0.1')
        socket.setNoDelay(true)
        socket.on('error', () => {})
        t.after(() => socket.destroy())
        await once(socket, 'connect')
        socket.write(Buffer.concat([Buffer.from('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'), frame(SETTINGS, 0, 0), get(1)]))

        let buffered = Buffer.alloc(0)
        let asked = false
        const outcome = await new Promise((resolve, reject) => {
          socket.on('close', () => reject(new Error('the connection closed before the stream was refused')))
          socket.on('data', (chunk) => {
            buffered = Buffer.concat([buffered, chunk])
            while (buffered.length >= 9) {
              const length = buffered.readUIntBE(0, 3)
              if (buffered.length < 9 + length) break
              const type = buffered[3]
              const flags = buffered[4]
              const stream = buffered.readUInt32BE(5) & 0x7fffffff
              const payload = buffered.subarray(9, 9 + length)
              buffered = buffered.subarray(9 + length)
              if (type === SETTINGS && !(flags & ACK)) socket.write(frame(SETTINGS, ACK, 0))
              if (type === PING && !(flags & ACK)) socket.write(frame(PING, ACK, 0, payload))
              // The first response is over: the connection gets something
              // to read and a moment to start on it, then the session is
              // closed and a new stream asked for, in that order
              if (stream === 1 && flags & END_STREAM && (type === DATA || type === HEADERS) && !asked) {
                asked = true
                socket.write(busy)
                const until = process.hrtime.bigint() + 100_000n
                while (process.hrtime.bigint() < until);
                sessions.pop().close()
                socket.write(get(3))
              }
              if (stream === 3 && type === RST_STREAM) {
                assert.strictEqual(payload.readUInt32BE(0), REFUSED_STREAM)
                resolve('refused')
              }
              if (stream === 3 && type === HEADERS) resolve('answered')
            }
          })
        })
        outcomes[outcome]++
        socket.destroy()
      }
      assert.deepStrictEqual(outcomes, { refused: 25, answered: 0 })
    },
    { only: ['thread', 'local'] },
  )

  test("session.setTimeout() emits 'timeout' after inactivity", async (t) => {
    const { server, url } = await start(t, (req, res) => res.end())
    const timedOut = new Promise((resolve) => {
      server.on('session', (session) => session.setTimeout(50, resolve))
    })
    const client = connect(t, url)
    await request(client, { ':path': '/' })
    await timedOut
  })

  test("the client going away emits 'goaway' and 'close' on the session", async (t) => {
    const { server, url } = await start(t, (req, res) => res.end())
    const sessionEvents = once(server, 'session').then(([session]) =>
      Promise.all([once(session, 'goaway'), once(session, 'close')]),
    )
    const client = connect(t, url)
    await request(client, { ':path': '/' })
    client.close()
    await sessionEvents
  })

  // Like an idle http.Server connection (node:http2 waits for it instead)
  test(
    'closing the server closes connections that sent nothing yet',
    async (t) => {
      const server = create({}, (req, res) => res.end())
      await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
      const socket = net.connect(server.address().port, '127.0.0.1')
      // The close can arrive as a reset (macOS, Windows): either way it closes
      socket.on('error', () => {})
      t.after(() => socket.destroy())
      await once(socket, 'connect')
      const socketClosed = new Promise((resolve) => socket.on('close', resolve))
      await new Promise((resolve) => server.close(resolve))
      await socketClosed
    },
    { only: ['thread', 'local'] },
  )
}
