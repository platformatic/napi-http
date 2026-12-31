import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import http2 from 'node:http2'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { connect as connectHttp3 } from '../http3.js'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// A request body nobody reads stays with the client, as on node:http: the
// server stops reading its connection (or its stream, on HTTP/2 and
// HTTP/3) once what waits in the request is over its high water mark, and
// reads again when the handler does. What a server holds of an upload is
// bounded, whatever the upload's size.

const fixtures = join(import.meta.dirname, 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'), 'utf8')
// What the HTTP/3 client takes: a certificate that a CA signed
const leaf = {
  key: readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8'),
  cert: readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8'),
  ca: readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8'),
}

// The local transport is Unix-only
const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']
const LIMIT = { timeout: 60_000 }

// The body: a pattern that says where each byte belongs, in chunks that
// continue each other
const PERIOD = 251
const CHUNK = Buffer.alloc(PERIOD * 4096)
for (let i = 0; i < CHUNK.length; i++) CHUNK[i] = i % PERIOD
const CHUNKS = 96
const TOTAL = CHUNKS * CHUNK.length
// The most of it a request may hold unread. The high water mark is 64 KiB
// or less, and what was read from the socket in one go comes on top.
const HELD_MAX = 8 * 1024 * 1024

// Reads a request to its end: how many bytes, and how many of the ones
// looked at were not where they belong
async function consume(req, each = null) {
  let count = 0
  let misplaced = 0
  for await (const chunk of req) {
    for (let i = 0; i < chunk.length; i += 4093) {
      if (chunk[i] !== (count + i) % PERIOD) misplaced++
    }
    count += chunk.length
    if (each !== null) await each()
  }
  return { count, misplaced }
}

// A server whose handler gives each request to the test: `requests()`
// resolves with the next { req, res }
async function start(t, transport, options = {}, http2Api = false) {
  const waiting = []
  const arrived = []
  const create = http2Api ? compat.createHttp2Server : compat.createServer
  const server = create({ transport, ...options }, (req, res) => {
    req.on('error', () => {})
    res.on('error', () => {})
    const next = waiting.shift()
    if (next) next({ req, res })
    else arrived.push({ req, res })
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  t.after(
    () =>
      new Promise((resolve) => {
        server.closeAllConnections?.()
        server.close(resolve)
        setTimeout(resolve, 5000).unref()
      }),
  )
  const request = () => new Promise((resolve) => (arrived.length ? resolve(arrived.shift()) : waiting.push(resolve)))
  return { server, port: server.address().port, request }
}

// Writes `chunks` chunks to `writable` as fast as it takes them. `flushed`
// is how many bytes left the process.
function send(writable, chunks = CHUNKS, end = false) {
  const state = { flushed: 0 }
  let queued = 0
  const pump = () => {
    while (queued < chunks) {
      queued++
      const more = writable.write(CHUNK, () => (state.flushed += CHUNK.length))
      if (!more) {
        writable.once('drain', pump)
        return
      }
    }
    if (end) writable.end()
  }
  pump()
  return state
}

// Resolves once `value()` did not change for half a second, or is `enough`
async function settled(value, enough = Infinity) {
  let last = value()
  let same = 0
  while (same < 5 && last < enough) {
    await new Promise((resolve) => setTimeout(resolve, 100))
    const now = value()
    same = now === last ? same + 1 : 0
    last = now
  }
  return last
}

// The response of an HTTP/1 request on `socket`, as text, once it is whole
function response(socket) {
  return new Promise((resolve) => {
    let text = ''
    const onData = (chunk) => {
      text += chunk.toString('latin1')
      const head = text.indexOf('\r\n\r\n')
      if (head === -1) return
      const length = /content-length: (\d+)/i.exec(text.slice(0, head))
      if (length !== null && text.length >= head + 4 + Number(length[1])) {
        socket.off('data', onData)
        resolve(text)
      }
    }
    socket.on('data', onData)
    socket.on('close', () => resolve(text))
  })
}

const head = (path, length) => `POST ${path} HTTP/1.1\r\nhost: test\r\ncontent-length: ${length}\r\n\r\n`

for (const transport of transports) {
  test(`${transport}: an upload nobody reads stays with its client, and arrives once it is read`, LIMIT, async (t) => {
    const { port, request } = await start(t, transport)
    const socket = connect(port, '127.0.0.1')
    socket.on('error', () => {})
    t.after(() => socket.destroy())
    const answer = response(socket)
    socket.write(head('/', TOTAL))
    const sent = send(socket)
    const { req, res } = await request()

    // The handler does not read: the client cannot send it all
    await settled(() => sent.flushed, TOTAL)
    assert.ok(req.readableLength <= HELD_MAX, `the request holds ${req.readableLength} bytes`)
    assert.ok(sent.flushed <= TOTAL / 2, `the client sent ${sent.flushed} bytes of ${TOTAL}`)

    // It reads: all of it comes, in its order
    const { count, misplaced } = await consume(req)
    res.end('done')
    assert.deepStrictEqual({ count, misplaced }, { count: TOTAL, misplaced: 0 })
    assert.match(await answer, /^HTTP\/1\.1 200 OK\r\n[^]*\r\n\r\ndone$/)
  })

  test(`${transport}: an upload read slowly arrives whole`, LIMIT, async (t) => {
    const { port, request } = await start(t, transport)
    const socket = connect(port, '127.0.0.1')
    socket.on('error', () => {})
    t.after(() => socket.destroy())
    const answer = response(socket)
    const chunks = 12
    socket.write(head('/', chunks * CHUNK.length))
    send(socket, chunks)
    const { req, res } = await request()
    // A turn of the event loop for every chunk: the body is paused and
    // resumed many times
    let most = 0
    const { count, misplaced } = await consume(req, () => {
      most = Math.max(most, req.readableLength)
      return new Promise((resolve) => setImmediate(resolve))
    })
    res.end('done')
    assert.deepStrictEqual({ count, misplaced }, { count: chunks * CHUNK.length, misplaced: 0 })
    assert.ok(most <= HELD_MAX, `the request held ${most} bytes`)
    assert.match(await answer, /\r\n\r\ndone$/)
  })

  test(`${transport}: an upload read as it comes is never held`, LIMIT, async (t) => {
    const { port, request } = await start(t, transport)
    const socket = connect(port, '127.0.0.1')
    socket.on('error', () => {})
    t.after(() => socket.destroy())
    const answer = response(socket)
    socket.write(head('/', TOTAL))
    send(socket)
    const { req, res } = await request()
    let count = 0
    let misplaced = 0
    req.on('data', (chunk) => {
      for (let i = 0; i < chunk.length; i += 4093) {
        if (chunk[i] !== (count + i) % PERIOD) misplaced++
      }
      count += chunk.length
    })
    await new Promise((resolve) => req.on('end', resolve))
    res.end('done')
    assert.deepStrictEqual({ count, misplaced }, { count: TOTAL, misplaced: 0 })
    assert.match(await answer, /\r\n\r\ndone$/)
  })

  test(`${transport}: a response before an upload that nobody reads lets the upload pass`, LIMIT, async (t) => {
    const { port, request } = await start(t, transport)
    const socket = connect(port, '127.0.0.1')
    socket.on('error', () => {})
    t.after(() => socket.destroy())
    const first = response(socket)
    socket.write(head('/first', TOTAL))
    const sent = send(socket)
    const { req, res } = await request()
    await settled(() => sent.flushed, TOTAL)
    assert.ok(req.readableLength <= HELD_MAX, `the request holds ${req.readableLength} bytes`)

    // Like node:http: the body of a request that was answered without
    // being read is read and dropped, and the connection serves the next
    res.end('early')
    assert.match(await first, /\r\n\r\nearly$/)
    assert.strictEqual(await settled(() => sent.flushed, TOTAL), TOTAL)
    const second = response(socket)
    socket.write('GET /second HTTP/1.1\r\nhost: test\r\n\r\n')
    const next = await request()
    next.res.end('next')
    assert.match(await second, /\r\n\r\nnext$/)
    assert.ok(req.readableLength <= HELD_MAX, `the request holds ${req.readableLength} bytes`)
  })

  test(`${transport}: a request destroyed while its upload waits closes its connection`, LIMIT, async (t) => {
    const { port, request } = await start(t, transport)
    const socket = connect(port, '127.0.0.1')
    socket.on('error', () => {})
    socket.resume()
    t.after(() => socket.destroy())
    const closed = new Promise((resolve) => socket.on('close', resolve))
    socket.write(head('/', TOTAL))
    const sent = send(socket)
    const { req } = await request()
    await settled(() => sent.flushed, TOTAL)
    req.destroy()
    await closed
    // And the server serves others
    const other = connect(port, '127.0.0.1')
    other.on('error', () => {})
    t.after(() => other.destroy())
    const answer = response(other)
    other.write('GET / HTTP/1.1\r\nhost: test\r\n\r\n')
    const next = await request()
    next.res.end('next')
    assert.match(await answer, /\r\n\r\nnext$/)
  })

  test(
    `${transport}: a client that leaves while its upload waits aborts the request once it is read`,
    LIMIT,
    async (t) => {
      const { port, request } = await start(t, transport)
      const socket = connect(port, '127.0.0.1')
      socket.on('error', () => {})
      socket.write(head('/', TOTAL))
      const sent = send(socket)
      const { req } = await request()
      await settled(() => sent.flushed, TOTAL)
      socket.destroy()
      const events = []
      req.on('aborted', () => events.push('aborted'))
      req.on('end', () => events.push('end'))
      const closed = new Promise((resolve) => req.on('close', resolve))
      let count = 0
      req.on('data', (chunk) => (count += chunk.length))
      await closed
      assert.deepStrictEqual(events, ['aborted'])
      assert.ok(count < TOTAL)
    },
  )

  for (const tls of [false, true]) {
    const over = tls ? 'over TLS' : 'without TLS'
    test(`${transport}: an HTTP/2 upload ${over} nobody reads stays with its client`, LIMIT, async (t) => {
      const { port, request } = await start(t, transport, tls ? { key, cert } : {}, true)
      const client = tls
        ? http2.connect(`https://localhost:${port}`, { ca: cert, host: '127.0.0.1' })
        : http2.connect(`http://127.0.0.1:${port}`)
      client.on('error', () => {})
      t.after(() => client.destroy())
      const stream = client.request({ ':method': 'POST', ':path': '/' })
      stream.on('error', () => {})
      let body = ''
      stream.setEncoding('utf8')
      stream.on('data', (chunk) => (body += chunk))
      const ended = new Promise((resolve) => stream.on('end', resolve))
      const sent = send(stream, CHUNKS, true)
      const { req, res } = await request()

      await settled(() => sent.flushed, TOTAL)
      assert.ok(req.readableLength <= HELD_MAX, `the request holds ${req.readableLength} bytes`)
      assert.ok(sent.flushed <= TOTAL / 2, `the client sent ${sent.flushed} bytes of ${TOTAL}`)

      // Another stream of the connection is served meanwhile
      const other = client.request({ ':path': '/other' })
      other.on('error', () => {})
      other.resume()
      const next = await request()
      next.res.end('other')
      await new Promise((resolve) => other.on('end', resolve))

      const { count, misplaced } = await consume(req)
      res.end('done')
      assert.deepStrictEqual({ count, misplaced }, { count: TOTAL, misplaced: 0 })
      await ended
      assert.strictEqual(body, 'done')
    })
  }

  test(`${transport}: an HTTP/3 upload nobody reads stays with its client`, LIMIT, async (t) => {
    const { port, request } = await start(t, transport, { key: leaf.key, cert: leaf.cert, http3: true })
    const session = await connectHttp3({ port, host: '127.0.0.1', servername: 'localhost', ca: leaf.ca })
    t.after(() => session.close().catch(() => {}))
    const chunks = 32
    const answer = session.request({ method: 'POST', path: '/', body: Buffer.concat(Array(chunks).fill(CHUNK)) })
    answer.catch(() => {})
    const { req, res } = await request()

    await settled(() => req.readableLength, chunks * CHUNK.length)
    assert.ok(req.readableLength <= HELD_MAX, `the request holds ${req.readableLength} bytes`)

    const { count, misplaced } = await consume(req)
    res.end('done')
    assert.deepStrictEqual({ count, misplaced }, { count: chunks * CHUNK.length, misplaced: 0 })
    assert.strictEqual(await (await answer).body.text(), 'done')
  })
}
