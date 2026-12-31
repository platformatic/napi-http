import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { createServer as createHttpServer } from 'node:http'
import { createServer as createHttpsServer } from 'node:https'
import { Readable } from 'node:stream'
import { once } from 'node:events'
import { spawn } from 'node:child_process'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)

// The agent runs on the LocalEventLoop reactor, which is Unix-only
const skip = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const test = (title, fn) => baseTest(title, { skip, timeout: 30_000 }, fn)
const here = dirname(fileURLToPath(import.meta.url))
const fixtures = join(here, 'fixtures')
// A server certificate signed by a test CA, and a self-signed one
const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')
const selfSignedKey = readFileSync(join(fixtures, 'localhost-key.pem'), 'utf8')
const selfSignedCert = readFileSync(join(fixtures, 'localhost-cert.pem'), 'utf8')

const undici = skip ? null : require('undici')
// AGENT_IMPL=undici runs the suite against undici's own Agent, to check
// what the tests expect against the reference
const reference = process.env.AGENT_IMPL === 'undici'
const { Agent } = skip ? { Agent: null } : reference ? undici : require('../agent.js')
// What only this agent does, or does not do yet
const own = (title, fn) =>
  baseTest(title, { skip: skip || (reference && 'specific to the napi-http agent'), timeout: 30_000 }, fn)

// A node:http server (the reference implementation) on an ephemeral port
async function start(t, handler, { tls = undefined, path = undefined, keepAliveTimeout = 5000 } = {}) {
  const server = tls ? createHttpsServer(tls, handler) : createHttpServer(handler)
  server.keepAliveTimeout = keepAliveTimeout
  if (path) server.listen(path)
  else server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => {
    server.closeAllConnections()
    server.close()
  })
  const origin = path ? 'http://localhost' : `${tls ? 'https' : 'http'}://127.0.0.1:${server.address().port}`
  return { server, origin }
}

function agent(t, options = undefined) {
  const dispatcher = new Agent(options)
  t.after(() => dispatcher.destroy())
  return dispatcher
}

async function readBody(req) {
  const chunks = []
  for await (const chunk of req) chunks.push(chunk)
  return Buffer.concat(chunks)
}

test('is an undici Dispatcher', async (t) => {
  const dispatcher = agent(t)
  assert.ok(dispatcher instanceof undici.Dispatcher)
  assert.strictEqual(dispatcher.closed, false)
  assert.strictEqual(dispatcher.destroyed, false)
})

test('GET through undici.request', async (t) => {
  const { origin } = await start(t, (req, res) => {
    res.statusCode = 201
    res.setHeader('content-type', 'text/plain')
    res.setHeader('x-method', req.method)
    res.setHeader('x-url', req.url)
    res.end('hello world')
  })
  const dispatcher = agent(t)

  const { statusCode, headers, body } = await undici.request(`${origin}/path?q=1`, { dispatcher })
  assert.strictEqual(statusCode, 201)
  assert.strictEqual(headers['content-type'], 'text/plain')
  assert.strictEqual(headers['x-method'], 'GET')
  assert.strictEqual(headers['x-url'], '/path?q=1')
  assert.strictEqual(headers['content-length'], '11')
  assert.strictEqual(await body.text(), 'hello world')
})

test('sends the request headers and a host header', async (t) => {
  const { origin } = await start(t, (req, res) => {
    res.setHeader('content-type', 'application/json')
    res.end(JSON.stringify(req.headers))
  })
  const dispatcher = agent(t)

  const { body } = await undici.request(origin, {
    dispatcher,
    headers: { 'x-one': '1', 'X-Two': ['a', 'b'], accept: 'application/json' },
  })
  const seen = await body.json()
  assert.strictEqual(seen.host, new URL(origin).host)
  assert.strictEqual(seen['x-one'], '1')
  assert.strictEqual(seen['x-two'], 'a, b')
  assert.strictEqual(seen.accept, 'application/json')
  assert.strictEqual(seen.connection, 'keep-alive')
})

test('reports the status text and repeated response headers', async (t) => {
  const { origin } = await start(t, (req, res) => {
    res.statusMessage = 'Very Fine'
    res.setHeader('set-cookie', ['a=1', 'b=2'])
    res.end()
  })
  const dispatcher = agent(t)

  const response = await undici.request(origin, { dispatcher })
  assert.strictEqual(response.statusCode, 200)
  assert.strictEqual(response.statusText, 'Very Fine')
  assert.deepStrictEqual(response.headers['set-cookie'], ['a=1', 'b=2'])
  assert.strictEqual(await response.body.text(), '')

  const plain = await undici.request(origin, { dispatcher, method: 'DELETE' })
  await plain.body.dump()
})

test('POST with string, Buffer and typed array bodies', async (t) => {
  const { origin } = await start(t, async (req, res) => {
    const body = await readBody(req)
    res.setHeader('x-content-length', req.headers['content-length'] ?? 'none')
    res.setHeader('x-transfer-encoding', req.headers['transfer-encoding'] ?? 'none')
    res.end(body)
  })
  const dispatcher = agent(t)

  for (const payload of ['a string body', Buffer.from('a buffer body'), new Uint8Array([104, 105])]) {
    const { headers, body } = await undici.request(origin, { dispatcher, method: 'POST', body: payload })
    const expected = Buffer.from(payload)
    assert.strictEqual(headers['x-content-length'], String(expected.length))
    assert.strictEqual(headers['x-transfer-encoding'], 'none')
    assert.deepStrictEqual(Buffer.from(await body.arrayBuffer()), expected)
  }

  // An empty POST still announces its length, like undici
  const empty = await undici.request(origin, { dispatcher, method: 'POST' })
  assert.strictEqual(empty.headers['x-content-length'], '0')
  await empty.body.dump()
})

test('a large fixed body goes out and comes back intact', async (t) => {
  const { origin } = await start(t, async (req, res) => {
    res.end(await readBody(req))
  })
  const dispatcher = agent(t)
  const payload = Buffer.alloc(3 * 1024 * 1024)
  for (let i = 0; i < payload.length; i++) payload[i] = i % 251

  const { body } = await undici.request(origin, { dispatcher, method: 'PUT', body: payload })
  const echoed = Buffer.from(await body.arrayBuffer())
  assert.strictEqual(echoed.length, payload.length)
  assert.ok(echoed.equals(payload))
})

test('streams a Readable request body with chunked encoding', async (t) => {
  const { origin } = await start(t, async (req, res) => {
    res.setHeader('x-transfer-encoding', req.headers['transfer-encoding'] ?? 'none')
    res.end(await readBody(req))
  })
  const dispatcher = agent(t)
  const chunks = Array.from({ length: 200 }, (_, i) => Buffer.alloc(8 * 1024, i % 256))

  const { headers, body } = await undici.request(origin, {
    dispatcher,
    method: 'POST',
    body: Readable.from(chunks, { objectMode: false }),
  })
  assert.strictEqual(headers['x-transfer-encoding'], 'chunked')
  assert.ok(Buffer.from(await body.arrayBuffer()).equals(Buffer.concat(chunks)))
})

test('streams an async iterable request body with a declared length', async (t) => {
  const { origin } = await start(t, async (req, res) => {
    res.setHeader('x-content-length', req.headers['content-length'] ?? 'none')
    res.end(await readBody(req))
  })
  const dispatcher = agent(t)
  async function* generate() {
    yield 'one-'
    await new Promise((resolve) => setTimeout(resolve, 10))
    yield Buffer.from('two-')
    yield 'three'
  }

  const { headers, body } = await undici.request(origin, {
    dispatcher,
    method: 'POST',
    headers: { 'content-length': '13' },
    body: generate(),
  })
  assert.strictEqual(headers['x-content-length'], '13')
  assert.strictEqual(await body.text(), 'one-two-three')
})

test('a failing request body stream fails the request', async (t) => {
  const { origin } = await start(t, async (req) => {
    req.on('error', () => {})
    req.resume()
  })
  const dispatcher = agent(t)
  const body = new Readable({
    read() {
      this.push('partial')
      setTimeout(() => this.destroy(new Error('source failed')), 20)
    },
  })

  await assert.rejects(undici.request(origin, { dispatcher, method: 'POST', body }), /source failed/)
})

test('streams a large response body, in order', async (t) => {
  const total = 8 * 1024 * 1024
  const { origin } = await start(t, (req, res) => {
    let sent = 0
    const chunk = Buffer.alloc(64 * 1024)
    const write = () => {
      while (sent < total) {
        chunk.fill(Math.floor(sent / chunk.length) % 256)
        sent += chunk.length
        if (!res.write(Buffer.from(chunk))) return res.once('drain', write)
      }
      res.end()
    }
    write()
  })
  const dispatcher = agent(t)

  const { body } = await undici.request(origin, { dispatcher })
  let received = 0
  for await (const chunk of body) {
    for (let i = 0; i < chunk.length; i += 4099) {
      assert.strictEqual(chunk[i], Math.floor((received + i) / (64 * 1024)) % 256)
    }
    received += chunk.length
  }
  assert.strictEqual(received, total)
})

test('a paused consumer stops the response from being read', async (t) => {
  const total = 64 * 1024 * 1024
  let sent = 0
  const { origin } = await start(t, (req, res) => {
    const chunk = Buffer.alloc(256 * 1024, 7)
    const write = () => {
      while (sent < total) {
        sent += chunk.length
        if (!res.write(chunk)) return res.once('drain', write)
      }
      res.end()
    }
    res.on('close', () => (sent = total))
    write()
  })
  const dispatcher = agent(t)

  const { body } = await undici.request(origin, { dispatcher })
  // Nobody reads: the server must stall well before the whole body left it
  await new Promise((resolve) => setTimeout(resolve, 500))
  assert.ok(sent < total / 2, `the server sent ${sent} bytes to a paused client`)

  let received = 0
  for await (const chunk of body) received += chunk.length
  assert.strictEqual(received, total)
})

test('chunked responses and trailers', async (t) => {
  const { origin } = await start(t, (req, res) => {
    res.writeHead(200, { trailer: 'x-checksum' })
    res.write('part one, ')
    setTimeout(() => {
      res.write('part two')
      res.addTrailers({ 'x-checksum': 'abc123' })
      res.end()
    }, 20)
  })
  const dispatcher = agent(t)

  const { headers, body, trailers } = await undici.request(origin, { dispatcher })
  assert.strictEqual(headers['transfer-encoding'], 'chunked')
  assert.strictEqual(await body.text(), 'part one, part two')
  assert.strictEqual(trailers['x-checksum'], 'abc123')
})

test('HEAD and 204 responses have no body', async (t) => {
  const { origin } = await start(t, (req, res) => {
    if (req.method === 'HEAD') {
      res.writeHead(200, { 'content-length': '5' })
      return res.end()
    }
    res.writeHead(204)
    res.end()
  })
  const dispatcher = agent(t)

  const head = await undici.request(origin, { dispatcher, method: 'HEAD' })
  assert.strictEqual(head.statusCode, 200)
  assert.strictEqual(head.headers['content-length'], '5')
  assert.strictEqual(await head.body.text(), '')

  const empty = await undici.request(origin, { dispatcher })
  assert.strictEqual(empty.statusCode, 204)
  assert.strictEqual(await empty.body.text(), '')
})

test('reuses a keep-alive connection for sequential requests', async (t) => {
  const sockets = new Set()
  const { origin } = await start(t, (req, res) => {
    sockets.add(req.socket)
    res.end('ok')
  })
  const dispatcher = agent(t)

  for (let i = 0; i < 20; i++) {
    const { body } = await undici.request(origin, { dispatcher })
    assert.strictEqual(await body.text(), 'ok')
  }
  assert.strictEqual(sockets.size, 1)
})

test('never opens more than `connections` sockets per origin', async (t) => {
  const sockets = new Set()
  let concurrent = 0
  let peak = 0
  const { origin } = await start(t, (req, res) => {
    sockets.add(req.socket)
    peak = Math.max(peak, ++concurrent)
    setTimeout(() => {
      concurrent--
      res.end(req.url)
    }, 5)
  })
  const dispatcher = agent(t, { connections: 3 })

  const bodies = await Promise.all(
    Array.from({ length: 40 }, async (_, i) => {
      const { body } = await undici.request(`${origin}/${i}`, { dispatcher })
      return body.text()
    }),
  )
  assert.deepStrictEqual(
    bodies,
    Array.from({ length: 40 }, (_, i) => `/${i}`),
  )
  assert.strictEqual(sockets.size, 3)
  assert.strictEqual(peak, 3)
})

test('serves many concurrent requests', async (t) => {
  const { origin } = await start(t, async (req, res) => {
    const body = await readBody(req)
    res.end(`${req.url}:${body}`)
  })
  const dispatcher = agent(t, { connections: 32 })

  const results = await Promise.all(
    Array.from({ length: 2000 }, async (_, i) => {
      const { body } = await undici.request(`${origin}/r${i}`, { dispatcher, method: 'POST', body: `b${i}` })
      return body.text()
    }),
  )
  for (let i = 0; i < results.length; i++) assert.strictEqual(results[i], `/r${i}:b${i}`)
})

test('more requests at once than the command buffer holds', async (t) => {
  const { origin } = await start(t, (req, res) => res.end(`${req.url}:${req.headers['x-padding'].length}`))
  const dispatcher = agent(t, { connections: 16 })
  // 5000 requests of about 1KB each, dispatched in the same turn
  const padding = 'p'.repeat(1000)

  const results = await Promise.all(
    Array.from({ length: 5000 }, async (_, i) => {
      const { body } = await undici.request(`${origin}/${i}`, { dispatcher, headers: { 'x-padding': padding } })
      return body.text()
    }),
  )
  for (let i = 0; i < results.length; i++) assert.strictEqual(results[i], `/${i}:1000`)
})

test('response headers bigger than the events buffer', async (t) => {
  const big = 'h'.repeat(300_000)
  const { origin } = await start(t, (req, res) => {
    res.setHeader('x-big', big)
    res.setHeader('x-after', 'still here')
    res.end('body')
  })
  const dispatcher = agent(t, { maxHeaderSize: 512 * 1024 })

  const { headers, body } = await undici.request(origin, { dispatcher })
  assert.strictEqual(headers['x-big'], big)
  assert.strictEqual(headers['x-after'], 'still here')
  assert.strictEqual(await body.text(), 'body')
})

test('events of an aborted request never reach the request that takes its place', async (t) => {
  const { origin } = await start(t, (req, res) => {
    if (req.url === '/aborted') {
      // Two chunks in one packet: the second is still to be delivered when
      // the handler aborts on the first
      res.cork()
      res.write('first')
      res.write('second')
      res.uncork()
      return
    }
    res.end('mine')
  })
  const dispatcher = agent(t)

  const received = await new Promise((resolve, reject) => {
    const chunks = []
    const second = {
      onRequestStart() {},
      onResponseStart() {},
      onResponseData(_controller, chunk) {
        chunks.push(chunk.toString())
      },
      onResponseEnd() {
        resolve(chunks.join(''))
      },
      onResponseError(_controller, err) {
        reject(err)
      },
    }
    dispatcher.dispatch(
      { origin, path: '/aborted', method: 'GET' },
      {
        onRequestStart(controller) {
          this.controller = controller
        },
        onResponseStart() {},
        onResponseData() {
          this.controller.abort(new Error('enough'))
        },
        onResponseEnd() {
          reject(new Error('the aborted request completed'))
        },
        onResponseError() {
          // The next request starts while the aborted one's events are
          // still on their way
          dispatcher.dispatch({ origin, path: '/next', method: 'GET' }, second)
        },
      },
    )
  })
  assert.strictEqual(received, 'mine')
})

test('`reset` and `connection: close` responses do not reuse the connection', async (t) => {
  const sockets = new Set()
  const { origin } = await start(t, (req, res) => {
    sockets.add(req.socket)
    if (req.url === '/close') res.setHeader('connection', 'close')
    res.end(req.headers.connection)
  })
  const dispatcher = agent(t)

  const first = await undici.request(origin, { dispatcher, reset: true })
  assert.strictEqual(await first.body.text(), 'close')
  const second = await undici.request(`${origin}/close`, { dispatcher })
  assert.strictEqual(await second.body.text(), 'keep-alive')
  const third = await undici.request(origin, { dispatcher })
  assert.strictEqual(await third.body.text(), 'keep-alive')
  assert.strictEqual(sockets.size, 3)
})

test('opens a new connection when the server closed the idle one', async (t) => {
  const sockets = new Set()
  const { origin } = await start(t, (req, res) => {
    sockets.add(req.socket)
    res.end('ok')
    // Drop the keep-alive connection behind the client's back
    setImmediate(() => req.socket.destroy())
  })
  const dispatcher = agent(t)

  for (let i = 0; i < 5; i++) {
    const { body } = await undici.request(origin, { dispatcher })
    assert.strictEqual(await body.text(), 'ok')
    await new Promise((resolve) => setTimeout(resolve, 30))
  }
  assert.strictEqual(sockets.size, 5)
})

test('an idle connection closes after keepAliveTimeout', async (t) => {
  const sockets = new Set()
  // No Keep-Alive header in the responses: the agent's own timeout applies
  const { origin } = await start(
    t,
    (req, res) => {
      sockets.add(req.socket)
      res.end('ok')
    },
    { keepAliveTimeout: 0 },
  )
  const dispatcher = agent(t, { keepAliveTimeout: 100 })

  const started = Date.now()
  await (await undici.request(origin, { dispatcher })).body.dump()
  const [socket] = sockets
  if (!socket.destroyed) await once(socket, 'close')
  assert.ok(Date.now() - started < 2000)
  await (await undici.request(origin, { dispatcher })).body.dump()
  assert.strictEqual(sockets.size, 2)
})

test("the server's Keep-Alive hint bounds how long a connection idles", async (t) => {
  const sockets = new Set()
  const { origin } = await start(
    t,
    (req, res) => {
      sockets.add(req.socket)
      res.end('ok')
    },
    // `Keep-Alive: timeout=3`; undici keeps a margin of keepAliveTimeoutThreshold
    { keepAliveTimeout: 3000 },
  )
  const dispatcher = agent(t, { keepAliveTimeout: 60_000, keepAliveTimeoutThreshold: 2500 })

  const started = Date.now()
  await (await undici.request(origin, { dispatcher })).body.dump()
  const [socket] = sockets
  if (!socket.destroyed) await once(socket, 'close')
  const elapsed = Date.now() - started
  assert.ok(elapsed >= 400 && elapsed < 2500, `closed after ${elapsed}ms`)
})

test('an AbortSignal aborts a request waiting for its response', async (t) => {
  let closed
  const closedPromise = new Promise((resolve) => (closed = resolve))
  const { origin } = await start(t, (req) => {
    req.socket.on('close', closed)
  })
  const dispatcher = agent(t)
  const controller = new AbortController()

  const pending = undici.request(origin, { dispatcher, signal: controller.signal })
  setTimeout(() => controller.abort(), 50)
  await assert.rejects(pending, { name: 'AbortError' })
  // The connection of an aborted request is dropped
  await closedPromise
})

test('destroying the response body aborts the download', async (t) => {
  let closed
  const closedPromise = new Promise((resolve) => (closed = resolve))
  const { origin } = await start(t, (req, res) => {
    res.on('close', closed)
    res.write(Buffer.alloc(1024, 1))
    const timer = setInterval(() => res.write(Buffer.alloc(1024, 1)), 10)
    res.on('close', () => clearInterval(timer))
  })
  const dispatcher = agent(t)

  const { body } = await undici.request(origin, { dispatcher })
  for await (const chunk of body) {
    assert.ok(chunk.length > 0)
    break
  }
  await closedPromise
})

test('reports a refused connection with its code', async (t) => {
  const { server, origin } = await start(t, () => {})
  server.close()
  await once(server, 'close')
  const dispatcher = agent(t)

  await assert.rejects(undici.request(origin, { dispatcher }), (err) => {
    assert.strictEqual(err.code, 'ECONNREFUSED')
    assert.strictEqual(err.syscall, 'connect')
    assert.match(err.message, /^connect ECONNREFUSED 127\.0\.0\.1:\d+$/)
    return true
  })
})

test('reports an unresolvable host', async (t) => {
  const dispatcher = agent(t)
  await assert.rejects(undici.request('http://name.invalid/', { dispatcher }), (err) => {
    assert.ok(['ENOTFOUND', 'EAI_AGAIN'].includes(err.code), `unexpected code ${err.code}`)
    assert.strictEqual(err.syscall, 'getaddrinfo')
    assert.strictEqual(err.hostname, 'name.invalid')
    return true
  })
})

test('resolves host names', async (t) => {
  const { server } = await start(t, (req, res) => res.end(req.headers.host))
  const dispatcher = agent(t)
  const origin = `http://localhost:${server.address().port}`

  const { body } = await undici.request(origin, { dispatcher })
  assert.strictEqual(await body.text(), `localhost:${server.address().port}`)
})

test('a connection closed before the response is a SocketError', async (t) => {
  const { origin } = await start(t, (req) => req.socket.destroy())
  const dispatcher = agent(t)

  await assert.rejects(undici.request(origin, { dispatcher }), (err) => {
    assert.strictEqual(err.code, 'UND_ERR_SOCKET')
    assert.ok(err instanceof undici.errors.SocketError)
    return true
  })
})

test('a connection closed in the middle of the body fails the body', async (t) => {
  const { origin } = await start(t, (req, res) => {
    res.writeHead(200, { 'content-length': '1000' })
    res.write('partial')
    setTimeout(() => req.socket.destroy(), 20)
  })
  const dispatcher = agent(t)

  const { body } = await undici.request(origin, { dispatcher })
  await assert.rejects(body.text(), (err) => {
    assert.strictEqual(err.code, 'UND_ERR_SOCKET')
    return true
  })
})

test('headersTimeout and bodyTimeout', async (t) => {
  const { origin } = await start(t, (req, res) => {
    if (req.url === '/body') {
      res.writeHead(200, { 'content-length': '10' })
      res.write('12345')
    }
  })
  const dispatcher = agent(t, { headersTimeout: 100, bodyTimeout: 100 })

  await assert.rejects(undici.request(origin, { dispatcher }), (err) => {
    assert.strictEqual(err.code, 'UND_ERR_HEADERS_TIMEOUT')
    assert.ok(err instanceof undici.errors.HeadersTimeoutError)
    return true
  })

  const { body } = await undici.request(`${origin}/body`, { dispatcher })
  await assert.rejects(body.text(), (err) => {
    assert.strictEqual(err.code, 'UND_ERR_BODY_TIMEOUT')
    return true
  })

  // Per-request values override the agent's
  const started = Date.now()
  await assert.rejects(undici.request(origin, { dispatcher, headersTimeout: 400 }), {
    code: 'UND_ERR_HEADERS_TIMEOUT',
  })
  assert.ok(Date.now() - started >= 350)
})

test('invalid requests fail like in undici', async (t) => {
  const { origin } = await start(t, (req, res) => res.end())
  const dispatcher = agent(t)
  await assert.rejects(dispatcher.request({ origin, path: 'no-slash', method: 'GET' }), {
    code: 'UND_ERR_INVALID_ARG',
  })
  await assert.rejects(undici.request(origin, { dispatcher, headers: { 'bad header': '1' } }), {
    code: 'UND_ERR_INVALID_ARG',
  })
  await assert.rejects(undici.request(origin, { dispatcher, method: 'POST', body: {} }), {
    code: 'UND_ERR_INVALID_ARG',
  })
  await assert.rejects(
    undici.request(origin, { dispatcher, method: 'POST', headers: { 'content-length': '3' }, body: 'four' }),
    { code: 'UND_ERR_REQ_CONTENT_LENGTH_MISMATCH' },
  )
  assert.throws(() => dispatcher.dispatch({ origin, path: '/', method: 'GET' }, null), {
    code: 'UND_ERR_INVALID_ARG',
  })
  await assert.rejects(dispatcher.request({ origin: 'ftp://127.0.0.1:1', path: '/', method: 'GET' }), {
    code: 'UND_ERR_INVALID_ARG',
  })
})

own('upgrade requests are not supported yet', async (t) => {
  const dispatcher = agent(t)
  await assert.rejects(dispatcher.upgrade({ origin: 'http://127.0.0.1:1', path: '/', protocol: 'websocket' }), {
    code: 'UND_ERR_NOT_SUPPORTED',
  })
})

test('undici.fetch through the agent', async (t) => {
  const { origin } = await start(t, async (req, res) => {
    const body = await readBody(req)
    res.setHeader('content-type', 'application/json')
    res.setHeader('set-cookie', ['a=1', 'b=2'])
    res.end(
      JSON.stringify({ method: req.method, url: req.url, body: body.toString(), type: req.headers['content-type'] }),
    )
  })
  const dispatcher = agent(t)

  const get = await undici.fetch(`${origin}/get`, { dispatcher })
  assert.strictEqual(get.status, 200)
  assert.strictEqual(get.headers.get('content-type'), 'application/json')
  assert.deepStrictEqual(get.headers.getSetCookie(), ['a=1', 'b=2'])
  assert.deepStrictEqual(await get.json(), { method: 'GET', url: '/get', body: '' })

  const post = await undici.fetch(`${origin}/post`, {
    dispatcher,
    method: 'POST',
    body: JSON.stringify({ a: 1 }),
    headers: { 'content-type': 'application/json' },
  })
  assert.deepStrictEqual(await post.json(), {
    method: 'POST',
    url: '/post',
    body: '{"a":1}',
    type: 'application/json',
  })

  const form = new undici.FormData()
  form.set('field', 'value')
  const multipart = await undici.fetch(`${origin}/form`, { dispatcher, method: 'POST', body: form })
  const seen = await multipart.json()
  assert.match(seen.type, /^multipart\/form-data; boundary=/)
  assert.match(seen.body, /name="field"\r\n\r\nvalue/)

  const streamed = await undici.fetch(`${origin}/stream`, {
    dispatcher,
    method: 'POST',
    duplex: 'half',
    body: new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('streamed '))
        controller.enqueue(new TextEncoder().encode('body'))
        controller.close()
      },
    }),
  })
  assert.strictEqual((await streamed.json()).body, 'streamed body')
})

test('undici.fetch reports failures and aborts', async (t) => {
  const { origin } = await start(t, () => {})
  const closed = await start(t, () => {})
  closed.server.close()
  await once(closed.server, 'close')
  const dispatcher = agent(t)

  await assert.rejects(undici.fetch(origin, { dispatcher, signal: AbortSignal.timeout(50) }), {
    name: 'TimeoutError',
  })
  await assert.rejects(undici.fetch(closed.origin, { dispatcher }), (err) => {
    assert.strictEqual(err.cause.code, 'ECONNREFUSED')
    return true
  })
})

test("Node's built-in fetch through the agent (legacy handlers)", async (t) => {
  const { origin } = await start(t, async (req, res) => {
    const body = await readBody(req)
    res.setHeader('x-seen', `${req.method} ${req.url} ${body}`)
    res.setHeader('set-cookie', ['a=1', 'b=2'])
    res.end('built-in')
  })
  const dispatcher = agent(t)

  const response = await fetch(`${origin}/builtin`, { dispatcher, method: 'POST', body: 'payload' } as RequestInit)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(response.headers.get('x-seen'), 'POST /builtin payload')
  assert.deepStrictEqual(response.headers.getSetCookie(), ['a=1', 'b=2'])
  assert.strictEqual(await response.text(), 'built-in')
})

test('undici.stream and interceptors', async (t) => {
  const { origin } = await start(t, (req, res) => {
    if (req.url === '/redirect') {
      res.writeHead(302, { location: '/target' })
      return res.end()
    }
    res.end(`at ${req.url}`)
  })
  const dispatcher = agent(t)

  const chunks = []
  await undici.stream(`${origin}/streamed`, { dispatcher, method: 'GET' }, () => {
    const { Writable } = require('node:stream')
    return new Writable({
      write(chunk, _encoding, callback) {
        chunks.push(chunk)
        callback()
      },
    })
  })
  assert.strictEqual(Buffer.concat(chunks).toString(), 'at /streamed')

  const redirecting = dispatcher.compose(undici.interceptors.redirect({ maxRedirections: 2 }))
  const { statusCode, body } = await undici.request(`${origin}/redirect`, { dispatcher: redirecting })
  assert.strictEqual(statusCode, 200)
  assert.strictEqual(await body.text(), 'at /target')
})

test('HTTPS: verifies the certificate against `connect.ca`', async (t) => {
  const { server } = await start(t, (req, res) => res.end(`secure ${req.url}`), { tls: { key, cert } })
  const port = server.address().port
  const origin = `https://localhost:${port}`

  const trusting = agent(t, { connect: { ca } })
  const { body } = await undici.request(`${origin}/a`, { dispatcher: trusting })
  assert.strictEqual(await body.text(), 'secure /a')
  // The certificate also names 127.0.0.1
  const byAddress = await undici.request(`https://127.0.0.1:${port}/ip`, { dispatcher: trusting })
  assert.strictEqual(await byAddress.body.text(), 'secure /ip')

  // The default roots do not know the test CA
  const strict = agent(t)
  await assert.rejects(undici.request(`${origin}/b`, { dispatcher: strict }), (err) => {
    assert.match(String(err.code), /CERT|SELF_SIGNED|UNABLE_TO_VERIFY/)
    return true
  })

  // Nor does the certificate name this host
  const misnamed = agent(t, { connect: { ca, servername: 'example.com' } })
  await assert.rejects(undici.request(`${origin}/c`, { dispatcher: misnamed }), {
    code: 'ERR_TLS_CERT_ALTNAME_INVALID',
  })

  const lax = agent(t, { connect: { rejectUnauthorized: false } })
  const relaxed = await undici.request(`${origin}/d`, { dispatcher: lax })
  assert.strictEqual(await relaxed.body.text(), 'secure /d')
})

// Known difference: OpenSSL accepts a certificate that says it is a CA as a
// server's own certificate when it is in `ca`; rustls (webpki) does not
own('HTTPS: a self-signed CA certificate is only accepted without verification', async (t) => {
  const { server } = await start(t, (req, res) => res.end('self-signed'), {
    tls: { key: selfSignedKey, cert: selfSignedCert },
  })
  const origin = `https://localhost:${server.address().port}`

  const trusting = agent(t, { connect: { ca: selfSignedCert } })
  await assert.rejects(undici.request(origin, { dispatcher: trusting }), { code: 'CERT_UNTRUSTED' })

  const lax = agent(t, { connect: { rejectUnauthorized: false } })
  const { body } = await undici.request(origin, { dispatcher: lax })
  assert.strictEqual(await body.text(), 'self-signed')
})

test('HTTPS: keep-alive and bodies', async (t) => {
  const sockets = new Set()
  const { server } = await start(
    t,
    async (req, res) => {
      sockets.add(req.socket)
      res.end(await readBody(req))
    },
    { tls: { key, cert } },
  )
  const origin = `https://localhost:${server.address().port}`
  const dispatcher = agent(t, { connect: { ca } })
  const payload = Buffer.alloc(300_000, 9)

  for (let i = 0; i < 3; i++) {
    const { body } = await undici.request(origin, { dispatcher, method: 'POST', body: payload })
    assert.ok(Buffer.from(await body.arrayBuffer()).equals(payload))
  }
  assert.strictEqual(sockets.size, 1)
})

test('connects over a unix socket with `connect.socketPath`', async (t) => {
  const path = join(tmpdir(), `napi-http-agent-${process.pid}-${Date.now()}.sock`)
  const { origin } = await start(t, (req, res) => res.end(`unix ${req.url} ${req.headers.host}`), { path })
  const dispatcher = agent(t, { connect: { socketPath: path } })

  const { body } = await undici.request(`${origin}/sock`, { dispatcher })
  assert.strictEqual(await body.text(), 'unix /sock localhost')
})

test('close() waits for the requests in flight', async (t) => {
  const { origin } = await start(t, (req, res) => setTimeout(() => res.end('late'), 100))
  const dispatcher = new Agent()

  const pending = undici.request(origin, { dispatcher })
  const closing = dispatcher.close()
  assert.strictEqual(dispatcher.closed, true)
  await assert.rejects(undici.request(origin, { dispatcher }), { code: 'UND_ERR_CLOSED' })

  const { body } = await pending
  assert.strictEqual(await body.text(), 'late')
  await closing
  assert.strictEqual(dispatcher.destroyed, true)
  // Callback style, and closing twice
  await new Promise((resolve, reject) => dispatcher.close((err) => (err ? resolve(err) : reject(new Error('closed')))))
})

test('destroy() fails the requests in flight', async (t) => {
  const { origin } = await start(t, () => {})
  const dispatcher = new Agent()

  const pending = undici.request(origin, { dispatcher })
  await new Promise((resolve) => setTimeout(resolve, 50))
  await dispatcher.destroy(new Error('going away'))
  await assert.rejects(pending, /going away/)
  await assert.rejects(undici.request(origin, { dispatcher }), { code: 'UND_ERR_DESTROYED' })
  await dispatcher.destroy()
})

test('works as the global dispatcher', async (t) => {
  const { origin } = await start(t, (req, res) => res.end('global'))
  const previous = undici.getGlobalDispatcher()
  undici.setGlobalDispatcher(agent(t))
  t.after(() => undici.setGlobalDispatcher(previous))

  const { body } = await undici.request(origin)
  assert.strictEqual(await body.text(), 'global')
})

own('requests a napi-http local server on the same event loop', async (t) => {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const dispatcher = agent(t)
  const upstream = createLocalBatchedServer((req, res) => {
    res.setHeader('content-type', 'text/plain')
    res.end(`upstream ${req.url}`)
  })
  await upstream.listen(0, '127.0.0.1')
  t.after(() => upstream.close())
  // A proxy: its handler runs inside the reactor's tick, and dispatches there
  const proxy = createLocalBatchedServer(async (req, res) => {
    const { body } = await undici.request(`http://127.0.0.1:${upstream.address().port}${req.url}`, { dispatcher })
    res.end(`proxied ${await body.text()}`)
  })
  await proxy.listen(0, '127.0.0.1')
  t.after(() => proxy.close())

  const results = await Promise.all(
    Array.from({ length: 50 }, async (_, i) => {
      const { body } = await undici.request(`http://127.0.0.1:${proxy.address().port}/${i}`, { dispatcher })
      return body.text()
    }),
  )
  for (let i = 0; i < results.length; i++) assert.strictEqual(results[i], `proxied upstream /${i}`)
})

// The module the child processes take their Agent from
const agentModule = reference ? 'undici' : './agent.js'

function runScript(source, flags = []) {
  const child = spawn(process.execPath, [...flags, '-e', source], {
    cwd: join(here, '..'),
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let stdout = ''
  let stderr = ''
  child.stdout.on('data', (chunk) => (stdout += chunk))
  child.stderr.on('data', (chunk) => (stderr += chunk))
  const timer = setTimeout(() => child.kill('SIGKILL'), 10_000)
  return once(child, 'exit').then(([code, signal]) => {
    clearTimeout(timer)
    return { code, signal, stdout, stderr }
  })
}

own('an agent that is garbage collected gives its origins back', async (t) => {
  const { origin } = await start(t, (req, res) => res.end('collected'))
  const result = await runScript(
    `
    const { request } = require('undici')
    const { Agent } = require('./agent.js')
    const native = require('./lib/index.js')
    async function use() {
      const dispatcher = new Agent()
      const { body } = await request(${JSON.stringify(origin)}, { dispatcher })
      return body.text()
    }
    async function main() {
      console.log(await use(), native.clientOriginCount())
      for (let i = 0; i < 20 && native.clientOriginCount() > 0; i++) {
        await new Promise((resolve) => setTimeout(resolve, 20))
        gc()
      }
      console.log(native.clientOriginCount())
    }
    main()
  `,
    ['--expose-gc'],
  )
  assert.deepStrictEqual(
    { code: result.code, signal: result.signal, stdout: result.stdout },
    { code: 0, signal: null, stdout: 'collected 1\n0\n' },
    result.stderr,
  )
})

test('an idle agent does not keep the process alive', async (t) => {
  const { origin } = await start(t, (req, res) => res.end('bye'))
  const result = await runScript(`
    const { request } = require('undici')
    const { Agent } = require(${JSON.stringify(agentModule)})
    const dispatcher = new Agent()
    request(${JSON.stringify(origin)}, { dispatcher })
      .then(({ body }) => body.text())
      .then((text) => console.log(text))
  `)
  assert.deepStrictEqual(
    { code: result.code, signal: result.signal, stdout: result.stdout },
    { code: 0, signal: null, stdout: 'bye\n' },
    result.stderr,
  )
})

test('a worker thread with an open agent exits cleanly', async (t) => {
  const { origin } = await start(t, (req, res) => res.end('from worker'))
  const result = await runScript(`
    const { Worker } = require('node:worker_threads')
    const worker = new Worker(\`
      const { parentPort } = require('node:worker_threads')
      const { request } = require('undici')
      const { Agent } = require(${JSON.stringify(agentModule)})
      const dispatcher = new Agent()
      request(${JSON.stringify(origin)}, { dispatcher })
        .then(({ body }) => body.text())
        .then((text) => parentPort.postMessage(text))
    \`, { eval: true })
    worker.on('message', (text) => console.log(text))
    worker.on('exit', (code) => console.log('exit ' + code))
  `)
  assert.deepStrictEqual(
    { code: result.code, signal: result.signal, stdout: result.stdout },
    { code: 0, signal: null, stdout: 'from worker\nexit 0\n' },
    result.stderr,
  )
})
