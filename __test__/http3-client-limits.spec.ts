import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { connect } from '../http3.js'

const require = createRequire(import.meta.url)
const { createServer } = require('../server.js')

// The HTTP/3 client reads a response whole, so it bounds what a server
// can make it hold and wait for: the size of a response body
// (maxResponseSize) and the time of a request (requestTimeout, timeout).

const fixtures = join(import.meta.dirname, 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')
const LIMIT = { timeout: 30_000 }

const MEGABYTE = Buffer.alloc(1024 * 1024, 'm')

// A server, and a session to it with `options`
async function start(t, handler, options = {}) {
  const server = createServer(handler, { key, cert, http3: true })
  await server.listen(0, '127.0.0.1')
  const session = await connect({
    host: '127.0.0.1',
    port: server.address().port,
    servername: 'localhost',
    ca,
    ...options,
  })
  t.after(async () => {
    await session.close()
    await server.close()
  })
  session.port = server.address().port
  return session
}

// Answers with as many bytes as the path says; `/stream/<n>` in parts,
// without saying how many will come
function sized(req, res) {
  const [, kind, size] = req.url.split('/')
  const bytes = Number(size)
  if (kind === 'whole') return res.end(Buffer.alloc(bytes, 'w'))
  let sent = 0
  const more = () => {
    if (sent >= bytes) return res.end()
    const part = MEGABYTE.subarray(0, Math.min(MEGABYTE.length, bytes - sent))
    sent += part.length
    res.write(part)
    setImmediate(more)
  }
  more()
}

test('http3 client: a response body over maxResponseSize fails its request', LIMIT, async (t) => {
  const session = await start(t, sized, { maxResponseSize: 100_000 })
  // As large as it may be, and one byte more, with its length announced
  assert.strictEqual((await session.request({ path: '/whole/100000' })).body.length, 100_000)
  await assert.rejects(session.request({ path: '/whole/100001' }), /maxResponseSize/)
  // And without: the request fails when the bytes are over the limit
  assert.strictEqual((await session.request({ path: '/stream/100000' })).body.length, 100_000)
  await assert.rejects(session.request({ path: '/stream/100001' }), /maxResponseSize/)
  await assert.rejects(session.request({ path: '/stream/50000000' }), /maxResponseSize/)
  // The connection goes on
  assert.strictEqual((await session.request({ path: '/whole/5' })).body.toString(), 'wwwww')
})

test('http3 client: a request can have its own maxResponseSize', LIMIT, async (t) => {
  const session = await start(t, sized, { maxResponseSize: 1000 })
  await assert.rejects(session.request({ path: '/whole/2000' }), /maxResponseSize/)
  assert.strictEqual((await session.request({ path: '/whole/2000', maxResponseSize: 2000 })).body.length, 2000)
  await assert.rejects(session.request({ path: '/whole/1000', maxResponseSize: 999 }), /maxResponseSize/)
  // 0: no limit
  assert.strictEqual((await session.request({ path: '/stream/3000000', maxResponseSize: 0 })).body.length, 3_000_000)
})

test('http3 client: responses have a limit without the option', LIMIT, async (t) => {
  const session = await start(t, (req, res) => {
    // What the server says it will send is enough to refuse it
    res.setHeader('content-length', String(64 * 1024 * 1024 + 1))
    res.write('the start')
  })
  await assert.rejects(session.request({ path: '/' }), /maxResponseSize/)
})

test('http3 client: a response head over a megabyte fails its request and its connection', LIMIT, async (t) => {
  const value = 'v'.repeat(8000)
  const session = await start(t, (req, res) => {
    const count = Number(req.url.slice(1))
    for (let i = 0; i < count; i++) res.setHeader(`x-header-${i}`, value)
    res.end('ok')
  })
  // Under the limit: 100 headers of 8 KiB
  const res = await session.request({ path: '/100' })
  assert.strictEqual(res.body.toString(), 'ok')
  assert.strictEqual(res.headers['x-header-99'], value)
  // Over it (a limit of the HTTP/3 library, which the client relies on):
  // the connection is closed with H3_EXCESSIVE_LOAD
  await assert.rejects(session.request({ path: '/200' }), /H3_EXCESSIVE_LOAD/)
  await assert.rejects(session.request({ path: '/1' }))
  // A new connection is as good as before
  const again = await connect({ host: '127.0.0.1', port: session.port, servername: 'localhost', ca })
  t.after(() => again.close())
  assert.strictEqual((await again.request({ path: '/1' })).body.toString(), 'ok')
})

test('http3 client: a request that gets no response in time fails', LIMIT, async (t) => {
  const session = await start(
    t,
    (req, res) => {
      if (req.url === '/never') return
      if (req.url === '/half') return res.write('half of it')
      if (req.url === '/late') return setTimeout(() => res.end('late'), 600)
      res.end('ok')
    },
    { requestTimeout: 300 },
  )
  for (const path of ['/never', '/half']) {
    const started = Date.now()
    await assert.rejects(session.request({ path }), /timed out/)
    assert.ok(Date.now() - started >= 250, `${path} failed after ${Date.now() - started} ms`)
  }
  // A request with more time, and one with all the time
  assert.strictEqual((await session.request({ path: '/late', timeout: 10_000 })).body.toString(), 'late')
  assert.strictEqual((await session.request({ path: '/late', timeout: 0 })).body.toString(), 'late')
  await assert.rejects(session.request({ path: '/late', timeout: 100 }), /timed out/)
  // The connection goes on
  assert.strictEqual((await session.request({ path: '/' })).body.toString(), 'ok')
})

test('http3 client: the limits are numbers that are not negative', LIMIT, async (t) => {
  const session = await start(t, (req, res) => res.end('ok'))
  for (const bad of [-1, 1.5, Number.NaN, '10', Infinity]) {
    await assert.rejects(session.request({ timeout: bad }), { name: 'TypeError', message: /timeout/ })
    await assert.rejects(session.request({ maxResponseSize: bad }), { name: 'TypeError', message: /maxResponseSize/ })
    await assert.rejects(connect({ host: '127.0.0.1', port: 1, ca, requestTimeout: bad }), {
      name: 'TypeError',
      message: /requestTimeout/,
    })
    await assert.rejects(connect({ host: '127.0.0.1', port: 1, ca, maxResponseSize: bad }), {
      name: 'TypeError',
      message: /maxResponseSize/,
    })
  }
  assert.strictEqual((await session.request()).body.toString(), 'ok')
})
