import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { connect } from '../http3.js'

const require = createRequire(import.meta.url)
const { createServer } = require('../server.js')

// What a server can make the HTTP/3 client wait for and hold. The time it
// takes to answer (headersTimeout) and to send more of a body that is
// being read (bodyTimeout) have a limit; the size of a body has the limit
// of maxResponseSize, and without one a limit for the callers that read
// it whole.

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
// without saying how many will come. `/announced` says 64 MiB and a byte,
// and sends a few.
function sized(req, res) {
  const [, kind, size] = req.url.split('/')
  if (kind === 'announced') {
    res.setHeader('content-length', String(64 * 1024 * 1024 + 1))
    return void res.write('the start')
  }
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

// The body of a response, whole
const bytes = async (answer) => (await answer).body.bytes()
const text = async (answer) => (await answer).body.text()

test('http3 client: a response body over maxResponseSize fails', LIMIT, async (t) => {
  const session = await start(t, sized, { maxResponseSize: 100_000 })
  // As large as it may be, and one byte more, with its length announced:
  // the request fails
  assert.strictEqual((await bytes(session.request({ path: '/whole/100000' }))).length, 100_000)
  await assert.rejects(session.request({ path: '/whole/100001' }), /maxResponseSize/)
  // And without: the body fails when the bytes are over the limit
  assert.strictEqual((await bytes(session.request({ path: '/stream/100000' }))).length, 100_000)
  await assert.rejects(bytes(session.request({ path: '/stream/100001' })), /maxResponseSize/)
  const large = await session.request({ path: '/stream/50000000' })
  assert.strictEqual(large.status, 200)
  let count = 0
  await assert.rejects(async () => {
    for await (const chunk of large.body) count += chunk.length
  }, /maxResponseSize/)
  assert.ok(count <= 100_000, `${count} bytes were given`)
  // What a HEAD announces is not a body
  assert.strictEqual((await session.request({ method: 'HEAD', path: '/whole/100001' })).status, 200)
  // The connection goes on
  assert.strictEqual(await text(session.request({ path: '/whole/5' })), 'wwwww')
})

// Whether the bytes over the limit come with the head or after it is a
// matter of timing, and so is whether the body is over by then: the
// request fails for what the response announces, and for nothing else
test(
  'http3 client: a body over maxResponseSize that was not announced fails the body, not the request',
  LIMIT,
  async (t) => {
    const session = await start(
      t,
      (req, res) => {
        res.write(Buffer.alloc(150_000, 'x'))
        if (req.url === '/ended') setImmediate(() => res.end())
      },
      { maxResponseSize: 100_000 },
    )
    for (const path of ['/open', '/ended']) {
      for (let i = 0; i < 40; i++) {
        const answer = await session.request({ path })
        assert.strictEqual(answer.status, 200)
        await assert.rejects(answer.body.bytes(), /maxResponseSize/)
      }
      // And as a stream
      const answer = await session.request({ path })
      let count = 0
      await assert.rejects(async () => {
        for await (const chunk of answer.body) count += chunk.length
      }, /maxResponseSize/)
      assert.ok(count <= 100_000, `${count} bytes were given`)
    }
  },
)

test('http3 client: a request can have its own maxResponseSize', LIMIT, async (t) => {
  const session = await start(t, sized, { maxResponseSize: 1000 })
  await assert.rejects(session.request({ path: '/whole/2000' }), /maxResponseSize/)
  assert.strictEqual((await bytes(session.request({ path: '/whole/2000', maxResponseSize: 2000 }))).length, 2000)
  await assert.rejects(session.request({ path: '/whole/1000', maxResponseSize: 999 }), /maxResponseSize/)
  // 0: no limit
  assert.strictEqual((await bytes(session.request({ path: '/stream/3000000', maxResponseSize: 0 }))).length, 3_000_000)
})

// Without the option a body that is read as a stream has no limit: its
// reader says how much of it is held. One that is read whole is held
// whole, and has the limit of 64 MiB.
test(
  'http3 client: without maxResponseSize a body read whole has a limit, a stream has none',
  { timeout: 120_000 },
  async (t) => {
    const session = await start(t, sized)
    const over = 64 * 1024 * 1024 + 1
    const announced = await session.request({ path: '/announced' })
    assert.strictEqual(announced.headers['content-length'], String(over))
    announced.body.destroy()
    const streamed = await session.request({ path: `/stream/${over}` })
    let count = 0
    for await (const chunk of streamed.body) count += chunk.length
    assert.strictEqual(count, over)
    for (const read of ['bytes', 'text', 'json']) {
      const res = await session.request({ path: `/stream/${over}` })
      await assert.rejects(res.body[read](), /larger than 67108864 bytes.*maxResponseSize/)
      assert.ok(res.body.destroyed, 'the server is told to stop')
    }
    // 0 is no limit, for a request and for a session
    assert.strictEqual((await bytes(session.request({ path: `/stream/${over}`, maxResponseSize: 0 }))).length, over)
    const unlimited = await connect({
      host: '127.0.0.1',
      port: session.port,
      servername: 'localhost',
      ca,
      maxResponseSize: 0,
    })
    t.after(() => unlimited.close())
    assert.strictEqual((await bytes(unlimited.request({ path: `/stream/${over}` }))).length, over)
  },
)

test('http3 client: a response head over a megabyte fails its request and its connection', LIMIT, async (t) => {
  const value = 'v'.repeat(8000)
  const session = await start(t, (req, res) => {
    const count = Number(req.url.slice(1))
    for (let i = 0; i < count; i++) res.setHeader(`x-header-${i}`, value)
    res.end('ok')
  })
  // Under the limit: 100 headers of 8 KiB
  const res = await session.request({ path: '/100' })
  assert.strictEqual(await res.body.text(), 'ok')
  assert.strictEqual(res.headers['x-header-99'], value)
  // Over it (a limit of the HTTP/3 library, which the client relies on):
  // the connection is closed with H3_EXCESSIVE_LOAD
  await assert.rejects(session.request({ path: '/200' }), /H3_EXCESSIVE_LOAD/)
  await assert.rejects(session.request({ path: '/1' }))
  // A new connection is as good as before
  const again = await connect({ host: '127.0.0.1', port: session.port, servername: 'localhost', ca })
  t.after(() => again.close())
  assert.strictEqual(await text(again.request({ path: '/1' })), 'ok')
})

test('http3 client: a response that does not start in time fails its request', LIMIT, async (t) => {
  const session = await start(
    t,
    (req, res) => {
      if (req.url === '/never') return
      if (req.url === '/late') return setTimeout(() => res.end('late'), 600)
      res.end('ok')
    },
    { headersTimeout: 300 },
  )
  const started = Date.now()
  await assert.rejects(session.request({ path: '/never' }), /timed out.*headersTimeout/)
  assert.ok(Date.now() - started >= 250, `failed after ${Date.now() - started} ms`)
  await assert.rejects(session.request({ path: '/late' }), /timed out/)
  // A request with more time, and one with all the time
  assert.strictEqual(await text(session.request({ path: '/late', headersTimeout: 10_000 })), 'late')
  assert.strictEqual(await text(session.request({ path: '/late', headersTimeout: 0 })), 'late')
  await assert.rejects(session.request({ path: '/late', headersTimeout: 100 }), /timed out/)
  // The connection goes on
  assert.strictEqual(await text(session.request({ path: '/' })), 'ok')
})

test('http3 client: the time to send a request body is not the time to answer it', LIMIT, async (t) => {
  const session = await start(
    t,
    (req, res) => {
      let count = 0
      req.on('data', (chunk) => (count += chunk.length))
      req.on('end', () => {
        if (req.url === '/never') return
        res.end(String(count))
      })
    },
    { headersTimeout: 300 },
  )
  // An upload that takes three times the limit
  async function* slow() {
    for (let i = 0; i < 9; i++) {
      await sleep(100)
      yield 'part;'
    }
  }
  assert.strictEqual(await text(session.request({ method: 'POST', path: '/', body: slow() })), '45')
  // The limit starts when the body is sent
  const started = Date.now()
  await assert.rejects(session.request({ method: 'POST', path: '/never', body: slow() }), /timed out/)
  assert.ok(Date.now() - started >= 1100, `failed after ${Date.now() - started} ms`)
})

test('http3 client: a body that stops coming fails after bodyTimeout', LIMIT, async (t) => {
  const session = await start(
    t,
    (req, res) => {
      res.write('half of it')
      if (req.url === '/half') return
      if (req.url === '/slow') return setTimeout(() => res.end(', and the rest'), 600)
      res.end()
    },
    { bodyTimeout: 300 },
  )
  const half = await session.request({ path: '/half' })
  const started = Date.now()
  await assert.rejects(half.body.text(), /timed out.*bodyTimeout/)
  assert.ok(Date.now() - started >= 250, `failed after ${Date.now() - started} ms`)
  await assert.rejects(text(session.request({ path: '/slow' })), /timed out/)
  assert.strictEqual(await text(session.request({ path: '/slow', bodyTimeout: 10_000 })), 'half of it, and the rest')
  assert.strictEqual(await text(session.request({ path: '/slow', bodyTimeout: 0 })), 'half of it, and the rest')
  // The time a reader takes to ask for more is its own
  const unread = await session.request({ path: '/whole' })
  await sleep(700)
  assert.strictEqual(await unread.body.text(), 'half of it')
})

// A timer of Node.js counts up to 2^31 - 1 ms, and takes more for 1 ms
test('http3 client: a limit of more days than a timer counts is not one millisecond', LIMIT, async (t) => {
  const session = await start(t, (req, res) => {
    req.on('data', () => {})
    req.on('end', () => {
      setTimeout(() => {
        res.write('half of it')
        setTimeout(() => res.end(', and the rest'), 200)
      }, 200)
    })
  })
  async function* parts() {
    yield 'a body'
  }
  const long = 2 ** 40
  const res = await session.request({
    method: 'POST',
    path: '/',
    body: parts(),
    headersTimeout: long,
    bodyTimeout: long,
  })
  assert.strictEqual(await res.body.text(), 'half of it, and the rest')
})

// The request goes to `https://<the session's server><path>`: a path that
// does not start with a slash could say another server
test('http3 client: a path starts with a slash', LIMIT, async (t) => {
  const hosts = []
  const session = await start(t, (req, res) => {
    hosts.push(req.headers.host ?? req.headers[':authority'])
    res.end('ok')
  })
  for (const path of ['@evil.example/', '.evil.example/', 'x', '', 7]) {
    await assert.rejects(session.request({ path }), { name: 'TypeError', message: /path/ })
  }
  assert.strictEqual(await text(session.request({ path: '/@evil.example/' })), 'ok')
  assert.deepStrictEqual(hosts, [`localhost:${session.port}`])
})

test('http3 client: the limits are numbers that are not negative', LIMIT, async (t) => {
  const session = await start(t, (req, res) => res.end('ok'))
  for (const bad of [-1, 1.5, Number.NaN, '10', Infinity]) {
    for (const name of ['headersTimeout', 'bodyTimeout', 'maxResponseSize']) {
      const wrong = { name: 'TypeError', message: new RegExp(name) }
      await assert.rejects(session.request({ [name]: bad }), wrong)
      await assert.rejects(connect({ host: '127.0.0.1', port: 1, ca, [name]: bad }), wrong)
    }
  }
  assert.strictEqual(await text(session.request()), 'ok')
})
