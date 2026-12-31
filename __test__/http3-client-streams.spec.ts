import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { Readable } from 'node:stream'
import { setTimeout as sleep } from 'node:timers/promises'
import { connect } from '../http3.js'

const require = createRequire(import.meta.url)
const { createServer } = require('../compat/index.js')

// The HTTP/3 client gives a response as soon as its head is there, with
// its body as a stream, and takes a stream as a request body. Neither
// side holds more of a body than its reader asked for: what is not read
// stays with the one that sends it.

const fixtures = join(import.meta.dirname, 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')
const LIMIT = { timeout: 60_000 }

const MEGABYTE = 1024 * 1024
// The most of a body that may wait between the two ends when nobody reads
// it: the windows of QUIC and the buffers of both sides, which are a few
// megabytes together
const HELD_MAX = 16 * MEGABYTE

// A body in which every byte says where it belongs
const PERIOD = 251
const PATTERN = Buffer.alloc(PERIOD * 261)
for (let i = 0; i < PATTERN.length; i++) PATTERN[i] = i % PERIOD

// How many of the bytes looked at in `chunk`, which starts at `offset` of
// its body, are not where they belong
function misplaced(chunk, offset) {
  let count = 0
  for (let i = 0; i < chunk.length; i += 4093) {
    if (chunk[i] !== (offset + i) % PERIOD) count++
  }
  return count
}

// A server (node:http compat, so that requests are streams), and a session
// to it with `options`
async function start(t, handler, options = {}) {
  const server = createServer({ key, cert, http3: true }, handler)
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const session = await connect({
    host: '127.0.0.1',
    port: server.address().port,
    servername: 'localhost',
    ca,
    ...options,
  })
  t.after(async () => {
    await session.close().catch(() => {})
    server.closeAllConnections()
    await new Promise((resolve) => server.close(resolve))
  })
  return session
}

// A promise and what settles it
function deferred() {
  let resolve
  const promise = new Promise((r) => (resolve = r))
  return { promise, resolve }
}

// Waits until `value()` has been the same for a moment
async function settled(value) {
  let last = value()
  for (let same = 0; same < 6; ) {
    await sleep(50)
    const now = value()
    same = now === last ? same + 1 : 0
    last = now
  }
  return last
}

// Writes `total` bytes of the pattern, as fast as write() lets it;
// `state.written` is how many write() took
function produce(res, total, state) {
  const more = () => {
    while (state.written < total) {
      const start = state.written % PATTERN.length
      const part = PATTERN.subarray(start, Math.min(PATTERN.length, start + total - state.written))
      state.written += part.length
      if (!res.write(part)) return res.once('drain', more)
    }
    res.end()
  }
  more()
}

test('http3 client: a response is there with its head, its body is a stream', LIMIT, async (t) => {
  const go = deferred()
  const session = await start(t, async (req, res) => {
    res.writeHead(200, { 'content-type': 'text/plain', 'x-kind': 'slow' })
    res.write('the first part;')
    await go.promise
    res.end('the rest')
  })
  // The server has not finished: it waits for the client to have the head
  const res = await session.request({ path: '/' })
  assert.strictEqual(res.status, 200)
  assert.strictEqual(res.headers['x-kind'], 'slow')
  assert.ok(res.body instanceof Readable, 'the body is a Readable')
  const chunks = []
  res.body.on('data', (chunk) => chunks.push(chunk))
  const [first] = await new Promise((resolve) => res.body.once('data', (chunk) => resolve([chunk])))
  assert.ok(Buffer.isBuffer(first))
  assert.strictEqual(first.toString(), 'the first part;')
  go.resolve()
  await new Promise((resolve, reject) => res.body.once('end', resolve).once('error', reject))
  assert.strictEqual(Buffer.concat(chunks).toString(), 'the first part;the rest')
})

test('http3 client: a body is read whole with text(), json() and bytes()', LIMIT, async (t) => {
  const session = await start(t, (req, res) => {
    if (req.url === '/json') return res.end(JSON.stringify({ answer: 42, text: 'così' }))
    if (req.url === '/empty') return res.writeHead(204).end()
    if (req.url === '/mark') return res.end('\ufeffmarked')
    if (req.url === '/parts') {
      res.write('one;')
      return setTimeout(() => res.end('two'), 50)
    }
    res.end('héllo wörld')
  })
  assert.strictEqual(await (await session.request({ path: '/text' })).body.text(), 'héllo wörld')
  assert.deepStrictEqual(await (await session.request({ path: '/json' })).body.json(), { answer: 42, text: 'così' })
  const bytes = await (await session.request({ path: '/bytes' })).body.bytes()
  assert.ok(Buffer.isBuffer(bytes))
  assert.ok(bytes.equals(Buffer.from('héllo wörld')))
  // No body: a stream that ends at once
  const empty = await session.request({ path: '/empty' })
  assert.strictEqual(empty.status, 204)
  assert.strictEqual((await empty.body.bytes()).length, 0)
  const head = await session.request({ method: 'HEAD', path: '/text' })
  assert.strictEqual(await head.body.text(), '')
  // Text is without its byte order mark
  assert.strictEqual(await (await session.request({ path: '/mark' })).body.text(), 'marked')
  // A body that comes in parts, after its head
  assert.strictEqual(await (await session.request({ path: '/parts' })).body.text(), 'one;two')
  // A body is read once: what is left of it is a stream that has ended
  for (const path of ['/text', '/parts']) {
    const { body } = await session.request({ path })
    await body.bytes()
    await assert.rejects(body.bytes(), /read already/)
    await assert.rejects(body.text(), /read already/)
    assert.deepStrictEqual(await body.toArray().catch(() => []), [])
  }
  const read = await session.request({ path: '/parts' })
  assert.strictEqual(Buffer.concat(await read.body.toArray()).toString(), 'one;two')
  await assert.rejects(read.body.json(), /read already/)
  const destroyed = await session.request({ path: '/parts' })
  destroyed.body.destroy()
  await assert.rejects(destroyed.body.bytes(), /destroyed/)
})

test('http3 client: a large body comes whole and in order through the stream', LIMIT, async (t) => {
  const total = 48 * MEGABYTE + 12345
  const session = await start(t, (req, res) => produce(res, total, { written: 0 }))
  const res = await session.request({ path: '/' })
  let count = 0
  let wrong = 0
  let largest = 0
  for await (const chunk of res.body) {
    wrong += misplaced(chunk, count)
    count += chunk.length
    largest = Math.max(largest, chunk.length)
  }
  assert.deepStrictEqual({ count, wrong }, { count: total, wrong: 0 })
  // Not one call into the addon for each packet
  assert.ok(largest >= 16 * 1024, `the largest chunk has ${largest} bytes`)
})

test('http3 client: a body nobody reads stays with its server', LIMIT, async (t) => {
  const total = 256 * MEGABYTE
  const state = { written: 0 }
  const session = await start(t, (req, res) => {
    if (req.url === '/large') return produce(res, total, state)
    res.end('small')
  })
  const res = await session.request({ path: '/large' })
  // Nobody reads: the server is stopped long before the end
  const written = await settled(() => state.written)
  assert.ok(written > 0 && written <= HELD_MAX, `the server wrote ${written} bytes`)
  // Other requests of the connection are not held back with it
  assert.strictEqual(await (await session.request({ path: '/small' })).body.text(), 'small')
  // Reading lets the server go on
  let count = 0
  let wrong = 0
  for await (const chunk of res.body) {
    wrong += misplaced(chunk, count)
    count += chunk.length
    if (count > 2 * HELD_MAX) break
  }
  assert.strictEqual(wrong, 0)
  assert.ok(state.written > written, 'the server went on')
})

test('http3 client: a body that is destroyed stops its response, not its connection', LIMIT, async (t) => {
  const closed = deferred()
  const state = { written: 0 }
  const session = await start(t, (req, res) => {
    if (req.url === '/small') return res.end('small')
    res.on('close', () => closed.resolve(res.writableFinished))
    produce(res, 256 * MEGABYTE, state)
  })
  const res = await session.request({ path: '/large' })
  await new Promise((resolve) => res.body.once('data', resolve))
  res.body.destroy()
  // The server is told: its response is closed before its end
  assert.strictEqual(await closed.promise, false)
  assert.ok(state.written < 256 * MEGABYTE)
  assert.strictEqual(await (await session.request({ path: '/small' })).body.text(), 'small')
})

// destroy() can come at any moment of a read, also when the read has its
// data and is about to give it: the server is told all the same. (A read
// that was ending held its half of the stream while destroy() looked for
// it, and nobody stopped the response afterwards: it stayed open until
// the connection idled out.)
test('http3 client: a body destroyed while it is read stops its response, every time', LIMIT, async (t) => {
  let onClose = null
  const session = await start(t, (req, res) => {
    res.on('close', () => onClose?.())
    produce(res, 256 * MEGABYTE, { written: 0 })
  })
  for (let round = 0; round < 20; round++) {
    const closed = new Promise((resolve) => (onClose = () => resolve(true)))
    const res = await session.request({ path: '/' })
    res.body.on('data', () => {})
    await sleep(1 + Math.random() * 3)
    res.body.destroy()
    const told = await Promise.race([closed, sleep(5000, false)])
    assert.ok(told, `the server was told to stop its response (round ${round})`)
  }
})

test('http3 client: a response that is reset fails its body', LIMIT, async (t) => {
  const session = await start(t, (req, res) => {
    if (req.url === '/whole') return res.end('whole')
    res.write('the first half')
    setTimeout(() => res.destroy(), 200)
  })
  const res = await session.request({ path: '/broken' })
  assert.strictEqual(res.status, 200)
  await assert.rejects(res.body.text())
  assert.strictEqual(await (await session.request({ path: '/whole' })).body.text(), 'whole')
})

test('http3 client: close() fails the bodies that are not over', LIMIT, async (t) => {
  const session = await start(t, (req, res) => res.write('a start'))
  const res = await session.request({ path: '/' })
  const reading = res.body.text()
  reading.catch(() => {})
  await session.close()
  await assert.rejects(reading)
})

test('http3 client: a request body can be a stream', LIMIT, async (t) => {
  const session = await start(t, async (req, res) => {
    let count = 0
    let wrong = 0
    for await (const chunk of req) {
      wrong += misplaced(chunk, count)
      count += chunk.length
    }
    res.end(JSON.stringify({ count, wrong }))
  })
  const total = 24 * MEGABYTE + 77
  // An async generator
  async function* parts() {
    for (let sent = 0; sent < total; ) {
      const start = sent % PATTERN.length
      const part = PATTERN.subarray(start, Math.min(PATTERN.length, start + total - sent))
      sent += part.length
      yield part
    }
  }
  const generated = await session.request({ method: 'POST', path: '/', body: parts() })
  assert.deepStrictEqual(await generated.body.json(), { count: total, wrong: 0 })
  // A Readable, with strings and bytes that are no Buffer
  const readable = Readable.from(['abc', new Uint8Array([100, 101]), Buffer.from('fg')], { objectMode: true })
  const read = await session.request({ method: 'POST', path: '/', body: readable })
  assert.strictEqual((await read.body.json()).count, 7)
  // No chunk at all
  const none = await session.request({ method: 'POST', path: '/', body: Readable.from([]) })
  assert.strictEqual((await none.body.json()).count, 0)
  // And the bodies that are not streams, as before
  for (const body of ['abcdefg', Buffer.from('abcdefg'), new Uint8Array(7)]) {
    const whole = await session.request({ method: 'POST', path: '/', body })
    assert.strictEqual((await whole.body.json()).count, 7)
  }
})

test('http3 client: a request body nobody reads stays with its source', LIMIT, async (t) => {
  const arrived = deferred()
  const session = await start(t, (req, res) => arrived.resolve({ req, res }))
  const total = 2048 * PATTERN.length
  let yielded = 0
  async function* parts() {
    while (yielded < total) {
      yielded += PATTERN.length
      yield PATTERN
    }
  }
  const answer = session.request({ method: 'POST', path: '/', body: parts() })
  answer.catch(() => {})
  const { req, res } = await arrived.promise
  // The server does not read: the source is asked for no more
  const taken = await settled(() => yielded)
  assert.ok(taken > 0 && taken <= HELD_MAX, `${taken} bytes were taken from the source`)
  // It reads: the rest comes
  let count = 0
  for await (const chunk of req) count += chunk.length
  res.end('done')
  assert.strictEqual(count, total)
  assert.strictEqual(await (await answer).body.text(), 'done')
})

test('http3 client: a request body that fails, fails its request', LIMIT, async (t) => {
  const seen = deferred()
  const session = await start(t, (req, res) => {
    if (req.url === '/ok') return res.end('ok')
    req.on('error', () => {})
    req.on('close', () => seen.resolve(req.complete))
    req.resume()
  })
  async function* broken() {
    yield 'a start'
    await sleep(100)
    throw new Error('the source broke')
  }
  await assert.rejects(session.request({ method: 'POST', path: '/', body: broken() }), /the source broke/)
  // The server does not take the body for a whole one
  assert.strictEqual(await seen.promise, false)
  // A chunk that is neither a string nor bytes
  await assert.rejects(session.request({ method: 'POST', path: '/', body: Readable.from([{ not: 'bytes' }]) }), {
    name: 'TypeError',
  })
  assert.strictEqual(await (await session.request({ path: '/ok' })).body.text(), 'ok')
})

test('http3 client: a response can come before the end of the request body', LIMIT, async (t) => {
  const session = await start(t, (req, res) => {
    res.writeHead(403)
    res.end('no uploads here')
  })
  // A source without an end: the response is what stops it
  const stopped = deferred()
  let yielded = 0
  async function* endless() {
    try {
      for (;;) {
        yielded += PATTERN.length
        yield PATTERN
        await sleep(1)
      }
    } finally {
      stopped.resolve()
    }
  }
  const res = await session.request({ method: 'POST', path: '/', body: endless() })
  assert.strictEqual(res.status, 403)
  assert.strictEqual(await res.body.text(), 'no uploads here')
  await stopped.promise
  // And a body that is given whole, and is larger than what the server
  // lets a client send unread
  const whole = await session.request({ method: 'POST', path: '/', body: Buffer.alloc(32 * MEGABYTE) })
  assert.strictEqual(whole.status, 403)
  assert.strictEqual(await whole.body.text(), 'no uploads here')
})
