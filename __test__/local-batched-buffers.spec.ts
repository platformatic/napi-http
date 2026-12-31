import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { Agent, request } from 'node:http'
import { once } from 'node:events'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'

async function get(port, path, agent) {
  const req = request({ port, host: '127.0.0.1', path, agent })
  req.end()
  const [res] = await once(req, 'response')
  const chunks = []
  for await (const chunk of res) chunks.push(chunk)
  return Buffer.concat(chunks)
}

// The buffers a batch of responses is written into (BatchBuffer in
// local-batched.js) go to Rust once they hold enough: many large responses
// produced together do not make them grow to the size of all of them
test(
  'local batched: responses produced together do not grow the batch buffers to their sum',
  { skip: !local },
  async (t) => {
    const { createLocalBatchedServer } = require('../lib/local-batched.js')
    const count = 32
    const size = 64 * 1024
    const bodies = {
      string: 'x'.repeat(size),
      bytes: Buffer.alloc(size, 'y'),
    }
    let largest = 0
    const sample = () => {
      largest = Math.max(largest, server._heads.buffer.length, server._bodies.buffer.length)
    }
    const waiting = []
    const server = createLocalBatchedServer((req, res) => {
      waiting.push(res)
      if (waiting.length < count) return
      // Every response in one go: 2 MiB of bodies
      const kind = req.url.slice(1)
      for (const res of waiting.splice(0)) {
        if (kind === 'string') res.end(bodies.string)
        else if (kind === 'bytes') res.end(bodies.bytes)
        else {
          // The head, a chunk and the end one by one, like node:http does
          res.write(kind === 'written-string' ? bodies.string : bodies.bytes)
          res.end()
        }
        sample()
      }
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const port = server.address().port
    const agent = new Agent({ keepAlive: true, maxSockets: count })
    t.after(() => agent.destroy())

    for (const kind of ['string', 'bytes', 'written-string', 'written-bytes']) {
      for (let round = 0; round < 2; round++) {
        const responses = await Promise.all(Array.from({ length: count }, () => get(port, `/${kind}`, agent)))
        const expected = kind.endsWith('string') ? Buffer.from(bodies.string) : bodies.bytes
        for (const body of responses) assert.ok(body.equals(expected), `${kind}, round ${round}`)
        sample()
        assert.ok(
          largest <= 512 * 1024,
          `${kind}, round ${round}: a batch buffer of ${largest} bytes for ${count} responses of ${size}`,
        )
      }
    }
  },
)

// A large piece of a request body reaches JS as the memory it was read
// into: it is not copied into the batch its events come in. Small ones
// are, many to a buffer.
test('local batched: a large chunk of a request body comes in memory of its own', { skip: !local }, async (t) => {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const seen = []
  const server = createLocalBatchedServer((req, res) => {
    let size = 0
    req.on('data', (chunk) => {
      size += chunk.length
      seen.push({ length: chunk.length, own: chunk.byteOffset === 0 && chunk.buffer.byteLength === chunk.length })
      for (let i = 0; i < chunk.length; i += 997) assert.strictEqual(chunk[i], 97 + (req.url.length % 7))
    })
    req.on('end', () => res.end(String(size)))
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  const agent = new Agent({ keepAlive: true, maxSockets: 1 })
  t.after(() => agent.destroy())
  const post = async (path, size) => {
    const req = request({ port, host: '127.0.0.1', path, agent, method: 'POST' })
    req.end(Buffer.alloc(size, 97 + (path.length % 7)))
    const [res] = await once(req, 'response')
    let text = ''
    for await (const chunk of res) text += chunk
    return text
  }

  // On one connection, so that its reads grow to the size of the bodies
  for (let round = 0; round < 6; round++) {
    assert.strictEqual(await post('/large', 256 * 1024), String(256 * 1024))
    assert.strictEqual(await post('/small-one', 300), '300')
  }
  const large = seen.filter((chunk) => chunk.length >= 64 * 1024)
  assert.ok(large.length >= 6, `${large.length} large chunks`)
  for (const chunk of large) assert.ok(chunk.own, `a chunk of ${chunk.length} bytes shares its memory`)
  const small = seen.filter((chunk) => chunk.length <= 300)
  assert.ok(small.length >= 6)
  for (const chunk of small) assert.ok(!chunk.own, `a chunk of ${chunk.length} bytes has memory of its own`)
})

// A response whose chunks and end come in one go is sent with its length,
// however large it is: handing a batch over early does not part them
test('local batched: a response written and ended in one go has a content-length', { skip: !local }, async (t) => {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const server = createLocalBatchedServer((req, res) => {
    const [, kind, size] = req.url.split('/')
    const body = 'a'.repeat(Number(size))
    if (kind === 'end') return res.end(body)
    res.write(kind === 'bytes' ? Buffer.from(body) : body)
    if (kind === 'two') res.write(body)
    res.end()
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const url = `http://127.0.0.1:${server.address().port}`
  for (const size of [100, 60_000, 70_000, 200_000, 2_000_000]) {
    for (const kind of ['end', 'string', 'bytes', 'two']) {
      const response = await fetch(`${url}/${kind}/${size}`)
      const expected = kind === 'two' ? size * 2 : size
      assert.strictEqual(response.headers.get('content-length'), String(expected), `${kind} ${size}`)
      assert.strictEqual((await response.arrayBuffer()).byteLength, expected, `${kind} ${size}`)
    }
  }
})

// A response written in pieces and ended before anything else is written
// is, like one ended at once, a single event next to its head: nothing of
// it goes on the stream of body events, which Rust would have to match
// with the head again
test('local batched: pieces written one after the other stay next to the head', { skip: !local }, async (t) => {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const shapes = {
    strings: ['one ', 'twö ', 'thr€€ ', '😀'],
    bytes: [Buffer.from('one '), Buffer.from([0, 1, 2, 255]), Buffer.from('three')],
    mixed: ['a'.repeat(3000), Buffer.alloc(5000, 'b'), 'ç'.repeat(2000), Buffer.alloc(1, 'd')],
  }
  const onBodies = {}
  const server = createLocalBatchedServer((req, res) => {
    const [, shape, ending] = req.url.split('/')
    const pieces = shapes[shape]
    const last = ending === 'data' ? pieces.length - 1 : pieces.length
    for (let i = 0; i < last; i++) res.write(pieces[i])
    if (ending === 'data') res.end(pieces[last])
    else res.end()
    onBodies[req.url] = server._bodies.offset
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const url = `http://127.0.0.1:${server.address().port}`
  for (const [shape, pieces] of Object.entries(shapes)) {
    const expected = Buffer.concat(pieces.map((piece) => Buffer.from(piece)))
    for (const ending of ['data', 'empty']) {
      const path = `/${shape}/${ending}`
      const response = await fetch(url + path)
      assert.strictEqual(response.headers.get('content-length'), String(expected.length), path)
      assert.ok(Buffer.from(await response.arrayBuffer()).equals(expected), path)
      assert.strictEqual(onBodies[path], 0, `bytes of ${path} on the stream of body events`)
    }
  }
})

// Up to what a whole response takes (WHOLE_BODY_MAX): past it the pieces
// go on the stream of body events, and the response is still sent with
// its length
test(
  'local batched: pieces that add up to a large body arrive whole, with their length',
  { skip: !local },
  async (t) => {
    const { createLocalBatchedServer } = require('../lib/local-batched.js')
    const piece = (i) => Buffer.alloc(20 * 1024, 97 + i)
    const server = createLocalBatchedServer((req, res) => {
      const count = Number(req.url.slice(1))
      for (let i = 0; i < count; i++) res.write(i % 2 === 0 ? piece(i) : piece(i).toString())
      res.end()
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const url = `http://127.0.0.1:${server.address().port}`
    for (const count of [3, 4, 5, 9]) {
      const expected = Buffer.concat(Array.from({ length: count }, (_, i) => piece(i)))
      const response = await fetch(`${url}/${count}`)
      assert.strictEqual(response.headers.get('content-length'), String(expected.length), `${count} pieces`)
      assert.ok(Buffer.from(await response.arrayBuffer()).equals(expected), `${count} pieces`)
    }
  },
)

// A large Buffer of a response body goes to Rust as it is, by reference:
// it is not copied into the batch its events go in, nor copied out of it
// there. Small ones are, many to a buffer.
const pattern = (size, seed) => {
  const bytes = Buffer.allocUnsafe(size)
  for (let i = 0; i < size; i++) bytes[i] = (i * 31 + seed) & 0xff
  return bytes
}

test('local batched: a large Buffer of a response body is not copied into the batch', { skip: !local }, async (t) => {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const big = pattern(700 * 1024, 1)
  const other = pattern(300 * 1024, 2)
  const shapes = {
    end: { pieces: [big], length: true },
    write: { pieces: [big, null], length: true },
    two: { pieces: [big, other, null], length: true },
    mixed: { pieces: ['head-', big, '-mid-', other, Buffer.from('-tail')], length: true },
    'small-first': { pieces: [Buffer.alloc(100, 'a'), big, null], length: true },
    ticks: { pieces: [big, other, 'x', big], ticks: true },
  }
  let largest = 0
  const sample = () => {
    largest = Math.max(largest, server._heads.buffer.length, server._bodies.buffer.length)
  }
  const server = createLocalBatchedServer(async (req, res) => {
    const { pieces, ticks } = shapes[req.url.slice(1)]
    for (let i = 0; i < pieces.length; i++) {
      const last = i === pieces.length - 1
      if (last && pieces[i] === null) res.end()
      else if (last) res.end(pieces[i])
      else res.write(pieces[i])
      sample()
      if (ticks) await new Promise((resolve) => setImmediate(resolve))
    }
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  sample()
  const initial = largest
  const url = `http://127.0.0.1:${server.address().port}`
  for (let round = 0; round < 2; round++) {
    for (const [shape, { pieces, length }] of Object.entries(shapes)) {
      const expected = Buffer.concat(pieces.filter((piece) => piece !== null).map((piece) => Buffer.from(piece)))
      const response = await fetch(`${url}/${shape}`)
      if (length) assert.strictEqual(response.headers.get('content-length'), String(expected.length), shape)
      assert.ok(Buffer.from(await response.arrayBuffer()).equals(expected), shape)
      sample()
      assert.strictEqual(largest, initial, `${shape}: the batch buffers grew to ${largest} bytes`)
    }
  }
})

// Responses of one batch, each with large Buffers of its own, written in
// another order than their requests came, next to small responses
test('local batched: large Buffers of many responses in one batch reach their own', { skip: !local }, async (t) => {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const count = 24
  const size = 200 * 1024
  const waiting = []
  const server = createLocalBatchedServer((req, res) => {
    waiting.push([Number(req.url.slice(1)), res])
    if (waiting.length < count) return
    for (const [n, res] of waiting.splice(0).reverse()) {
      if (n % 3 === 0) res.end(`small ${n}`)
      else if (n % 3 === 1) res.end(pattern(size, n))
      else {
        res.write(pattern(size, n))
        res.write(`-${n}-`)
        res.end(pattern(size / 2, n + 1))
      }
    }
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  const agent = new Agent({ keepAlive: true, maxSockets: count })
  t.after(() => agent.destroy())
  for (let round = 0; round < 3; round++) {
    const bodies = await Promise.all(Array.from({ length: count }, (_, n) => get(port, `/${n}`, agent)))
    bodies.forEach((body, n) => {
      const expected =
        n % 3 === 0
          ? Buffer.from(`small ${n}`)
          : n % 3 === 1
            ? pattern(size, n)
            : Buffer.concat([pattern(size, n), Buffer.from(`-${n}-`), pattern(size / 2, n + 1)])
      assert.ok(body.equals(expected), `response ${n}, round ${round}`)
    })
  }
})

// A client that leaves in the middle of a large response: what was not
// sent is dropped, and the server serves the next one
test('local batched: a client that leaves does not get in the way of large responses', { skip: !local }, async (t) => {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const { connect } = require('node:net')
  const big = pattern(8 * 1024 * 1024, 5)
  const server = createLocalBatchedServer((req, res) => res.end(big))
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  for (let i = 0; i < 5; i++) {
    const socket = connect(port, '127.0.0.1')
    socket.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n')
    await once(socket, 'data')
    socket.destroy()
    await once(socket, 'close')
  }
  assert.ok((await get(port, '/')).equals(big))
})
