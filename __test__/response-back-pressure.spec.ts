import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { request } from 'node:http'
import { connect as http2Connect } from 'node:http2'
import { once } from 'node:events'
import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')

// Back-pressure on response bodies: write() returns false once more than
// writableHighWaterMark is waiting to be sent, and 'drain' says when it
// went out. A handler that listens to them holds a bounded amount of a
// large response in memory, however slowly the client reads it.
const transports = {
  thread: { create: (handler, options) => require('../lib/batched.js').createServer(handler, options), skip: false },
  local: {
    create: (handler, options) => require('../lib/local-batched.js').createLocalBatchedServer(handler, options),
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

const CHUNK = 64 * 1024

// Chunk `index` of a body: every byte says which chunk it is in
const chunkOf = (index, size = CHUNK) => Buffer.alloc(size, index & 0xff)

// Writes `count` chunks, stopping when write() says so and going on at
// 'drain'
function produce(res, count, size, state) {
  const more = () => {
    while (state.chunks < count) {
      const kept = res.write(chunkOf(state.chunks++, size))
      if (!kept) {
        state.stops++
        res.once('drain', () => {
          state.drains++
          more()
        })
        return
      }
    }
    res.end()
  }
  more()
}

// Checks the body bytes a client received from `offset` on
function check(data, offset, size = CHUNK) {
  for (const at of [0, data.length >> 1, data.length - 1]) {
    assert.strictEqual(data[at], Math.floor((offset + at) / size) & 0xff, `byte ${offset + at}`)
  }
}

// The size of a response's chunked body as it arrives: the bytes of the
// chunks, without their framing
function dechunker(onData) {
  let left = 0
  let pending = Buffer.alloc(0)
  let head = true
  return (data) => {
    pending = pending.length === 0 ? data : Buffer.concat([pending, data])
    if (head) {
      const end = pending.indexOf('\r\n\r\n')
      if (end === -1) return
      pending = pending.subarray(end + 4)
      head = false
    }
    for (;;) {
      if (left > 0) {
        if (pending.length === 0) return
        const part = pending.subarray(0, left)
        onData(part)
        left -= part.length
        pending = pending.subarray(part.length)
        if (left > 0) return
        // The CRLF after the chunk
        left = -2
      }
      if (left < 0) {
        const skip = Math.min(-left, pending.length)
        pending = pending.subarray(skip)
        left += skip
        if (left < 0) return
      }
      const line = pending.indexOf('\r\n')
      if (line === -1) return
      left = parseInt(pending.subarray(0, line).toString('latin1'), 16)
      pending = pending.subarray(line + 2)
      if (left === 0) return
    }
  }
}

async function settled(read, quiet = 300) {
  let last = -1
  for (;;) {
    const now = read()
    if (now === last) return now
    last = now
    await sleep(quiet)
  }
}

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  async function listen(t, handler, options) {
    const server = create(handler, options)
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return server
  }

  async function h2(t, port) {
    const session = http2Connect(`https://localhost:${port}`, { ca, host: '127.0.0.1' })
    t.after(() => session.destroy())
    await once(session, 'connect')
    return session
  }

  async function get(port) {
    const req = request({ port, host: '127.0.0.1', agent: false })
    req.end()
    const [res] = await once(req, 'response')
    let length = 0
    for await (const chunk of res) {
      check(chunk, length)
      length += chunk.length
    }
    return length
  }

  for (const size of [1024, CHUNK]) {
    test(`write() says when to stop and 'drain' when to go on, in chunks of ${size} bytes`, async (t) => {
      const state = { chunks: 0, stops: 0, drains: 0 }
      const count = (4 * 1024 * 1024) / size
      const server = await listen(t, (req, res) => produce(res, count, size, state))
      const req = request({ port: server.address().port, host: '127.0.0.1', agent: false })
      req.end()
      const [res] = await once(req, 'response')
      let length = 0
      for await (const chunk of res) {
        check(chunk, length, size)
        length += chunk.length
      }
      assert.strictEqual(length, count * size)
      assert.ok(state.stops > 0, 'write() never returned false')
      assert.strictEqual(state.drains, state.stops, "every stop was followed by a 'drain'")
    })
  }

  test('write() returns true for a small response, and no drain comes', async (t) => {
    let kept
    let drains = 0
    const server = await listen(t, (req, res) => {
      res.on('drain', () => drains++)
      kept = [res.write(Buffer.alloc(1024, 1)), res.write('x'.repeat(1024))]
      setTimeout(() => res.end(), 50)
    })
    const req = request({ port: server.address().port, host: '127.0.0.1', agent: false })
    req.end()
    const [res] = await once(req, 'response')
    let length = 0
    for await (const chunk of res) length += chunk.length
    assert.strictEqual(length, 2048)
    assert.deepStrictEqual(kept, [true, true])
    assert.strictEqual(drains, 0)
  })

  test('a client that does not read stops the response, and gets all of it when it reads', async (t) => {
    const state = { chunks: 0, stops: 0, drains: 0 }
    const count = 768 // 48 MiB
    const server = await listen(t, (req, res) => produce(res, count, CHUNK, state))

    const socket = connect(server.address().port, '127.0.0.1')
    t.after(() => socket.destroy())
    socket.pause()
    await once(socket, 'connect')
    socket.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n')

    // The handler stops well before the end: what it wrote is in the
    // buffers of the two sockets and of the server, and no more
    const stalled = await settled(() => state.chunks)
    assert.ok(stalled < count / 2, `the handler wrote ${stalled} of ${count} chunks to a client that reads nothing`)
    assert.strictEqual(state.stops, state.drains + 1, "the handler waits for a 'drain'")

    let length = 0
    const done = new Promise((resolve, reject) => {
      const onData = dechunker((data) => {
        check(data, length)
        length += data.length
        if (length === count * CHUNK) resolve()
      })
      socket.on('data', (data) => {
        try {
          onData(data)
        } catch (err) {
          reject(err)
        }
      })
      socket.on('error', reject)
      socket.on('close', () => reject(new Error(`closed after ${length} bytes`)))
    })
    socket.resume()
    await done
    assert.strictEqual(state.chunks, count)
    // Before the server closes: it waits for its connections
    socket.removeAllListeners('close')
    socket.destroy()
  })

  test("a response that ends while it waits for 'drain' gets none, and is forgotten", async (t) => {
    let drains = 0
    let stopped = false
    const server = await listen(t, (req, res) => {
      res.on('drain', () => drains++)
      let index = 0
      while (res.write(chunkOf(index++)) && index < 4096) {}
      stopped = true
      res.end(chunkOf(index++))
      server.sent = index
    })
    const length = await get(server.address().port)
    assert.ok(stopped)
    assert.strictEqual(length, server.sent * CHUNK)
    await sleep(50)
    assert.strictEqual(drains, 0)
    assert.strictEqual(server._drains.size, 0)
  })

  test("a client that leaves while a response waits for 'drain' leaves nothing behind", async (t) => {
    const state = { chunks: 0, stops: 0, drains: 0 }
    let closed
    const gone = new Promise((resolve) => (closed = resolve))
    const server = await listen(t, (req, res) => {
      res.on('close', closed)
      produce(res, 4096, CHUNK, state)
    })
    const socket = connect(server.address().port, '127.0.0.1')
    socket.pause()
    await once(socket, 'connect')
    socket.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n')
    await settled(() => state.chunks)
    assert.strictEqual(server._drains.size, 1)
    socket.destroy()
    await gone
    assert.strictEqual(server._drains.size, 0)
    assert.strictEqual(state.drains + 1, state.stops)
  })

  test("over HTTP/2, write() says when to stop and 'drain' when to go on", async (t) => {
    const state = { chunks: 0, stops: 0, drains: 0 }
    const count = 64
    const server = await listen(t, (req, res) => produce(res, count, CHUNK, state), { key, cert, http2: true })
    const session = await h2(t, server.address().port)
    const start = performance.now()
    const stream = session.request({ ':path': '/' })
    let length = 0
    for await (const chunk of stream) {
      check(chunk, length)
      length += chunk.length
    }
    const took = performance.now() - start
    assert.strictEqual(length, count * CHUNK)
    assert.ok(state.stops > 0, 'write() never returned false')
    assert.strictEqual(state.drains, state.stops)
    // A chunk is a byte more than a stream's window: its last byte leaves
    // on its own, and without TCP_NODELAY it waits for the client's
    // delayed ACK, 40 ms or more for each of the 64 chunks
    assert.ok(took < 1500, `4 MiB took ${Math.round(took)} ms`)
  })

  test('over HTTP/2, a stream that is not read stops its response, and the others go on', async (t) => {
    const state = { chunks: 0, stops: 0, drains: 0 }
    const count = 512 // 32 MiB
    const server = await listen(
      t,
      (req, res) => {
        if (req.url === '/small') return res.end('small')
        produce(res, count, CHUNK, state)
      },
      { key, cert, http2: true },
    )
    const session = await h2(t, server.address().port)
    const stream = session.request({ ':path': '/' })
    await once(stream, 'response')

    // Nothing reads the stream: its window fills, and the handler stops
    const stalled = await settled(() => state.chunks)
    assert.ok(stalled < count / 2, `the handler wrote ${stalled} of ${count} chunks to a stream nobody reads`)
    assert.strictEqual(state.stops, state.drains + 1, "the handler waits for a 'drain'")

    // The session is not held up by it
    const other = session.request({ ':path': '/small' })
    let small = ''
    for await (const chunk of other) small += chunk
    assert.strictEqual(small, 'small')

    let length = 0
    for await (const chunk of stream) {
      check(chunk, length)
      length += chunk.length
    }
    assert.strictEqual(length, count * CHUNK)
    assert.strictEqual(state.chunks, count)
  })
}

baseTest("over HTTP/3, write() says when to stop and 'drain' when to go on", async (t) => {
  const { connect: http3Connect } = require('../http3.js')
  const state = { chunks: 0, stops: 0, drains: 0 }
  const count = 64
  const server = transports.thread.create((req, res) => produce(res, count, CHUNK, state), { key, cert, http3: true })
  await server.listen(0, '127.0.0.1')
  const session = await http3Connect({ host: '127.0.0.1', port: server.address().port, servername: 'localhost', ca })
  t.after(async () => {
    await session.close()
    await server.close()
  })
  const body = await (await session.request({ path: '/' })).body.bytes()
  assert.strictEqual(body.length, count * CHUNK)
  check(body, 0)
  assert.ok(state.stops > 0, 'write() never returned false')
  assert.strictEqual(state.drains, state.stops)
})
