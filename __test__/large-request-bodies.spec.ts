import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { Agent, request } from 'node:http'
import { connect as connectHttp2 } from 'node:http2'
import { connect } from 'node:net'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const { createServer } = require('../lib/batched.js')
const compat = require('../compat/index.js')

// The thread transport hands a large chunk of a request body to JS as the
// memory it was read into, like the local one: the batch of body events
// that is copied to JS holds none of its bytes.

// A chunk of this size or more comes apart from the batch (APART_MIN in
// src/lib.rs)
const APART_MIN = 8 * 1024

const pattern = (size, seed) => {
  const bytes = Buffer.allocUnsafe(size)
  for (let i = 0; i < size; i++) bytes[i] = (i * 31 + seed) & 0xff
  return bytes
}

async function post(port, body, agent: Agent | false = false) {
  const req = request({ port, host: '127.0.0.1', method: 'POST', path: '/', agent })
  req.end(body)
  const [res] = await once(req, 'response')
  const chunks = []
  for await (const chunk of res) chunks.push(chunk)
  return Buffer.concat(chunks).toString()
}

// What the batches of body events that reach JS weigh: to be called before
// listen(), which hands the callback to Rust
function watchBatches(server) {
  const seen = { bytes: 0, largest: 0 }
  const onBodiesRead = server._onBodiesRead
  assert.strictEqual(typeof onBodiesRead, 'function')
  server._onBodiesRead = (shard, bytesRead, ...rest) => {
    seen.bytes += bytesRead
    seen.largest = Math.max(seen.largest, bytesRead)
    return onBodiesRead(shard, bytesRead, ...rest)
  }
  return seen
}

// Answers with what it received: the chunks are kept until 'end'
function collect(onChunks?: (chunks: Buffer[]) => void) {
  return (req, res) => {
    const chunks = []
    req.on('data', (chunk) => chunks.push(chunk))
    req.on('end', () => {
      onChunks?.(chunks)
      const body = Buffer.concat(chunks)
      let sum = 0
      for (let i = 0; i < body.length; i++) sum = (sum * 33 + body[i]) >>> 0
      res.end(`${body.length} ${sum}`)
    })
  }
}

function summary(body) {
  let sum = 0
  for (let i = 0; i < body.length; i++) sum = (sum * 33 + body[i]) >>> 0
  return `${body.length} ${sum}`
}

test('a large request body is not copied into the batch', async (t) => {
  const sizes = []
  const server = createServer(collect((chunks) => sizes.push(chunks.map((chunk) => chunk.length))))
  const seen = watchBatches(server)
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  for (let round = 0; round < 3; round++) {
    const body = pattern(2 * 1024 * 1024 + round * 1000, round)
    const before = seen.bytes
    assert.strictEqual(await post(port, body), summary(body), `round ${round}`)
    // Chunks under APART_MIN are copied: the first and the last of a body
    // may be, and their events are a few bytes each
    const copied = seen.bytes - before
    assert.ok(copied < 64 * 1024, `round ${round}: ${copied} bytes of body events for ${body.length} of body`)
  }
  assert.ok(
    sizes.every((chunks) => chunks.some((size) => size >= APART_MIN)),
    'the bodies arrived in large chunks',
  )
})

test('a large request body is read in pieces larger than the limit of a request head', async (t) => {
  // maxHeaderSize (16 KiB by default) bounds the head, not what is read of
  // a body at a time
  const sizes = []
  const server = createServer(collect((chunks) => sizes.push(...chunks.map((chunk) => chunk.length))))
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  for (let round = 0; round < 3; round++) {
    const body = pattern(4 * 1024 * 1024, round)
    assert.strictEqual(await post(port, body), summary(body), `round ${round}`)
  }
  const largest = Math.max(...sizes)
  assert.ok(largest > 16 * 1024, `the largest of ${sizes.length} chunks has ${largest} bytes`)
})

test('a large chunk of a request body owns its memory', async (t) => {
  // Kept by the application, it keeps nothing else alive
  const kept = []
  const server = createServer(collect((chunks) => kept.push(...chunks)))
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  const bodies = [pattern(300 * 1024, 1), pattern(64 * 1024, 2), pattern(20 * 1024, 3), pattern(1024 * 1024, 4)]
  for (const body of bodies) assert.strictEqual(await post(port, body), summary(body))
  const large = kept.filter((chunk) => chunk.length >= APART_MIN)
  assert.ok(large.length >= bodies.length)
  for (const chunk of large) {
    assert.strictEqual(chunk.byteOffset, 0)
    assert.strictEqual(chunk.buffer.byteLength, chunk.length)
  }
  // And it stays what it was when later bodies arrive
  assert.strictEqual(summary(Buffer.concat(kept)), summary(Buffer.concat(bodies)))
})

test('small and large pieces of a request body arrive in the order they were sent', async (t) => {
  const server = createServer(collect())
  const seen = watchBatches(server)
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  const pieces = [100, 40_000, 10, 70_000, 5, 9000, 8191, 8192, 1, 200_000, 3].map((size, i) => pattern(size, i))
  const body = Buffer.concat(pieces)
  for (const pause of [0, 5]) {
    const socket = connect(port, '127.0.0.1')
    await once(socket, 'connect')
    socket.write(`POST / HTTP/1.1\r\nHost: x\r\nContent-Length: ${body.length}\r\nConnection: close\r\n\r\n`)
    for (const piece of pieces) {
      socket.write(piece)
      if (pause > 0) await sleep(pause)
    }
    let response = ''
    for await (const chunk of socket) response += chunk
    assert.ok(response.endsWith(`\r\n\r\n${summary(body)}`), response)
  }
  assert.ok(seen.bytes < body.length, `${seen.bytes} bytes of body events`)
})

test('large chunks of concurrent request bodies reach their own request', async (t) => {
  const server = createServer(collect())
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  const count = 24
  const agent = new Agent({ keepAlive: true, maxSockets: count })
  t.after(() => agent.destroy())
  for (let round = 0; round < 3; round++) {
    const bodies = Array.from({ length: count }, (_, n) =>
      pattern(n % 4 === 0 ? 100 + n : 150 * 1024 + n * 7919, round * 50 + n),
    )
    const answers = await Promise.all(bodies.map((body) => post(port, body, agent)))
    assert.deepStrictEqual(answers, bodies.map(summary), `round ${round}`)
  }
})

test('a large request body over HTTP/2 is not copied into the batch', async (t) => {
  const server = createServer(collect())
  const seen = watchBatches(server)
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const session = connectHttp2(`http://127.0.0.1:${server.address().port}`)
  t.after(() => session.close())
  const body = pattern(1024 * 1024, 9)
  for (let round = 0; round < 2; round++) {
    const before = seen.bytes
    const stream = session.request({ ':method': 'POST', ':path': '/' })
    stream.end(body)
    let text = ''
    for await (const chunk of stream) text += chunk
    assert.strictEqual(text, summary(body))
    const copied = seen.bytes - before
    assert.ok(copied < body.length / 4, `${copied} bytes of body events for ${body.length} of body`)
  }
})

test('a large request body reaches a node:http application on the thread transport', async (t) => {
  // As the chunks the transport hands over, not as copies of them
  const handed = new Set()
  let large = 0
  let copies = 0
  const server = compat.createThreadServer((req, res) => {
    const chunks = []
    req.on('data', (chunk) => {
      chunks.push(chunk)
      if (chunk.length < APART_MIN) return
      large++
      if (!handed.has(chunk)) copies++
    })
    req.on('end', () => res.end(summary(Buffer.concat(chunks))))
  })
  const handleRequestData = server._handleRequestData
  assert.strictEqual(typeof handleRequestData, 'function')
  server._handleRequestData = function (id, body) {
    handed.add(body)
    return handleRequestData.call(this, id, body)
  }
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  t.after(() => new Promise((resolve) => server.close(resolve)))
  const port = server.address().port
  const agent = new Agent({ keepAlive: true, maxSockets: 8 })
  t.after(() => agent.destroy())
  for (let round = 0; round < 3; round++) {
    const bodies = Array.from({ length: 8 }, (_, n) => pattern(400 * 1024 + n * 4099, round * 10 + n))
    const answers = await Promise.all(bodies.map((body) => post(port, body, agent)))
    assert.deepStrictEqual(answers, bodies.map(summary), `round ${round}`)
  }
  assert.ok(large >= 24, `${large} large chunks`)
  assert.strictEqual(copies, 0, `${copies} of ${large} large chunks were copied`)
})

test('a request body that is not read does not stop the next ones', async (t) => {
  // Chunks that came apart for a request nobody listens to
  const server = createServer((req, res) => {
    if (req.url === '/ignore') return res.end('ignored')
    collect()(req, res)
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  const agent = new Agent({ keepAlive: true, maxSockets: 1 })
  t.after(() => agent.destroy())
  const body = pattern(500 * 1024, 5)
  for (let round = 0; round < 3; round++) {
    const req = request({ port, host: '127.0.0.1', method: 'POST', path: '/ignore', agent })
    req.end(body)
    const [res] = await once(req, 'response')
    let text = ''
    for await (const chunk of res) text += chunk
    assert.strictEqual(text, 'ignored')
    assert.strictEqual(await post(port, body, agent), summary(body))
  }
})
