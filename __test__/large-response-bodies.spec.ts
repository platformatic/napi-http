import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { Agent, request } from 'node:http'
import { once } from 'node:events'
import { spawn } from 'node:child_process'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const { createServer } = require('../batched.js')

// The thread transport takes a large Buffer of a response body by
// reference, like the local one (see local-batched-buffers.spec.ts): the
// batch of body events that goes to Rust holds none of its bytes.

const pattern = (size, seed) => {
  const bytes = Buffer.allocUnsafe(size)
  for (let i = 0; i < size; i++) bytes[i] = (i * 31 + seed) & 0xff
  return bytes
}

async function get(port, path, agent) {
  const req = request({ port, host: '127.0.0.1', path, agent })
  req.end()
  const [res] = await once(req, 'response')
  const chunks = []
  for await (const chunk of res) chunks.push(chunk)
  return { headers: res.headers, body: Buffer.concat(chunks) }
}

// The most bytes of body events one call handed to Rust
function watchBatches(server) {
  const seen = { largest: 0 }
  const native = server._native
  const watch = (name, at) => {
    const method = native[name]
    if (typeof method !== 'function') return
    native[name] = function (...args) {
      seen.largest = Math.max(seen.largest, args[at].length)
      return method.apply(this, args)
    }
  }
  watch('writeResponses', 1)
  watch('writeResponsesApart', 1)
  watch('exchangeCb', 2)
  watch('exchangeCbApart', 2)
  return seen
}

test('a large Buffer of a response body is not copied into the batch', async (t) => {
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
  const server = createServer(async (req, res) => {
    const { pieces, ticks } = shapes[req.url.slice(1)]
    for (let i = 0; i < pieces.length; i++) {
      const last = i === pieces.length - 1
      if (last && pieces[i] === null) res.end()
      else if (last) res.end(pieces[i])
      else res.write(pieces[i])
      if (ticks) await new Promise((resolve) => setImmediate(resolve))
    }
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const seen = watchBatches(server)
  const port = server.address().port
  for (let round = 0; round < 2; round++) {
    for (const [shape, { pieces, length }] of Object.entries(shapes)) {
      const expected = Buffer.concat(pieces.filter((piece) => piece !== null).map((piece) => Buffer.from(piece)))
      const { headers, body } = await get(port, `/${shape}`, false)
      if (length) assert.strictEqual(headers['content-length'], String(expected.length), shape)
      assert.ok(body.equals(expected), shape)
      assert.ok(seen.largest < 4096, `${shape}: a batch of ${seen.largest} bytes of body events`)
    }
  }
})

test('large Buffers of many responses in one batch reach their own', async (t) => {
  const count = 24
  const size = 200 * 1024
  const waiting = []
  const server = createServer((req, res) => {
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
    const responses = await Promise.all(Array.from({ length: count }, (_, n) => get(port, `/${n}`, agent)))
    responses.forEach(({ body }, n) => {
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

test('a client that leaves does not get in the way of large responses', async (t) => {
  const { connect } = require('node:net')
  const big = pattern(8 * 1024 * 1024, 5)
  const server = createServer((req, res) => res.end(big))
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
  assert.ok((await get(port, '/', false)).body.equals(big))
})

// The references to the Buffers are given back on the thread they came
// from, also when that is a worker thread and the addon was loaded on the
// main thread first
const fixture = join(dirname(fileURLToPath(import.meta.url)), 'fixtures', 'worker-large-bodies.cjs')
for (const transport of ['thread', ...(process.platform === 'win32' ? [] : ['local'])]) {
  test(`${transport}: a server in a worker thread sends large Buffers`, async () => {
    const child = spawn(process.execPath, [fixture, transport], { stdio: ['ignore', 'pipe', 'pipe'] })
    let stdout = ''
    let stderr = ''
    child.stdout.on('data', (chunk) => (stdout += chunk))
    child.stderr.on('data', (chunk) => (stderr += chunk))
    const [code, signal] = await once(child, 'close')
    assert.strictEqual(stderr, '')
    assert.strictEqual(stdout, 'done\n')
    assert.strictEqual(signal, null)
    assert.strictEqual(code, 0)
  })
}
