import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { Agent, request } from 'node:http'
import { once } from 'node:events'
import { spawn } from 'node:child_process'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const { createServer } = require('../lib/batched.js')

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

// From 8 KiB on the thread transport: once the Buffers that were sent are
// taken back without a wake for each (see below), a reference costs less
// than the copy from there
test('a Buffer of 8 KiB of a response body is not copied into the batch', async (t) => {
  const sizes = [8 * 1024, 12 * 1024, 8 * 1024 - 1]
  const server = createServer((req, res) => res.end(pattern(Number(req.url.slice(1)), 3)))
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port
  for (const size of sizes) {
    const seen = watchBatches(server)
    const { headers, body } = await get(port, `/${size}`, false)
    assert.strictEqual(headers['content-length'], String(size))
    assert.ok(body.equals(pattern(size, 3)), `${size} bytes`)
    if (size >= 8 * 1024) assert.ok(seen.largest < 1024, `${size}: a batch of ${seen.largest} bytes of body events`)
    else assert.ok(seen.largest >= size, `${size}: copied, in a batch of ${seen.largest} bytes`)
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

// Responses that are copied into the batch (strings, small Buffers) do not
// wait for the handlers that follow once the batch holds about 64 KiB: a
// batch as large as all of them needs a buffer of its own every time,
// where smaller ones pass through one that is reused and in the CPU's
// cache.
test('many copied responses of one turn go to Rust in batches of a bounded size', async (t) => {
  const count = 12
  const text = (n) => String.fromCharCode(97 + n).repeat(16 * 1024)
  const held = []
  const server = createServer((req, res) => {
    held.push([Number(req.url.slice(1)), res])
    if (held.length < count) return
    // All of them in one turn
    for (const [n, response] of held.splice(0)) {
      if (n % 3 === 0) response.end(text(n))
      else if (n % 3 === 1) response.end(Buffer.from(text(n)).subarray(0, 6000))
      else {
        response.write(text(n))
        response.end('!')
      }
    }
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const seen = watchBatches(server)
  const port = server.address().port
  for (let round = 0; round < 3; round++) {
    const bodies = await Promise.all(Array.from({ length: count }, (_, n) => get(port, `/${n}`, false)))
    for (let n = 0; n < count; n++) {
      const expected = n % 3 === 0 ? text(n) : n % 3 === 1 ? text(n).slice(0, 6000) : text(n) + '!'
      assert.strictEqual(bodies[n].body.toString(), expected, `response ${n}, round ${round}`)
    }
  }
  // 8 strings of 16 KiB and 4 Buffers of 6,000 bytes a round
  assert.ok(seen.largest < 100 * 1024, `a batch of ${seen.largest} bytes of body events`)
})

// A Buffer that was sent is released on the JS thread. Rust does not wake
// that thread for every one of them: under load that is a turn of the event
// loop per response, and the requests that wait are no longer handled
// together. The server takes them back when it is on the JS thread anyway,
// and asks for a turn only when it has been idle.
test('the JS thread is not woken for every large Buffer that was sent', async () => {
  const { createHook } = require('node:async_hooks')
  const requests = 200
  // The callbacks Rust called on the JS thread while `requests` requests,
  // one after the other on one connection, were answered with `body`
  const calls = async (body) => {
    const fromRust = new Set()
    let count = 0
    const hook = createHook({
      init(id, type) {
        if (type.includes('threadsafe')) fromRust.add(id)
      },
      before(id) {
        if (fromRust.has(id)) count++
      },
    }).enable()
    const server = createServer((req, res) => res.end(body))
    await server.listen(0, '127.0.0.1')
    const agent = new Agent({ keepAlive: true, maxSockets: 1 })
    const start = performance.now()
    try {
      for (let i = 0; i < requests; i++) {
        assert.strictEqual((await get(server.address().port, '/', agent)).body.length, body.length)
      }
    } finally {
      hook.disable()
      agent.destroy()
      await server.close()
    }
    return { count, ms: performance.now() - start }
  }
  const small = await calls(pattern(1024, 7))
  const large = await calls(pattern(64 * 1024, 8))
  // The head of every request comes through one
  assert.ok(small.count >= requests, `${small.count} calls for ${requests} small responses`)
  // A server that waits for its next request for 5 ms is asked to come for
  // the Buffers, so a slow machine is allowed one call for each 5 ms
  const idle = Math.ceil(large.ms / 5)
  assert.ok(
    large.count <= small.count + idle + requests / 10,
    `${large.count} calls for large responses in ${Math.round(large.ms)} ms, ${small.count} for small ones`,
  )
})

test('a large Buffer that was sent is released when the server is idle', async () => {
  const source = `
    const { createServer } = require('./lib/batched.js')
    const { get } = require('node:http')
    let sent
    const server = createServer((req, res) => {
      const body = Buffer.alloc(1024 * 1024, 'x')
      sent = new WeakRef(body)
      res.end(body)
    })
    server.listen(0, '127.0.0.1').then(() => {
      get({ port: server.address().port, host: '127.0.0.1', agent: false }, (res) => {
        let size = 0
        res.on('data', (chunk) => (size += chunk.length))
        res.on('end', async () => {
          for (let i = 0; i < 100 && sent.deref() !== undefined; i++) {
            await new Promise((resolve) => setTimeout(resolve, 20))
            gc()
          }
          console.log(size, sent.deref() === undefined ? 'released' : 'held')
          await server.close()
        })
      })
    })
  `
  const child = spawn(process.execPath, ['--expose-gc', '-e', source], {
    cwd: join(dirname(fileURLToPath(import.meta.url)), '..'),
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let stdout = ''
  let stderr = ''
  child.stdout.on('data', (chunk) => (stdout += chunk))
  child.stderr.on('data', (chunk) => (stderr += chunk))
  const timer = setTimeout(() => child.kill('SIGKILL'), 20_000)
  const [code, signal] = await once(child, 'close')
  clearTimeout(timer)
  assert.deepStrictEqual({ code, signal, stdout }, { code: 0, signal: null, stdout: '1048576 released\n' }, stderr)
})
