import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const { createServer } = require('../lib/batched.js')

// A response streamed while its request body is still arriving is flushed
// in many separate native calls (exchange and writeResponses) that overlap.
// Every chunk must arrive, in order.
async function start(t) {
  const server = createServer((req, res) => {
    req.on('data', (chunk) => res.write(Buffer.from(chunk)))
    req.on('end', () => res.end())
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  return `http://127.0.0.1:${server.address().port}`
}

function pattern(size, seed) {
  const body = Buffer.allocUnsafe(size)
  for (let i = 0; i < size; i++) body[i] = (i * 31 + seed) & 0xff
  return body
}

async function echo(url, body) {
  const response = await fetch(url, { method: 'POST', body, signal: AbortSignal.timeout(10_000) })
  return Buffer.from(await response.arrayBuffer())
}

function assertSame(echoed, body) {
  // Not deepStrictEqual: its diff of big buffers takes forever
  assert.strictEqual(echoed.length, body.length)
  assert.ok(echoed.equals(body), `differs at byte ${echoed.findIndex((b, i) => b !== body[i])}`)
}

test('echoes streamed request bodies chunk by chunk', async (t) => {
  const url = await start(t)

  for (let i = 0; i < 5; i++) {
    const body = pattern(300_000, i)
    assertSame(await echo(url, body), body)
  }
})

test('echoes concurrent streamed request bodies', async (t) => {
  const url = await start(t)

  const bodies = Array.from({ length: 8 }, (_, i) => pattern(200_000 + i * 1000, i))
  const echoed = await Promise.all(bodies.map((body) => echo(url, body)))
  for (let i = 0; i < bodies.length; i++) assertSame(echoed[i], bodies[i])
})
