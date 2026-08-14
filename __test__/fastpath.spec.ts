import { test } from 'node:test'
import assert from 'node:assert'

import { createServer } from '../batched.js'

// Bodyless requests take the fast path: 'end' is emitted synchronously after
// the handler runs (no bodies-stream round trip), and responses generated
// during batch processing ride the next exchange call to Rust.

test("bodyless request emits 'end' and serves a response registered in the handler", async () => {
  const order: string[] = []
  const server = createServer((req, res) => {
    order.push('handler')
    req.on('end', () => {
      order.push('end')
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.end('fast')
    })
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(await response.text(), 'fast')
  assert.deepStrictEqual(order, ['handler', 'end'])

  await server.close()
})

test('fully synchronous handler works without touching the bodies stream', async () => {
  const server = createServer((_req, res) => {
    res.statusCode = 200
    res.end('sync')
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const results = await Promise.all(
    Array.from({ length: 20 }, () => fetch(`http://127.0.0.1:${port}/`).then((r) => r.text())),
  )
  for (const r of results) assert.strictEqual(r, 'sync')

  await server.close()
})

test("requests with bodies still stream data before 'end'", async () => {
  const server = createServer((req, res) => {
    const chunks: Buffer[] = []
    let sawData = false
    req.on('data', (c: Buffer) => {
      sawData = true
      chunks.push(Buffer.from(c))
    })
    req.on('end', () => {
      assert.strictEqual(sawData, true)
      res.statusCode = 200
      res.end(Buffer.concat(chunks).toString())
    })
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`, { method: 'POST', body: 'still-streams' })
  assert.strictEqual(await response.text(), 'still-streams')

  await server.close()
})

test('async handler responses still work (fallback write path)', async () => {
  const server = createServer((req, res) => {
    req.on('end', () => {
      setTimeout(() => {
        res.statusCode = 200
        res.end('async')
      }, 20)
    })
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(await response.text(), 'async')

  await server.close()
})
