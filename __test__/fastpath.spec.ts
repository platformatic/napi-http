import { test } from 'node:test'
import assert from 'node:assert'

import { createServer } from '../batched.js'

// Bodyless requests take the fast path: 'end' is emitted synchronously after
// the handler runs (no bodies-stream round trip), and responses generated
// during batch processing ride the next exchange call to Rust.
//
// Every test closes its server in t.after so a failing assertion can never
// leave the process (and CI) hanging on live read loops.

test("bodyless request emits 'end' and serves a response registered in the handler", async (t) => {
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
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(await response.text(), 'fast')
  assert.deepStrictEqual(order, ['handler', 'end'])
})

test('fully synchronous handler works without touching the bodies stream', async (t) => {
  const server = createServer((_req, res) => {
    res.statusCode = 200
    res.end('sync')
  })
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const results = await Promise.all(
    Array.from({ length: 20 }, () => fetch(`http://127.0.0.1:${port}/`).then((r) => r.text())),
  )
  for (const r of results) assert.strictEqual(r, 'sync')
})

test("requests with bodies still stream data before 'end'", async (t) => {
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
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`, { method: 'POST', body: 'still-streams' })
  assert.strictEqual(await response.text(), 'still-streams')
})

test('async handler responses still work (fallback write path)', async (t) => {
  const server = createServer((req, res) => {
    req.on('end', () => {
      setTimeout(() => {
        res.statusCode = 200
        res.end('async')
      }, 20)
    })
  })
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`, { signal: AbortSignal.timeout(5000) })
  assert.strictEqual(await response.text(), 'async')
})

test('many concurrent async responses survive the pipelined write path', async (t) => {
  // Async responses go through the standalone writeHeaders/writeBodies calls,
  // which are pipelined and race each other - this hammers the entry
  // lifecycle around head delivery vs cleanup
  const server = createServer((req, res) => {
    req.on('end', () => {
      setTimeout(
        () => {
          res.statusCode = 200
          res.end(`r:${req.url}`)
        },
        Math.floor(Math.random() * 5),
      )
    })
  })
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const results = await Promise.all(
    Array.from({ length: 100 }, (_, i) =>
      fetch(`http://127.0.0.1:${port}/q-${i}`, { signal: AbortSignal.timeout(10000) }).then(async (r) => {
        assert.strictEqual(r.status, 200)
        return r.text()
      }),
    ),
  )
  for (let i = 0; i < 100; i++) {
    assert.strictEqual(results[i], `r:/q-${i}`)
  }
})
