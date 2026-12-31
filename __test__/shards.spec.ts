import { test } from 'node:test'
import assert from 'node:assert'

import { createServer, DEFAULT_OPTIONS } from '../lib/batched.js'

test('shards option exists with a default > 0', () => {
  assert.strictEqual(typeof DEFAULT_OPTIONS.shards, 'number')
  assert(DEFAULT_OPTIONS.shards >= 1)
})

test('serves requests across many connections with multiple shards', async () => {
  const server = createServer((req, res) => {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    req.on('end', () => res.end(`echo:${req.url}`))
  }, { shards: 4 })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  // Many parallel requests over separate connections so all shards are hit
  const results = await Promise.all(
    Array.from({ length: 32 }, (_, i) =>
      fetch(`http://127.0.0.1:${port}/req-${i}`, { headers: { connection: 'close' } }).then(async (r) => {
        assert.strictEqual(r.status, 200)
        return r.text()
      }),
    ),
  )

  for (let i = 0; i < 32; i++) {
    assert.strictEqual(results[i], `echo:/req-${i}`)
  }

  await server.close()
})

test('single shard still works', async () => {
  const server = createServer((req, res) => {
    res.statusCode = 200
    req.on('end', () => res.end('one'))
  }, { shards: 1 })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(await response.text(), 'one')

  await server.close()
})

test('POST bodies are routed correctly with multiple shards', async () => {
  const server = createServer((req, res) => {
    const chunks: Buffer[] = []
    req.on('data', (c: Buffer) => chunks.push(Buffer.from(c)))
    req.on('end', () => {
      res.statusCode = 200
      res.end(Buffer.concat(chunks).toString())
    })
  }, { shards: 4 })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const results = await Promise.all(
    Array.from({ length: 16 }, (_, i) =>
      fetch(`http://127.0.0.1:${port}/`, {
        method: 'POST',
        body: `payload-${i}`,
        headers: { connection: 'close' },
      }).then((r) => r.text()),
    ),
  )

  for (let i = 0; i < 16; i++) {
    assert.strictEqual(results[i], `payload-${i}`)
  }

  await server.close()
})
