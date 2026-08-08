import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)

test('package main exposes the public HTTP server API', async () => {
  const pkg = require('../')

  assert.strictEqual(typeof pkg.createServer, 'function')
  assert.strictEqual(typeof pkg.Server, 'function')

  const server = pkg.createServer((_req, res) => {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.end('from package main')
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(await response.text(), 'from package main')

  await server.close()
})

test('handler throwing before sending headers produces a 500 response', async () => {
  const { createServer } = require('../')

  const server = createServer(() => {
    throw new Error('boom')
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 500)
  assert.strictEqual(await response.text(), 'Internal Server Error')

  await server.close()
})

test('handler throwing after headers are sent still completes the response', async () => {
  const { createServer } = require('../')

  const server = createServer((_req, res) => {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.write('partial')
    throw new Error('boom after headers')
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  // Must not hang waiting for the 60s native timeout
  const response = await fetch(`http://127.0.0.1:${port}/`, { signal: AbortSignal.timeout(5000) })
  assert.strictEqual(response.status, 200)
  assert.strictEqual(await response.text(), 'partial')

  await server.close()
})
