import { test } from 'node:test'
import assert from 'node:assert'

import { plus100, createServer } from '../index.js'

test('sync function from native code', () => {
  const fixture = 42
  assert.strictEqual(plus100(fixture), fixture + 100)
})

test('creates HTTP server and handles basic request', async () => {
  const server = createServer(([req, res]) => {
    assert.strictEqual(req.method, 'GET')
    assert.strictEqual(req.url, '/')
    assert(typeof req.headers === 'object')

    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.end('Hello World')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port
  assert(typeof port === 'number')
  assert(port > 0)

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(response.headers.get('content-type'), 'text/plain')

  const text = await response.text()
  assert.strictEqual(text, 'Hello World')

  await server.close()
})

test('handles multiple concurrent requests', async () => {
  let requestCount = 0

  const server = createServer(([_req, res]) => {
    requestCount++
    res.statusCode = 200
    res.setHeader('Content-Type', 'application/json')
    res.end(JSON.stringify({ count: requestCount }))
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  // Make 10 concurrent requests
  const requests = []
  for (let i = 0; i < 10; i++) {
    requests.push(fetch(`http://127.0.0.1:${port}/`))
  }

  const responses = await Promise.all(requests)

  for (const response of responses) {
    assert.strictEqual(response.status, 200)
    const data = await response.json()
    assert(data.count > 0 && data.count <= 10)
  }

  assert.strictEqual(requestCount, 10)

  await server.close()
})

test('handles different HTTP methods', async () => {
  const receivedMethods = []

  const server = createServer(([req, res]) => {
    receivedMethods.push(req.method)
    res.statusCode = 200
    res.end('OK')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  await fetch(`http://127.0.0.1:${port}/`, { method: 'GET' })
  await fetch(`http://127.0.0.1:${port}/`, { method: 'POST', body: 'test' })
  await fetch(`http://127.0.0.1:${port}/`, { method: 'PUT', body: 'test' })
  await fetch(`http://127.0.0.1:${port}/`, { method: 'DELETE' })

  assert.deepStrictEqual(receivedMethods, ['GET', 'POST', 'PUT', 'DELETE'])

  await server.close()
})

test('parses request headers correctly', async () => {
  const server = createServer(([req, res]) => {
    assert.strictEqual(req.headers['content-type'], 'application/json')
    assert.strictEqual(req.headers['user-agent'], 'test-client')
    assert.strictEqual(req.headers['x-custom-header'], 'custom-value')

    res.statusCode = 200
    res.end('OK')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  await fetch(`http://127.0.0.1:${port}/`, {
    headers: {
      'Content-Type': 'application/json',
      'User-Agent': 'test-client',
      'X-Custom-Header': 'custom-value',
    },
  })

  await server.close()
})

test('sets response headers correctly', async () => {
  const server = createServer(([_req, res]) => {
    res.statusCode = 201
    res.setHeader('Content-Type', 'application/json')
    res.setHeader('X-Custom-Header', 'custom-value')
    res.setHeader('X-Multiple-Values', 'value1, value2')
    res.end('{"success":true}')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)

  assert.strictEqual(response.status, 201)
  assert.strictEqual(response.headers.get('content-type'), 'application/json')
  assert.strictEqual(response.headers.get('x-custom-header'), 'custom-value')
  assert.strictEqual(response.headers.get('x-multiple-values'), 'value1, value2')

  const data = await response.json()
  assert.deepStrictEqual(data, { success: true })

  await server.close()
})
