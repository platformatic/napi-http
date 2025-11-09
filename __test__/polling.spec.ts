import { describe, it } from 'node:test'
import assert from 'node:assert'
import { createServer } from '../index.js'

describe('Polling-based HTTP Server', () => {
  it('handles request with polling API', async () => {
    const server = createServer()
    await server.listen(0, '127.0.0.1')

    const addr = server.address()
    const port = addr.port

    // Start handling requests in background
    const handleRequests = async () => {
      const req = await server.nextRequest()
      if (!req) return

      assert.strictEqual(req.method, 'GET')
      assert.strictEqual(req.url, '/')

      await req.respond(200, 'Hello World', {
        'content-type': 'text/plain',
      })
    }

    // Start handler
    const handlerPromise = handleRequests()

    // Make request
    const response = await fetch(`http://127.0.0.1:${port}/`)
    const body = await response.text()

    assert.strictEqual(response.status, 200)
    assert.strictEqual(body, 'Hello World')
    assert.strictEqual(response.headers.get('content-type'), 'text/plain')

    await handlerPromise
    await server.close()
  })

  it('handles multiple concurrent requests', async () => {
    const server = createServer()
    await server.listen(0, '127.0.0.1')

    const addr = server.address()
    const port = addr.port

    // Handler loop
    const handleRequests = async () => {
      const handled = []
      for (let i = 0; i < 10; i++) {
        const req = await server.nextRequest()
        if (!req) break

        handled.push(
          req.respond(200, `Response ${i}`, {
            'content-type': 'text/plain',
          })
        )
      }
      await Promise.all(handled)
    }

    const handlerPromise = handleRequests()

    // Make 10 concurrent requests
    const requests = Array.from({ length: 10 }, (_, i) =>
      fetch(`http://127.0.0.1:${port}/test${i}`)
    )

    const responses = await Promise.all(requests)

    for (const response of responses) {
      assert.strictEqual(response.status, 200)
      const body = await response.text()
      assert.ok(body.startsWith('Response '))
    }

    await handlerPromise
    await server.close()
  })

  it('parses request headers correctly', async () => {
    const server = createServer()
    await server.listen(0, '127.0.0.1')

    const addr = server.address()
    const port = addr.port

    const handleRequests = async () => {
      const req = await server.nextRequest()
      if (!req) return

      const headers = req.headers
      assert.strictEqual(headers['x-custom-header'], 'test-value')
      assert.ok(headers['user-agent'])

      await req.respond(200, 'OK')
    }

    const handlerPromise = handleRequests()

    await fetch(`http://127.0.0.1:${port}/`, {
      headers: {
        'X-Custom-Header': 'test-value',
      },
    })

    await handlerPromise
    await server.close()
  })

  it('handles POST requests', async () => {
    const server = createServer()
    await server.listen(0, '127.0.0.1')

    const addr = server.address()
    const port = addr.port

    const handleRequests = async () => {
      const req = await server.nextRequest()
      if (!req) return

      assert.strictEqual(req.method, 'POST')
      assert.strictEqual(req.url, '/api/data')

      await req.respond(201, 'Created')
    }

    const handlerPromise = handleRequests()

    const response = await fetch(`http://127.0.0.1:${port}/api/data`, {
      method: 'POST',
      body: JSON.stringify({ test: 'data' }),
    })

    assert.strictEqual(response.status, 201)
    assert.strictEqual(await response.text(), 'Created')

    await handlerPromise
    await server.close()
  })

  it('sets response headers correctly', async () => {
    const server = createServer()
    await server.listen(0, '127.0.0.1')

    const addr = server.address()
    const port = addr.port

    const handleRequests = async () => {
      const req = await server.nextRequest()
      if (!req) return

      await req.respond(200, 'Test', {
        'content-type': 'application/json',
        'x-custom': 'value',
      })
    }

    const handlerPromise = handleRequests()

    const response = await fetch(`http://127.0.0.1:${port}/`)

    assert.strictEqual(response.headers.get('content-type'), 'application/json')
    assert.strictEqual(response.headers.get('x-custom'), 'value')

    await handlerPromise
    await server.close()
  })

  it('closes cleanly', async () => {
    const server = createServer()
    await server.listen(0, '127.0.0.1')

    const addr = server.address()
    const port = addr.port

    await server.close()

    // nextRequest should return null after close
    const req = await server.nextRequest()
    assert.strictEqual(req, null)

    // Requests should fail
    await assert.rejects(
      async () => {
        await fetch(`http://127.0.0.1:${port}/`)
      },
      /ECONNREFUSED|fetch failed/
    )
  })
})
