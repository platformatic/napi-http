import { test } from 'node:test'
import assert from 'node:assert'
import { connect } from 'node:net'
import { request as httpRequest } from 'node:http'

import { createServer } from '../batched.js'

test('handler that never responds gets a 503 after requestTimeoutMs', async (t) => {
  const server = createServer(
    () => {
      // never responds
    },
    { requestTimeoutMs: 150 },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const start = Date.now()
  const response = await fetch(`http://127.0.0.1:${port}/`, { signal: AbortSignal.timeout(5000) })
  assert.strictEqual(response.status, 503)
  assert(Date.now() - start < 3000, 'timeout should fire near requestTimeoutMs, not hang')
})

test('timed-out requests are swept from the JS maps', async (t) => {
  const server = createServer(
    () => {
      // never responds
    },
    { requestTimeoutMs: 100 },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`, { signal: AbortSignal.timeout(5000) })
  assert.strictEqual(response.status, 503)

  // Sweeper removes the dangling Request/Response pair (runs on ~timeout cadence)
  await new Promise((r) => setTimeout(r, 600))
  assert.strictEqual(server._requests.size, 0, 'request map should be swept')
  assert.strictEqual(server._responses.size, 0, 'response map should be swept')
})

test('slow header arrival is cut off by headersTimeoutMs', async (t) => {
  const server = createServer(
    (_req, res) => {
      res.end('ok')
    },
    { headersTimeoutMs: 150 },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const closed = await new Promise<boolean>((resolve) => {
    const socket = connect(port, '127.0.0.1', () => {
      socket.write('GET / HTTP/1.1\r\nHo') // partial headers, then stall
    })
    const timer = setTimeout(() => {
      socket.destroy()
      resolve(false)
    }, 3000)
    socket.on('close', () => {
      clearTimeout(timer)
      resolve(true)
    })
    socket.on('error', () => {})
  })
  assert.strictEqual(closed, true, 'server should close the connection after headersTimeoutMs')
})

test('request bodies over maxBodyBytes get a 413', async (t) => {
  const server = createServer(
    (req, res) => {
      req.on('end', () => res.end('should not complete'))
    },
    { maxBodyBytes: 1024 },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const status = await new Promise<number | undefined>((resolve, reject) => {
    const req = httpRequest(
      { host: '127.0.0.1', port, method: 'POST', path: '/' },
      (res) => {
        res.resume()
        resolve(res.statusCode)
      },
    )
    req.on('error', reject)
    req.setTimeout(5000, () => req.destroy(new Error('timeout')))
    req.end(Buffer.alloc(64 * 1024, 'x'))
  })
  assert.strictEqual(status, 413)
})

test('bodies under the limit still work', async (t) => {
  const server = createServer(
    (req, res) => {
      const chunks: Buffer[] = []
      req.on('data', (c: Buffer) => chunks.push(Buffer.from(c)))
      req.on('end', () => res.end(String(Buffer.concat(chunks).length)))
    },
    { maxBodyBytes: 1024 * 1024 },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`, { method: 'POST', body: Buffer.alloc(64 * 1024, 'x') })
  assert.strictEqual(await response.text(), String(64 * 1024))
})

test('statusCode outside 100-999 throws a RangeError', async (t) => {
  let thrown: Error | null = null
  const server = createServer((_req, res) => {
    try {
      res.statusCode = 99
    } catch (err) {
      thrown = err as Error
    }
    res.statusCode = 204
    res.end()
  })
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 204)
  assert(thrown !== null, 'setting statusCode 99 should throw')
  assert(thrown! instanceof RangeError)
})

test('oversized request headers are rejected', async (t) => {
  const server = createServer(
    (_req, res) => {
      res.end('ok')
    },
    { maxHeaderSize: 16 * 1024 },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  // A single ~64KB header must not be accepted
  const result = await new Promise<{ ok: boolean }>((resolve) => {
    const req = httpRequest(
      { host: '127.0.0.1', port, path: '/', headers: { 'x-big': 'y'.repeat(64 * 1024) } },
      (res) => {
        res.resume()
        resolve({ ok: res.statusCode === 200 })
      },
    )
    req.on('error', () => resolve({ ok: false }))
    req.setTimeout(5000, () => req.destroy(new Error('timeout')))
    req.end()
  })
  assert.strictEqual(result.ok, false, 'oversized headers must not get a 200')
})
