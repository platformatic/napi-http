import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { request as httpRequest } from 'node:http'
import http2 from 'node:http2'

import { createServer as threadServer } from '../lib/batched.js'

// Every test runs on both transports
const require = createRequire(import.meta.url)
const transports = [
  { name: 'thread', createServer: threadServer, skip: false as const },
  {
    name: 'local',
    createServer: (handler, options?) => require('../lib/local-batched.js').createLocalBatchedServer(handler, options),
    skip: process.platform === 'win32' && ('LocalEventLoop transports are Unix-only' as const),
  },
]

for (const { name, createServer, skip } of transports) {
  test(`${name}: handler that never responds gets a 503 after requestTimeoutMs`, { skip }, async (t) => {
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

  test(`${name}: timed-out requests are swept from the JS maps`, { skip }, async (t) => {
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
    // The response goes with its request
    assert.strictEqual(server._requests.size, 0, 'request map should be swept')
  })

  test(`${name}: slow header arrival is cut off by headersTimeoutMs`, { skip }, async (t) => {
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

  test(`${name}: request bodies over maxBodyBytes get a 413`, { skip }, async (t) => {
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
      const req = httpRequest({ host: '127.0.0.1', port, method: 'POST', path: '/' }, (res) => {
        res.resume()
        resolve(res.statusCode)
      })
      req.on('error', reject)
      req.setTimeout(5000, () => req.destroy(new Error('timeout')))
      req.end(Buffer.alloc(64 * 1024, 'x'))
    })
    assert.strictEqual(status, 413)
  })

  test(`${name}: bodies under the limit still work`, { skip }, async (t) => {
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

  test(`${name}: statusCode outside 100-999 throws a RangeError`, { skip }, async (t) => {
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

  // One request with a header of `size` bytes on a connection of its own:
  // what the server sent until it closed the connection, or '' if the
  // connection was reset
  function sendHead(port: number, size: number, body = ''): Promise<string> {
    return new Promise((resolve) => {
      const socket = connect(port, '127.0.0.1')
      let text = ''
      socket.on('connect', () => {
        const length = body === '' ? '' : `Content-Length: ${body.length}\r\n`
        socket.write(
          `${body === '' ? 'GET' : 'POST'} / HTTP/1.1\r\nHost: x\r\n${length}X-Big: ${'y'.repeat(size)}\r\n\r\n${body}`,
        )
      })
      socket.on('data', (chunk) => {
        text += chunk.toString('latin1')
        // A request that is served keeps its connection
        if (text.endsWith('served')) socket.destroy()
      })
      socket.on('close', () => resolve(text))
      socket.on('error', () => {})
      socket.setTimeout(5000, () => {
        text = 'the server neither answered nor closed the connection'
        socket.destroy()
      })
    })
  }

  // The limit is the same whatever the server reads at a time: request
  // bodies are read in pieces larger than the default limit
  for (const [maxHeaderSize, sizes] of [
    [
      undefined,
      { 8000: true, 15_000: true, 17_500: false, 20_000: false, 100_000: false, 200_000: false, 600_000: false },
    ],
    [64 * 1024, { 20_000: true, 60_000: true, 70_000: false, 200_000: false }],
    [300 * 1024, { 100_000: true, 290_000: true, 320_000: false, 900_000: false }],
  ] as const) {
    test(
      `${name}: request heads over maxHeaderSize (${maxHeaderSize ?? 'default'}) get a 431 and no handler`,
      { skip },
      async (t) => {
        let served = 0
        const server = createServer(
          (req, res) => {
            served++
            req.on('data', () => {})
            req.on('end', () => res.end('served'))
          },
          maxHeaderSize === undefined ? {} : { maxHeaderSize },
        )
        t.after(async () => {
          await server.close()
        })
        await server.listen(0, '127.0.0.1')
        const port = server.address().port
        for (const [size, fits] of Object.entries(sizes)) {
          for (const body of ['', 'b'.repeat(3000)]) {
            const before = served
            const text = await sendHead(port, Number(size), body)
            const what = `a header of ${size} bytes${body === '' ? '' : ' and a body'}`
            if (fits) {
              assert.match(text, /^HTTP\/1\.1 200 OK\r\n/, what)
              assert.strictEqual(served, before + 1, what)
            } else {
              // Closing with bytes of the request unread may reset the
              // connection before the client reads the answer
              if (text !== '') assert.match(text, /^HTTP\/1\.1 431 Request Header Fields Too Large\r\n/, what)
              assert.strictEqual(served, before, what)
            }
          }
        }
        // And the server serves on
        assert.match(await sendHead(port, 10), /^HTTP\/1\.1 200 OK\r\n/)
      },
    )
  }

  // An HTTP/2 head has no bytes of its own to count: the limit is on its
  // names and values, as JS gets them
  test(`${name}: an HTTP/2 request head over maxHeaderSize gets a 431 and no handler`, { skip }, async (t) => {
    let served = 0
    const server = createServer(
      (_req, res) => {
        served++
        res.end('served')
      },
      { maxHeaderSize: 8192 },
    )
    t.after(async () => {
      await server.close()
    })
    await server.listen(0, '127.0.0.1')

    const session = http2.connect(`http://127.0.0.1:${server.address().port}`)
    t.after(() => session.destroy())
    session.on('error', () => {})
    const status = (size: number) =>
      new Promise<number | string>((resolve) => {
        const stream = session.request({ ':path': '/', 'x-big': 'y'.repeat(size) })
        stream.on('response', (headers) => resolve(headers[':status'] as number))
        stream.on('error', (error) => resolve(error.message))
        stream.resume()
        stream.end()
      })

    assert.strictEqual(await status(12_000), 431)
    assert.strictEqual(served, 0)
    // The session goes on
    assert.strictEqual(await status(4000), 200)
    assert.strictEqual(served, 1)
  })

  test(`${name}: oversized request headers are rejected`, { skip }, async (t) => {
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
}
