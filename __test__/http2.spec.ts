import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect as http2Connect, type ClientHttp2Session } from 'node:http2'
import { readFileSync } from 'node:fs'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

import { createServer as threadServer } from '../lib/batched.js'

const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'), 'utf8')

interface H2Response {
  status: number
  body: string
}

function h2Request(session: ClientHttp2Session, headers: Record<string, string>, body?: string): Promise<H2Response> {
  return new Promise((resolve, reject) => {
    const req = session.request(headers)
    let status = 0
    const chunks: Buffer[] = []
    req.on('response', (h) => {
      status = Number(h[':status'])
    })
    req.on('data', (c: Buffer) => chunks.push(c))
    req.on('end', () => resolve({ status, body: Buffer.concat(chunks).toString() }))
    req.on('error', reject)
    req.setTimeout(5000, () => req.destroy(new Error('h2 request timeout')))
    if (body !== undefined) req.end(body)
    else req.end()
  })
}

function h2Session(url: string): Promise<ClientHttp2Session> {
  return new Promise((resolve, reject) => {
    const session = http2Connect(url, { rejectUnauthorized: false })
    session.on('connect', () => resolve(session))
    session.on('error', reject)
    setTimeout(() => reject(new Error('h2 connect timeout')), 5000).unref()
  })
}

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
  test(`${name}: serves HTTP/2 cleartext (prior knowledge) requests`, { skip }, async (t) => {
    const server = createServer((req, res) => {
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      req.on('end', () => res.end(`h2c:${req.url}`))
    })
    t.after(async () => {
      await server.close()
    })

    await server.listen(0, '127.0.0.1')
    const port = server.address().port

    const session = await h2Session(`http://127.0.0.1:${port}`)
    t.after(() => session.close())

    const response = await h2Request(session, { ':method': 'GET', ':path': '/hello' })
    assert.strictEqual(response.status, 200)
    assert.strictEqual(response.body, 'h2c:/hello')
  })

  test(`${name}: serves HTTP/2 over TLS via ALPN`, { skip }, async (t) => {
    const server = createServer(
      (req, res) => {
        res.statusCode = 200
        req.on('end', () => res.end('h2-tls'))
      },
      { key, cert },
    )
    t.after(async () => {
      await server.close()
    })

    await server.listen(0, '127.0.0.1')
    const port = server.address().port

    const session = await h2Session(`https://127.0.0.1:${port}`)
    t.after(() => session.close())

    assert.strictEqual(session.alpnProtocol, 'h2')
    const response = await h2Request(session, { ':method': 'GET', ':path': '/' })
    assert.strictEqual(response.status, 200)
    assert.strictEqual(response.body, 'h2-tls')
  })

  test(`${name}: HTTP/2 POST bodies stream through`, { skip }, async (t) => {
    const server = createServer((req, res) => {
      const chunks: Buffer[] = []
      req.on('data', (c: Buffer) => chunks.push(Buffer.from(c)))
      req.on('end', () => {
        res.statusCode = 200
        res.end(Buffer.concat(chunks).toString())
      })
    })
    t.after(async () => {
      await server.close()
    })

    await server.listen(0, '127.0.0.1')
    const port = server.address().port

    const session = await h2Session(`http://127.0.0.1:${port}`)
    t.after(() => session.close())

    const response = await h2Request(session, { ':method': 'POST', ':path': '/' }, 'h2 payload')
    assert.strictEqual(response.body, 'h2 payload')
  })

  test(`${name}: multiplexes concurrent streams on one session`, { skip }, async (t) => {
    const server = createServer((req, res) => {
      res.statusCode = 200
      req.on('end', () => res.end(`s:${req.url}`))
    })
    t.after(async () => {
      await server.close()
    })

    await server.listen(0, '127.0.0.1')
    const port = server.address().port

    const session = await h2Session(`http://127.0.0.1:${port}`)
    t.after(() => session.close())

    const results = await Promise.all(
      Array.from({ length: 20 }, (_, i) => h2Request(session, { ':method': 'GET', ':path': `/m-${i}` })),
    )
    for (let i = 0; i < 20; i++) {
      assert.strictEqual(results[i].body, `s:/m-${i}`)
    }
  })

  test(`${name}: req.httpVersion reports 2.0 on h2 and 1.1 on h1`, { skip }, async (t) => {
    const seen: string[] = []
    const server = createServer((req, res) => {
      seen.push(req.httpVersion)
      res.statusCode = 200
      req.on('end', () => res.end('v'))
    })
    t.after(async () => {
      await server.close()
    })

    await server.listen(0, '127.0.0.1')
    const port = server.address().port

    const session = await h2Session(`http://127.0.0.1:${port}`)
    await h2Request(session, { ':method': 'GET', ':path': '/' })
    session.close()

    await fetch(`http://127.0.0.1:${port}/`)

    assert.deepStrictEqual(seen, ['2.0', '1.1'])
  })

  test(`${name}: HTTP/1.1 still works against an h2-capable TLS server`, { skip }, async (t) => {
    const server = createServer(
      (req, res) => {
        res.statusCode = 200
        req.on('end', () => res.end('h1-tls'))
      },
      { key, cert },
    )
    t.after(async () => {
      await server.close()
    })

    await server.listen(0, '127.0.0.1')
    const port = server.address().port

    const { request } = await import('node:https')
    const body = await new Promise<string>((resolve, reject) => {
      const req = request(
        { host: '127.0.0.1', port, path: '/', rejectUnauthorized: false, ALPNProtocols: ['http/1.1'] },
        (res) => {
          const chunks: Buffer[] = []
          res.on('data', (c: Buffer) => chunks.push(c))
          res.on('end', () => resolve(Buffer.concat(chunks).toString()))
        },
      )
      req.on('error', reject)
      req.end()
    })
    assert.strictEqual(body, 'h1-tls')
  })
}
