import { test } from 'node:test'
import assert from 'node:assert'
import { readFileSync } from 'node:fs'
import { request as httpsRequest } from 'node:https'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

import { createServer } from '../lib/batched.js'

const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'), 'utf8')

interface TlsResponse {
  status: number | undefined
  headers: Record<string, string | string[] | undefined>
  body: string
}

function httpsGet(port: number, path = '/', options: object = {}): Promise<TlsResponse> {
  return new Promise((resolve, reject) => {
    const req = httpsRequest(
      { host: '127.0.0.1', port, path, rejectUnauthorized: false, ...options },
      (res) => {
        const chunks: Buffer[] = []
        res.on('data', (c: Buffer) => chunks.push(c))
        res.on('end', () =>
          resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString() }),
        )
      },
    )
    req.on('error', reject)
    req.setTimeout(5000, () => req.destroy(new Error('request timeout')))
    req.end()
  })
}

test('serves HTTPS requests with key/cert options', async (t) => {
  const server = createServer(
    (req, res) => {
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      req.on('end', () => res.end('secure hello'))
    },
    { key, cert },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await httpsGet(port)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(response.headers['content-type'], 'text/plain')
  assert.strictEqual(response.body, 'secure hello')
})

test('handles concurrent HTTPS requests', async (t) => {
  let count = 0
  const server = createServer(
    (_req, res) => {
      count++
      res.statusCode = 200
      res.end(`n:${count}`)
    },
    { key, cert },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const responses = await Promise.all(Array.from({ length: 10 }, () => httpsGet(port)))
  for (const r of responses) assert.strictEqual(r.status, 200)
  assert.strictEqual(count, 10)
})

test('HTTPS POST bodies stream through', async (t) => {
  const server = createServer(
    (req, res) => {
      const chunks: Buffer[] = []
      req.on('data', (c: Buffer) => chunks.push(Buffer.from(c)))
      req.on('end', () => {
        res.statusCode = 200
        res.end(Buffer.concat(chunks).toString())
      })
    },
    { key, cert },
  )
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await new Promise<TlsResponse>((resolve, reject) => {
    const req = httpsRequest(
      { host: '127.0.0.1', port, path: '/', method: 'POST', rejectUnauthorized: false },
      (res) => {
        const chunks: Buffer[] = []
        res.on('data', (c: Buffer) => chunks.push(c))
        res.on('end', () =>
          resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString() }),
        )
      },
    )
    req.on('error', reject)
    req.end('tls payload')
  })
  assert.strictEqual(response.body, 'tls payload')
})

test('plain HTTP still works when no TLS options are given', async (t) => {
  const server = createServer((_req, res) => {
    res.statusCode = 200
    res.end('plain')
  })
  t.after(async () => {
    await server.close()
  })

  await server.listen(0, '127.0.0.1')
  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(await response.text(), 'plain')
})

test('invalid PEM is rejected at construction', () => {
  assert.throws(() => {
    createServer((_req, res) => res.end('x'), { key: 'not a key', cert: 'not a cert' })
  })
})
