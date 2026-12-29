import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import http from 'node:http'
import { createReadStream, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pipeline } from 'node:stream'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// Large response bodies (static files, big buffers): the transports take
// large Buffers by reference instead of copying them, and what the client
// gets is what node:http sends. On node:http and on both compat transports.
const transports = {
  node: { create: (...args) => http.createServer(...args), skip: false },
  thread: { create: compat.createThreadServer, skip: false },
  local: {
    create: compat.createLocalServer,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

const pattern = (size, seed) => {
  const bytes = Buffer.allocUnsafe(size)
  for (let i = 0; i < size; i++) bytes[i] = (i * 31 + seed) & 0xff
  return bytes
}

function get(port, path, headers = {}) {
  return new Promise((resolve, reject) => {
    http
      .get({ port, host: '127.0.0.1', path, agent: false, headers }, (res) => {
        const chunks = []
        res.on('data', (chunk) => chunks.push(chunk))
        res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }))
        res.on('error', reject)
      })
      .on('error', reject)
  })
}

const dir = mkdtempSync(join(tmpdir(), 'napi-http-large-'))
const file = join(dir, 'large.bin')
const content = pattern(1_300_000, 7)
writeFileSync(file, content)
process.on('exit', () => rmSync(dir, { recursive: true, force: true }))

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  async function listen(t, handler) {
    const server = create(handler)
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => {
      server.closeAllConnections()
      server.close()
    })
    return server.address().port
  }

  test('a file piped to the response arrives whole, with its length', async (t) => {
    const port = await listen(t, (req, res) => {
      res.setHeader('Content-Length', content.length)
      pipeline(createReadStream(file), res, () => {})
    })
    for (let i = 0; i < 3; i++) {
      const { headers, body } = await get(port, '/')
      assert.strictEqual(headers['content-length'], String(content.length))
      assert.ok(body.equals(content))
    }
  })

  test('a file piped without a length arrives whole, chunked', async (t) => {
    const port = await listen(t, (req, res) => createReadStream(file, { highWaterMark: 100_000 }).pipe(res))
    const results = await Promise.all(Array.from({ length: 8 }, () => get(port, '/')))
    for (const { headers, body } of results) {
      assert.strictEqual(headers['transfer-encoding'], 'chunked')
      assert.ok(body.equals(content))
    }
  })

  test('end() with a large Buffer, alone and after writes', async (t) => {
    const big = pattern(900_000, 3)
    const port = await listen(t, (req, res) => {
      if (req.url === '/end') return res.end(big)
      res.write('start:')
      res.write(big)
      res.write(Buffer.from(':middle:'))
      res.end(big.subarray(1000, 500_000))
    })
    assert.ok((await get(port, '/end')).body.equals(big))
    const expected = Buffer.concat([Buffer.from('start:'), big, Buffer.from(':middle:'), big.subarray(1000, 500_000)])
    assert.ok((await get(port, '/writes')).body.equals(expected))
  })

  test('a HEAD request for a large body gets no body', async (t) => {
    const big = pattern(400_000, 9)
    const port = await listen(t, (req, res) => res.end(big))
    const response = await new Promise((resolve, reject) => {
      http
        .request({ port, host: '127.0.0.1', method: 'HEAD', agent: false }, (res) => {
          let bytes = 0
          res.on('data', (chunk) => (bytes += chunk.length))
          res.on('end', () => resolve({ headers: res.headers, bytes }))
        })
        .on('error', reject)
        .end()
    })
    assert.strictEqual(response.bytes, 0)
    assert.ok((await get(port, '/')).body.equals(big))
  })

  test('the callbacks of write() run for large Buffers, in order', async (t) => {
    const big = pattern(2_000_000, 4)
    const written = []
    const port = await listen(t, (req, res) => {
      for (let n = 0; n < 6; n++) res.write(big, () => written.push(n))
      res.end()
    })
    const { body } = await get(port, '/')
    assert.strictEqual(body.length, big.length * 6)
    for (let i = 0; i < 6; i++) assert.ok(body.subarray(i * big.length, (i + 1) * big.length).equals(big), `part ${i}`)
    assert.deepStrictEqual(written, [0, 1, 2, 3, 4, 5])
  })
}
