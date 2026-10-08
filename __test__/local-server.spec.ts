import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only (src/local_loop.rs is
// cfg(not(windows))), so the native exports do not exist on Windows
const skip = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const nodeTest = (title, fn) => baseTest(title, { skip }, fn)
const impls = {
  'per-request': require('../local.js').createLocalServer,
  batched: require('../local-batched.js').createLocalBatchedServer,
}

for (const [name, createLocalServer] of Object.entries(impls)) {
  const test = (title, fn) => nodeTest(`${name}: ${title}`, fn)

  async function start(t, handler) {
    const server = createLocalServer(handler)
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return `http://127.0.0.1:${server.address().port}`
  }

  test('serves a response built with the node:http req/res API', async (t) => {
    const url = await start(t, (req, res) => {
      res.statusCode = 201
      res.setHeader('Content-Type', 'text/plain')
      res.setHeader('X-Method', req.method)
      res.end(`hello ${req.url}`)
    })

    const response = await fetch(`${url}/path?q=1`)
    assert.strictEqual(response.status, 201)
    assert.strictEqual(response.headers.get('content-type'), 'text/plain')
    assert.strictEqual(response.headers.get('x-method'), 'GET')
    assert.strictEqual(await response.text(), 'hello /path?q=1')
  })

  test('exposes request headers and emits end for bodyless requests', async (t) => {
    const url = await start(t, (req, res) => {
      req.on('end', () => res.end(`${req.headers['x-test']}|${req.httpVersion}`))
    })

    const response = await fetch(url, { headers: { 'x-test': 'yes' } })
    assert.strictEqual(await response.text(), 'yes|1.1')
  })

  test('streams request bodies through data and end events', async (t) => {
    const url = await start(t, (req, res) => {
      const chunks = []
      req.on('data', (c) => chunks.push(c))
      req.on('end', () => res.end(Buffer.concat(chunks).toString().toUpperCase()))
    })

    const response = await fetch(url, { method: 'POST', body: 'abc'.repeat(10000) })
    assert.strictEqual(await response.text(), 'ABC'.repeat(10000))
  })

  test('supports async handlers and res.write', async (t) => {
    const url = await start(t, async (_req, res) => {
      await new Promise((resolve) => setTimeout(resolve, 10))
      res.write('a')
      await Promise.resolve()
      res.write('b')
      res.end('c')
    })

    const response = await fetch(url)
    assert.strictEqual(await response.text(), 'abc')
  })

  test('handles concurrent requests', async (t) => {
    const url = await start(t, (req, res) => res.end(req.url))

    const bodies = await Promise.all(Array.from({ length: 50 }, (_, i) => fetch(`${url}/${i}`).then((r) => r.text())))
    assert.deepStrictEqual(
      bodies,
      Array.from({ length: 50 }, (_, i) => `/${i}`),
    )
  })

  test('a throwing handler produces a 500 response', async (t) => {
    const url = await start(t, () => {
      throw new Error('boom')
    })

    const response = await fetch(url)
    assert.strictEqual(response.status, 500)
    assert.strictEqual(await response.text(), 'Internal Server Error')
  })
}

nodeTest('batched: request bodies retained after dispatch stay intact', async (t) => {
  const server = impls.batched((req, res) => {
    const chunks = []
    req.on('data', (c) => chunks.push(c))
    req.on('end', () => setTimeout(() => res.end(Buffer.concat(chunks)), 20))
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const url = `http://127.0.0.1:${server.address().port}`

  const bodies = Array.from({ length: 20 }, (_, i) => String(i).repeat(5000))
  const echoed = await Promise.all(bodies.map((b) => fetch(url, { method: 'POST', body: b }).then((r) => r.text())))
  assert.deepStrictEqual(echoed, bodies)
})
