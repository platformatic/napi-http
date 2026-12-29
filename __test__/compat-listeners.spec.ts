import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import http from 'node:http'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// The handler given to createServer() is a 'request' listener like any
// other: libraries that sit in front of an application (engine.io, and so
// socket.io) take the listeners off the server and call them themselves.
// On node:http and on both compat transports.
const transports = {
  node: { create: (...args) => http.createServer(...args), skip: false },
  thread: { create: compat.createThreadServer, skip: false },
  local: {
    create: compat.createLocalServer,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

function get(port, path) {
  return new Promise((resolve, reject) => {
    http
      .get({ port, host: '127.0.0.1', path, agent: false }, (res) => {
        let body = ''
        res.setEncoding('utf8')
        res.on('data', (chunk) => (body += chunk))
        res.on('end', () => resolve(body))
      })
      .on('error', reject)
  })
}

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  async function listen(t, server) {
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => {
      server.closeAllConnections()
      server.close()
    })
    return server.address().port
  }

  test("the handler is the server's 'request' listener", async (t) => {
    const seen = []
    const handler = function (req, res) {
      seen.push(this === server)
      res.end('handled')
    }
    const server = create(handler)
    assert.deepStrictEqual(server.listeners('request'), [handler])
    assert.strictEqual(server.listenerCount('request'), 1)
    const port = await listen(t, server)
    assert.strictEqual(await get(port, '/'), 'handled')
    assert.deepStrictEqual(seen, [true])
  })

  test('without a handler the server has no listener, and one can be added', async (t) => {
    const server = create()
    assert.deepStrictEqual(server.listeners('request'), [])
    const calls = []
    server.on('request', (req, res) => {
      calls.push('first')
      res.write('first,')
    })
    server.on('request', (req, res) => {
      calls.push('second')
      res.end('second')
    })
    const port = await listen(t, server)
    assert.strictEqual(await get(port, '/'), 'first,second')
    assert.deepStrictEqual(calls, ['first', 'second'])
  })

  test('a handler that is taken off is not called', async (t) => {
    const calls = []
    const handler = (req, res) => {
      calls.push('handler')
      res.end('handler')
    }
    const server = create(handler)
    const port = await listen(t, server)
    assert.strictEqual(await get(port, '/'), 'handler')
    server.off('request', handler)
    server.on('request', (req, res) => {
      calls.push('other')
      res.end('other')
    })
    assert.strictEqual(await get(port, '/'), 'other')
    assert.deepStrictEqual(calls, ['handler', 'other'])
  })

  test('a library that takes the listeners over decides who answers (as engine.io does)', async (t) => {
    const calls = []
    const server = create((req, res) => {
      calls.push(`application ${req.url}`)
      res.end('the application')
    })
    // engine.io's attach()
    const listeners = server.listeners('request').slice(0)
    server.removeAllListeners('request')
    server.on('request', (req, res) => {
      if (req.url.startsWith('/library')) {
        calls.push(`library ${req.url}`)
        res.writeHead(200, { 'Content-Type': 'text/plain' })
        res.end('the library')
      } else {
        for (const listener of listeners) listener.call(server, req, res)
      }
    })
    const port = await listen(t, server)
    assert.strictEqual(await get(port, '/library/poll'), 'the library')
    assert.strictEqual(await get(port, '/page'), 'the application')
    assert.deepStrictEqual(calls, ['library /library/poll', 'application /page'])
  })

  test("a 'request' listener added with once() is called once", async (t) => {
    const calls = []
    const server = create()
    server.once('request', (req, res) => {
      calls.push('once')
      res.end('once')
    })
    const port = await listen(t, server)
    assert.strictEqual(await get(port, '/'), 'once')
    assert.strictEqual(server.listenerCount('request'), 0)
    server.on('request', (req, res) => res.end('after'))
    assert.strictEqual(await get(port, '/'), 'after')
    assert.deepStrictEqual(calls, ['once'])
  })
}
