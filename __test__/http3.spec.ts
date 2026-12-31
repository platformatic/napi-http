import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect as http2Connect } from 'node:http2'
import https from 'node:https'
import { readFileSync } from 'node:fs'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import { setTimeout as sleep } from 'node:timers/promises'

import { createServer as threadServer } from '../lib/batched.js'
import { connect } from '../http3.js'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// HTTP/3, on both transports: `http3: true` next to key and cert. The
// server then listens on the UDP port of the same number as its TCP port,
// and tells HTTP/1.1 and HTTP/2 clients so (Alt-Svc). The client is the
// addon's own (http3.js): Node.js has none.

const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')

// Every test runs on both transports
const transports = [
  { name: 'thread', createServer: threadServer, compatServer: compat.createThreadServer, skip: false as const },
  {
    name: 'local',
    createServer: (handler, options?) => require('../lib/local-batched.js').createLocalBatchedServer(handler, options),
    compatServer: compat.createLocalServer,
    skip: process.platform === 'win32' && ('LocalEventLoop transports are Unix-only' as const),
  },
]

for (const { name, createServer, compatServer, skip } of transports) {
  // The sessions a test opened, closed ahead of its server: a server that
  // closes waits a moment for the clients it just answered to leave
  const sessions = new WeakMap()

  function cleanup(t, close) {
    const opened = []
    sessions.set(t, opened)
    t.after(async () => {
      await Promise.all(opened.map((session) => session.close()))
      await close()
    })
  }

  async function start(t, handler, options = {}) {
    const server = createServer(handler, { key, cert, http3: true, ...options })
    await server.listen(0, '127.0.0.1')
    cleanup(t, () => server.close())
    return { server, port: server.address().port }
  }

  async function open(t, port, options = {}) {
    const session = await connect({ host: '127.0.0.1', port, servername: 'localhost', ca, ...options })
    sessions.get(t).push(session)
    return session
  }

  function httpsGet(port, path) {
    return new Promise((resolve, reject) => {
      https
        .get({ port, host: '127.0.0.1', path, ca, servername: 'localhost', agent: false }, (res) => {
          let body = ''
          res.setEncoding('utf8')
          res.on('data', (chunk) => (body += chunk))
          res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body }))
        })
        .on('error', reject)
    })
  }

  test(`${name}: a GET over HTTP/3`, { skip }, async (t) => {
    const seen = []
    const { port } = await start(t, (req, res) => {
      seen.push({ version: req.httpVersion, method: req.method, url: req.url, headers: req.headers })
      res.statusCode = 201
      res.setHeader('Content-Type', 'text/plain')
      res.setHeader('X-Answer', '42')
      res.end('hello over QUIC')
    })
    const session = await open(t, port)
    const res = await session.request({ path: '/hello?x=1', headers: { 'x-question': 'six by nine' } })

    assert.strictEqual(res.status, 201)
    assert.strictEqual(await res.body.text(), 'hello over QUIC')
    assert.strictEqual(res.headers['content-type'], 'text/plain')
    assert.strictEqual(res.headers['x-answer'], '42')
    assert.strictEqual(res.headers['content-length'], '15')
    assert.ok(!Number.isNaN(Date.parse(res.headers.date)), `a Date header: ${res.headers.date}`)

    assert.strictEqual(seen.length, 1)
    assert.strictEqual(seen[0].version, '3.0')
    assert.strictEqual(seen[0].method, 'GET')
    assert.strictEqual(seen[0].url, '/hello?x=1')
    assert.strictEqual(seen[0].headers['x-question'], 'six by nine')
    assert.strictEqual(seen[0].headers.host, `localhost:${port}`)
  })

  test(`${name}: a request body arrives whole, and is echoed`, { skip }, async (t) => {
    const { port } = await start(t, (req, res) => {
      const chunks = []
      req.on('data', (chunk) => chunks.push(chunk))
      req.on('end', () => {
        const body = Buffer.concat(chunks)
        res.setHeader('X-Received', String(body.length))
        res.end(body)
      })
    })
    const session = await open(t, port)
    for (const size of [0, 1, 70_000, 3_000_000]) {
      const sent = Buffer.alloc(size, size % 251)
      const res = await session.request({ method: 'POST', path: '/echo', body: sent })
      assert.strictEqual(res.status, 200)
      assert.strictEqual(res.headers['x-received'], String(size))
      assert.ok((await res.body.bytes()).equals(sent), `the ${size} bytes came back`)
    }
  })

  test(`${name}: a streamed response arrives whole`, { skip }, async (t) => {
    const { port } = await start(t, async (req, res) => {
      res.setHeader('Content-Type', 'text/plain')
      for (let i = 0; i < 5; i++) {
        res.write(`chunk ${i};`)
        await sleep(5)
      }
      res.end('done')
    })
    const session = await open(t, port)
    const res = await session.request({ path: '/stream' })
    assert.strictEqual(res.status, 200)
    assert.strictEqual(await res.body.text(), 'chunk 0;chunk 1;chunk 2;chunk 3;chunk 4;done')
    assert.strictEqual(res.headers['content-length'], undefined)
    assert.strictEqual(res.headers['transfer-encoding'], undefined)
  })

  test(`${name}: a large response arrives whole`, { skip }, async (t) => {
    const large = Buffer.alloc(5_000_000)
    for (let i = 0; i < large.length; i += 4) large.writeUInt32LE(i, i)
    const { port } = await start(t, (req, res) => res.end(large))
    const session = await open(t, port)
    const res = await session.request({ path: '/large' })
    const body = await res.body.bytes()
    assert.strictEqual(body.length, large.length)
    assert.ok(body.equals(large))
  })

  test(`${name}: requests of one connection are served at the same time`, { skip }, async (t) => {
    const order = []
    const { port } = await start(t, async (req, res) => {
      const n = Number(req.url.slice(1))
      // The first asked is the last answered
      await sleep(n === 0 ? 150 : 5)
      order.push(n)
      res.end(`answer ${n}`)
    })
    const session = await open(t, port)
    const answers = await Promise.all(Array.from({ length: 50 }, (_, n) => session.request({ path: `/${n}` })))
    assert.deepStrictEqual(
      await Promise.all(answers.map((res) => res.body.text())),
      Array.from({ length: 50 }, (_, n) => `answer ${n}`),
    )
    assert.strictEqual(order.at(-1), 0)
  })

  test(`${name}: HEAD, 204 and 304 have no body`, { skip }, async (t) => {
    const { port } = await start(t, (req, res) => {
      if (req.url === '/204') res.statusCode = 204
      if (req.url === '/304') res.statusCode = 304
      if (req.method === 'HEAD') res.setHeader('Content-Length', '11')
      res.end(req.method === 'HEAD' ? undefined : req.url === '/' ? 'hello world' : undefined)
    })
    const session = await open(t, port)

    const head = await session.request({ method: 'HEAD', path: '/' })
    assert.strictEqual(head.status, 200)
    assert.strictEqual(head.headers['content-length'], '11')
    assert.strictEqual((await head.body.bytes()).length, 0)

    for (const status of [204, 304]) {
      const res = await session.request({ path: `/${status}` })
      assert.strictEqual(res.status, status)
      assert.strictEqual((await res.body.bytes()).length, 0)
    }
    // The connection is still good
    assert.strictEqual(await (await session.request({ path: '/' })).body.text(), 'hello world')
  })

  test(`${name}: headers of the connection do not leave on HTTP/3`, { skip }, async (t) => {
    const { port } = await start(t, (req, res) => {
      res.setHeader('Connection', 'keep-alive')
      res.setHeader('Keep-Alive', 'timeout=5')
      res.setHeader('X-Kept', 'yes')
      res.end('ok')
    })
    const session = await open(t, port)
    const res = await session.request({ path: '/' })
    assert.strictEqual(res.status, 200)
    assert.strictEqual(res.headers.connection, undefined)
    assert.strictEqual(res.headers['keep-alive'], undefined)
    assert.strictEqual(res.headers['x-kept'], 'yes')
  })

  test(`${name}: the certificate is checked, unless told otherwise`, { skip }, async (t) => {
    const { port } = await start(t, (req, res) => res.end('ok'))
    // No CA given: the test CA is not one the system knows
    await assert.rejects(connect({ host: '127.0.0.1', port, servername: 'localhost', timeout: 3000 }))
    // The certificate is for localhost
    await assert.rejects(connect({ host: '127.0.0.1', port, servername: 'example.com', ca, timeout: 3000 }))

    const session = await open(t, port, { servername: undefined, ca: undefined, rejectUnauthorized: false })
    assert.strictEqual(await (await session.request({ path: '/' })).body.text(), 'ok')
  })

  test(`${name}: the same port serves HTTP/1.1 and HTTP/2 over TCP, which advertise HTTP/3`, { skip }, async (t) => {
    const { port } = await start(t, (req, res) => {
      if (req.url === '/own') res.setHeader('Alt-Svc', 'clear')
      res.end(`HTTP/${req.httpVersion}`)
    })

    const h1 = await httpsGet(port, '/')
    assert.strictEqual(h1.body, 'HTTP/1.1')
    assert.strictEqual(h1.headers['alt-svc'], `h3=":${port}"; ma=86400`)

    const h2 = http2Connect(`https://localhost:${port}`, { ca })
    const answer = await new Promise((resolve, reject) => {
      const req = h2.request({ ':path': '/' })
      let headers
      let body = ''
      req.setEncoding('utf8')
      req.on('response', (h) => (headers = h))
      req.on('data', (chunk) => (body += chunk))
      req.on('end', () => resolve({ headers, body }))
      req.on('error', reject)
      req.end()
    })
    h2.close()
    assert.strictEqual(answer.body, 'HTTP/2.0')
    assert.strictEqual(answer.headers['alt-svc'], `h3=":${port}"; ma=86400`)

    // What the handler says wins
    assert.strictEqual((await httpsGet(port, '/own')).headers['alt-svc'], 'clear')

    // HTTP/3 itself has nothing to advertise
    const session = await open(t, port)
    const h3 = await session.request({ path: '/' })
    assert.strictEqual(await h3.body.text(), 'HTTP/3.0')
    assert.strictEqual(h3.headers['alt-svc'], undefined)
  })

  test(`${name}: without the option there is no HTTP/3 and no Alt-Svc`, { skip }, async (t) => {
    const server = createServer((req, res) => res.end('ok'), { key, cert })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const { port } = server.address()

    assert.strictEqual((await httpsGet(port, '/')).headers['alt-svc'], undefined)
    await assert.rejects(connect({ host: '127.0.0.1', port, servername: 'localhost', ca, timeout: 500 }))
  })

  test(`${name}: http3 needs a key and a certificate`, { skip }, () => {
    assert.throws(() => createServer(() => {}, { http3: true }), /http3 needs key and cert/)
  })

  test(`${name}: a client that goes away aborts its request`, { skip }, async (t) => {
    const seen = []
    let arrived
    const arrival = new Promise((resolve) => (arrived = resolve))
    let closed
    const closing = new Promise((resolve) => (closed = resolve))
    const { port } = await start(t, (req, res) => {
      req.on('aborted', () => seen.push('aborted'))
      res.on('close', () => {
        seen.push('response closed')
        closed()
      })
      arrived()
    })
    const session = await open(t, port)
    const pending = session.request({ path: '/never' })
    pending.catch(() => {})
    await arrival
    await session.close()
    await closing
    assert.deepStrictEqual(seen, ['aborted', 'response closed'])
    await assert.rejects(pending)
  })

  test(`${name}: close() lets the request in flight finish, then the port is free`, { skip }, async (t) => {
    let arrived
    const arrival = new Promise((resolve) => (arrived = resolve))
    const server = createServer(
      async (req, res) => {
        arrived()
        await sleep(200)
        res.end('finished')
      },
      { key, cert, http3: true },
    )
    await server.listen(0, '127.0.0.1')
    const { port } = server.address()

    const session = await connect({ host: '127.0.0.1', port, servername: 'localhost', ca })
    t.after(() => session.close())
    const pending = session.request({ path: '/slow' })
    await arrival
    const closing = server.close()
    assert.strictEqual(await (await pending).body.text(), 'finished')
    await closing

    // New connections are not taken, and the connection that was open is over
    await assert.rejects(connect({ host: '127.0.0.1', port, servername: 'localhost', ca, timeout: 500 }))
    await assert.rejects(session.request({ path: '/again' }))
  })

  test(`${name}: a request body over maxBodyBytes is answered 413`, { skip }, async (t) => {
    const { port } = await start(
      t,
      (req, res) => {
        req.on('data', () => {})
        req.on('end', () => res.end('ok'))
      },
      { maxBodyBytes: 1000 },
    )
    const session = await open(t, port)
    const res = await session.request({ method: 'POST', path: '/', body: Buffer.alloc(5000) })
    assert.strictEqual(res.status, 413)
    assert.strictEqual((await session.request({ method: 'POST', path: '/', body: Buffer.alloc(500) })).status, 200)
  })

  test(`${name}: the node:http compat server speaks HTTP/3 too`, { skip }, async (t) => {
    const server = compatServer({ key, cert, http3: true }, (req, res) => {
      const chunks = []
      req.on('data', (chunk) => chunks.push(chunk))
      req.on('end', () => {
        res.writeHead(200, { 'Content-Type': 'application/json', 'Set-Cookie': ['a=1', 'b=2'] })
        res.end(
          JSON.stringify({
            version: req.httpVersion,
            major: req.httpVersionMajor,
            method: req.method,
            url: req.url,
            host: req.headers.host,
            body: Buffer.concat(chunks).toString(),
          }),
        )
      })
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    cleanup(t, () => new Promise((resolve) => server.close(resolve)))
    const { port } = server.address()

    const session = await open(t, port)
    const res = await session.request({ method: 'PUT', path: '/thing', body: Buffer.from('a body') })
    assert.strictEqual(res.status, 200)
    assert.strictEqual(res.headers['content-type'], 'application/json')
    assert.deepStrictEqual(res.headers['set-cookie'], ['a=1', 'b=2'])
    assert.strictEqual(res.headers.connection, undefined)
    assert.deepStrictEqual(await res.body.json(), {
      version: '3.0',
      major: 3,
      method: 'PUT',
      url: '/thing',
      host: `localhost:${port}`,
      body: 'a body',
    })
  })

  test(`${name}: a response destroyed in the middle of its body fails the request`, { skip }, async (t) => {
    const server = compatServer({ key, cert, http3: true }, (req, res) => {
      if (req.url === '/broken') {
        res.write('the first half')
        setTimeout(() => res.destroy(), 30)
      } else res.end('whole')
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    cleanup(t, () => new Promise((resolve) => server.close(resolve)))
    const session = await open(t, server.address().port)

    await assert.rejects(async () => (await session.request({ path: '/broken' })).body.text())
    // The stream was reset, not the connection
    assert.strictEqual(await (await session.request({ path: '/' })).body.text(), 'whole')
  })

  test(`${name}: closeAllConnections() drops the HTTP/3 requests in flight`, { skip }, async (t) => {
    const seen = []
    let arrived
    const arrival = new Promise((resolve) => (arrived = resolve))
    const server = compatServer({ key, cert, http3: true }, (req, res) => {
      res.on('close', () => seen.push(`closed, ended: ${res.writableEnded}`))
      arrived()
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    cleanup(t, () => {})
    const session = await open(t, server.address().port)

    const pending = session.request({ path: '/never' })
    pending.catch(() => {})
    await arrival
    const closed = new Promise((resolve) => server.close(resolve))
    server.closeAllConnections()
    await assert.rejects(pending)
    await closed
    assert.deepStrictEqual(seen, ['closed, ended: false'])
  })

  test(`${name}: several connections at once, each with requests of its own`, { skip }, async (t) => {
    const { port } = await start(t, (req, res) => res.end(`for ${req.headers['x-client']} ${req.url}`))
    const clients = await Promise.all(Array.from({ length: 8 }, () => open(t, port)))
    const answers = await Promise.all(
      clients.flatMap((session, c) =>
        Array.from({ length: 10 }, (_, n) => session.request({ path: `/${n}`, headers: { 'x-client': String(c) } })),
      ),
    )
    assert.deepStrictEqual(
      await Promise.all(answers.map((res) => res.body.text())),
      Array.from({ length: 8 }, (_, c) => Array.from({ length: 10 }, (_, n) => `for ${c} /${n}`)).flat(),
    )
  })
}
