import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import http from 'node:http'
import https from 'node:https'
import net from 'node:net'
import tls from 'node:tls'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'))
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'))
const compat = require('../compat/index.js')

// 'clientError' for what is not a request: the listener gets the socket
// and answers on it, and without a listener the client gets node:http's
// 400. On node:http itself and on both compat transports.
const transports = {
  node: { create: nodeServer, skip: false },
  thread: { create: compat.createThreadServer, skip: false },
  local: {
    create: compat.createLocalServer,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

function nodeServer(options, handler) {
  const server = (options.key ? https : http).createServer(options, handler)
  return {
    listen: (port, host) => new Promise((resolve) => server.listen(port, host, resolve)),
    close: () => {
      server.closeAllConnections()
      return new Promise((resolve) => server.close(resolve))
    },
    address: () => server.address(),
    on: (event, listener) => server.on(event, listener),
  }
}

// A raw client: `steps` are sent one after the other, each when the server
// has sent what the step before it waits for; `end` ends the client's side
// after the last one. Resolves with all the server sent once it closed
// the connection (`closed`), or after `wait` ms without it. On a
// connection the server keeps open, `until` says when all of the answer
// is there: a test that waits a fixed time for it instead fails on a
// machine that is slow that day.
function exchange(port, steps, { end = false, wait = 1500, secure = false, until = null } = {}) {
  return new Promise((resolve) => {
    const socket = secure
      ? tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false })
      : net.connect(port, '127.0.0.1')
    let text = ''
    let next = 0
    let finished = false
    const done = (closed) => {
      if (finished) return
      finished = true
      clearTimeout(timer)
      socket.destroy()
      resolve({ text, closed })
    }
    const timer = setTimeout(done, wait, false)
    const advance = () => {
      while (next < steps.length && (steps[next].after === undefined || text.includes(steps[next].after))) {
        socket.write(steps[next++].send)
        if (next === steps.length && end) socket.end()
      }
    }
    socket.on(secure ? 'secureConnect' : 'connect', advance)
    socket.on('data', (chunk) => {
      text += chunk.toString('latin1')
      advance()
      if (until?.(text)) done(false)
    })
    socket.on('close', () => done(true))
    socket.on('error', () => {})
  })
}

// `until` for the answer of start()'s handler to REQUEST
const served = { until: (text) => text.includes('served /fine'), wait: 5000 }

const REQUEST = 'GET /fine HTTP/1.1\r\nHost: example.test\r\n\r\n'
const NODE_400 = 'HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n'
const OWN_400 = 'HTTP/1.1 400 Bad Request\r\nContent-Length: 5\r\nX-From: listener\r\n\r\nnope!'

// What is not a request, with the code node:http's parser gives it
const refused = {
  'a Content-Length that is no number': {
    bytes: 'POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: abc\r\n\r\nxxxxxxxx',
    code: 'HPE_INVALID_CONTENT_LENGTH',
  },
  'a header line without a colon': {
    bytes: 'GET / HTTP/1.1\r\nHost example.test\r\n\r\n',
    code: 'HPE_INVALID_HEADER_TOKEN',
  },
  'a version that is none': { bytes: 'GET / HTTP/3.1\r\nHost: example.test\r\n\r\n', code: 'HPE_INVALID_VERSION' },
}
const BAD = refused['a header line without a colon'].bytes
// node:http knows its methods; hyper takes any token for one, so on the
// compat servers this one is refused by the layer itself, which answers
// through the response it has: the same answer, with hyper's header lines
const UNKNOWN_METHOD = 'OOOOPS / HTTP/1.1\r\nHost: example.test\r\n\r\n'

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  async function start(t, options = {}) {
    const requests = []
    const server = create(options, (req, res) => {
      requests.push(req.url)
      res.end(`served ${req.url}`)
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return { server, port: server.address().port, requests }
  }

  // The 'clientError' events of a server, answered with `answer`
  function listen(server, answer = (err, socket) => socket.end(OWN_400)) {
    const errors = []
    server.on('clientError', (err, socket) => {
      errors.push(err)
      answer(err, socket)
    })
    return errors
  }

  // The listener's answer to a head over the limit. The local transport
  // hears of it with the request, and answers through its response (see
  // UNKNOWN_METHOD)
  function listenerAnswered(text) {
    assert.match(text, /HTTP\/1\.1 400 Bad Request\r\n/)
    assert.match(text, /\r\nx-from: listener\r\n/i)
    assert.ok(text.endsWith('\r\n\r\nnope!'), text)
  }

  // node:http tells of some of them more than once
  function overflowed(errors) {
    if (name === 'node') assert.ok(errors.length >= 1)
    else assert.strictEqual(errors.length, 1)
    assert.strictEqual(errors[0].code, 'HPE_HEADER_OVERFLOW')
  }

  for (const [what, { bytes, code }] of Object.entries(refused)) {
    test(`${what}: without a listener the client gets node:http's 400`, async (t) => {
      const { port, requests } = await start(t)
      const { text, closed } = await exchange(port, [{ send: bytes }])
      assert.strictEqual(text, NODE_400)
      assert.ok(closed, 'the connection is closed')
      assert.deepStrictEqual(requests, [])
    })

    test(`${what}: a 'clientError' listener answers on the socket`, async (t) => {
      const { server, port, requests } = await start(t)
      const errors = listen(server)
      const { text, closed } = await exchange(port, [{ send: bytes }])
      assert.strictEqual(text, OWN_400)
      assert.ok(closed, 'the connection is closed')
      assert.strictEqual(errors.length, 1)
      assert.ok(errors[0] instanceof Error)
      assert.strictEqual(errors[0].code, code)
      assert.deepStrictEqual(requests, [])
    })
  }

  test('a method node:http does not know: 400, or what the listener answers', async (t) => {
    {
      const { port, requests } = await start(t)
      const { text, closed } = await exchange(port, [{ send: UNKNOWN_METHOD }])
      assert.match(text, /^HTTP\/1\.1 400 Bad Request\r\n/)
      assert.match(text, /\r\nconnection: close\r\n/i)
      assert.ok(closed)
      assert.deepStrictEqual(requests, [])
    }
    {
      const { server, port, requests } = await start(t)
      const errors = listen(server)
      const { text, closed } = await exchange(port, [{ send: UNKNOWN_METHOD }])
      assert.match(text, /^HTTP\/1\.1 400 Bad Request\r\n/)
      assert.match(text, /\r\nx-from: listener\r\n/i)
      assert.ok(text.endsWith('\r\n\r\nnope!'), text)
      assert.ok(closed)
      assert.strictEqual(errors.length, 1)
      assert.strictEqual(errors[0].code, 'HPE_INVALID_METHOD')
      assert.deepStrictEqual(requests, [])
    }
  })

  test('bytes that are no request, and then the end: without a listener a 400', async (t) => {
    const { port } = await start(t)
    const { text, closed } = await exchange(port, [{ send: 'oooops!' }], { end: true })
    assert.strictEqual(text, NODE_400)
    assert.ok(closed)
  })

  test('bytes that are no request, and then the end: the listener answers', async (t) => {
    const { server, port } = await start(t)
    const errors = listen(server)
    const { text, closed } = await exchange(port, [{ send: 'oooops!' }], { end: true })
    assert.strictEqual(text, OWN_400)
    assert.ok(closed)
    assert.strictEqual(errors.length, 1)
    assert.match(errors[0].code, /^HPE_/)
  })

  test('a request head cut short by the end of the connection is a client error', async (t) => {
    const { server, port, requests } = await start(t)
    const errors = listen(server)
    const { text, closed } = await exchange(port, [{ send: 'GET /cut HTTP/1.1\r\nHost: exam' }], { end: true })
    assert.strictEqual(text, OWN_400)
    assert.ok(closed)
    assert.strictEqual(errors.length, 1)
    assert.strictEqual(errors[0].code, 'HPE_INVALID_EOF_STATE')
    assert.deepStrictEqual(requests, [])
  })

  test('a connection that sends nothing and ends is no client error', async (t) => {
    const { server, port } = await start(t)
    const errors = listen(server)
    const { text, closed } = await exchange(port, [], { end: true })
    await new Promise((resolve) => {
      const socket = net.connect(port, '127.0.0.1', () => socket.end())
      socket.on('close', resolve)
      socket.on('error', resolve)
      socket.resume()
    })
    await sleep(50)
    assert.strictEqual(text, '')
    assert.ok(!closed || text === '')
    assert.deepStrictEqual(errors, [])
  })

  test('the socket of the listener: writable, and its writes go out as they are', async (t) => {
    const { server, port } = await start(t)
    const seen = []
    listen(server, (err, socket) => {
      seen.push(socket.writable, socket.destroyed, typeof socket.write, typeof socket.end, typeof socket.destroy)
      socket.write('HTTP/1.1 418 Teapot\r\n')
      socket.write('Content-Length: 3\r\n\r\n')
      socket.write('tea')
      socket.destroy(err)
    })
    const { text, closed } = await exchange(port, [{ send: BAD }])
    assert.strictEqual(text, 'HTTP/1.1 418 Teapot\r\nContent-Length: 3\r\n\r\ntea')
    assert.ok(closed)
    assert.deepStrictEqual(seen, [true, false, 'function', 'function', 'function'])
  })

  test('a listener that destroys the socket: the client gets nothing', async (t) => {
    const { server, port } = await start(t)
    const errors = listen(server, (err, socket) => socket.destroy())
    const { text, closed } = await exchange(port, [{ send: BAD }])
    assert.strictEqual(text, '')
    assert.ok(closed, 'the connection is closed')
    assert.strictEqual(errors.length, 1)
  })

  test('a connection that served a request gets the same treatment', async (t) => {
    const { server, port, requests } = await start(t)
    const errors = listen(server)
    const { text, closed } = await exchange(port, [
      { send: REQUEST },
      { send: refused['a header line without a colon'].bytes, after: 'served /fine' },
    ])
    assert.match(text, /^HTTP\/1\.1 200 OK\r\n/)
    assert.ok(text.includes('served /fine'))
    assert.ok(text.endsWith(OWN_400), text)
    assert.ok(closed)
    assert.strictEqual(errors.length, 1)
    assert.strictEqual(errors[0].code, 'HPE_INVALID_HEADER_TOKEN')
    assert.deepStrictEqual(requests, ['/fine'])
  })

  // node:http answers a client error as soon as its parser meets it,
  // whatever it still owes the requests before: what the client gets of
  // them depends on timing. Here they are answered first. What holds for
  // both: the first response arrives, the error is told once, and the
  // connection closes.
  test('what is no request behind pipelined requests', async (t) => {
    const { server, port, requests } = await start(t)
    const errors = listen(server)
    const second = REQUEST.replace('/fine', '/too')
    const { text, closed } = await exchange(port, [{ send: `${REQUEST}${second}${BAD}` }])
    assert.match(text, /^HTTP\/1\.1 200 OK\r\n/)
    assert.ok(text.includes('served /fine'), text)
    assert.ok(text.endsWith(OWN_400), text)
    assert.ok(closed)
    assert.strictEqual(errors.length, 1)
    assert.strictEqual(requests[0], '/fine')
    if (name !== 'node') {
      assert.ok(text.indexOf('served /fine') < text.indexOf('served /too'), text)
      assert.strictEqual(text.split('HTTP/1.1 ').length - 1, 3, text)
      assert.deepStrictEqual(requests, ['/fine', '/too'])
    }
  })

  test('the same behind pipelined requests without a listener', async (t) => {
    const { port } = await start(t)
    const { text, closed } = await exchange(port, [{ send: `${REQUEST}${BAD}` }])
    assert.match(text, /^HTTP\/1\.1 200 OK\r\n/)
    assert.ok(text.includes('served /fine'), text)
    assert.ok(closed)
    if (name !== 'node') assert.ok(text.endsWith(NODE_400), text)
  })

  test('a head over maxHeaderSize: 431 without a listener, HPE_HEADER_OVERFLOW with one', async (t) => {
    // Over the default limit of 16 KiB. The local transport hears of it
    // with the request, and answers through its response (see
    // UNKNOWN_METHOD)
    const large = `GET /large HTTP/1.1\r\nHost: example.test\r\nX-Large: ${'x'.repeat(20_000)}\r\n\r\n`
    {
      const { port, requests } = await start(t)
      const { text, closed } = await exchange(port, [{ send: large }])
      assert.match(text, /^HTTP\/1\.1 431 Request Header Fields Too Large\r\n/)
      assert.match(text, /\r\nconnection: close\r\n/i)
      assert.ok(closed)
      assert.deepStrictEqual(requests, [])
    }
    {
      const { server, port, requests } = await start(t)
      const errors = listen(server)
      const { text, closed } = await exchange(port, [{ send: large }])
      assert.match(text, /^HTTP\/1\.1 400 Bad Request\r\n/)
      assert.match(text, /\r\nx-from: listener\r\n/i)
      assert.ok(text.endsWith('\r\n\r\nnope!'), text)
      assert.ok(closed)
      assert.strictEqual(errors.length, 1)
      assert.strictEqual(errors[0].code, 'HPE_HEADER_OVERFLOW')
      assert.deepStrictEqual(requests, [])
    }
  })

  // A head far over the limit, which a server reads as far as its buffer
  // goes and no further: the answer may be lost to the reset that follows
  // closing a connection with unread bytes. What holds for all: the
  // request is not served, and the connection closes.
  for (const size of [100_000, 300_000, 900_000]) {
    test(`a head of ${size} bytes is not served`, async (t) => {
      const large = `GET /large HTTP/1.1\r\nHost: example.test\r\nX-Large: ${'x'.repeat(size)}\r\n\r\n`
      {
        const { port, requests } = await start(t)
        const { text, closed } = await exchange(port, [{ send: large }], { wait: 5000 })
        assert.ok(closed)
        assert.ok(!text.includes('served'), text)
        if (text !== '') assert.match(text, /^HTTP\/1\.1 431 Request Header Fields Too Large\r\n/)
        assert.deepStrictEqual(requests, [])
      }
      {
        const { server, port, requests } = await start(t)
        const errors = listen(server)
        const { text, closed } = await exchange(port, [{ send: large }], { wait: 5000 })
        assert.ok(closed)
        if (text !== '') listenerAnswered(text)
        overflowed(errors)
        assert.deepStrictEqual(requests, [])
      }
    })
  }

  test('a head over maxHeaderSize behind pipelined requests', async (t) => {
    const large = `GET /large HTTP/1.1\r\nHost: example.test\r\nX-Large: ${'x'.repeat(20_000)}\r\n\r\n`
    {
      const { port, requests } = await start(t)
      const { text, closed } = await exchange(port, [{ send: `${REQUEST}${large}` }])
      assert.match(text, /^HTTP\/1\.1 200 OK\r\n/)
      assert.ok(text.includes('served /fine'), text)
      assert.ok(closed)
      assert.deepStrictEqual(requests, ['/fine'])
      if (name !== 'node') assert.ok(text.includes('HTTP/1.1 431 Request Header Fields Too Large\r\n'), text)
    }
    {
      const { server, port, requests } = await start(t)
      const errors = listen(server)
      const { text, closed } = await exchange(port, [{ send: `${REQUEST}${large}` }])
      assert.match(text, /^HTTP\/1\.1 200 OK\r\n/)
      assert.ok(text.includes('served /fine'), text)
      listenerAnswered(text)
      assert.ok(closed)
      overflowed(errors)
      assert.deepStrictEqual(requests, ['/fine'])
    }
  })

  test('a head over maxHeaderSize with a body: not served', async (t) => {
    const head = `POST /large HTTP/1.1\r\nHost: example.test\r\nContent-Length: 50000\r\nX-Large: ${'x'.repeat(20_000)}\r\n\r\n`
    const { server, port, requests } = await start(t)
    const errors = listen(server)
    const { text, closed } = await exchange(port, [{ send: head + 'b'.repeat(50_000) }], { wait: 5000 })
    assert.ok(closed)
    if (text !== '') listenerAnswered(text)
    overflowed(errors)
    assert.deepStrictEqual(requests, [])
  })

  test('the server serves its other connections as before', async (t) => {
    const { server, port, requests } = await start(t)
    listen(server)
    const [bad, good, worse] = await Promise.all([
      exchange(port, [{ send: BAD }]),
      exchange(port, [{ send: REQUEST }], served),
      exchange(port, [{ send: 'oooops!' }], { end: true }),
    ])
    assert.strictEqual(bad.text, OWN_400)
    assert.strictEqual(worse.text, OWN_400)
    assert.match(good.text, /^HTTP\/1\.1 200 OK\r\n/)
    assert.ok(good.text.includes('served /fine'))
    const after = await exchange(port, [{ send: REQUEST }], served)
    assert.ok(after.text.includes('served /fine'))
    assert.deepStrictEqual(requests, ['/fine', '/fine'])
  })

  test('a response that looks like a refusal is the response all the same', async (t) => {
    // What the handler answers is never taken for an answer to refuse a
    // request, whatever it says and however it is written
    const server = create({}, (req, res) => {
      if (req.url === '/400') {
        res.writeHead(400, { 'Content-Length': 50 })
        res.write('HTTP/1.1 400 Bad Request\r\n')
        setTimeout(() => res.end('HTTP/1.1 400 Bad Request'), 20)
      } else {
        res.end('fine')
      }
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const errors = listen(server)
    const { port } = server.address()
    const pipelined = 'GET /400 HTTP/1.1\r\nHost: example.test\r\n\r\nGET /after HTTP/1.1\r\nHost: example.test\r\n\r\n'
    const { text } = await exchange(port, [{ send: pipelined }], { until: (text) => text.endsWith('fine'), wait: 5000 })
    assert.match(text, /^HTTP\/1\.1 400 Bad Request\r\n/)
    assert.ok(text.includes('\r\n\r\nHTTP/1.1 400 Bad Request\r\nHTTP/1.1 400 Bad Request'), text)
    assert.ok(text.endsWith('fine'), text)
    assert.deepStrictEqual(errors, [])
  })

  test('over TLS: the listener answers what is no request', async (t) => {
    const { server, port } = await start(t, { key, cert })
    const errors = listen(server)
    const { text, closed } = await exchange(port, [{ send: BAD }], { secure: true })
    assert.strictEqual(text, OWN_400)
    assert.ok(closed)
    assert.strictEqual(errors.length, 1)
    assert.strictEqual(errors[0].code, 'HPE_INVALID_HEADER_TOKEN')
  })

  test('over TLS: without a listener the client gets the 400', async (t) => {
    const { port } = await start(t, { key, cert })
    const { text, closed } = await exchange(port, [{ send: 'oooops!' }], { end: true, secure: true })
    assert.strictEqual(text, NODE_400)
    assert.ok(closed)
  })
}
