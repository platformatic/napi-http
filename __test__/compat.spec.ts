import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { spawnSync } from 'node:child_process'
import http from 'node:http'
import https from 'node:https'
import net from 'node:net'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { Readable, pipeline } from 'node:stream'

const require = createRequire(import.meta.url)
const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'))
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'))
const compat = require('../compat/index.js')

// node:http request/response objects on both batched transports. The
// LocalEventLoop one is Unix-only. The same tests run against node:http
// itself, to check they describe node:http behavior.
const transports = {
  node: { create: nodeServer, classes: http, skip: false },
  thread: { create: compat.createServer, classes: compat, skip: false },
  local: {
    create: compat.createLocalServer,
    classes: compat,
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

for (const [name, { create, classes, skip }] of Object.entries(transports)) {
  const test = (title, fn, { only = null } = {}) =>
    baseTest(`${name}: ${title}`, { skip: skip || (only !== null && !only.includes(name) && `${only} only`) }, fn)

  async function start(t, handler, options = {}) {
    const server = create(options, handler)
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return { server, url: `http://127.0.0.1:${server.address().port}` }
  }

  test('req is a Readable IncomingMessage and res a ServerResponse', async (t) => {
    let seen
    const { url } = await start(t, (req, res) => {
      seen = {
        readable: req instanceof Readable,
        incoming: req instanceof classes.IncomingMessage,
        response: res instanceof classes.ServerResponse,
        method: req.method,
        url: req.url,
        httpVersion: req.httpVersion,
        major: req.httpVersionMajor,
        minor: req.httpVersionMinor,
        complete: req.complete,
      }
      res.end('ok')
    })

    const response = await fetch(`${url}/a?b=c`)
    assert.strictEqual(await response.text(), 'ok')
    assert.deepStrictEqual(seen, {
      readable: true,
      incoming: true,
      response: true,
      method: 'GET',
      url: '/a?b=c',
      httpVersion: '1.1',
      major: 1,
      minor: 1,
      complete: false,
    })
  })

  test('req.headers merges duplicates like node:http', async (t) => {
    let headers, distinct
    const { url } = await start(t, (req, res) => {
      headers = req.headers
      distinct = req.headersDistinct
      res.end()
    })

    const { port } = new URL(url)
    await rawRequest(
      Number(port),
      'GET / HTTP/1.1\r\nHost: x\r\nAccept: a\r\nACCEPT: b\r\nCookie: c=1\r\nCookie: d=2\r\n' +
        'Content-Type: one\r\nContent-Type: two\r\nConnection: close\r\n\r\n',
    )
    assert.strictEqual(headers.accept, 'a, b')
    assert.strictEqual(headers.cookie, 'c=1; d=2')
    assert.strictEqual(headers['content-type'], 'one')
    assert.deepStrictEqual(distinct.accept, ['a', 'b'])
  })

  test('request header values are latin1 strings, whatever their bytes', async (t) => {
    let seen
    const { server } = await start(t, (req, res) => {
      seen = { headers: req.headers, raw: req.rawHeaders }
      res.end('ok')
    })
    const values = {
      // UTF-8 for "café ✓": one char per byte on node:http
      'x-utf8': Buffer.from('café ✓'),
      // A byte that is no UTF-8
      'x-latin1': Buffer.from([0x63, 0x61, 0x66, 0xe9]),
      'x-plain': Buffer.from('plain'),
      // Longer than what the transports remember of a value
      'x-long': Buffer.from('é'.repeat(100)),
    }
    for (let round = 0; round < 2; round++) {
      const socket = net.connect(server.address().port, '127.0.0.1')
      socket.write('GET / HTTP/1.1\r\nhost: test\r\nconnection: close\r\n')
      for (const [name, value] of Object.entries(values)) {
        socket.write(Buffer.concat([Buffer.from(`${name}: `), value, Buffer.from('\r\n')]))
      }
      // Not end(): the response comes on a connection that is still open
      socket.write('\r\n')
      for await (const _ of socket);
      for (const [name, value] of Object.entries(values)) {
        assert.strictEqual(seen.headers[name], value.toString('latin1'), name)
        assert.strictEqual(seen.raw[seen.raw.indexOf(name) + 1], value.toString('latin1'), name)
      }
    }
  })

  test('the progressive header API and writeHead', async (t) => {
    let state
    const { url } = await start(t, (req, res) => {
      res.setHeader('X-Number', 42)
      res.setHeader('Set-Cookie', ['a=1', 'b=2'])
      res.appendHeader('x-list', 'one')
      res.appendHeader('x-list', 'two')
      state = {
        number: res.getHeader('x-number'),
        names: res.getHeaderNames(),
        raw: res.getRawHeaderNames(),
        has: res.hasHeader('X-NUMBER'),
        sentBefore: res.headersSent,
      }
      res.writeHead(202, 'Accepted It', { 'Content-Type': 'text/plain' })
      state.sentAfter = res.headersSent
      state.statusMessage = res.statusMessage
      res.end('done')
    })

    const response = await fetch(url)
    assert.strictEqual(response.status, 202)
    assert.strictEqual(response.headers.get('x-number'), '42')
    assert.deepStrictEqual(response.headers.getSetCookie(), ['a=1', 'b=2'])
    assert.strictEqual(response.headers.get('x-list'), 'one, two')
    assert.strictEqual(response.headers.get('content-type'), 'text/plain')
    assert.strictEqual(await response.text(), 'done')
    assert.deepStrictEqual(state, {
      number: 42,
      names: ['x-number', 'set-cookie', 'x-list'],
      raw: ['X-Number', 'Set-Cookie', 'x-list'],
      has: true,
      sentBefore: false,
      sentAfter: true,
      statusMessage: 'Accepted It',
    })
  })

  test('writeHead with a raw header array', async (t) => {
    const { url } = await start(t, (req, res) => {
      res.writeHead(200, ['X-A', '1', 'X-A', '2', 'Content-Type', 'text/html'])
      res.end('<p>')
    })

    const response = await fetch(url)
    assert.strictEqual(response.headers.get('x-a'), '1, 2')
    assert.strictEqual(response.headers.get('content-type'), 'text/html')
    assert.strictEqual(await response.text(), '<p>')
  })

  test('throws the node:http errors', async (t) => {
    const errors = {}
    const { url } = await start(t, (req, res) => {
      try {
        res.setHeader('bad name', 'x')
      } catch (err) {
        errors.name = err.code
      }
      try {
        res.setHeader('x-bad', 'a\nb')
      } catch (err) {
        errors.value = err.code
      }
      try {
        res.writeHead(1000)
      } catch (err) {
        errors.status = err.code
      }
      res.end('x')
      try {
        res.setHeader('x-late', '1')
      } catch (err) {
        errors.sent = err.code
      }
      res.on('error', (err) => {
        errors.afterEnd = err.code
      })
      res.write('more')
    })

    assert.strictEqual(await (await fetch(url)).text(), 'x')
    await new Promise((resolve) => setTimeout(resolve, 20))
    assert.deepStrictEqual(errors, {
      name: 'ERR_INVALID_HTTP_TOKEN',
      value: 'ERR_INVALID_CHAR',
      status: 'ERR_HTTP_INVALID_STATUS_CODE',
      sent: 'ERR_HTTP_HEADERS_SENT',
      afterEnd: 'ERR_STREAM_WRITE_AFTER_END',
    })
  })

  test('pipes the request body into the response', async (t) => {
    const { url } = await start(t, (req, res) => {
      res.setHeader('content-type', 'application/octet-stream')
      pipeline(req, res, (err) => assert.ifError(err))
    })

    const body = Buffer.alloc(300_000, 'abcdefgh')
    for (let i = 0; i < 3; i++) {
      const response = await fetch(url, { method: 'POST', body, signal: AbortSignal.timeout(5000) })
      const echoed = Buffer.from(await response.arrayBuffer())
      // Not deepStrictEqual: its diff of 300 KB buffers takes forever
      assert.strictEqual(echoed.length, body.length)
      assert.ok(echoed.equals(body), `differs at byte ${echoed.findIndex((b, i) => b !== body[i])}`)
    }
  })

  test('reads the request body with for await', async (t) => {
    const { url } = await start(t, async (req, res) => {
      let size = 0
      for await (const chunk of req) size += chunk.length
      res.end(`${size} ${req.complete}`)
    })

    const response = await fetch(url, { method: 'PUT', body: 'x'.repeat(70_000) })
    assert.strictEqual(await response.text(), '70000 true')
  })

  test('a Readable can be piped into the response', async (t) => {
    const { url } = await start(t, (req, res) => {
      Readable.from(['a', 'b', 'c']).pipe(res)
    })

    assert.strictEqual(await (await fetch(url)).text(), 'abc')
  })

  test('emits finish and close, and calls write and end callbacks', async (t) => {
    const events = []
    let resolve
    const done = new Promise((r) => (resolve = r))
    const { url } = await start(t, (req, res) => {
      res.on('finish', () => events.push('finish'))
      res.on('close', () => {
        events.push('close')
        resolve()
      })
      req.on('close', () => events.push('req close'))
      res.write('a', () => events.push('write cb'))
      res.end('b', () => events.push('end cb'))
      events.push(`ended ${res.writableEnded}`)
    })

    assert.strictEqual(await (await fetch(url)).text(), 'ab')
    await done
    await new Promise((r) => setImmediate(r))
    assert.deepStrictEqual(events.slice(0, 2), ['ended true', 'write cb'])
    // The order of 'finish' and the end() callback differs between Node.js
    // versions (newer ones call the callback first)
    assert.deepStrictEqual(events.slice(2, 4).sort(), ['end cb', 'finish'])
    assert.ok(events.includes('close'))
  })

  // Strings of `length` chars: ASCII, with latin1 chars, and with every
  // UTF-8 width
  const strings = (length, seed = 0) => {
    const kinds = { ascii: ['a', 'Z', '7', ' '], latin1: ['a', 'é', 'ß', 'z'], wide: ['a', 'é', '€', '✓', '😀'] }
    const made = {}
    for (const [kind, alphabet] of Object.entries(kinds)) {
      let string = ''
      for (let i = 0; string.length < length; i++) string += alphabet[(i * 7 + seed) % alphabet.length]
      made[kind] = string
    }
    return made
  }

  test('end(string) sends the bytes of the string and how many they are, whatever its length', async (t) => {
    const cases = new Map()
    for (const length of [1, 100, 511, 512, 513, 5000, 70_000, 400_000]) {
      for (const [kind, string] of Object.entries(strings(length, length))) cases.set(`/${kind}/${length}`, string)
    }
    // What the response itself says its length is, once it ended
    const lengths = new Map()
    const { url } = await start(t, (req, res) => {
      const [path, encoding] = req.url.split('?')
      if (encoding) res.end(cases.get(path), encoding)
      else res.end(cases.get(path))
      lengths.set(req.url, res._contentLength)
    })
    for (const [path, string] of cases) {
      const response = await fetch(url + path)
      const expected = Buffer.from(string)
      assert.strictEqual(response.headers.get('content-length'), String(expected.length), path)
      assert.ok(Buffer.from(await response.arrayBuffer()).equals(expected), path)
      assert.strictEqual(lengths.get(path), expected.length, `_contentLength of ${path}`)
    }
    // In another encoding: other bytes, and another count
    for (const encoding of ['latin1', 'utf16le', 'UTF-8']) {
      for (const path of ['/latin1/100', '/latin1/5000', '/ascii/70000', '/wide/513']) {
        const response = await fetch(`${url}${path}?${encoding}`)
        const expected = Buffer.from(cases.get(path), encoding)
        assert.strictEqual(response.headers.get('content-length'), String(expected.length), `${path} ${encoding}`)
        assert.ok(Buffer.from(await response.arrayBuffer()).equals(expected), `${path} ${encoding}`)
        assert.strictEqual(lengths.get(`${path}?${encoding}`), expected.length, `_contentLength of ${path} ${encoding}`)
      }
    }
  })

  test('a Content-Length that was set, or none, is what the response says its length is', async (t) => {
    const seen = {}
    const { url } = await start(t, (req, res) => {
      if (req.url === '/set') {
        res.setHeader('Content-Length', 5)
        seen.before = res._contentLength
        res.end('hello')
        seen.set = res._contentLength
      } else if (req.url === '/bytes') {
        res.end(Buffer.from('héllo'))
        seen.bytes = res._contentLength
      } else if (req.url === '/empty') {
        res.end()
        seen.empty = res._contentLength
      } else {
        res.write('a')
        seen.written = res._contentLength
        res.end('b')
        seen.streamed = res._contentLength
      }
    })
    for (const path of ['/set', '/bytes', '/empty', '/streamed']) await (await fetch(url + path)).text()
    assert.deepStrictEqual(seen, { before: null, set: 5, bytes: 6, empty: 0, written: null, streamed: null })
  })

  test('long strings ended one after the other keep their own bytes', async (t) => {
    const count = 24
    const waiting = []
    const body = (n) => strings(3000 + n * 700, n)[['ascii', 'latin1', 'wide'][n % 3]]
    const { url } = await start(t, (req, res) => {
      waiting.push([Number(req.url.slice(1)), res])
      if (waiting.length < count) return
      // All of them in one go, and one of them in two pieces
      for (const [n, res] of waiting.splice(0)) {
        if (n === 5) res.write(body(n))
        res.end(body(n))
      }
    })
    for (let round = 0; round < 2; round++) {
      const texts = await Promise.all(
        Array.from({ length: count }, async (_, n) => (await fetch(`${url}/${n}`)).text()),
      )
      for (let n = 0; n < count; n++) assert.ok(texts[n] === (n === 5 ? body(n) + body(n) : body(n)), `response ${n}`)
    }
  })

  test(
    'end(string) does not measure a long string before it writes it',
    async (t) => {
      const long = strings(20_000).wide
      const { url } = await start(t, (req, res) => res.end(long))
      const original = Buffer.byteLength
      let measured = 0
      Buffer.byteLength = function byteLength(value, ...rest) {
        if (typeof value === 'string' && value.length >= 20_000) measured++
        return original.call(this, value, ...rest)
      }
      t.after(() => {
        Buffer.byteLength = original
      })
      for (let i = 0; i < 3; i++) {
        const response = await fetch(url)
        assert.strictEqual(response.headers.get('content-length'), String(original(long)))
        assert.strictEqual(await response.text(), long)
      }
      Buffer.byteLength = original
      assert.strictEqual(measured, 0)
    },
    { only: ['local'] },
  )

  test('HEAD responses have no body', async (t) => {
    const { url } = await start(t, (req, res) => {
      res.setHeader('content-type', 'text/plain')
      res.end('not sent')
    })

    const response = await fetch(url, { method: 'HEAD' })
    assert.strictEqual(response.status, 200)
    assert.strictEqual(await response.text(), '')
  })

  test('responding without reading the body', async (t) => {
    const { url } = await start(t, (req, res) => res.end('early'))

    for (let i = 0; i < 3; i++) {
      const response = await fetch(url, { method: 'POST', body: 'y'.repeat(100_000) })
      assert.strictEqual(await response.text(), 'early')
    }
  })

  test('req.socket is a fake net.Socket shared with res', async (t) => {
    let info
    const { server, url } = await start(t, (req, res) => {
      info = {
        socket: req.socket instanceof net.Socket,
        same: req.socket === res.socket && req.connection === req.socket,
        localPort: req.socket.localPort,
        encrypted: req.socket.encrypted,
        writable: req.socket.writable,
      }
      req.socket.setTimeout(1000)
      req.socket.setNoDelay(true)
      res.end()
    })

    await (await fetch(url)).text()
    assert.deepStrictEqual(info, {
      socket: true,
      same: true,
      localPort: server.address().port,
      encrypted: undefined,
      writable: true,
    })
  })

  test('async handlers stream with res.write', async (t) => {
    const { url } = await start(t, async (req, res) => {
      res.writeHead(200, { 'content-type': 'text/plain' })
      for (let i = 0; i < 5; i++) {
        await new Promise((resolve) => setTimeout(resolve, 2))
        res.write(`${i}`)
      }
      res.end()
    })

    assert.strictEqual(await (await fetch(url)).text(), '01234')
  })

  test('res.destroy() before the head resets the connection', async (t) => {
    const { url } = await start(t, (req, res) => res.destroy())

    await assert.rejects(fetch(url))
  })

  test('res.destroy() after the head resets the connection mid-body', async (t) => {
    const { url } = await start(t, (req, res) => {
      res.writeHead(200, { 'content-type': 'text/plain' })
      res.write('partial')
      setTimeout(() => res.destroy(new Error('stream error')), 20)
    })

    const response = await fetch(url)
    assert.strictEqual(response.status, 200)
    await assert.rejects(response.text())
  })

  test('retained request body chunks stay intact', async (t) => {
    const { url } = await start(t, (req, res) => {
      // Read the body only after the transport delivered more chunks
      setTimeout(async () => {
        const chunks = []
        for await (const chunk of req) chunks.push(chunk)
        res.end(Buffer.concat(chunks))
      }, 50)
    })

    const body = Buffer.alloc(200_000)
    for (let i = 0; i < body.length; i++) body[i] = (i * 7) & 0xff
    const echoed = Buffer.from(await (await fetch(url, { method: 'POST', body })).arrayBuffer())
    assert.ok(echoed.equals(body))
  })

  test('an unref()ed server does not keep the process alive', () => {
    const create = {
      node: "require('node:http').createServer",
      thread: "require('../compat/index.js').createServer",
      local: "require('../compat/index.js').createLocalServer",
    }[name]
    const script = `
      const server = ${create}((req, res) => res.end('ok'))
      server.listen(0, '127.0.0.1', async () => {
        const response = await fetch('http://127.0.0.1:' + server.address().port)
        console.log(await response.text())
        server.unref()
      })
    `
    const child = spawnSync(process.execPath, ['-e', script], {
      cwd: dirname(fileURLToPath(import.meta.url)),
      encoding: 'utf8',
      timeout: 10_000,
    })
    assert.strictEqual(child.signal, null, 'the process did not exit by itself')
    assert.strictEqual(child.stdout.trim(), 'ok')
  })

  // requestTimeout: requests that do not arrive in full in time get a 408
  const timeouts = { requestTimeout: 100, connectionsCheckingInterval: 50 }

  test('an incomplete request head gets a 408', async (t) => {
    const { server } = await start(t, () => assert.fail('no request expected'), timeouts)

    const response = await rawRequest(server.address().port, 'GET / HTTP/1.1\r\nHost: x\r\n')
    assert.strictEqual(response, 'HTTP/1.1 408 Request Timeout\r\nConnection: close\r\n\r\n')
  })

  test("'clientError' listeners answer request timeouts on the raw socket", async (t) => {
    const { server } = await start(t, () => assert.fail('no request expected'), timeouts)
    server.on('clientError', (err, socket) => {
      assert.strictEqual(err.code, 'ERR_HTTP_REQUEST_TIMEOUT')
      socket.write('HTTP/1.1 408 Request Timeout\r\nContent-Length: 4\r\n\r\nslow')
      socket.destroy(err)
    })

    const response = await rawRequest(server.address().port, 'POST / HTTP/1.1\r\nHost: x\r\nContent-Le')
    assert.strictEqual(response, 'HTTP/1.1 408 Request Timeout\r\nContent-Length: 4\r\n\r\nslow')
  })

  test('a request body that does not arrive in time gets a 408', async (t) => {
    const { server } = await start(t, (req) => req.resume(), timeouts)

    const response = await rawRequest(
      server.address().port,
      'POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc',
    )
    assert.match(response, /^HTTP\/1\.1 408 Request Timeout\r\n/)
  })

  test('res.addTrailers() sends trailers after a chunked body', async (t) => {
    const { server } = await start(t, (req, res) => {
      res.setHeader('Trailer', 'x-checksum')
      res.write('hello ')
      res.addTrailers({ 'x-checksum': 'abc' })
      res.end('world')
    })

    // hyper sends HTTP/1.1 trailers only to clients that accept them
    // (node:http sends them to every client)
    const response = await rawRequest(
      server.address().port,
      'GET / HTTP/1.1\r\nHost: x\r\nTE: trailers\r\nConnection: close\r\n\r\n',
    )
    assert.match(response, /\r\ntransfer-encoding: chunked\r\n/i)
    assert.ok(response.endsWith('\r\n0\r\nx-checksum: abc\r\n\r\n'), JSON.stringify(response))
  })

  // Express's app.request/app.response: its Object.setPrototypeOf() of every
  // request and response then has nothing to do
  test(
    "req and res start with the handler's request and response prototypes",
    async (t) => {
      const handler = (req, res) => {
        res.end(
          JSON.stringify([
            Object.getPrototypeOf(req) === handler.request,
            Object.getPrototypeOf(res) === handler.response,
            req.hello(),
          ]),
        )
      }
      handler.request = Object.create(classes.IncomingMessage.prototype, { hello: { value: () => 'hi' } })
      handler.response = Object.create(classes.ServerResponse.prototype)
      const { url } = await start(t, handler)

      assert.deepStrictEqual(await (await fetch(url)).json(), [true, true, 'hi'])
    },
    { only: ['thread', 'local'] },
  )

  test('request and response prototypes not built on the compat classes are ignored', async (t) => {
    const handler = (req, res) => res.end(String(req instanceof classes.IncomingMessage))
    handler.request = {}
    handler.response = Object.create(http.ServerResponse.prototype)
    const { url } = await start(t, handler)

    assert.strictEqual(await (await fetch(url)).text(), 'true')
  })

  test('handles concurrent requests', async (t) => {
    const { url } = await start(t, (req, res) => res.end(req.url))

    const bodies = await Promise.all(Array.from({ length: 50 }, (_, i) => fetch(`${url}/${i}`).then((r) => r.text())))
    assert.deepStrictEqual(
      bodies,
      Array.from({ length: 50 }, (_, i) => `/${i}`),
    )
  })
}

function rawRequest(port, payload) {
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, '127.0.0.1', () => socket.write(payload))
    const chunks = []
    socket.on('data', (c) => chunks.push(c))
    socket.on('end', () => resolve(Buffer.concat(chunks).toString()))
    socket.on('error', reject)
  })
}
