import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { spawnSync } from 'node:child_process'
import http from 'node:http'
import https from 'node:https'
import net from 'node:net'
import { once } from 'node:events'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { Readable, Writable, finished, pipeline } from 'node:stream'
import { setTimeout as sleep } from 'node:timers/promises'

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
  thread: { create: compat.createThreadServer, classes: compat, skip: false },
  local: {
    create: compat.createLocalServer,
    classes: compat,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

function nodeServer(options, handler) {
  const server = (options.key ? https : http).createServer(options, handler)
  // A property on node:http, an option too on the compat servers
  if (options.maxRequestsPerSocket !== undefined) server.maxRequestsPerSocket = options.maxRequestsPerSocket
  return {
    listen: (port, host) => new Promise((resolve) => server.listen(port, host, resolve)),
    close: () => {
      server.closeAllConnections()
      return new Promise((resolve) => server.close(resolve))
    },
    address: () => server.address(),
    on: (event, listener) => server.on(event, listener),
    raw: server,
  }
}

// What the readers of 'a request without a body ends...' saw, by transport
const seen = {}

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

  // Names are matched whatever their case and keep the case they were set
  // with, for a handful of names used over and over as for thousands of
  // different ones (more than any cache of names holds)
  test('header names match in any case and keep the case they were set with', async (t) => {
    const seen = new Map()
    const { url } = await start(t, (req, res) => {
      const n = Number(req.url.slice(1))
      const names = [`X-Mixed-${n}`, `x-lower-${n}`, `X-UPPER-${n}`, 'Content-Type', 'ETag', 'X-Powered-By']
      for (const name of names) res.setHeader(name, `value of ${name}`)
      // Again in another case: the same header, with the new name and value
      res.setHeader(`x-MIXED-${n}`, 'again')
      res.appendHeader(`X-LOWER-${n}`, 'more')
      res.removeHeader('x-powered-BY')
      seen.set(n, {
        get: [res.getHeader(`x-mixed-${n}`), res.getHeader(`X-Lower-${n}`), res.getHeader('content-TYPE')],
        has: [res.hasHeader(`x-upper-${n}`), res.hasHeader('etag'), res.hasHeader('X-Powered-By')],
        names: res.getHeaderNames(),
        raw: res.getRawHeaderNames(),
      })
      res.end('ok')
    })
    const agent = new http.Agent({ keepAlive: true, maxSockets: 8 })
    t.after(() => agent.destroy())
    const one = async (n) => {
      const req = http.request(`${url}/${n}`, { agent })
      req.end()
      const [res] = await once(req, 'response')
      res.resume()
      await once(res, 'end')
      assert.strictEqual(res.headers[`x-mixed-${n}`], 'again')
      assert.strictEqual(res.headers[`x-lower-${n}`], `value of x-lower-${n}, more`)
      assert.strictEqual(res.headers[`x-upper-${n}`], `value of X-UPPER-${n}`)
      assert.strictEqual(res.headers['content-type'], 'value of Content-Type')
      assert.strictEqual(res.headers.etag, 'value of ETag')
      assert.strictEqual(res.headers['x-powered-by'], undefined)
      assert.deepStrictEqual(seen.get(n), {
        get: ['again', [`value of x-lower-${n}`, 'more'], 'value of Content-Type'],
        has: [true, true, false],
        names: [`x-mixed-${n}`, `x-lower-${n}`, `x-upper-${n}`, 'content-type', 'etag'],
        raw: [`x-MIXED-${n}`, `x-lower-${n}`, `X-UPPER-${n}`, 'Content-Type', 'ETag'],
      })
    }
    for (let from = 0; from < 1600; from += 8) {
      await Promise.all(Array.from({ length: 8 }, (_, i) => one(from + i)))
    }
    // The first ones again, after all the others
    await Promise.all(Array.from({ length: 8 }, (_, i) => one(i)))
  })

  // The order headers go out in: the order their names were first set in,
  // with names that are numbers first (the order of the keys of an object,
  // where node:http keeps them)
  test('headers are sent in the order they were set, also after some were removed or set again', async (t) => {
    const cases = {
      '/plain': (res) => {
        res.setHeader('X-One', '1')
        res.setHeader('X-Two', '2')
        res.setHeader('X-Three', '3')
      },
      '/again': (res) => {
        res.setHeader('X-One', '1')
        res.setHeader('X-Two', '2')
        res.setHeader('x-one', 'again')
        res.appendHeader('X-Two', 'more')
        res.setHeader('X-Three', '3')
      },
      '/removed': (res) => {
        res.setHeader('X-One', '1')
        res.setHeader('X-Two', '2')
        res.setHeader('X-Three', '3')
        res.removeHeader('x-one')
        res.setHeader('X-Four', '4')
        res.setHeader('X-One', 'back')
      },
      '/numbers': (res) => {
        res.setHeader('X-One', '1')
        res.setHeader('10', 'ten')
        res.setHeader('X-Two', '2')
        res.setHeader('7', 'seven')
      },
      '/write-head': (res) => {
        res.setHeader('X-One', '1')
        res.setHeader('X-Two', '2')
        res.writeHead(200, { 'X-Three': '3', 'x-one': 'again' })
      },
    }
    const names = {}
    const { url } = await start(t, (req, res) => {
      cases[req.url](res)
      if (!res.headersSent) names[req.url] = res.getHeaderNames()
      res.end('ok')
    })
    const sent = {}
    for (const path of Object.keys(cases)) {
      const req = http.request(url + path, { agent: false })
      req.end()
      const [res] = await once(req, 'response')
      res.resume()
      await once(res, 'end')
      sent[path] = res.rawHeaders
        .filter((_, i) => i % 2 === 0)
        .map((name) => name.toLowerCase())
        .filter((name) => name.startsWith('x-') || /^\d+$/.test(name))
        .map((name) => `${name}: ${res.headers[name]}`)
    }
    assert.deepStrictEqual(sent, {
      '/plain': ['x-one: 1', 'x-two: 2', 'x-three: 3'],
      // Two lines for the header that was appended to
      '/again': ['x-one: again', 'x-two: 2, more', 'x-two: 2, more', 'x-three: 3'],
      '/removed': ['x-two: 2', 'x-three: 3', 'x-four: 4', 'x-one: back'],
      '/numbers': ['7: seven', '10: ten', 'x-one: 1', 'x-two: 2'],
      '/write-head': ['x-one: again', 'x-two: 2', 'x-three: 3'],
    })
    assert.deepStrictEqual(names, {
      '/plain': ['x-one', 'x-two', 'x-three'],
      '/again': ['x-one', 'x-two', 'x-three'],
      '/removed': ['x-two', 'x-three', 'x-four', 'x-one'],
      '/numbers': ['7', '10', 'x-one', 'x-two'],
    })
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

  // node:http leaves such a response waiting for its body; hyper used to
  // answer `content-length: 0`, a complete response the handler never sent
  test('a Content-Length with no body after it is not corrected: the response is incomplete', async (t) => {
    const { server } = await start(t, (req, res) => {
      if (req.url === '/set') res.setHeader('Content-Length', 10)
      else if (req.url === '/head') res.writeHead(200, { 'Content-Length': 10 })
      else if (req.url === '/zero') res.setHeader('Content-Length', 0)
      res.end()
    })
    const { port } = server.address()

    for (const path of ['/set', '/head']) {
      const { head, body } = await rawExchange(port, `GET ${path} HTTP/1.1\r\nHost: x\r\n\r\n`)
      assert.match(head, /^HTTP\/1\.1 200 OK\r\n/, path)
      assert.match(head, /content-length: 10\r\n/i, path)
      assert.strictEqual(body, '', path)
    }

    // Nothing is wrong with these: the connection serves the next request
    const twice = (request) => rawExchange(port, request + request)
    const zero = await twice('GET /zero HTTP/1.1\r\nHost: x\r\n\r\n')
    assert.strictEqual(zero.text.match(/content-length: 0\r\n/gi)?.length, 2)
    const head = await twice('HEAD /set HTTP/1.1\r\nHost: x\r\n\r\n')
    assert.strictEqual(head.text.match(/content-length: 10\r\n/gi)?.length, 2)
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

  // The transports write a string where its bytes go: it is not counted
  // first, and no Buffer is made of it on the way
  test(
    'a long string is written as it is: not measured first, not copied into a Buffer',
    async (t) => {
      const long = strings(20_000).wide
      const { url } = await start(t, (req, res) => {
        if (req.url === '/end') return res.end(long)
        res.write(long)
        res.end(long)
      })
      const byteLength = Buffer.byteLength
      const from = Buffer.from
      let measured = 0
      let copied = 0
      Buffer.byteLength = function (value, ...rest) {
        if (typeof value === 'string' && value.length >= 20_000) measured++
        return byteLength.call(this, value, ...rest)
      }
      Buffer.from = function (value, ...rest) {
        if (typeof value === 'string' && value.length >= 20_000) copied++
        return from.call(this, value, ...rest)
      }
      const restore = () => {
        Buffer.byteLength = byteLength
        Buffer.from = from
      }
      t.after(restore)
      const texts = []
      for (const path of ['/end', '/write', '/end']) texts.push(await (await fetch(url + path)).text())
      restore()
      assert.deepStrictEqual([measured, copied], [0, 0])
      assert.ok(texts[0] === long && texts[1] === long + long && texts[2] === long)
    },
    { only: ['thread', 'local'] },
  )

  // However and whenever a request without a body is read: at once in the
  // handler, later, or after the response is done. What each reader sees
  // is what it sees on node:http (some never hear of the end of a request
  // that was dumped after its response).
  test('a request without a body ends for whoever reads it, as on node:http', async (t) => {
    const readers = {
      data: (req, done) => {
        const chunks = []
        req.on('data', (chunk) => chunks.push(chunk))
        req.on('end', () => done(`data ${chunks.length}`))
      },
      resume: (req, done) => {
        req.on('end', () => done('resume'))
        req.resume()
      },
      readable: (req, done) => {
        const read = []
        req.on('readable', () => read.push(req.read()))
        req.on('end', () => done(`readable ${JSON.stringify(read)}`))
      },
      read: (req, done) => {
        req.on('end', () => done('read'))
        req.read()
      },
      iterate: async (req, done) => {
        let chunks = 0
        for await (const _ of req) chunks++
        done(`iterate ${chunks}`)
      },
      finished: (req, done) => {
        finished(req, (error) => done(`finished ${error ?? 'ok'} ${req.readableEnded}`))
        req.resume()
      },
      pipe: (req, done) => {
        const chunks = []
        const sink = new Writable({
          write(chunk, encoding, callback) {
            chunks.push(chunk)
            callback()
          },
        })
        sink.on('finish', () => done(`pipe ${chunks.length}`))
        req.pipe(sink)
      },
    }
    const results = {}
    const { url } = await start(t, (req, res) => {
      const [, reader, when] = req.url.split('/')
      const run = () =>
        readers[reader](req, (result) => {
          results[req.url] = `${result} complete=${req.complete}`
          if (when !== 'after') res.end('ok')
        })
      if (when === 'now') run()
      else if (when === 'tick') process.nextTick(run)
      else if (when === 'later') setTimeout(run, 5)
      else {
        // Once the response is done, and its 'finish' was emitted
        res.end('ok')
        res.on('finish', () =>
          setImmediate(() => {
            results[req.url] = 'nothing'
            run()
          }),
        )
      }
    })
    for (const reader of Object.keys(readers)) {
      for (const when of ['now', 'tick', 'later', 'after']) {
        // read() before the end of the request is known and nothing
        // else: no 'end', on node:http either
        if (reader === 'read' && when === 'now') continue
        const path = `/${reader}/${when}`
        assert.strictEqual(await (await fetch(url + path)).text(), 'ok', path)
        // What a reader that started after the response still gets
        if (when === 'after') await new Promise((resolve) => setTimeout(resolve, 20))
      }
    }
    assert.strictEqual(results['/data/now'], 'data 0 complete=true')
    assert.strictEqual(results['/iterate/after'], 'iterate 0 complete=true')
    assert.strictEqual(Object.keys(results).length, 27)
    seen[name] = results
    if (name === 'node' || seen.node === undefined) return
    // One difference, where node:http schedules a tick to emit 'readable'
    // for a request nobody reads (before Node.js 24.24): a 'readable'
    // listener added in that tick gets the event (read() gives null), and
    // one added later goes straight to 'end'. The compat servers schedule
    // no tick, and both get what the later one gets. Newer versions
    // schedule none either, and both get the event: there is no difference.
    const expected = { ...seen.node }
    if (expected['/readable/tick'] !== expected['/readable/later']) {
      expected['/readable/tick'] = expected['/readable/later']
    }
    assert.deepStrictEqual(results, expected)
  })

  // Nothing is scheduled for a request nobody reads: no tick to tell
  // listeners that are not there
  test(
    'a request nobody reads schedules no tick of its own',
    async (t) => {
      const { url } = await start(t, (req, res) => res.end('ok'))
      await (await fetch(url)).text()
      const nextTick = process.nextTick
      const scheduled = []
      process.nextTick = function (callback, ...args) {
        // The ticks of the server's requests, not of this test's client
        if (args[0] instanceof classes.IncomingMessage) scheduled.push(callback.name)
        return nextTick.call(this, callback, ...args)
      }
      t.after(() => {
        process.nextTick = nextTick
      })
      const agent = new http.Agent({ keepAlive: true, maxSockets: 1 })
      t.after(() => agent.destroy())
      for (let i = 0; i < 5; i++) {
        const req = http.request(url, { agent })
        req.end()
        const [res] = await once(req, 'response')
        res.resume()
        await once(res, 'end')
      }
      process.nextTick = nextTick
      assert.deepStrictEqual(scheduled, [])
    },
    { only: ['thread', 'local'] },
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
      thread: "require('../compat/index.js').createThreadServer",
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

  // on-finished (Express, send, morgan) hears about a failed response on
  // the socket: res.destroy(err) has to reach it
  for (const [title, respond, error] of [
    ['before the head', (res, err) => res.destroy(err), true],
    ['after the head', (res, err) => (res.write('partial'), res.destroy(err)), true],
    ['with no error', (res) => res.destroy(), false],
  ] as const) {
    test(`res.destroy() ${title} destroys res.socket, which emits like node:http`, async (t) => {
      const events: string[] = []
      const closed = Promise.withResolvers<void>()
      const { url } = await start(t, (req, res) => {
        const socket = res.socket
        res.on('error', (err) => events.push(`res error ${err.message}`))
        res.on('close', () => events.push(`res close, socket destroyed: ${socket.destroyed}`))
        socket.on('error', (err) => events.push(`socket error ${err.message}`))
        socket.on('close', (hadError) => {
          events.push(`socket close ${hadError}`)
          closed.resolve()
        })
        respond(res, new Error('boom'))
        events.push(`destroyed: ${res.destroyed} ${socket.destroyed}`)
      })

      await fetch(url)
        .then((response) => response.text())
        .catch(() => {})
      await Promise.race([closed.promise, sleep(1000)])
      assert.deepStrictEqual(
        events,
        error
          ? ['destroyed: true true', 'socket error boom', 'res close, socket destroyed: true', 'socket close true']
          : ['destroyed: true true', 'res close, socket destroyed: true', 'socket close false'],
      )
    })
  }

  test('req.socket.destroy(err) closes the response before the socket, like node:http', async (t) => {
    const events: string[] = []
    const closed = Promise.withResolvers<void>()
    const { url } = await start(t, (req, res) => {
      res.on('close', () => events.push('res close'))
      req.socket.on('error', (err) => events.push(`socket error ${err.message}`))
      req.socket.on('close', (hadError) => {
        events.push(`socket close ${hadError}`)
        closed.resolve()
      })
      req.socket.destroy(new Error('boom'))
    })

    await fetch(url).catch(() => {})
    await Promise.race([closed.promise, sleep(1000)])
    assert.deepStrictEqual(events, ['socket error boom', 'res close', 'socket close true'])
  })

  test('maxRequestsPerSocket: the last request a connection may serve closes it', async (t) => {
    const { server } = await start(t, (req, res) => res.end(req.url), { maxRequestsPerSocket: 2 })
    const { port } = server.address()
    const get = (path) => `GET ${path} HTTP/1.1\r\nHost: x\r\n\r\n`

    // One after the other on a connection
    const responses = await new Promise<string[]>((resolve, reject) => {
      const socket = net.connect(port, '127.0.0.1', () => socket.write(get('/1')))
      const seen: string[] = []
      socket.setEncoding('latin1')
      socket.on('data', (data) => {
        seen.push(data)
        if (seen.length === 1) socket.write(get('/2'))
      })
      socket.on('close', () => resolve(seen))
      socket.on('error', reject)
      // node:http leaves the connection open after `Connection: close`
      setTimeout(() => socket.destroy(), 300)
    })
    assert.strictEqual(responses.length, 2)
    assert.match(responses[0], /^HTTP\/1\.1 200 OK\r\n/)
    assert.match(responses[0], /\r\nConnection: keep-alive\r\n/i)
    assert.match(responses[0], /\r\nKeep-Alive: timeout=5, max=2\r\n/i)
    assert.match(responses[0], /\r\n\r\n\/1$/)
    assert.match(responses[1], /^HTTP\/1\.1 200 OK\r\n/)
    assert.match(responses[1], /\r\nConnection: close\r\n/i)
    assert.doesNotMatch(responses[1], /keep-alive/i)
    assert.match(responses[1], /\r\n\r\n\/2$/)

    // Pipelined: what comes after the last one is not served. node:http
    // answers it 503; hyper has closed the connection by then.
    const { text } = await rawExchange(port, get('/a') + get('/b') + get('/c'))
    const statuses = text.match(/HTTP\/1\.1 \d+/g)
    assert.deepStrictEqual(statuses.slice(0, 2), ['HTTP/1.1 200', 'HTTP/1.1 200'])
    assert.ok(statuses.length === 2 || statuses[2] === 'HTTP/1.1 503', `third: ${statuses[2]}`)
    assert.doesNotMatch(text, /\/c/)
  })

  test('maxRequestsPerSocket 0 is no limit', async (t) => {
    const { server } = await start(t, (req, res) => res.end(req.url), { maxRequestsPerSocket: 0 })
    const get = (path) => `GET ${path} HTTP/1.1\r\nHost: x\r\n\r\n`
    const { text } = await rawExchange(server.address().port, get('/a') + get('/b') + get('/c'))
    assert.strictEqual(text.match(/HTTP\/1\.1 200 OK/g)?.length, 3)
    assert.doesNotMatch(text, /Connection: close/i)
  })

  // closeAllConnections() drops the requests in flight, whether it comes
  // before close() or after it; close() alone lets them finish
  for (const order of ['closeAllConnections() then close()', 'close() then closeAllConnections()', 'close() alone']) {
    test(`${order}, with a request in flight`, async () => {
      const events: string[] = []
      const server = create({}, (req, res) => {
        req.on('close', () => events.push('req close'))
        res.on('close', () => events.push(`res close, finished: ${res.writableFinished}`))
        setTimeout(() => res.end('late'), 600)
      })
      await server.listen(0, '127.0.0.1')
      const raw = server.raw ?? server
      const started = Date.now()
      const closed = new Promise<number>((resolve) => raw.once('close', () => resolve(Date.now() - started)))

      // No keep-alive: the connection ends with its response
      const client = new Promise<string>((resolve) => {
        const failed = () => resolve(`failed after ${Date.now() - started < 500 ? 'less' : 'more'} than 500 ms`)
        const request = http.get({ port: server.address().port, host: '127.0.0.1', agent: false }, (response) => {
          let body = ''
          response.setEncoding('utf8')
          response.on('data', (chunk) => (body += chunk))
          response.on('end', () => resolve(body))
          response.on('error', failed)
        })
        request.on('error', failed)
      })
      await sleep(100)
      if (order.startsWith('closeAll')) raw.closeAllConnections()
      raw.close()
      if (order.endsWith('closeAllConnections()')) raw.closeAllConnections()

      const [answer, closedAfter] = await Promise.all([client, closed])
      if (order === 'close() alone') {
        assert.strictEqual(answer, 'late')
        assert.ok(closedAfter >= 550, `'close' after ${closedAfter} ms`)
        assert.deepStrictEqual(events.sort(), ['req close', 'res close, finished: true'])
      } else {
        assert.strictEqual(answer, 'failed after less than 500 ms')
        assert.ok(closedAfter < 500, `'close' after ${closedAfter} ms`)
        await sleep(20)
        assert.deepStrictEqual(events.sort(), ['req close', 'res close, finished: false'])
      }
    })
  }

  // hyper answers in the version of the request; node:http always says 1.1
  test('an HTTP/1.0 request is answered with an HTTP/1.1 status line', async (t) => {
    const big = 'x'.repeat(100_000)
    const { server } = await start(t, (req, res) => {
      if (req.url === '/big') res.end(big)
      else if (req.url === '/stream') {
        res.write('a')
        setTimeout(() => res.end('b'), 10)
      } else res.end(`${req.httpVersion} ${req.url}`)
    })
    const { port } = server.address()

    // Without keep-alive the server closes the connection
    const plain = await rawRequest(port, 'GET /plain HTTP/1.0\r\n\r\n')
    assert.match(plain, /^HTTP\/1\.1 200 OK\r\n/)
    assert.match(plain, /\r\n\r\n1\.0 \/plain$/)

    const large = await rawRequest(port, 'GET /big HTTP/1.0\r\n\r\n')
    assert.match(large, /^HTTP\/1\.1 200 OK\r\n/)
    assert.ok(large.endsWith(big))
    assert.strictEqual(large.length, large.indexOf('\r\n\r\n') + 4 + big.length)

    const streamed = await rawRequest(port, 'GET /stream HTTP/1.0\r\n\r\n')
    assert.match(streamed, /^HTTP\/1\.1 200 OK\r\n/)
    assert.match(streamed, /\r\n\r\nab$/)

    // With it a server may serve the next request on the connection (hyper
    // does, node:http does not): every answer says 1.1 all the same
    const kept = await rawExchange(
      port,
      'GET /a HTTP/1.0\r\nConnection: keep-alive\r\n\r\n' +
        'GET /b HTTP/1.1\r\nHost: x\r\n\r\n' +
        'GET /c HTTP/1.0\r\nConnection: keep-alive\r\n\r\n',
    )
    const answers = kept.text.match(/HTTP\/1\.\d \d+ OK|1\.\d \/[abc]/g)
    assert.deepStrictEqual(
      answers,
      ['HTTP/1.1 200 OK', '1.0 /a', 'HTTP/1.1 200 OK', '1.1 /b', 'HTTP/1.1 200 OK', '1.0 /c'].slice(0, answers.length),
    )
    assert.ok(answers.length >= 2)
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

// What a server sends back within 300 ms (or until it closes the connection)
function rawExchange(port, payload) {
  return new Promise((resolve) => {
    const socket = net.connect(port, '127.0.0.1', () => socket.write(payload))
    const chunks = []
    const done = () => {
      clearTimeout(timer)
      socket.destroy()
      const text = Buffer.concat(chunks).toString('latin1')
      const split = text.indexOf('\r\n\r\n')
      resolve({ text, head: text.slice(0, split + 2), body: text.slice(split + 4) })
    }
    const timer = setTimeout(done, 300)
    socket.on('data', (c) => chunks.push(c))
    socket.on('close', done)
    socket.on('error', () => {})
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
