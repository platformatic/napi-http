import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import http from 'node:http'
import net from 'node:net'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// Interim responses (102, 103, 100) and the Expect events, on node:http
// itself and on both compat transports: the same bytes on the wire.
const transports = {
  node: { create: nodeServer, skip: false },
  thread: { create: compat.createThreadServer, skip: false },
  local: {
    create: compat.createLocalServer,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

function nodeServer(options, handler) {
  const server = http.createServer(options, handler)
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

// A raw client: what the server sent, as the pieces it arrived in. `steps`
// are sent one after the other, each when the server has sent what the
// step before it waits for.
function exchange(port, steps, { wait = 300 } = {}) {
  return new Promise((resolve) => {
    const socket = net.connect(port, '127.0.0.1')
    const pieces = []
    let text = ''
    let next = 0
    let timer
    const done = () => {
      clearTimeout(timer)
      socket.destroy()
      resolve({ text, pieces })
    }
    const advance = () => {
      while (next < steps.length && (steps[next].after === undefined || text.includes(steps[next].after))) {
        socket.write(steps[next++].send)
      }
      clearTimeout(timer)
      timer = setTimeout(done, wait)
    }
    socket.on('connect', advance)
    socket.on('data', (chunk) => {
      const piece = chunk.toString('latin1')
      pieces.push(piece)
      text += piece
      advance()
    })
    socket.on('close', done)
    socket.on('error', () => {})
  })
}

// Whether the last response ends with `body`, chunked or not (A2)
const ends = (text, body) => {
  const size = body.length.toString(16)
  return [body, `${size}\r\n${body}\r\n0\r\n\r\n`, `${size.toUpperCase()}\r\n${body}\r\n0\r\n\r\n`].some((end) =>
    text.endsWith(end),
  )
}

const get = (path, more = '') => `GET ${path} HTTP/1.1\r\nHost: x\r\n${more}\r\n`
const EARLY_HINTS =
  'HTTP/1.1 103 Early Hints\r\nLink: </a.css>; rel=preload; as=style, </b.js>; rel=preload; as=script\r\n\r\n'
const links = ['</a.css>; rel=preload; as=style', '</b.js>; rel=preload; as=script']

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  async function start(t, handler, options = {}) {
    const server = create(options, handler)
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return { server, port: server.address().port }
  }

  test('writeEarlyHints() sends a 103 with its Link headers, ahead of the response', async (t) => {
    let called = 0
    const { port } = await start(t, (req, res) => {
      res.writeEarlyHints({ link: links }, () => called++)
      setTimeout(() => res.end('done'), 150)
    })

    const { text, pieces } = await exchange(port, [{ send: get('/', 'Connection: close\r\n') }])
    assert.ok(text.startsWith(EARLY_HINTS + 'HTTP/1.1 200 OK\r\n'), text)
    assert.ok(ends(text, 'done'), text)
    // Early: it does not wait for the response
    assert.strictEqual(pieces[0], EARLY_HINTS)
    assert.strictEqual(called, 1)
  })

  test('writeEarlyHints() sends the other hints as headers', async (t) => {
    const { port } = await start(t, (req, res) => {
      res.writeEarlyHints({ link: links[0], 'x-trace-id': 'id for diagnostics' })
      res.end('done')
    })

    const { text } = await exchange(port, [{ send: get('/', 'Connection: close\r\n') }])
    assert.ok(
      text.startsWith(
        'HTTP/1.1 103 Early Hints\r\nLink: </a.css>; rel=preload; as=style\r\nx-trace-id: id for diagnostics\r\n\r\n' +
          'HTTP/1.1 200 OK\r\n',
      ),
      text,
    )
  })

  test('writeProcessing() sends a 102', async (t) => {
    let called = 0
    const { port } = await start(t, (req, res) => {
      res.writeProcessing(() => called++)
      setTimeout(() => res.end('done'), 50)
    })

    const { text } = await exchange(port, [{ send: get('/', 'Connection: close\r\n') }])
    assert.ok(text.startsWith('HTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 200 OK\r\n'), text)
    assert.strictEqual(called, 1)
  })

  test('several interim responses leave in the order they were written, with the response right behind', async (t) => {
    const { port } = await start(t, (req, res) => {
      res.writeProcessing()
      res.writeEarlyHints({ link: links })
      res.writeEarlyHints({ link: links[0] })
      res.end('done')
    })

    const { text } = await exchange(port, [{ send: get('/', 'Connection: close\r\n') }])
    assert.ok(
      text.startsWith(
        'HTTP/1.1 102 Processing\r\n\r\n' +
          EARLY_HINTS +
          'HTTP/1.1 103 Early Hints\r\nLink: </a.css>; rel=preload; as=style\r\n\r\n' +
          'HTTP/1.1 200 OK\r\n',
      ),
      text,
    )
    assert.ok(ends(text, 'done'), text)
  })

  test('an interim response after the head throws', async (t) => {
    const errors = []
    const { port } = await start(t, (req, res) => {
      res.writeHead(200)
      for (const write of [() => res.writeEarlyHints({ link: links }), () => res.writeProcessing()]) {
        try {
          write()
        } catch (err) {
          errors.push(err.code)
        }
      }
      res.end('done')
    })

    const { text } = await exchange(port, [{ send: get('/', 'Connection: close\r\n') }])
    // Node.js 22 does not throw: it writes the interim responses ahead of
    // the head it has not sent yet. The compat servers do what later
    // versions do, whatever the version they run on.
    if (name === 'node' && errors.length === 0) return t.skip('this Node.js sends them ahead of the head')
    assert.ok(text.startsWith('HTTP/1.1 200 OK\r\n'), text)
    assert.deepStrictEqual(errors, ['ERR_HTTP_HEADERS_SENT', 'ERR_HTTP_HEADERS_SENT'])
  })

  test('an interim response in the middle of a pipeline stays in its place', async (t) => {
    const { port } = await start(t, (req, res) => {
      if (req.url === '/b') {
        res.writeEarlyHints({ link: links })
        setTimeout(() => res.end('b'), 20)
      } else {
        res.end(req.url.slice(1))
      }
    })

    const { text } = await exchange(port, [{ send: get('/a') + get('/b') + get('/c', 'Connection: close\r\n') }])
    // The statuses in the order they came, each response with its body
    const statuses = text.match(/HTTP\/1\.1 \d+/g)
    assert.deepStrictEqual(statuses, ['HTTP/1.1 200', 'HTTP/1.1 103', 'HTTP/1.1 200', 'HTTP/1.1 200'])
    const hints = text.indexOf(EARLY_HINTS)
    assert.ok(hints > 0, text)
    assert.match(text.slice(0, hints), /\r\n\r\na$/)
    assert.match(text.slice(hints + EARLY_HINTS.length), /^HTTP\/1\.1 200 OK\r\n[^]*\r\n\r\n(?:1\r\n)?b[^]*\r\n\r\nc$/)
  })

  test('a large response behind an interim one arrives whole', async (t) => {
    const big = 'x'.repeat(300_000)
    const { port } = await start(t, (req, res) => {
      res.writeEarlyHints({ link: links })
      res.end(big)
    })

    const { text } = await exchange(port, [{ send: get('/', 'Connection: close\r\n') }])
    assert.ok(text.startsWith(EARLY_HINTS + 'HTTP/1.1 200 OK\r\n'), text.slice(0, 300))
    assert.ok(text.endsWith(big))
  })

  const expects = (path, value = '100-continue') =>
    `POST ${path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 5\r\nExpect: ${value}\r\n\r\n`

  test("Expect: 100-continue without a 'checkContinue' listener: 100 Continue, then 'request'", async (t) => {
    const { port } = await start(t, (req, res) => {
      let body = ''
      req.on('data', (chunk) => (body += chunk))
      req.on('end', () => res.end(`got ${body}`))
    })

    const { text } = await exchange(port, [{ send: expects('/') }, { after: '100 Continue\r\n\r\n', send: 'hello' }])
    assert.ok(text.startsWith('HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n'), text)
    assert.ok(ends(text, 'got hello'), text)
  })

  test("'checkContinue' takes the request: writeContinue() sends 100 Continue and the body follows", async (t) => {
    const seen = []
    const { server, port } = await start(t, () => seen.push('request'))
    server.on('checkContinue', (req, res) => {
      seen.push(`checkContinue ${req.method} ${req.url} ${req.headers.expect}`)
      // Nothing is sent until the listener says so
      setTimeout(() => {
        seen.push('writeContinue')
        res.writeContinue()
        let body = ''
        req.on('data', (chunk) => (body += chunk))
        req.on('end', () => res.end(`got ${body}`))
      }, 100)
    })

    const { text, pieces } = await exchange(port, [
      { send: expects('/upload') },
      { after: '100 Continue\r\n\r\n', send: 'hello' },
    ])
    assert.deepStrictEqual(seen, ['checkContinue POST /upload 100-continue', 'writeContinue'])
    assert.strictEqual(pieces[0], 'HTTP/1.1 100 Continue\r\n\r\n')
    assert.ok(text.startsWith('HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n'), text)
    assert.ok(ends(text, 'got hello'), text)
  })

  test("'checkContinue' can refuse the body: no 100 Continue is sent", async (t) => {
    const { server, port } = await start(t, () => assert.fail("no 'request' expected"))
    server.on('checkContinue', (req, res) => {
      setTimeout(() => {
        res.writeHead(413, { 'Content-Type': 'text/plain' })
        res.end('too large')
      }, 50)
    })

    // The client never sends its body
    const { text } = await exchange(port, [{ send: expects('/upload') }])
    assert.ok(text.startsWith('HTTP/1.1 413 Payload Too Large\r\n'), text)
    assert.ok(!text.includes('100 Continue'), text)
    assert.ok(ends(text, 'too large'), text)
  })

  test("a server with a 'checkContinue' listener serves its other requests as before", async (t) => {
    const { server, port } = await start(t, (req, res) => {
      let body = ''
      req.on('data', (chunk) => (body += chunk))
      req.on('end', () => res.end(`${req.method} ${req.url} ${body}`))
    })
    server.on('checkContinue', () => assert.fail("no 'checkContinue' expected"))

    const { text } = await exchange(port, [
      { send: get('/a') + 'POST /b HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 5\r\n\r\nhello' },
    ])
    assert.match(text, /\r\n\r\n(?:7\r\n)?GET \/a (?:\r\n0\r\n\r\n)?HTTP\/1\.1 200 OK\r\n/)
    assert.ok(ends(text, 'POST /b hello'), text)
  })

  test("another Expect value: 'checkExpectation' takes the request", async (t) => {
    const { server, port } = await start(t, () => assert.fail("no 'request' expected"))
    const seen = []
    server.on('checkExpectation', (req, res) => {
      seen.push(req.headers.expect)
      res.end('expected')
    })

    const { text } = await exchange(port, [{ send: get('/', 'Connection: close\r\nExpect: a-good-day\r\n') }])
    assert.deepStrictEqual(seen, ['a-good-day'])
    assert.ok(text.startsWith('HTTP/1.1 200 OK\r\n'), text)
    assert.ok(ends(text, 'expected'), text)
  })

  test("another Expect value without a 'checkExpectation' listener is answered 417", async (t) => {
    const { port } = await start(t, () => assert.fail("no 'request' expected"))

    const { text } = await exchange(port, [{ send: get('/', 'Connection: close\r\nExpect: a-good-day\r\n') }])
    assert.ok(text.startsWith('HTTP/1.1 417 Expectation Failed\r\n'), text)
  })

  test('an interim response for a request that is gone is dropped', async (t) => {
    let res
    const { port } = await start(t, (req, response) => {
      res = response
    })

    await exchange(port, [{ send: get('/') }], { wait: 50 })
    await sleep(50)
    // The client left: nothing to write to, nothing thrown
    res.writeEarlyHints({ link: links })
    res.end('late')
  })
}
