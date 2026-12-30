import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { once } from 'node:events'

const require = createRequire(import.meta.url)
const { createServer } = require('../server.js')

// The headers of the plain server: what res.setHeader() takes, and what
// req.headers makes of a header that comes more than once. Both as
// node:http has them.

// The local transport is Unix-only
const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']

// A response that never comes fails its test, it does not hang the run
const LIMIT = { timeout: 20_000 }

// One request as it is on the wire, and its response as text
async function exchange(port, request) {
  const socket = connect(port, '127.0.0.1')
  socket.setEncoding('latin1')
  let received = ''
  socket.on('data', (chunk) => (received += chunk))
  socket.write(request)
  await once(socket, 'close')
  return received
}

function get(port, path = '/') {
  return exchange(port, `GET ${path} HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n`)
}

// The header lines of a response, without the ones the transport adds
function headerLines(response) {
  return response
    .slice(0, response.indexOf('\r\n\r\n'))
    .split('\r\n')
    .slice(1)
    .filter((line) => !/^(date|content-length|connection|transfer-encoding):/i.test(line))
}

for (const transport of transports) {
  async function start(t, handler) {
    const server = createServer(handler, { transport })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return server.address().port
  }

  // What the handler's setHeader(name, value) threw: its code, or 'set'
  async function attempt(t, pairs) {
    const outcomes = []
    const port = await start(t, (req, res) => {
      for (const [name, value] of pairs) {
        try {
          res.setHeader(name, value)
          outcomes.push('set')
        } catch (err) {
          outcomes.push(err.code ?? `no code: ${err.message}`)
        }
      }
      res.setHeader('x-last', 'sent')
      res.end('ok')
    })
    const response = await get(port)
    assert.match(response, /^HTTP\/1\.1 200 OK\r\n/)
    assert.ok(response.endsWith('\r\n\r\nok'))
    return { outcomes, lines: headerLines(response) }
  }

  test(`${transport}: setHeader() throws for a name that is no token`, LIMIT, async (t) => {
    const names = ['', ' ', 'x y', 'x:y', 'x-a\r\nx-b', 'x\n', 'x\0', '(x)', 'x,y', 'x"y', 'é', 'x-é', '日本', 'x\x7f']
    const { outcomes, lines } = await attempt(
      t,
      names.map((name) => [name, 'v']),
    )
    assert.deepStrictEqual(
      outcomes,
      names.map(() => 'ERR_INVALID_HTTP_TOKEN'),
    )
    assert.deepStrictEqual(lines, ['x-last: sent'])
  })

  test(`${transport}: setHeader() throws for a name that is no string`, LIMIT, async (t) => {
    const names = [undefined, null, 7, {}, ['x-a'], Symbol('x')]
    const { outcomes, lines } = await attempt(
      t,
      names.map((name) => [name, 'v']),
    )
    assert.deepStrictEqual(
      outcomes,
      names.map(() => 'ERR_INVALID_HTTP_TOKEN'),
    )
    assert.deepStrictEqual(lines, ['x-last: sent'])
  })

  test(`${transport}: setHeader() takes every char of a token, in any case`, LIMIT, async (t) => {
    const name = "X-!#$%&'*+-.^_`|~09azAZ"
    const { outcomes, lines } = await attempt(t, [[name, 'v']])
    assert.deepStrictEqual(outcomes, ['set'])
    assert.deepStrictEqual(lines, [`${name.toLowerCase()}: v`, 'x-last: sent'])
  })

  test(`${transport}: setHeader() throws for a value with a control character`, LIMIT, async (t) => {
    const values = ['v\r\nx-injected: 1', 'a\nb', 'a\rb', 'a\0b', '\x01', 'a\x1f', 'a\x7f', '\x08', 'a\x0bb', 'é\n']
    const { outcomes, lines } = await attempt(
      t,
      values.map((value, i) => [`x-${i}`, value]),
    )
    assert.deepStrictEqual(
      outcomes,
      values.map(() => 'ERR_INVALID_CHAR'),
    )
    assert.deepStrictEqual(lines, ['x-last: sent'])
  })

  test(`${transport}: setHeader() throws for a value that is undefined`, LIMIT, async (t) => {
    const { outcomes, lines } = await attempt(t, [
      ['x-undefined', undefined],
      ['x-list', ['a', 'b\n']],
      ['x-object', { toString: () => 'a\rb' }],
    ])
    assert.deepStrictEqual(outcomes, ['ERR_HTTP_INVALID_HEADER_VALUE', 'ERR_INVALID_CHAR', 'ERR_INVALID_CHAR'])
    assert.deepStrictEqual(lines, ['x-last: sent'])
  })

  test(`${transport}: setHeader() takes what a value may hold`, LIMIT, async (t) => {
    const pairs = [
      ['x-empty', ''],
      ['x-tab', 'a\tb'],
      ['x-printable', ' !"#$%&\'()*+,-./09:;<=>?@AZ[\\]^_`az{|}~'.trim()],
      ['x-number', 42],
      ['x-negative', -1.5],
      ['x-true', true],
      ['x-list', ['a', 'b']],
      ['x-latin', 'café'],
      ['x-wide', '日本語 €'],
      ['x-long', 'v'.repeat(300)],
    ]
    const { outcomes, lines } = await attempt(t, pairs)
    assert.deepStrictEqual(
      outcomes,
      pairs.map(() => 'set'),
    )
    // Values go out as UTF-8
    const utf8 = (text) => Buffer.from(text).toString('latin1')
    assert.deepStrictEqual(lines, [
      'x-empty: ',
      'x-tab: a\tb',
      `x-printable: ${pairs[2][1]}`,
      'x-number: 42',
      'x-negative: -1.5',
      'x-true: true',
      'x-list: a,b',
      `x-latin: ${utf8('café')}`,
      `x-wide: ${utf8('日本語 €')}`,
      `x-long: ${'v'.repeat(300)}`,
      'x-last: sent',
    ])
  })

  test(
    `${transport}: a value that is no string is sent as one, also for a name set for the first time`,
    LIMIT,
    async (t) => {
      // Names no response had before: what is kept of a name's last value
      // starts as nothing, and nothing a handler passes is taken for it
      const pairs = [
        [`x-null-${transport}`, null],
        [`x-false-${transport}`, false],
        [`x-zero-${transport}`, 0],
        [`x-empty-${transport}`, ''],
      ]
      const { outcomes, lines } = await attempt(t, pairs)
      assert.deepStrictEqual(
        outcomes,
        pairs.map(() => 'set'),
      )
      assert.deepStrictEqual(lines, [
        `x-null-${transport}: null`,
        `x-false-${transport}: false`,
        `x-zero-${transport}: 0`,
        `x-empty-${transport}: `,
        'x-last: sent',
      ])
    },
  )

  test(`${transport}: a name or a value is refused every time, and taken every time`, LIMIT, async (t) => {
    // The same strings again and again, as a handler sets them: what was
    // taken once is not checked again, and what was refused is not taken
    // for having been seen
    const seen = []
    const port = await start(t, (req, res) => {
      const outcome = []
      for (const [name, value] of [
        ['content-type', 'text/plain; charset=utf-8'],
        ['x-bad\nname', 'text/plain; charset=utf-8'],
        ['x-request-id', `id-${req.url}-0123456789`],
        ['cache-control', 'no-store\r\nx-injected: 1'],
        ['content-security-policy', "default-src 'self'"],
        ['content-security-policy', "default-src 'self'\n"],
      ]) {
        try {
          res.setHeader(name, value)
          outcome.push('set')
        } catch (err) {
          outcome.push(err.code)
        }
      }
      seen.push(outcome.join(' '))
      res.end('ok')
    })
    for (let i = 0; i < 20; i++) {
      assert.deepStrictEqual(headerLines(await get(port, `/${i}`)), [
        'content-type: text/plain; charset=utf-8',
        `x-request-id: id-/${i}-0123456789`,
        "content-security-policy: default-src 'self'",
      ])
    }
    assert.deepStrictEqual(
      seen,
      Array.from({ length: 20 }, () => 'set ERR_INVALID_HTTP_TOKEN set ERR_INVALID_CHAR set ERR_INVALID_CHAR'),
    )
  })

  test(`${transport}: req.headers keeps the first value of the headers node:http keeps one of`, LIMIT, async (t) => {
    const port = await start(t, (req, res) => {
      res.setHeader('content-type', 'application/json')
      res.end(JSON.stringify([req.headers, req.rawHeaders]))
    })
    // The names node:http keeps one value of (lib/_http_incoming.js)
    const single = [
      'age',
      'authorization',
      'content-type',
      'etag',
      'expires',
      'from',
      'if-modified-since',
      'if-unmodified-since',
      'last-modified',
      'location',
      'max-forwards',
      'proxy-authorization',
      'referer',
      'retry-after',
      'server',
      'user-agent',
    ]
    let head = 'GET / HTTP/1.1\r\nconnection: close\r\nhost: first.example\r\n'
    for (const name of single) head += `${name}: first-${name}\r\n`
    head += 'x-one: a\r\ncookie: a=1\r\naccept: text/html\r\n'
    for (const name of single) head += `${name.toUpperCase()}: second-${name}\r\n`
    head += 'X-One: b\r\nCookie: b=2\r\nAccept: text/plain\r\nx-one: c\r\ncookie: c=3\r\n'
    head += 'set-cookie: s=1\r\nset-cookie: s=2\r\nconstructor: x\r\nconstructor: y\r\nvalueof: z\r\n\r\n'
    const response = await exchange(port, head)
    const [headers, rawHeaders] = JSON.parse(response.slice(response.indexOf('\r\n\r\n') + 4))

    for (const name of single) assert.strictEqual(headers[name], `first-${name}`, name)
    assert.strictEqual(headers.host, 'first.example')
    // The others have all their values: joined with a comma, and a
    // semicolon for cookies
    assert.strictEqual(headers['x-one'], 'a, b, c')
    assert.strictEqual(headers.accept, 'text/html, text/plain')
    assert.strictEqual(headers.cookie, 'a=1; b=2; c=3')
    // A map of strings: no array for set-cookie, which a request has no
    // use for
    assert.strictEqual(headers['set-cookie'], 's=1, s=2')
    // Names that an object has already
    assert.strictEqual(headers.constructor, 'x, y')
    assert.strictEqual(headers.valueof, 'z')
    assert.strictEqual(headers.connection, 'close')
    // Every header as it came is in rawHeaders
    assert.strictEqual(rawHeaders.length, 2 * (2 + single.length * 2 + 8 + 5))
    assert.strictEqual(rawHeaders.filter((value) => value === 'second-authorization').length, 1)
  })

  test(`${transport}: req.headers of a request without repeated headers has each of them`, LIMIT, async (t) => {
    const port = await start(t, (req, res) => {
      res.end(JSON.stringify(req.headers))
    })
    // More names than a few bits tell apart
    let head = 'GET / HTTP/1.1\r\nhost: test\r\nconnection: close\r\n'
    const expected = { host: 'test', connection: 'close' }
    for (let i = 0; i < 60; i++) {
      head += `x-header-${i}: value ${i}\r\n`
      expected[`x-header-${i}`] = `value ${i}`
    }
    const response = await exchange(port, head + '\r\n')
    assert.deepStrictEqual(JSON.parse(response.slice(response.indexOf('\r\n\r\n') + 4)), expected)
  })
}
