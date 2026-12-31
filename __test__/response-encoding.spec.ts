import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'

const require = createRequire(import.meta.url)
const batched = require('../lib/batched.js')
const { createServer } = require('../server.js')
const compat = require('../compat/index.js')

// What a response writes for Rust (heads, header lists, trailers, bodies)
// has its fields after their lengths. No length may be cut to the width of
// its field: what follows a length that is too short is read as more
// headers and more responses, of other requests too.

// The local transport is Unix-only
const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']
const apis = ['raw', 'compat']

// A response that never comes fails its test, it does not hang the run
const LIMIT = { timeout: 30_000 }

// A generator of the same numbers for the same seed (mulberry32)
function random(seed) {
  let state = seed >>> 0
  return () => {
    state = (state + 0x6d2b79f5) >>> 0
    let t = state
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const TOKEN_CHARS = "abcdefghijklmnopqrstuvwxyz0123456789-_!#$%&'*+.^`|~"
// What a header value may hold, on node:http as here; no space, which the
// ends of a value lose on their way
const VALUE_CHARS =
  'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!"#$%&()*+,-./:;<=>?@[]^_`{|}~éÿ\u0080'

// `length` chars of `alphabet`: a short random run of them, repeated
function text(next, alphabet, length) {
  let run = ''
  const size = 1 + Math.floor(next() * 40)
  for (let i = 0; i < size; i++) run += alphabet[Math.floor(next() * alphabet.length)]
  return run.repeat(Math.ceil(length / size)).slice(0, length)
}

function pick(next, items) {
  return items[Math.floor(next() * items.length)]
}

// The lengths around what each width holds, and past the largest
const NAME_LENGTHS = [1, 2, 7, 8, 63, 64, 65, 96, 254, 255, 256, 257, 1000]
const VALUE_LENGTHS = [0, 1, 7, 8, 64, 65, 254, 255, 256, 257, 4096, 65534, 65535, 65536, 65537, 70000, 200000]

// One response's headers: [[name, value], ...] with names that differ
function randomHeaders(next, count) {
  const headers = []
  for (let i = 0; i < count; i++) {
    // Mostly short, like the headers of a response; each long length in turn
    const nameLength = next() < 0.7 ? 3 + Math.floor(next() * 20) : pick(next, NAME_LENGTHS)
    const valueLength = next() < 0.7 ? Math.floor(next() * 60) : pick(next, VALUE_LENGTHS)
    const prefix = `x${i}-`
    headers.push([
      (prefix + text(next, TOKEN_CHARS, nameLength)).slice(0, Math.max(nameLength, prefix.length)),
      text(next, VALUE_CHARS, valueLength),
    ])
  }
  return headers
}

function start(transport, api, handler) {
  if (api === 'compat') {
    const server = compat.createServer({ transport }, handler)
    return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server)))
  }
  return createServer(handler, { transport }).listen(0, '127.0.0.1')
}

function stop(server) {
  // The compat server's close() takes a callback, the plain one's returns
  // a promise
  return new Promise((resolve) => {
    const closing = server.close(resolve)
    if (closing && typeof closing.then === 'function') closing.then(resolve, resolve)
    server.closeAllConnections?.()
    // A server that cannot close fails its test, not the tests after it
    setTimeout(resolve, 5000).unref()
  })
}

// A client that reads responses off one connection as they are on the wire
class Client {
  constructor(port) {
    this.socket = connect(port, '127.0.0.1')
    this.received = Buffer.alloc(0)
    this.waiting = null
    this.ended = false
    this.socket.on('data', (chunk) => {
      this.received = Buffer.concat([this.received, chunk])
      this.waiting?.()
    })
    this.socket.on('close', () => {
      this.ended = true
      this.waiting?.()
    })
    this.socket.on('error', () => {})
  }

  write(data) {
    this.socket.write(data)
  }

  async more() {
    if (this.ended) throw new Error(`connection closed after ${this.received.length} bytes`)
    await new Promise((resolve) => (this.waiting = resolve))
    this.waiting = null
  }

  // The next response: { status, headers: [[name, value as latin1], ...], body }
  async response() {
    let end
    while ((end = this.received.indexOf('\r\n\r\n')) === -1) await this.more()
    const lines = this.received.toString('latin1', 0, end).split('\r\n')
    const status = Number(lines[0].split(' ')[1])
    const headers = lines.slice(1).map((line) => {
      const colon = line.indexOf(':')
      return [line.slice(0, colon), line.slice(colon + 1).replace(/^ /, '')]
    })
    const header = (name) => headers.find((entry) => entry[0].toLowerCase() === name)?.[1]
    let rest = end + 4
    let body
    const trailers = []
    if (header('transfer-encoding') !== undefined) {
      const parts = []
      for (;;) {
        let line
        while ((line = this.received.indexOf('\r\n', rest)) === -1) await this.more()
        const size = parseInt(this.received.toString('latin1', rest, line), 16)
        rest = line + 2
        if (size === 0) break
        while (this.received.length < rest + size + 2) await this.more()
        parts.push(this.received.subarray(rest, rest + size))
        rest += size + 2
      }
      body = Buffer.concat(parts)
      // After the last chunk: the trailers, then an empty line
      for (;;) {
        let line
        while ((line = this.received.indexOf('\r\n', rest)) === -1) await this.more()
        const trailer = this.received.toString('latin1', rest, line)
        rest = line + 2
        if (trailer === '') break
        trailers.push(trailer)
      }
    } else {
      const length = Number(header('content-length') ?? 0)
      while (this.received.length < rest + length) await this.more()
      body = Buffer.from(this.received.subarray(rest, rest + length))
      rest += length
    }
    this.received = this.received.subarray(rest)
    return { status, headers, body: body.toString('latin1'), trailers }
  }

  async get(path) {
    this.write(`GET ${path} HTTP/1.1\r\nhost: test\r\n\r\n`)
    return this.response()
  }

  close() {
    this.socket.destroy()
  }
}

// What the transport adds to a response on its own
const OWN_HEADERS = new Set(['date', 'content-length', 'connection', 'keep-alive', 'transfer-encoding'])

function sent(headers) {
  return headers
    .filter(([name]) => !OWN_HEADERS.has(name.toLowerCase()))
    .map(([name, value]) => [name.toLowerCase(), value])
}

for (const transport of transports) {
  for (const api of apis) {
    const name = `${transport} ${api}`
    // The bytes a value is sent as: UTF-8 by the plain server, latin1 by
    // node:http and its compat layer
    const wire = (value) => Buffer.from(value, api === 'raw' ? 'utf8' : 'latin1').toString('latin1')

    test(`${name}: random response heads arrive as they were set`, LIMIT, async (t) => {
      const seed = Number(process.env.ENCODING_SEED ?? 20261230)
      const next = random(seed)
      const cases = []
      // A header of every length on its own, then lists of any of them
      for (const length of VALUE_LENGTHS) cases.push([['x-value', text(next, VALUE_CHARS, length)]])
      for (const length of NAME_LENGTHS) cases.push([[text(next, TOKEN_CHARS, length), 'named']])
      for (let i = 0; i < 40; i++) cases.push(randomHeaders(next, pick(next, [0, 1, 2, 3, 5, 8, 20, 70, 300])))

      const server = await start(transport, api, (req, res) => {
        const [, index, mode] = req.url.split('/')
        const headers = cases[Number(index)]
        for (const [header, value] of headers) res.setHeader(header, value)
        // The three ways a response leaves: whole, its head ahead of its
        // body, and later
        if (mode === 'write') {
          res.write('o')
          res.end('k')
        } else if (mode === 'later') {
          setImmediate(() => res.end('ok'))
        } else {
          res.end('ok')
        }
      })
      const client = new Client(server.address().port)
      t.after(async () => {
        client.close()
        await stop(server)
      })

      for (let i = 0; i < cases.length; i++) {
        const mode = ['end', 'write', 'later'][i % 3]
        const response = await client.get(`/${i}/${mode}`)
        const context = `seed ${seed}, case ${i} (${mode}): ${cases[i].length} headers`
        assert.strictEqual(response.status, 200, context)
        assert.strictEqual(response.body, 'ok', context)
        const expected = cases[i].map(([header, value]) => [header.toLowerCase(), wire(value)])
        const got = sent(response.headers)
        assert.strictEqual(got.length, expected.length, context)
        for (let j = 0; j < expected.length; j++) {
          assert.strictEqual(got[j][0], expected[j][0], `${context}: name ${j}`)
          // Not deepStrictEqual of the lists: a mismatch of 200000 chars
          // is reported by its lengths
          if (got[j][1] !== expected[j][1]) {
            assert.fail(`${context}: value ${j} of ${expected[j][1].length} bytes arrived as ${got[j][1].length} bytes`)
          }
        }
      }
    })

    test(`${name}: a reflected header value over 64 KiB cannot add headers or a body`, LIMIT, async () => {
      // What poc-header-injection.js sends: after the 65536 bytes a 16-bit
      // length drops, a header and a body in the format of a batch
      const inject = Buffer.concat([
        Buffer.from([10]),
        Buffer.from('set-cookie'),
        Buffer.from([16, 0]),
        Buffer.from('session=attacker'),
        Buffer.from([5, 0, 0, 0]),
        Buffer.from('PWNED'),
      ])
      for (const k of [1, 4, 300]) {
        const value = Buffer.alloc(65536 + k, 0x41)
        inject.copy(value, k)
        const server = await start(transport, api, (req, res) => {
          const chunks = []
          req.on('data', (chunk) => chunks.push(chunk))
          req.on('end', () => {
            try {
              res.setHeader('x-pref', Buffer.concat(chunks).toString('latin1'))
            } catch {
              // Its control characters make it no header value
              res.statusCode = 400
            }
            res.setHeader('content-type', 'text/plain')
            res.end('ok')
          })
        })
        const client = new Client(server.address().port)
        try {
          client.write(`POST / HTTP/1.1\r\nhost: test\r\ncontent-length: ${value.length}\r\n\r\n`)
          client.write(value)
          const response = await client.response()
          assert.strictEqual(response.body, 'ok')
          // Refused as a header value, or sent whole: nothing of it is a
          // header of its own, or the body
          const headers = sent(response.headers)
          const names = headers.map(([header]) => header)
          if (names.length === 2) {
            assert.deepStrictEqual(names, ['x-pref', 'content-type'])
            assert.strictEqual(headers[0][1].length, wire(value.toString('latin1')).length)
          } else {
            assert.deepStrictEqual(names, ['content-type'])
          }
          assert.strictEqual(headers.at(-1)[1], 'text/plain')
          // The server goes on answering
          const again = await client.get('/')
          assert.strictEqual(again.body, 'ok')
        } finally {
          client.close()
          await stop(server)
        }
      }
    })

    test(`${name}: a response with a header over 64 KiB leaves the responses around it alone`, LIMIT, async (t) => {
      const big = 'v'.repeat(65536 + 10)
      const server = await start(transport, api, (req, res) => {
        if (req.url === '/big') res.setHeader('x-big', big)
        res.setHeader('x-url', req.url)
        if (req.url.startsWith('/later')) setImmediate(() => res.end(req.url))
        else res.end(req.url)
      })
      t.after(() => stop(server))
      const port = server.address().port
      // All at once, on connections of their own: whatever shares a batch
      // with the large one
      const paths = []
      for (let i = 0; i < 24; i++) paths.push(i === 7 || i === 16 ? '/big' : i % 3 === 0 ? `/later${i}` : `/now${i}`)
      for (let round = 0; round < 3; round++) {
        const responses = await Promise.all(
          paths.map(async (path) => {
            const client = new Client(port)
            try {
              return await client.get(path)
            } finally {
              client.close()
            }
          }),
        )
        responses.forEach((response, i) => {
          assert.strictEqual(response.status, 200, paths[i])
          assert.strictEqual(response.body, paths[i])
          const headers = Object.fromEntries(sent(response.headers))
          assert.strictEqual(headers['x-url'], paths[i])
          assert.strictEqual(headers['x-big']?.length, paths[i] === '/big' ? big.length : undefined, paths[i])
        })
      }
    })

    test(`${name}: more headers than a response can have are refused where they are set`, LIMIT, async (t) => {
      const seen = []
      const server = await start(transport, api, (req, res) => {
        const count = Number(req.url.slice(1))
        try {
          if (api === 'raw') {
            for (let i = 0; i < count; i++) res.setHeader(`x-${i}`, 'v')
          } else {
            const headers = []
            for (let i = 0; i < count; i++) headers.push(`x-${i}`, 'v')
            res.writeHead(200, headers)
          }
          seen.push('sent')
        } catch (err) {
          seen.push(err.code)
          for (const header of res.getHeaderNames?.() ?? []) res.removeHeader(header)
          res.statusCode = 500
          if (api === 'raw') {
            // What was set stays: the response is the handler's to finish
            res.end('too many')
            return
          }
        }
        res.end('done')
      })
      const client = new Client(server.address().port)
      t.after(async () => {
        client.close()
        await stop(server)
      })
      const most = batched.MAX_RESPONSE_HEADERS
      assert.strictEqual(typeof most, 'number')
      const fits = await client.get(`/${api === 'raw' ? most : most - 4}`)
      assert.strictEqual(fits.status, 200)
      assert.strictEqual(sent(fits.headers).length, api === 'raw' ? most : most - 4)
      const over = await client.get(`/${most + 1}`)
      assert.strictEqual(over.status, 500)
      assert.deepStrictEqual(seen, ['sent', 'ERR_OUT_OF_RANGE'])
      const after = await client.get('/2')
      assert.strictEqual(after.status, 200)
      assert.strictEqual(sent(after.headers).length, 2)
    })

    test(`${name}: a header name longer than a name can be is refused where it is set`, LIMIT, async (t) => {
      const seen = []
      const server = await start(transport, api, (req, res) => {
        const length = Number(req.url.slice(1))
        try {
          res.setHeader('n'.repeat(length), 'v')
        } catch (err) {
          seen.push(err.code)
        }
        res.end('done')
      })
      const client = new Client(server.address().port)
      t.after(async () => {
        client.close()
        await stop(server)
      })
      const longest = batched.MAX_HEADER_NAME_LENGTH
      assert.strictEqual(typeof longest, 'number')
      const fits = await client.get(`/${longest}`)
      assert.deepStrictEqual(sent(fits.headers), [['n'.repeat(longest), 'v']])
      for (const length of [longest + 1, longest * 2 + 7]) {
        const over = await client.get(`/${length}`)
        assert.strictEqual(over.status, 200)
        assert.deepStrictEqual(sent(over.headers), [])
      }
      assert.deepStrictEqual(seen, ['ERR_OUT_OF_RANGE', 'ERR_OUT_OF_RANGE'])
    })
  }

  test(
    `${transport} compat: more trailers than a response can have are refused where they are added`,
    LIMIT,
    async (t) => {
      const seen = []
      const server = await start(transport, 'compat', (req, res) => {
        const count = Number(req.url.slice(1))
        const trailers = {}
        for (let i = 0; i < count; i++) trailers[`x-${i}`] = 'v'
        // hyper sends the trailers a response announced
        res.setHeader('Trailer', 'x-0, x-1, x-2')
        res.write('body')
        try {
          res.addTrailers(trailers)
          seen.push('added')
        } catch (err) {
          seen.push(err.code)
        }
        res.end()
      })
      const client = new Client(server.address().port)
      t.after(async () => {
        client.close()
        await stop(server)
      })
      for (const count of [3, batched.MAX_RESPONSE_HEADERS + 1, 2]) {
        client.write(`GET /${count} HTTP/1.1\r\nhost: test\r\nte: trailers\r\n\r\n`)
        const response = await client.response()
        assert.strictEqual(response.status, 200)
        assert.strictEqual(response.body, 'body')
        assert.strictEqual(response.trailers.length, count > 3 ? 0 : count)
      }
      assert.deepStrictEqual(seen, ['added', 'ERR_OUT_OF_RANGE', 'added'])
    },
  )

  test(
    `${transport} compat: a head written to the socket that cannot be carried resets the connection`,
    LIMIT,
    async (t) => {
      const server = await start(transport, 'compat', (req, res) => {
        if (req.url === '/fine') return res.end('fine')
        const name = req.url === '/name' ? 'n'.repeat(batched.MAX_HEADER_NAME_LENGTH + 1) : 'x-ok'
        let head = `HTTP/1.1 200 OK\r\ncontent-length: 2\r\n${name}: v\r\n`
        if (req.url === '/count') head += 'x-more: v\r\n'.repeat(batched.MAX_RESPONSE_HEADERS)
        res.socket.write(head + '\r\nok')
      })
      t.after(() => stop(server))
      const port = server.address().port
      for (const path of ['/name', '/count']) {
        const client = new Client(port)
        client.write(`GET ${path} HTTP/1.1\r\nhost: test\r\n\r\n`)
        // Nothing of a response, and the connection ends
        await assert.rejects(client.response(), /connection closed after 0 bytes/)
        client.close()
      }
      const client = new Client(port)
      const raw = await client.get('/raw')
      assert.strictEqual(raw.body, 'ok')
      assert.deepStrictEqual(sent(raw.headers), [['x-ok', 'v']])
      client.close()
      const after = new Client(port)
      assert.strictEqual((await after.get('/fine')).body, 'fine')
      after.close()
    },
  )

  test(`${transport}: a response of one server cannot answer a request of another`, LIMIT, async (t) => {
    // Request ids are handed out in sequence: a response written for an id
    // that another server gave out must not reach that server's client
    let victimId
    let release
    const victim = await start(transport, 'raw', (req, res) => {
      if (req.url === '/before') return res.end('before')
      victimId = req._id
      release = () => res.end('the real page')
    })
    const other = await start(transport, 'raw', (req, res) => {
      // As a forged record would: a whole response under the other id
      other._queueResponse(victimId, 200, ['x-forged', 'yes'], 'forged')
      res.end('mine')
    })
    const waiting = new Client(victim.address().port)
    const attacker = new Client(other.address().port)
    t.after(async () => {
      waiting.close()
      attacker.close()
      await stop(victim)
      await stop(other)
    })
    // Where every server counts its own requests (the thread transport),
    // an id the other server has not given out itself
    for (let i = 0; i < 3; i++) assert.strictEqual((await waiting.get('/before')).body, 'before')
    waiting.write('GET /victim HTTP/1.1\r\nhost: test\r\n\r\n')
    while (victimId === undefined) await new Promise((resolve) => setTimeout(resolve, 5))
    assert.strictEqual((await attacker.get('/')).body, 'mine')
    // Long enough for a forged response to have gone out
    await new Promise((resolve) => setTimeout(resolve, 50))
    release()
    const response = await waiting.response()
    assert.strictEqual(response.body, 'the real page')
    assert.deepStrictEqual(sent(response.headers), [])
  })

  test(
    `${transport}: a batch of responses that cannot be read is dropped, and the next one is sent`,
    LIMIT,
    async (t) => {
      const errors = t.mock.method(console, 'error', () => {})
      const server = await start(transport, 'raw', (req, res) => {
        if (req.url !== '/broken') return res.end('fine')
        setImmediate(() => {
          if (transport === 'local') {
            // Half a response head, as no serializer writes it
            const heads = server._heads
            heads.reserve(16)
            heads.buffer.fill(0xff, heads.offset, heads.offset + 9)
            heads.offset += 9
            server._scheduleFlush()
          } else {
            // A head no serializer takes
            server._responseHeadersQueue.push({
              requestId: req._id,
              statusCode: 200,
              headers: ['n'.repeat(batched.MAX_HEADER_NAME_LENGTH + 1), 'v'],
              utf8: true,
            })
            server._scheduleHeadersFlush()
          }
        })
      })
      t.after(() => stop(server))
      const port = server.address().port
      const broken = new Client(port)
      broken.write('GET /broken HTTP/1.1\r\nhost: test\r\n\r\n')
      await new Promise((resolve) => setTimeout(resolve, 100))
      broken.close()
      assert.ok(errors.mock.callCount() >= 1, 'the dropped batch is reported')
      // Whole responses and streamed ones, in batches after the broken one
      for (let i = 0; i < 3; i++) {
        const client = new Client(port)
        assert.strictEqual((await client.get('/')).body, 'fine')
        client.close()
      }
    },
  )

  test(`${transport}: the victim of poc-cross-response.js gets its own page`, LIMIT, async (t) => {
    const server = await start(transport, 'raw', (req, res) => {
      if (req.url === '/victim') {
        setTimeout(() => {
          res.setHeader('content-type', 'text/plain')
          res.end('the real victim page')
        }, 150)
        return
      }
      const chunks = []
      req.on('data', (chunk) => chunks.push(chunk))
      req.on('end', () => {
        try {
          res.setHeader('x-pref', Buffer.concat(chunks).toString())
        } catch {
          res.statusCode = 400
        }
        res.end('ok')
      })
    })
    t.after(() => stop(server))
    const port = server.address().port
    const victim = new Client(port)
    victim.write('GET /victim HTTP/1.1\r\nhost: test\r\n\r\n')
    await new Promise((resolve) => setTimeout(resolve, 30))

    // The end of the attacker's own response, then whole responses for the
    // ids around its own, in the format of a batch
    const records = [Buffer.from([0, 0, 0, 0])]
    for (let id = 1; id <= 64; id++) {
      const body = Buffer.from('<script>alert("forged")</script>')
      const record = Buffer.alloc(12)
      record.writeBigUInt64LE(BigInt(id), 0)
      record.writeUInt16LE(200 | 0x8000, 8)
      record.writeUInt16LE(1, 10)
      const length = Buffer.alloc(4)
      length.writeUInt32LE(body.length)
      records.push(
        record,
        Buffer.from([10]),
        Buffer.from('set-cookie'),
        Buffer.from([16, 0]),
        Buffer.from('session=attacker'),
        length,
        body,
      )
    }
    const inject = Buffer.concat(records)
    const value = Buffer.alloc(65536 + 1 + inject.length, 0x41)
    inject.copy(value, 1)
    const attacker = new Client(port)
    attacker.write(`POST /pref HTTP/1.1\r\nhost: test\r\ncontent-length: ${value.length}\r\n\r\n`)
    attacker.write(value)

    const response = await victim.response()
    victim.close()
    attacker.close()
    assert.strictEqual(response.body, 'the real victim page')
    assert.deepStrictEqual(sent(response.headers), [['content-type', 'text/plain']])
  })
}

// Reads a flat header list as writeHeaderList() and serializeHeaderBlock()
// write it: [[name bytes, value bytes], ...] and the offset after it
function readHeaderList(buffer, offset) {
  const count = buffer.readUInt16LE(offset)
  offset += 2
  const headers = []
  for (let i = 0; i < count; i++) {
    const nameLength = buffer.readUInt16LE(offset)
    const name = buffer.subarray(offset + 2, offset + 2 + nameLength)
    offset += 2 + nameLength
    const valueLength = buffer.readUInt32LE(offset)
    headers.push([name, buffer.subarray(offset + 4, offset + 4 + valueLength)])
    offset += 4 + valueLength
  }
  return { headers, offset }
}

test('the serializers write every length whole: random header lists read back as they were', () => {
  const seed = Number(process.env.ENCODING_SEED ?? 20261230)
  const next = random(seed)
  const lists = [[]]
  for (const length of VALUE_LENGTHS) lists.push([['x-value', text(next, VALUE_CHARS, length)]])
  for (const length of [...NAME_LENGTHS, 65534, 65535]) lists.push([[text(next, TOKEN_CHARS, length), 'named']])
  for (const count of [1, 2, 255, 256, 257, 1000]) lists.push(randomHeaders(random(seed + count), count))
  for (let i = 0; i < 30; i++) lists.push(randomHeaders(next, pick(next, [0, 1, 2, 3, 5, 8, 20, 70])))
  // Values far over what 16 bits count, and one over what 24 bits do
  lists.push([['x-large', text(next, VALUE_CHARS, 1 << 20)]])
  lists.push([['x-larger', 'v'.repeat((1 << 24) + 3)]])

  for (const utf8 of [true, false]) {
    const encoding = utf8 ? 'utf8' : 'latin1'
    const events = lists.map((headers, i) => ({ requestId: i + 1, statusCode: 200, headers: headers.flat(), utf8 }))

    // All of them in one batch, as the thread transport writes them, and
    // each on its own, as the local one does
    const batch = batched.serializeResponseHeaders(events)
    let offset = 0
    for (let i = 0; i < lists.length; i++) {
      const context = `seed ${seed}, ${encoding} list ${i} of ${lists[i].length}`
      assert.strictEqual(Number(batch.readBigUInt64LE(offset)), i + 1, context)
      assert.strictEqual(batch.readUInt16LE(offset + 8), 200, context)
      const read = readHeaderList(batch, offset + 10)
      offset = read.offset
      assert.strictEqual(read.headers.length, lists[i].length, context)

      const flat = lists[i].flat()
      const own = Buffer.allocUnsafe(batched.headerListSize(flat, utf8))
      const view = new DataView(own.buffer, own.byteOffset, own.byteLength)
      const end = batched.writeHeaderList(own, view, 0, flat, utf8)
      assert.ok(end <= own.length, context)
      const alone = readHeaderList(own, 0)
      assert.strictEqual(alone.offset, end, context)

      for (let j = 0; j < lists[i].length; j++) {
        const [name, value] = lists[i][j]
        for (const got of [read.headers[j], alone.headers[j]]) {
          assert.ok(got[0].equals(Buffer.from(name, encoding)), `${context}: name ${j}`)
          assert.ok(got[1].equals(Buffer.from(value, encoding)), `${context}: value ${j} of ${value.length} chars`)
        }
      }

      // Trailers are latin1, in the same format
      if (!utf8) {
        const block = batched.serializeHeaderBlock(flat)
        const trailers = readHeaderList(block, 0)
        assert.strictEqual(trailers.offset, block.length, context)
        assert.strictEqual(trailers.headers.length, lists[i].length, context)
        for (let j = 0; j < lists[i].length; j++) {
          assert.ok(trailers.headers[j][0].equals(Buffer.from(lists[i][j][0], 'latin1')), `${context}: trailer ${j}`)
          assert.ok(trailers.headers[j][1].equals(Buffer.from(lists[i][j][1], 'latin1')), `${context}: trailer ${j}`)
        }
      }
    }
    assert.strictEqual(offset, batch.length, `${encoding}: the batch ends with its last head`)
  }
})

test('the serializers refuse what no field holds, and write nothing of it', () => {
  const tooLong = 'n'.repeat(batched.MAX_HEADER_NAME_LENGTH + 1)
  const tooMany = []
  for (let i = 0; i <= batched.MAX_RESPONSE_HEADERS; i++) tooMany.push(`x-${i}`, 'v')
  for (const headers of [[tooLong, 'v'], ['x-ok', 'v', tooLong, 'v'], tooMany]) {
    for (const utf8 of [true, false]) {
      const buffer = Buffer.alloc(batched.headerListSize(headers, utf8))
      const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
      assert.throws(() => batched.writeHeaderList(buffer, view, 0, headers, utf8), { code: 'ERR_OUT_OF_RANGE' })
      assert.throws(() => batched.serializeResponseHeaders([{ requestId: 1, statusCode: 200, headers, utf8 }]), {
        code: 'ERR_OUT_OF_RANGE',
      })
    }
    assert.throws(() => batched.serializeHeaderBlock(headers), { code: 'ERR_OUT_OF_RANGE' })
  }
  assert.throws(
    () => batched.serializeResponseHeaders([{ requestId: 1, statusCode: 200, headers: { [tooLong]: 'v' } }]),
    { code: 'ERR_OUT_OF_RANGE' },
  )
})

test(
  'a batch larger than its length can say is refused where it is written',
  { skip: process.platform === 'win32' },
  () => {
    const { BatchBuffer } = require('../lib/local-batched.js')
    const batch = new BatchBuffer(64)
    batch.reserve(1000)
    assert.ok(batch.buffer.length >= 1000)
    // As after 4 GiB of responses written in one turn: Rust is told how
    // much of the buffer to read in 32 bits
    batch.offset = 0xffffff00
    assert.throws(() => batch.reserve(0x100), { code: 'ERR_OUT_OF_RANGE' })
    assert.strictEqual(batch.offset, 0xffffff00)
  },
)

test('a body chunk no length counts goes to Rust in parts', (t) => {
  // 4 GiB and more: its length does not fit the 32 bits of a body event,
  // and the largest of them are markers
  let huge
  try {
    huge = Buffer.allocUnsafeSlow(2 ** 32 + 4096)
  } catch {
    t.skip('no memory for a Buffer of 4 GiB')
    return
  }
  const parts = batched.splitHuge(huge)
  assert.ok(parts.length > 1)
  let total = 0
  for (const part of parts) {
    assert.ok(part.length > 0 && part.length < 0x80000000)
    assert.strictEqual(part.buffer, huge.buffer)
    assert.strictEqual(part.byteOffset, huge.byteOffset + total)
    total += part.length
  }
  assert.strictEqual(total, huge.length)

  // The thread transport's batch has an event apart for each
  const apart = []
  const batch = batched.serializeResponseBodies(
    parts.map((data) => ({ requestId: 7, len: data.length, data })),
    undefined,
    apart,
  )
  assert.strictEqual(batch.length, parts.length * 12)
  assert.strictEqual(apart.length, parts.length)
  for (let i = 0; i < parts.length; i++)
    assert.strictEqual(batch.readUInt32LE(i * 12 + 8), batched.RESPONSE_CHUNK_APART)
})
