import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { Agent, request } from 'node:http'
import { once } from 'node:events'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'
const compat = require('../compat/index.js')
const impls = {
  exchange: require('../lib/batched.js').createServer,
  // node:http's ServerResponse on the batched transports: its head, chunks
  // and end reach the transport one by one
  'compat thread': (handler) => compat.createThreadServer({}, handler),
  ...(local
    ? {
        'local batched': require('../lib/local-batched.js').createLocalBatchedServer,
        local: require('../lib/local.js').createLocalServer,
        'compat local': (handler) => compat.createLocalServer({}, handler),
      }
    : {}),
}

// One GET: status, headers and the whole body
async function get(port, path, agent?) {
  const req = request({ port, host: '127.0.0.1', path, agent })
  req.end()
  const [res] = await once(req, 'response')
  const chunks = []
  for await (const chunk of res) chunks.push(chunk)
  return { status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }
}

// `length` bytes that differ from one position to the next and from one
// seed to the next
function pattern(length, seed = 0) {
  const bytes = Buffer.allocUnsafe(length)
  for (let i = 0; i < length; i++) bytes[i] = (i * 31 + (i >> 8) + seed * 7) & 0xff
  return bytes
}

// Text of `length` chars with every UTF-8 width in it
function text(length, seed = 0) {
  const alphabet = ['a', 'Z', '0', ' ', 'é', 'ß', '€', '✓', '😀']
  let string = ''
  for (let i = 0; string.length < length; i++) string += alphabet[(i * 7 + seed) % alphabet.length]
  return string
}

for (const [name, createServer] of Object.entries(impls)) {
  async function start(t, handler) {
    const server = createServer(handler)
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return server.address().port
  }

  test(`${name}: end() sends a string, bytes or nothing, with the head`, async (t) => {
    const bodies = {
      '/string': 'Hello World',
      '/utf8': 'héllo wörld ✓ 😀',
      '/buffer': Buffer.from([0, 1, 2, 254, 255]),
      '/bytes': new Uint8Array([9, 8, 7]),
      '/empty-string': '',
      '/empty-buffer': Buffer.alloc(0),
      '/nothing': undefined,
      '/null': null,
    }
    const port = await start(t, (req, res) => {
      if (req.url === '/missing') {
        res.statusCode = 404
        res.setHeader('X-Why', 'not here')
        res.end('nope')
        return
      }
      res.setHeader('X-Path', req.url)
      res.end(bodies[req.url])
    })
    // Twice: the second response of each kind meets what the first left
    for (let round = 0; round < 2; round++) {
      for (const [path, body] of Object.entries(bodies)) {
        const expected = Buffer.from(body ?? '')
        const res = await get(port, path)
        assert.strictEqual(res.status, 200, path)
        assert.strictEqual(res.headers['x-path'], path)
        assert.strictEqual(res.headers['content-length'], String(expected.length), path)
        assert.deepStrictEqual(res.body, expected, path)
      }
      const missing = await get(port, '/missing')
      assert.strictEqual(missing.status, 404)
      assert.strictEqual(missing.headers['x-why'], 'not here')
      assert.strictEqual(missing.body.toString(), 'nope')
    }
  })

  test(`${name}: responses on one connection keep to their own bytes`, async (t) => {
    // What a response's length says is where the next one starts
    const bodies = ['first', '', 'ß', '', Buffer.from([0, 13, 10, 13, 10]), 'x'.repeat(5000), '', 'last']
    const port = await start(t, (req, res) => {
      const body = bodies[Number(req.url.slice(1))]
      res.setHeader('X-Index', req.url.slice(1))
      if (body === '') res.end()
      else res.end(body)
    })
    const agent = new Agent({ keepAlive: true, maxSockets: 1 })
    t.after(() => agent.destroy())
    for (let round = 0; round < 3; round++) {
      for (let i = 0; i < bodies.length; i++) {
        const res = await get(port, `/${i}`, agent)
        assert.strictEqual(res.status, 200)
        assert.strictEqual(res.headers['x-index'], String(i))
        assert.deepStrictEqual(res.body, Buffer.from(bodies[i]))
      }
    }
  })

  test(`${name}: a body larger than the response buffers arrives whole`, async (t) => {
    const bytes = pattern(3 * 1024 * 1024 + 17)
    const string = text(1024 * 1024 + 3)
    const port = await start(t, (req, res) => {
      res.setHeader('Content-Type', 'application/octet-stream')
      res.end(req.url === '/bytes' ? bytes : req.url === '/string' ? string : 'small')
    })
    for (let round = 0; round < 2; round++) {
      const first = await get(port, '/bytes')
      assert.strictEqual(first.body.length, bytes.length)
      assert.ok(first.body.equals(bytes))
      const second = await get(port, '/string')
      assert.ok(second.body.equals(Buffer.from(string)))
      // A small one after them
      const third = await get(port, '/small')
      assert.strictEqual(third.body.toString(), 'small')
    }
  })

  test(`${name}: responses of one batch that outgrow the buffers keep their own bodies`, async (t) => {
    const size = 48 * 1024
    const port = await start(t, (req, res) => {
      const n = Number(req.url.slice(1))
      res.setHeader('X-N', String(n))
      // Strings and bytes, one after the other
      res.end(n % 2 === 0 ? text(size, n) : pattern(size, n))
    })
    const agent = new Agent({ keepAlive: true, maxSockets: 64 })
    t.after(() => agent.destroy())
    for (let round = 0; round < 2; round++) {
      const responses = await Promise.all(Array.from({ length: 128 }, (_, n) => get(port, `/${n}`, agent)))
      for (let n = 0; n < responses.length; n++) {
        const expected = n % 2 === 0 ? Buffer.from(text(size, n)) : pattern(size, n)
        assert.strictEqual(responses[n].headers['x-n'], String(n))
        assert.ok(responses[n].body.equals(expected), `body of response ${n}`)
      }
    }
  })

  test(`${name}: chunks written before end() arrive in order, with what end() adds`, async (t) => {
    const big = pattern(700 * 1024, 3)
    const port = await start(t, (req, res) => {
      res.setHeader('X-Kind', req.url)
      if (req.url === '/small') {
        res.write('a')
        res.write(Buffer.from('b'))
        res.end('ç')
      } else if (req.url === '/no-final') {
        res.write('only')
        res.end()
      } else {
        res.write(big)
        res.write(text(300 * 1024, 1))
        res.write(big)
        res.end('tail')
      }
    })
    for (let round = 0; round < 2; round++) {
      assert.strictEqual((await get(port, '/small')).body.toString(), 'abç')
      assert.strictEqual((await get(port, '/no-final')).body.toString(), 'only')
      const res = await get(port, '/big')
      assert.strictEqual(res.headers['x-kind'], '/big')
      assert.ok(res.body.equals(Buffer.concat([big, Buffer.from(text(300 * 1024, 1)), big, Buffer.from('tail')])))
    }
  })

  test(`${name}: a response ended after its batch arrives`, async (t) => {
    const port = await start(t, (req, res) => {
      res.setHeader('X-Kind', req.url)
      if (req.url === '/late') {
        setTimeout(() => res.end('late'), 5)
      } else if (req.url === '/late-empty') {
        setTimeout(() => {
          res.statusCode = 204
          res.end()
        }, 5)
      } else {
        // The head and a chunk now, the rest later
        res.write('first ')
        setTimeout(() => res.end('second'), 5)
      }
    })
    for (let round = 0; round < 2; round++) {
      const late = await get(port, '/late')
      assert.strictEqual(late.headers['x-kind'], '/late')
      assert.strictEqual(late.body.toString(), 'late')
      const empty = await get(port, '/late-empty')
      assert.strictEqual(empty.status, 204)
      assert.strictEqual(empty.body.length, 0)
      assert.strictEqual((await get(port, '/split')).body.toString(), 'first second')
    }
  })

  test(`${name}: whole, streamed and late responses of one batch do not mix`, async (t) => {
    const port = await start(t, (req, res) => {
      const n = Number(req.url.slice(1))
      res.setHeader('X-N', String(n))
      switch (n % 4) {
        case 0:
          res.end(`whole ${n}`)
          break
        case 1:
          res.write(`streamed `)
          res.end(String(n))
          break
        case 2:
          res.write('split ')
          setImmediate(() => res.end(String(n)))
          break
        default:
          setImmediate(() => res.end(`late ${n}`))
      }
    })
    const agent = new Agent({ keepAlive: true, maxSockets: 32 })
    t.after(() => agent.destroy())
    const kinds = ['whole', 'streamed', 'split', 'late']
    for (let round = 0; round < 3; round++) {
      const responses = await Promise.all(Array.from({ length: 96 }, (_, n) => get(port, `/${n}`, agent)))
      for (let n = 0; n < responses.length; n++) {
        assert.strictEqual(responses[n].headers['x-n'], String(n))
        assert.strictEqual(responses[n].body.toString(), `${kinds[n % 4]} ${n}`)
      }
    }
  })

  // Pieces of several responses, written in turns: every response gets its
  // own, in the order they were written, whatever their kind and size
  test(`${name}: pieces of responses written in turns stay with their response`, async (t) => {
    const piece = (n, i) => {
      // Small ones, and some that add up to more than a batch takes at once
      const length = (n + i) % 5 === 0 ? 30 * 1024 : 1 + ((n * 37 + i * 11) % 900)
      return i % 2 === 0 ? text(length, n + i) : pattern(length, n * 3 + i)
    }
    const pieces = (n) => 2 + (n % 5)
    const expected = (n) => {
      const parts = []
      for (let i = 0; i < pieces(n); i++) parts.push(Buffer.from(piece(n, i)))
      if (n % 3 === 0) parts.push(Buffer.from(`end ${n}`))
      return Buffer.concat(parts)
    }
    const end = (n, res) => {
      if (n % 3 === 0) res.end(`end ${n}`)
      else res.end()
    }
    const group = 8
    let waiting = []
    const port = await start(t, (req, res) => {
      const n = Number(req.url.slice(1))
      res.setHeader('X-N', String(n))
      waiting.push([n, res])
      if (waiting.length < group) return
      const all = waiting
      waiting = []
      for (let i = 0; i < 6; i++) {
        for (const [n, res] of all) {
          if (i < pieces(n)) res.write(piece(n, i))
          // Some end as soon as their last piece is written, some later
          if (i === pieces(n) - 1 && n % 2 === 0) end(n, res)
        }
      }
      for (const [n, res] of all) {
        if (n % 2 === 1) end(n, res)
      }
    })
    const agent = new Agent({ keepAlive: true, maxSockets: group })
    t.after(() => agent.destroy())
    for (let round = 0; round < 3; round++) {
      const responses = await Promise.all(Array.from({ length: group * 3 }, (_, n) => get(port, `/${n}`, agent)))
      for (let n = 0; n < responses.length; n++) {
        assert.strictEqual(responses[n].headers['x-n'], String(n))
        assert.ok(responses[n].body.equals(expected(n)), `response ${n} of round ${round}`)
      }
    }
  })

  test(`${name}: large responses answered together, whole and in pieces, keep their own bodies`, async (t) => {
    const size = 40 * 1024
    // Every response is produced in one go, once all the requests are in:
    // more than the buffers of a batch hold at once
    const waiting = []
    const count = 48
    const answer = (n, res) => {
      res.setHeader('X-N', String(n))
      switch (n % 5) {
        case 0:
          res.end(text(size, n))
          break
        case 1:
          res.end(pattern(size, n))
          break
        case 2:
          res.write(text(size, n))
          res.end()
          break
        case 3:
          res.write(pattern(size, n))
          res.end(`tail ${n}`)
          break
        default:
          res.write(pattern(size, n))
          setImmediate(() => res.end(text(size, n)))
      }
    }
    const port = await start(t, (req, res) => {
      waiting.push([Number(req.url.slice(1)), res])
      if (waiting.length === count) {
        for (const [n, res] of waiting.splice(0)) answer(n, res)
      }
    })
    const expected = (n) => {
      switch (n % 5) {
        case 0:
        case 2:
          return Buffer.from(text(size, n))
        case 1:
          return pattern(size, n)
        case 3:
          return Buffer.concat([pattern(size, n), Buffer.from(`tail ${n}`)])
        default:
          return Buffer.concat([pattern(size, n), Buffer.from(text(size, n))])
      }
    }
    const agent = new Agent({ keepAlive: true, maxSockets: count })
    t.after(() => agent.destroy())
    for (let round = 0; round < 3; round++) {
      const responses = await Promise.all(Array.from({ length: count }, (_, n) => get(port, `/${n}`, agent)))
      for (let n = 0; n < count; n++) {
        assert.strictEqual(responses[n].headers['x-n'], String(n))
        assert.ok(responses[n].body.equals(expected(n)), `round ${round}: body of response ${n}`)
      }
    }
  })

  test(`${name}: a response with many and long headers goes out with its body`, async (t) => {
    // More than the response buffers hold of heads
    const value = 'v'.repeat(4000)
    const port = await start(t, (req, res) => {
      for (let i = 0; i < 40; i++) res.setHeader(`X-Header-${i}`, `${i}-${value}`)
      res.end(`body of ${req.url}`)
    })
    const agent = new Agent({ keepAlive: true, maxSockets: 16, maxHeaderSize: 1024 * 1024 })
    t.after(() => agent.destroy())
    const responses = await Promise.all(
      Array.from({ length: 32 }, (_, n) => {
        const req = request({ port, host: '127.0.0.1', path: `/${n}`, agent, maxHeaderSize: 1024 * 1024 })
        req.end()
        return once(req, 'response').then(async ([res]) => {
          const chunks = []
          for await (const chunk of res) chunks.push(chunk)
          return { headers: res.headers, body: Buffer.concat(chunks).toString() }
        })
      }),
    )
    for (let n = 0; n < responses.length; n++) {
      assert.strictEqual(responses[n].body, `body of /${n}`)
      for (let i = 0; i < 40; i++) assert.strictEqual(responses[n].headers[`x-header-${i}`], `${i}-${value}`)
    }
  })
}
