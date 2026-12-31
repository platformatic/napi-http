import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { createServer as createNodeServer } from 'node:http'
import { connect } from 'node:net'
import { connect as tlsConnect } from 'node:tls'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)

const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'), 'utf8')

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'
const compat = require('../compat/index.js')
const impls = {
  // What a client that pipelines sees on node:http is what it sees here
  node: (handler) => createNodeServer(handler),
  exchange: require('../lib/batched.js').createServer,
  'compat thread': (handler) => compat.createThreadServer({}, handler),
  ...(local
    ? {
        'local batched': require('../lib/local-batched.js').createLocalBatchedServer,
        local: require('../lib/local.js').createLocalServer,
        'compat local': (handler) => compat.createLocalServer({}, handler),
        'local batched tls': (handler) =>
          require('../lib/local-batched.js').createLocalBatchedServer(handler, { key, cert }),
        'local tls': (handler) => require('../lib/local.js').createLocalServer(handler, { key, cert }),
      }
    : {}),
}
// The servers that send the responses of a pipeline together
const together = ['local batched', 'local', 'compat local', 'local batched tls', 'local tls']
// local.js sends a response when it ends: nothing of it before
const buffered = ['local', 'local tls']

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

// `length` bytes that differ from one position to the next and from one
// seed to the next
function pattern(length, seed = 0) {
  const bytes = Buffer.allocUnsafe(length)
  for (let i = 0; i < length; i++) bytes[i] = (i * 31 + (i >> 8) + seed * 7) & 0xff
  return bytes
}

// The responses in what a connection received, one after the other: the
// last one may still be on its way (`complete` is false)
function parse(buffer) {
  const responses = []
  let at = 0
  for (;;) {
    const end = buffer.indexOf('\r\n\r\n', at)
    if (end === -1) break
    const head = buffer.toString('latin1', at, end)
    const response = { status: Number(head.slice(9, 12)), head, body: Buffer.alloc(0), complete: false }
    responses.push(response)
    const start = end + 4
    const length = /\r\ncontent-length: *(\d+)/i.exec(head)
    if (length !== null) {
      const stop = start + Number(length[1])
      response.body = buffer.subarray(start, stop)
      if (buffer.length < stop) break
      at = stop
    } else if (/\r\ntransfer-encoding: *chunked/i.test(head)) {
      const pieces = []
      let piece = start
      let done = false
      for (;;) {
        const line = buffer.indexOf('\r\n', piece)
        if (line === -1) break
        const size = parseInt(buffer.toString('latin1', piece, line), 16)
        if (buffer.length < line + 2 + size + 2) break
        piece = line + 2 + size + 2
        if (size === 0) {
          done = true
          break
        }
        pieces.push(buffer.subarray(line + 2, line + 2 + size))
      }
      response.body = Buffer.concat(pieces)
      if (!done) break
      at = piece
    } else {
      at = start
    }
    response.complete = true
  }
  return responses
}

const get = (path, headers = '') => `GET ${path} HTTP/1.1\r\nHost: localhost\r\n${headers}\r\n`
const post = (path, body) =>
  Buffer.concat([
    Buffer.from(`POST ${path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: ${body.length}\r\n\r\n`),
    body,
  ])

for (const [name, createServer] of Object.entries(impls)) {
  const tls = name.endsWith(' tls')

  async function start(t, handler) {
    const server = createServer(handler)
    await new Promise((resolve) => {
      const listening = server.listen(0, '127.0.0.1', resolve)
      if (typeof listening?.then === 'function') listening.then(resolve)
    })
    t.after(() => {
      server.closeAllConnections?.()
      return server.close()
    })
    return server.address().port
  }

  // A connection that writes what it is told to and keeps all it receives
  async function open(t, port) {
    const socket = tls ? tlsConnect({ port, host: '127.0.0.1', rejectUnauthorized: false }) : connect(port, '127.0.0.1')
    const client = {
      socket,
      // What each 'data' event brought
      chunks: [],
      closed: false,
      send(...requests) {
        socket.write(Buffer.concat(requests.map((request) => Buffer.from(request))))
      },
      responses() {
        return parse(Buffer.concat(client.chunks))
      },
      // The bodies of the complete responses, as text
      bodies() {
        return client
          .responses()
          .filter((response) => response.complete)
          .map((response) => response.body.toString())
      },
      // Whether `count` complete responses arrived within `ms`
      async complete(count, ms = 5000) {
        const deadline = Date.now() + ms
        for (;;) {
          if (client.bodies().length >= count) return true
          if (Date.now() > deadline || client.closed) return client.bodies().length >= count
          await sleep(2)
        }
      },
    }
    socket.on('data', (chunk) => client.chunks.push(chunk))
    socket.on('error', () => {})
    socket.on('close', () => {
      client.closed = true
    })
    t.after(() => socket.destroy())
    await new Promise((resolve, reject) => {
      socket.once(tls ? 'secureConnect' : 'connect', resolve)
      socket.once('error', reject)
    })
    return client
  }

  test(`${name}: pipelined requests are answered in order, each with its own response`, async (t) => {
    const large = (n) => pattern(20_000 + n * 1_000, n)
    const port = await start(t, (req, res) => {
      const n = Number(req.url.slice(req.url.lastIndexOf('/') + 1))
      if (req.url.startsWith('/large/')) {
        res.end(large(n))
      } else if (req.url.startsWith('/pieces/')) {
        res.write(`one ${n} `)
        res.write(Buffer.from(`two ${n} `))
        res.end(`three ${n}`)
      } else if (req.url.startsWith('/echo/')) {
        const chunks = []
        req.on('data', (chunk) => chunks.push(chunk))
        req.on('end', () => res.end(Buffer.concat(chunks)))
      } else if (req.url.startsWith('/empty/')) {
        res.statusCode = 204
        res.end()
      } else {
        res.setHeader('X-N', String(n))
        res.end(`small ${n}`)
      }
    })
    const client = await open(t, port)
    let sent = 0
    const expected = []
    // Bursts of several sizes, one after the other on the same connection
    for (const burst of [1, 2, 16, 40, 3, 64]) {
      const requests = []
      for (let i = 0; i < burst; i++) {
        const n = sent++
        switch (n % 7) {
          case 3:
            requests.push(get(`/large/${n}`))
            expected.push(large(n).toString())
            break
          case 4:
            requests.push(get(`/pieces/${n}`))
            expected.push(`one ${n} two ${n} three ${n}`)
            break
          case 5: {
            const body = pattern(n % 2 === 0 ? 300 : 70_000, n)
            requests.push(post(`/echo/${n}`, body))
            expected.push(body.toString())
            break
          }
          case 6:
            requests.push(get(`/empty/${n}`))
            expected.push('')
            break
          default:
            requests.push(get(`/small/${n}`))
            expected.push(`small ${n}`)
        }
      }
      client.send(...requests)
      assert.ok(await client.complete(sent), `burst of ${burst}: ${client.bodies().length} of ${sent} responses`)
    }
    const bodies = client.bodies()
    assert.strictEqual(bodies.length, expected.length)
    for (let n = 0; n < expected.length; n++) {
      assert.ok(bodies[n] === expected[n], `response ${n} has the body of another, or not all of its own`)
    }
    const responses = client.responses()
    assert.strictEqual(responses[0].head.match(/\r\nx-n: (\d+)/i)?.[1], '0')
    assert.strictEqual(responses[7].head.match(/\r\nx-n: (\d+)/i)?.[1], '7')
    assert.strictEqual(responses[6].status, 204)
  })

  // A response is not kept back for the ones after it: neither when the
  // next request is the last one the client sent, nor when more follow it
  for (const after of [[], ['/after'], ['/after', '/more', '/and-more']]) {
    test(`${name}: a response does not wait for a slow one after it (${after.length} requests behind)`, async (t) => {
      const held = []
      t.after(() => held.forEach((release) => release()))
      const port = await start(t, (req, res) => {
        if (req.url.startsWith('/slow')) held.push(() => res.end(req.url))
        else res.end(req.url)
      })
      const client = await open(t, port)
      // A client that pipelines, from its first requests on
      client.send(get('/a'), get('/b'), get('/c'), get('/d'))
      assert.ok(await client.complete(4))

      for (let round = 0; round < 3; round++) {
        const before = client.bodies().length
        client.send(
          get(`/fast${round}`),
          get(`/fast-too${round}`),
          get(`/slow${round}`),
          ...after.map((path) => get(path)),
        )
        assert.ok(
          await client.complete(before + 2, 2000),
          `round ${round}: ${client.bodies().length - before} of the 2 responses before the slow one arrived`,
        )
        // The slow one is still not answered, and neither is what follows
        await sleep(20)
        assert.strictEqual(client.bodies().length, before + 2)
        assert.strictEqual(held.length, 1)
        held.shift()()
        assert.ok(await client.complete(before + 3 + after.length))
      }
      assert.deepStrictEqual(client.bodies().slice(4, 4 + 3 + after.length), [
        '/fast0',
        '/fast-too0',
        '/slow0',
        ...after,
      ])
    })
  }

  test(
    `${name}: what a pipelined response writes arrives before it ends`,
    { skip: buffered.includes(name) && 'write() is kept until end() on this server' },
    async (t) => {
      const held = []
      t.after(() => held.forEach((release) => release()))
      const port = await start(t, (req, res) => {
        if (req.url === '/stream') {
          res.write('first piece')
          held.push(() => res.end(' and the last'))
        } else {
          res.end(req.url)
        }
      })
      const client = await open(t, port)
      client.send(get('/a'), get('/b'), get('/c'))
      assert.ok(await client.complete(3))

      client.send(get('/before'), get('/stream'), get('/after'))
      const deadline = Date.now() + 2000
      let streamed
      for (;;) {
        streamed = client.responses()[4]
        if (streamed?.body.length > 0 || Date.now() > deadline) break
        await sleep(2)
      }
      assert.strictEqual(streamed?.body.toString(), 'first piece')
      assert.strictEqual(streamed.complete, false)
      assert.strictEqual(client.bodies().length, 4)
      held.shift()()
      assert.ok(await client.complete(6))
      assert.deepStrictEqual(client.bodies().slice(3), ['/before', 'first piece and the last', '/after'])
    },
  )

  test(`${name}: a pipeline ends with the response that closes the connection`, async (t) => {
    const port = await start(t, (req, res) => {
      if (req.url === '/last') res.setHeader('Connection', 'close')
      res.end(req.url)
    })
    const client = await open(t, port)
    client.send(get('/a'), get('/b'))
    assert.ok(await client.complete(2))
    client.send(get('/c'), get('/d'), get('/last'), get('/never'))
    const deadline = Date.now() + 5000
    while (!client.closed && Date.now() < deadline) await sleep(2)
    assert.ok(client.closed, 'the connection is still open')
    assert.deepStrictEqual(client.bodies(), ['/a', '/b', '/c', '/d', '/last'])
  })

  test(
    `${name}: a request that is not HTTP ends a pipeline after the responses before it`,
    // node:http loses the response to the request before the bad one when
    // they arrive together
    { skip: name === 'node' && 'node:http does not send every response before it' },
    async (t) => {
      const port = await start(t, (req, res) => res.end(req.url))
      const client = await open(t, port)
      client.send(get('/a'), get('/b'))
      assert.ok(await client.complete(2))
      client.send(get('/c'), get('/d'), 'NOT A REQUEST\r\n\r\n', get('/never'))
      const deadline = Date.now() + 5000
      while (!client.closed && Date.now() < deadline) await sleep(2)
      assert.ok(client.closed, 'the connection is still open')
      const responses = client.responses()
      assert.deepStrictEqual(
        responses.slice(0, 4).map((response) => response.body.toString()),
        ['/a', '/b', '/c', '/d'],
      )
      assert.strictEqual(responses.length, 5)
      assert.strictEqual(responses[4].status, 400)
    },
  )

  test(`${name}: a client that reads late gets every response of its pipeline`, async (t) => {
    const body = (n) => `${n}:`.padEnd(900 + (n % 5) * 300, String(n % 10))
    const port = await start(t, (req, res) => res.end(body(Number(req.url.slice(1)))))
    const client = await open(t, port)
    const count = 3000
    // More than the socket buffers of both sides hold: the server has to
    // wait for the client
    client.socket.pause()
    const requests = []
    for (let n = 0; n < count; n++) requests.push(get(`/${n}`))
    client.send(...requests)
    await sleep(300)
    client.socket.resume()
    assert.ok(await client.complete(count, 60_000), `${client.bodies().length} of ${count} responses`)
    const bodies = client.bodies()
    for (let n = 0; n < count; n++) assert.ok(bodies[n] === body(n), `response ${n}`)
  })

  test(`${name}: a client that leaves in the middle of its pipeline does not disturb the others`, async (t) => {
    const held = []
    t.after(() => held.forEach((release) => release()))
    const port = await start(t, (req, res) => {
      if (req.url === '/slow') held.push(() => res.end(req.url))
      else res.end(req.url)
    })
    const leaving = await open(t, port)
    leaving.send(get('/a'), get('/b'))
    assert.ok(await leaving.complete(2))
    leaving.send(get('/c'), get('/slow'), get('/d'), get('/e'))
    assert.ok(await leaving.complete(3))
    leaving.socket.destroy()
    await sleep(20)
    held.shift()()

    const staying = await open(t, port)
    staying.send(get('/x'), get('/y'), get('/z'))
    assert.ok(await staying.complete(3))
    assert.deepStrictEqual(staying.bodies(), ['/x', '/y', '/z'])
  })

  // One send for the responses of a burst: each on its own costs a system
  // call, and a packet, per response
  test(
    `${name}: the responses to pipelined requests are sent together`,
    { skip: !together.includes(name) && 'sent one by one on this transport' },
    async (t) => {
      const port = await start(t, (req, res) => {
        res.setHeader('Content-Type', 'text/plain')
        res.end(`response to ${req.url}`)
      })
      const client = await open(t, port)
      const burst = (round) => {
        const requests = []
        for (let n = 0; n < 16; n++) requests.push(get(`/${round}/${n}`))
        return requests
      }
      // The first request of a connection is answered before the server
      // knows more are waiting behind it
      client.send(...burst(0))
      assert.ok(await client.complete(16))
      assert.ok(client.chunks.length <= 2, `the first burst came in ${client.chunks.length} pieces`)

      for (let round = 1; round <= 5; round++) {
        const before = client.chunks.length
        client.send(...burst(round))
        assert.ok(await client.complete(16 * (round + 1)))
        assert.strictEqual(client.chunks.length - before, 1, `burst ${round} came in several pieces`)
      }
      // One request at a time, after that: answered as soon as it is
      for (let n = 0; n < 3; n++) {
        const before = client.bodies().length
        client.send(get(`/alone/${n}`))
        assert.ok(await client.complete(before + 1))
      }
      assert.strictEqual(client.bodies().at(-1), 'response to /alone/2')
      assert.strictEqual(client.bodies()[16 * 3 + 5], 'response to /3/5')
    },
  )
}
