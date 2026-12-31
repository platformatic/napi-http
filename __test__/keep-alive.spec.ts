import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only
const skip = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const test = (title, fn) => baseTest(title, { skip, timeout: 20_000 }, fn)

const KEEP_ALIVE = 400
// Timers are not exact, and the machine may be busy
const EARLY = 100
const LATE = 1500

async function start(t, handler, keepAliveTimeout = KEEP_ALIVE) {
  const { createLocalBatchedServer } = require('../lib/local-batched.js')
  const server = createLocalBatchedServer(handler)
  server.keepAliveTimeout = keepAliveTimeout
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  return server.address().port
}

// A raw client connection: what it received, and when the server closed it
function open(t, port) {
  const socket = connect(port, '127.0.0.1')
  const client = {
    socket,
    received: '',
    closedAt: 0,
    closed: null,
    // Resolves with the response to one GET, once its body arrived
    async get(path = '/') {
      const before = client.received.length
      socket.write(`GET ${path} HTTP/1.1\r\nHost: localhost\r\n\r\n`)
      for (;;) {
        const response = client.received.slice(before)
        const head = response.indexOf('\r\n\r\n')
        if (head !== -1) {
          const length = Number(/content-length: (\d+)/i.exec(response)?.[1] ?? 0)
          if (response.length >= head + 4 + length) return response
        }
        assert.strictEqual(client.closedAt, 0, 'closed before the response')
        await sleep(5)
      }
    },
  }
  socket.setEncoding('latin1')
  socket.on('data', (chunk) => {
    client.received += chunk
  })
  socket.on('error', () => {})
  client.closed = new Promise((resolve) => {
    socket.on('close', () => {
      client.closedAt = performance.now()
      resolve()
    })
  })
  t.after(() => socket.destroy())
  return new Promise((resolve) => socket.on('connect', () => resolve(client)))
}

function assertClosedAfter(client, since, what) {
  const elapsed = client.closedAt - since
  assert.ok(
    elapsed >= KEEP_ALIVE - EARLY && elapsed <= KEEP_ALIVE + LATE,
    `${what}: closed after ${elapsed.toFixed(0)}ms`,
  )
}

test('an idle connection closes keepAliveTimeout after its response, without a word', async (t) => {
  const port = await start(t, (req, res) => res.end('ok'))
  const client = await open(t, port)

  const response = await client.get()
  const responded = performance.now()
  assert.match(response, /^HTTP\/1\.1 200 OK\r\n/)
  await client.closed
  assertClosedAfter(client, responded, 'after the response')
  // Nothing but the response was sent
  assert.strictEqual(client.received, response)
})

test('a connection that never sends a request closes after keepAliveTimeout', async (t) => {
  const port = await start(t, (req, res) => res.end('ok'))
  const connected = performance.now()
  const client = await open(t, port)

  await client.closed
  assertClosedAfter(client, connected, 'after connecting')
  assert.strictEqual(client.received, '')
})

test('every response restarts the keep-alive timeout', async (t) => {
  let requests = 0
  const port = await start(t, (req, res) => res.end(`${++requests}`))
  const client = await open(t, port)

  // Requests closer to each other than the timeout, for three times as long
  const started = performance.now()
  let last = started
  while (performance.now() - started < KEEP_ALIVE * 3) {
    const response = await client.get()
    last = performance.now()
    assert.match(response, /^HTTP\/1\.1 200 OK\r\n/)
    await sleep(KEEP_ALIVE / 4)
  }
  assert.ok(requests >= 6, `${requests} requests`)
  assert.strictEqual(client.closedAt, 0)

  await client.closed
  assertClosedAfter(client, last, 'after the last response')
})

test('the keep-alive timeout does not run while a response is pending', async (t) => {
  const port = await start(t, (req, res) => {
    setTimeout(() => res.end('slow'), KEEP_ALIVE * 2)
  })
  const client = await open(t, port)

  const response = await client.get()
  const responded = performance.now()
  assert.match(response, /\r\n\r\nslow$/)
  await client.closed
  assertClosedAfter(client, responded, 'after the slow response')
})

test('the keep-alive timeout does not run while a response streams', async (t) => {
  const port = await start(t, (req, res) => {
    res.setHeader('content-length', '6')
    res.write('one')
    setTimeout(() => res.end('two'), KEEP_ALIVE * 2)
  })
  const client = await open(t, port)

  const response = await client.get()
  const responded = performance.now()
  assert.match(response, /\r\n\r\nonetwo$/)
  await client.closed
  assertClosedAfter(client, responded, 'after the streamed response')
})

test('a request head that does not complete in keepAliveTimeout closes the connection', async (t) => {
  let requests = 0
  const port = await start(t, (req, res) => res.end(`${++requests}`))
  const client = await open(t, port)

  await client.get()
  const responded = performance.now()
  // The start of a second request, never finished: the timeout runs from
  // the end of the first response
  await sleep(KEEP_ALIVE / 2)
  client.socket.write('GET /partial HTTP/1.1\r\nHost: loc')
  await client.closed
  assertClosedAfter(client, responded, 'after the response')
  assert.strictEqual(requests, 1)
})

test('pipelined requests are all answered before the timeout starts', async (t) => {
  const port = await start(t, (req, res) => {
    setTimeout(() => res.end(req.url), KEEP_ALIVE / 2)
  })
  const client = await open(t, port)

  client.socket.write(
    ['/a', '/b', '/c', '/d'].map((path) => `GET ${path} HTTP/1.1\r\nHost: localhost\r\n\r\n`).join(''),
  )
  await client.closed
  const bodies = [...client.received.matchAll(/\r\n\r\n(\/[a-d])/g)].map((match) => match[1])
  assert.deepStrictEqual(bodies, ['/a', '/b', '/c', '/d'])
})

test('keepAliveTimeout 0 leaves idle connections open', async (t) => {
  const port = await start(t, (req, res) => res.end('ok'), 0)
  const client = await open(t, port)

  await client.get()
  await sleep(KEEP_ALIVE * 2)
  assert.strictEqual(client.closedAt, 0)
  // And it still serves
  assert.match(await client.get(), /\r\n\r\nok$/)
})

test('a request body that takes longer than keepAliveTimeout is received', async (t) => {
  const port = await start(t, (req, res) => {
    let received = ''
    req.on('data', (chunk) => {
      received += chunk
    })
    req.on('end', () => res.end(received))
  })
  const client = await open(t, port)

  client.socket.write('POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 6\r\n\r\nabc')
  await sleep(KEEP_ALIVE * 2)
  assert.strictEqual(client.closedAt, 0)
  client.socket.write('def')
  await client.closed
  assert.match(client.received, /\r\n\r\nabcdef$/)
})
