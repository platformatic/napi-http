import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only
const skip = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const test = (title, fn) => baseTest(title, { skip, timeout: 20_000 }, fn)

const KEEP_ALIVE = 400
// Timers are not exact, and the machine may be busy
const EARLY = 100
const LATE = 1500

const kinds = {
  'local batched': async (handler) => {
    const server = require('../lib/local-batched.js').createLocalBatchedServer(handler)
    server.keepAliveTimeout = KEEP_ALIVE
    await server.listen(0, '127.0.0.1')
    return server
  },
  local: async (handler) => {
    const server = require('../lib/local.js').createLocalServer(handler, { keepAliveTimeout: KEEP_ALIVE })
    await server.listen(0, '127.0.0.1')
    return server
  },
  'compat local': async (handler) => {
    const server = require('../compat/index.js').createLocalServer({ keepAliveTimeout: KEEP_ALIVE }, handler)
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    return server
  },
}

// A raw client connection: what it received, and when the server closed it
function open(t, port) {
  const socket = connect(port, '127.0.0.1')
  const client = { socket, received: '', closedAt: 0, closed: null }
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

async function received(client, text) {
  while (!client.received.includes(text)) {
    assert.strictEqual(client.closedAt, 0, `closed before '${text}' arrived: ${JSON.stringify(client.received)}`)
    await sleep(5)
  }
}

const GET = 'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n'

for (const [kind, start] of Object.entries(kinds)) {
  test(`${kind}: closing the server closes a connection that waits for its next request`, async (t) => {
    const server = await start((req, res) => res.end('answered'))
    t.after(() => server.close())
    const client = await open(t, server.address().port)
    client.socket.write(GET)
    await received(client, 'answered')

    const closing = performance.now()
    server.close()
    await client.closed
    assert.ok(client.closedAt - closing < KEEP_ALIVE - EARLY, `closed ${client.closedAt - closing}ms after the server`)
  })

  test(`${kind}: closing the server closes a connection that never sent a request`, async (t) => {
    const server = await start((req, res) => res.end('answered'))
    t.after(() => server.close())
    const client = await open(t, server.address().port)
    // The server has accepted it by the time another client is answered
    const other = await open(t, server.address().port)
    other.socket.write(GET)
    await received(other, 'answered')

    const closing = performance.now()
    server.close()
    await client.closed
    assert.ok(client.closedAt - closing < KEEP_ALIVE - EARLY, `closed ${client.closedAt - closing}ms after the server`)
    assert.strictEqual(client.received, '')
  })

  test(`${kind}: a request in flight when the server closes is still answered`, async (t) => {
    let answer
    const asked = new Promise((resolve) => {
      answer = resolve
    })
    const server = await start((req, res) => answer(res))
    t.after(() => server.close())
    const client = await open(t, server.address().port)
    client.socket.write(GET)
    const res = await asked

    server.close()
    await sleep(50)
    assert.strictEqual(client.closedAt, 0, 'closed with its request in flight')
    res.end('answered late')
    await received(client, 'answered late')

    // The connection goes once its response is out: right away, or when
    // the keep-alive timeout finds it idle
    const answered = performance.now()
    await client.closed
    assert.ok(
      client.closedAt - answered < KEEP_ALIVE + LATE,
      `closed ${client.closedAt - answered}ms after its response`,
    )
  })

  test(`${kind}: connections of a closed server do not stop a second server`, async (t) => {
    const first = await start((req, res) => res.end('first'))
    const second = await start((req, res) => res.end('second'))
    t.after(() => second.close())
    const one = await open(t, first.address().port)
    const two = await open(t, second.address().port)
    one.socket.write(GET)
    await received(one, 'first')

    await first.close()
    await one.closed
    two.socket.write(GET)
    await received(two, 'second')
    assert.strictEqual(two.closedAt, 0)
  })
}
