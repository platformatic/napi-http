import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import http from 'node:http'
import { connect } from 'node:net'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// A response that is ended after the turn of the event loop its request
// arrived in: after a timer, a setImmediate, a promise or I/O, which is how
// most handlers of real applications answer. It leaves like one that is
// ended at once: whole, in one write, with a Content-Length. On node:http
// `res.end(body)` does that whenever nothing of the response was sent
// before.
const unix = process.platform === 'win32' && 'LocalEventLoop is Unix-only'

// The servers of this package take the handler first and listen() returns
// a promise; node:http and the compat servers are node:http's
function ours(create) {
  return async (handler) => {
    const server = create(handler)
    await server.listen(0, '127.0.0.1')
    return { port: server.address().port, close: () => server.close() }
  }
}

function nodes(create) {
  return async (handler) => {
    const server = create(handler)
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    return {
      port: server.address().port,
      close: () => {
        server.closeAllConnections()
        return new Promise((resolve) => server.close(resolve))
      },
    }
  }
}

const servers = {
  thread: { start: ours(require('../lib/batched.js').createServer), skip: false, plain: true },
  local: { start: ours(require('../lib/local-batched.js').createLocalBatchedServer), skip: unix, plain: true },
  'node:http': { start: nodes((handler) => http.createServer(handler)), skip: false, plain: false },
  'compat on thread': { start: nodes(compat.createThreadServer), skip: false, plain: false },
  'compat on local': { start: nodes(compat.createLocalServer), skip: unix, plain: false },
}

// One GET on a connection of its own: the pieces the response arrived in
async function get(port) {
  const socket = connect(port, '127.0.0.1')
  socket.on('error', () => {})
  socket.write('GET / HTTP/1.1\r\nhost: localhost\r\n\r\n')
  const chunks: string[] = []
  socket.on('data', (chunk) => chunks.push(chunk.toString('latin1')))
  const complete = () => {
    const text = chunks.join('')
    const head = text.indexOf('\r\n\r\n')
    if (head === -1) return false
    const length = /\r\ncontent-length: (\d+)\r\n/i.exec(text.slice(0, head + 2))
    if (length !== null) return text.length - head - 4 >= Number(length[1])
    return text.endsWith('0\r\n\r\n')
  }
  while (!complete()) await once(socket, 'data')
  // What a second write would bring
  await sleep(30)
  socket.destroy()
  const text = chunks.join('')
  const head = text.slice(0, text.indexOf('\r\n\r\n') + 2)
  return { pieces: chunks.length, head, body: text.slice(head.length + 2) }
}

function whole(response, body) {
  assert.match(response.head, new RegExp(`\\r\\ncontent-length: ${body.length}\\r\\n`, 'i'), response.head)
  assert.doesNotMatch(response.head, /transfer-encoding/i)
  assert.strictEqual(response.body, body)
}

const BIG = 'x'.repeat(16 * 1024)

// How the handler comes to answer, and with what
const late = {
  'after a timer': (res, body) => setTimeout(() => res.end(body), 10),
  'in a setImmediate': (res, body) => setImmediate(() => res.end(body)),
  'when a promise resolves': (res, body) => Promise.resolve().then(() => res.end(body)),
  'after a timer, with a header': (res, body) =>
    setTimeout(() => {
      res.setHeader('content-type', 'text/plain')
      res.end(body)
    }, 10),
  'after a timer, as a Buffer': (res, body) => setTimeout(() => res.end(Buffer.from(body)), 10),
}

for (const [name, { start, skip, plain }] of Object.entries(servers)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  for (const [when, answer] of Object.entries(late)) {
    test(`a response ended ${when} leaves whole`, async (t) => {
      const server = await start((req, res) => answer(res, 'late'))
      t.after(() => server.close())
      const response = await get(server.port)
      whole(response, 'late')
      assert.strictEqual(response.pieces, 1)
    })
  }

  test('a 16 KiB response ended after a timer says its length', async (t) => {
    const server = await start((req, res) => setTimeout(() => res.end(BIG), 10))
    t.after(() => server.close())
    whole(await get(server.port), BIG)
  })

  // Many heads queued in one turn of the event loop are no reason to send
  // some of them ahead of their bodies
  test('forty responses ended in the same turn all leave whole', async (t) => {
    const waiting = []
    const server = await start((req, res) => {
      waiting.push(res)
      if (waiting.length < 40) return
      setTimeout(() => {
        for (const res of waiting) {
          res.setHeader('x-filler', 'f'.repeat(100))
          res.end('late')
        }
      }, 10)
    })
    t.after(() => server.close())
    const responses = await Promise.all(Array.from({ length: 40 }, () => get(server.port)))
    for (const response of responses) whole(response, 'late')
    assert.deepStrictEqual(
      responses.map((response) => response.pieces),
      Array.from({ length: 40 }, () => 1),
    )
  })

  // node:http sends what write() got as a chunk of its own (see A2 in
  // compat/README.md); the servers of this package know the whole body
  if (plain) {
    test('a response written and ended after a timer leaves whole', async (t) => {
      const server = await start((req, res) =>
        setTimeout(() => {
          res.write('la')
          res.end('te')
        }, 10),
      )
      t.after(() => server.close())
      const response = await get(server.port)
      whole(response, 'late')
      assert.strictEqual(response.pieces, 1)
    })
  }
}
