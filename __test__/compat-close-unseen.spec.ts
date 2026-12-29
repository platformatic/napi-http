import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import http from 'node:http'
import { connect } from 'node:net'
import { once } from 'node:events'
import { Worker } from 'node:worker_threads'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// close() and the requests it does not know of, next to node:http.
// http.Server.close() destroys every connection that has no response
// under way at that moment. A request that such a connection sent, and
// that the server had not read when close() was called, gets no answer:
// its connection is closed. On the thread transport the request may have
// reached hyper already, and the answer must be the same.
const transports = {
  node: { create: (...args) => http.createServer(...args), skip: false },
  thread: { create: compat.createThreadServer, skip: false },
  local: {
    create: compat.createLocalServer,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

// The thread of the server, kept from doing anything for a while
function block(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms)
}

// A client on a thread of its own, which goes on while the server's is
// blocked. It sends a request, waits `wait` ms after the response, sends
// a second one on the same connection, and reports all it received once
// the connection closes (or after 5 seconds).
const client = `
const { connect } = require('node:net')
const { parentPort, workerData } = require('node:worker_threads')
const request = 'GET / HTTP/1.1\\r\\nhost: localhost\\r\\n\\r\\n'
const socket = connect(workerData.port, '127.0.0.1')
let received = ''
let sent = 1
let closed = false
const report = () => {
  if (closed) return
  closed = true
  parentPort.postMessage({ received, sent })
  socket.destroy()
}
socket.write(request)
socket.on('data', (chunk) => {
  received += chunk
  if (sent === 1) {
    sent = 2
    setTimeout(() => socket.write(request), workerData.wait)
  }
})
socket.on('error', () => {})
socket.on('close', report)
setTimeout(report, 5000)
`

const responses = (received) => received.split('HTTP/1.1 200').length - 1

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  test('close() closes a connection whose next request it has not read', async (t) => {
    let requests = 0
    const server = create((req, res) => {
      requests++
      res.end('ok')
      // The second request arrives while this thread is blocked: close()
      // is called before the server could read it
      setTimeout(() => {
        block(400)
        server.close()
      }, 50)
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => {
      server.closeAllConnections()
      server.close()
    })

    const closed = once(server, 'close')
    const worker = new Worker(client, { eval: true, workerData: { port: server.address().port, wait: 200 } })
    const [{ received, sent }] = await once(worker, 'message')
    assert.strictEqual(sent, 2)
    assert.strictEqual(responses(received), 1, received)
    await closed
    // The handler never heard of the second request
    await sleep(100)
    assert.strictEqual(requests, 1)
  })

  test('a response that ended right before close() is delivered', async (t) => {
    const server = create((req, res) => {
      setTimeout(() => {
        res.end('late')
        server.close()
      }, 20)
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => {
      server.closeAllConnections()
      server.close()
    })

    const socket = connect(server.address().port, '127.0.0.1')
    socket.on('error', () => {})
    socket.write('GET / HTTP/1.1\r\nhost: localhost\r\n\r\n')
    let received = ''
    socket.on('data', (chunk) => (received += chunk))
    await once(socket, 'close')
    assert.strictEqual(responses(received), 1, received)
    // With a Content-Length or in chunks: the transports differ
    assert.match(received, /late(\r\n0\r\n\r\n)?$/)
  })

  test('a connection that was busy when close() was called serves its next request', async (t) => {
    let requests = 0
    const server = create((req, res) => {
      if (++requests > 1) return res.end('two')
      // close() finds this response under way: the connection stays
      setTimeout(() => {
        server.close()
        setTimeout(() => res.end('one'), 20)
      }, 20)
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => {
      server.closeAllConnections()
      server.close()
    })

    const socket = connect(server.address().port, '127.0.0.1')
    socket.on('error', () => {})
    socket.write('GET / HTTP/1.1\r\nhost: localhost\r\n\r\n')
    let received = ''
    socket.on('data', (chunk) => (received += chunk))
    while (!/one(\r\n0\r\n\r\n)?$/.test(received)) await once(socket, 'data')
    await sleep(50)
    socket.write('GET / HTTP/1.1\r\nhost: localhost\r\n\r\n')
    while (!/two(\r\n0\r\n\r\n)?$/.test(received)) await once(socket, 'data')
    assert.strictEqual(responses(received), 2, received)
    assert.strictEqual(requests, 2)
    socket.destroy()
    await once(socket, 'close')
  })
}
