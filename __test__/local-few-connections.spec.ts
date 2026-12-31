import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { Worker } from 'node:worker_threads'
import { once } from 'node:events'
import { get } from 'node:http'

const require = createRequire(import.meta.url)
const skip = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const { createLocalBatchedServer } = skip ? {} : require('../lib/local-batched.js')

// With a few busy connections every request used to take a turn of the
// libuv loop of its own, which costs about as much as the request. After
// a turn that called a handler the local transport now looks at its
// sockets again before it goes back to libuv, so a request that arrived
// meanwhile is served right away.
//
// Seen from JavaScript: the request that came in while a handler ran is
// handled before the setImmediate() of that handler.

// Connects, and writes a request when it is told to: from another thread,
// since this one is busy in the handler by then
const client = `
  const { workerData, parentPort } = require('node:worker_threads')
  const net = require('node:net')
  const written = new Int32Array(workerData.written)
  const socket = net.connect(workerData.port, '127.0.0.1', () => parentPort.postMessage('connected'))
  socket.on('data', () => {})
  socket.on('error', () => {})
  parentPort.on('message', (message) => {
    if (message !== 'write') return socket.destroy()
    socket.write('GET /second HTTP/1.1\\r\\nhost: localhost\\r\\n\\r\\n', () => {
      Atomics.store(written, 0, 1)
      Atomics.notify(written, 0)
    })
  })
`

test('a request that arrived while a handler ran does not wait for a turn of the event loop', { skip }, async (t) => {
  const written = new Int32Array(new SharedArrayBuffer(4))
  const order: string[] = []
  let worker: Worker
  const server = createLocalBatchedServer((req, res) => {
    order.push(req.url)
    if (req.url === '/first') {
      setImmediate(() => order.push('immediate'))
      worker.postMessage('write')
      // Until the other thread wrote its request, then while it arrives
      Atomics.wait(written, 0, 0, 10_000)
      const until = performance.now() + 100
      while (performance.now() < until);
    }
    res.end('ok')
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  const port = server.address().port

  worker = new Worker(client, { eval: true, workerData: { port, written: written.buffer } })
  t.after(() => worker.terminate())
  await once(worker, 'message')

  const response = await new Promise<string>((resolve, reject) => {
    get({ port, host: '127.0.0.1', path: '/first', agent: false }, (res) => {
      let body = ''
      res.setEncoding('utf8')
      res.on('data', (chunk) => (body += chunk))
      res.on('end', () => resolve(body))
    }).on('error', reject)
  })
  assert.strictEqual(response, 'ok')
  for (let i = 0; i < 200 && order.length < 3; i++) await new Promise((resolve) => setTimeout(resolve, 10))
  worker.postMessage('close')

  assert.deepStrictEqual(order, ['/first', '/second', 'immediate'])
})
