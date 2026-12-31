'use strict'

// A server in a worker thread that answers with large Buffers, in a process
// whose main thread loaded the addon first. The Buffers are sent by
// reference, and each reference has to be given back on the thread of the
// worker: napi-rs alone would release it through the first environment
// that loaded the addon, the main thread's here.
// Usage: node worker-large-bodies.cjs thread|local

const { Worker, isMainThread, parentPort, workerData } = require('node:worker_threads')
const http = require('node:http')
const path = require('node:path')

const root = path.join(__dirname, '..', '..')
const SIZE = 300_000
const ROUNDS = 150
const AT_ONCE = 16

if (isMainThread) {
  require(path.join(root, 'lib', 'batched.js'))
  const worker = new Worker(__filename, { workerData: process.argv[2] })
  worker.on('error', (err) => {
    console.log('worker error', err)
    process.exit(1)
  })
  worker.on('message', async (port) => {
    const agent = new http.Agent({ keepAlive: true, maxSockets: AT_ONCE })
    let bytes = 0
    const one = () =>
      new Promise((resolve, reject) => {
        http
          .get({ port, host: '127.0.0.1', agent }, (res) => {
            res.on('data', (chunk) => (bytes += chunk.length))
            res.on('end', resolve)
          })
          .on('error', reject)
      })
    for (let round = 0; round < ROUNDS; round++) await Promise.all(Array.from({ length: AT_ONCE }, one))
    agent.destroy()
    console.log(bytes === SIZE * ROUNDS * AT_ONCE ? 'done' : `got ${bytes} bytes`)
    worker.postMessage('stop')
  })
  worker.on('exit', (code) => process.exit(code))
} else {
  const createServer =
    workerData === 'local'
      ? require(path.join(root, 'lib', 'local-batched.js')).createLocalBatchedServer
      : require(path.join(root, 'lib', 'batched.js')).createServer
  // A fresh Buffer for every response: garbage as soon as it is sent
  const server = createServer((req, res) => res.end(Buffer.alloc(SIZE, 'x')))
  server.listen(0, '127.0.0.1').then(() => parentPort.postMessage(server.address().port))
  parentPort.on('message', async () => {
    await server.close()
    process.exit(0)
  })
}
