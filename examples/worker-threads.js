'use strict'

// More than one core for one port: a server in each worker thread, all
// listening on the same port with `reusePort` (SO_REUSEPORT). The system
// gives each new connection to one of the threads. Linux only.
//
//   node examples/worker-threads.js
//   curl http://127.0.0.1:3000/    # "Hello from thread 1", or 2
//
// THREADS is how many threads serve (default: 2).

const { Worker, isMainThread, parentPort, workerData, threadId } = require('node:worker_threads')
const { once } = require('node:events')

async function main() {
  const threads = Number(process.env.THREADS ?? 2)
  // The first thread opens the port (PORT may be 0: any free one), and the
  // others join it. A thread that cannot listen ends the process: its
  // error is the worker's 'error', which once() rejects with.
  let port = Number(process.env.PORT ?? 3000)
  for (let i = 0; i < threads; i++) {
    const worker = new Worker(__filename, { workerData: { port } })
    ;[port] = await once(worker, 'message')
  }
  console.log(`listening on http://127.0.0.1:${port} with ${threads} threads`)
}

async function serve(port) {
  const { createServer } = require('../server.js') // require('napi-http') in an application
  const server = createServer(
    (req, res) => {
      res.setHeader('Content-Type', 'text/plain')
      res.end(`Hello from thread ${threadId}`)
    },
    { reusePort: true },
  )
  await server.listen(port, '127.0.0.1')
  parentPort.postMessage(server.address().port)
}

if (isMainThread) main()
else serve(workerData.port)
