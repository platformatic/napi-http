'use strict'

// A worker thread with a server of its own (reuse-port.spec.ts): it
// answers every request with its thread id, and tells the main thread
// whether it could listen.
const { parentPort, workerData, threadId } = require('node:worker_threads')
const { createServer } = require('../../server.js')

const server = createServer((req, res) => res.end(String(threadId)), workerData.options)
server.listen(workerData.port, '127.0.0.1').then(
  () => parentPort.postMessage({ listening: true, threadId, port: server.address().port }),
  (error) => parentPort.postMessage({ listening: false, threadId, message: error.message }),
)
parentPort.on('message', (message) => {
  if (message === 'close') server.close().then(() => parentPort.postMessage({ closed: true }))
})
