'use strict'

// Stopping without dropping anyone: on SIGTERM (what `docker stop` and
// Kubernetes send) the server stops accepting, lets the requests in flight
// finish, closes the idle connections, and the process exits by itself.
//
//   node examples/graceful-shutdown.js
//   curl http://127.0.0.1:3000/slow &   # answers after a second
//   kill -TERM <pid>                    # the curl still gets its answer

const { createServer } = require('../batched.js')

const server = createServer(
  (req, res) => {
    if (req.url === '/slow') setTimeout(() => res.end('done'), 1000)
    else res.end('ok')
  },
  {
    // A handler that never answers must not hold the shutdown for ever:
    // after this long the request is answered 503 and its connection closed
    requestTimeoutMs: 10_000,
  },
)

async function shutdown(signal) {
  console.log(`${signal}: closing`)
  // Resolves once the requests in flight are answered and every
  // connection is closed
  await server.close()
  console.log('closed')
}

process.once('SIGTERM', () => shutdown('SIGTERM'))
process.once('SIGINT', () => shutdown('SIGINT'))

server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1').then(() => {
  const { address, port } = server.address()
  console.log(`listening on http://${address}:${port} (pid ${process.pid})`)
})
