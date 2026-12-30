'use strict'

// A server that runs out of file descriptors, then gets them back: run
// under a low `ulimit -n` by accept-errors.spec.ts.
//
// usage: node out-of-descriptors.cjs <local|thread> <raw|compat> [socket path, compat only]
//
// Prints `listening <port>` once it listens, takes every descriptor that
// is left for a line `take` on stdin (and prints `taken <count>`), gives
// them back for a line `give` (and prints `given`).

const fs = require('node:fs')
const path = require('node:path')

const [transport, api, socketPath] = process.argv.slice(2)
const root = path.join(__dirname, '..', '..')
const handler = (req, res) => res.end('ok')

const listening = (server) => console.log(`listening ${socketPath ? 0 : server.address().port}`)
if (api === 'compat') {
  const server = require(path.join(root, 'compat', 'index.js')).createServer({ transport }, handler)
  server.listen(socketPath ?? { port: 0, host: '127.0.0.1' }, () => listening(server))
} else {
  // The plain server listens on TCP ports only
  const server = require(path.join(root, 'server.js')).createServer(handler, { transport })
  server.listen(0, '127.0.0.1').then(() => listening(server))
}

const held = []
let input = ''
process.stdin.setEncoding('utf8')
process.stdin.on('data', (chunk) => {
  input += chunk
  for (let end = input.indexOf('\n'); end !== -1; end = input.indexOf('\n')) {
    const line = input.slice(0, end)
    input = input.slice(end + 1)
    if (line === 'take') {
      try {
        for (;;) held.push(fs.openSync('/dev/null', 'r'))
      } catch (err) {
        if (err.code !== 'EMFILE') throw err
      }
      console.log(`taken ${held.length}`)
    } else if (line === 'give') {
      for (const fd of held.splice(0)) fs.closeSync(fd)
      console.log('given')
    }
  }
})
process.stdin.on('end', () => process.exit(0))
