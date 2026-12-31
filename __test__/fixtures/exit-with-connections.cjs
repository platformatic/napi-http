// A server that exits the process with connections open: some idle on
// keep-alive, one with a request that is never answered, one with a
// response half sent. `node exit-with-connections.cjs IMPL`, see
// process-exit.spec.ts.
const { connect } = require('node:net')
const { join } = require('node:path')
const root = join(__dirname, '..', '..')

const create = {
  exchange: (handler) => require(join(root, 'lib', 'batched.js')).createServer(handler),
  'local batched': (handler) => require(join(root, 'lib', 'local-batched.js')).createLocalBatchedServer(handler),
  local: (handler) => require(join(root, 'lib', 'local.js')).createLocalServer(handler),
  'compat thread': (handler) => require(join(root, 'compat', 'index.js')).createServer(handler),
  'compat local': (handler) => require(join(root, 'compat', 'index.js')).createLocalServer(handler),
}[process.argv[2]]

let waiting = 0
const server = create((req, res) => {
  if (req.url === '/never') {
    waiting++
  } else if (req.url === '/half') {
    res.write('half')
    waiting++
  } else {
    res.end('ok')
  }
  if (waiting === 2) setImmediate(done)
})

// Stays connected after its response, like a keep-alive client
function request(port, path) {
  return new Promise((resolve, reject) => {
    const socket = connect(port, '127.0.0.1')
    socket.on('error', reject)
    socket.on('data', () => resolve(socket))
    socket.write(`GET ${path} HTTP/1.1\r\nhost: x\r\n\r\n`)
    // Nothing is waited for from the two that stay unanswered (a server
    // may hold the first bytes of a response until more follow)
    if (path !== '/') resolve(socket)
  })
}

async function main() {
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve)?.then?.(resolve))
  const port = server.address().port
  await Promise.all([...Array.from({ length: 8 }, () => request(port, '/')), request(port, '/half')])
  await request(port, '/never')
}

function done() {
  console.log('exiting')
  process.exit(0)
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
