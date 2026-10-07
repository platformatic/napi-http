// Same handler for every server, for comparing the LocalEventLoop transports
// against the exchange path. IMPL: main | local | localb | node.
// HANDLER: hello | headers. Listens on PORT (default 3012).
import { createRequire } from 'node:module'
const require = createRequire(import.meta.url)
const impl = process.env.IMPL
const createServer = {
  main: () => require('../batched.js').createServer,
  local: () => require('../local.js').createLocalServer,
  localb: () => require('../local-batched.js').createLocalBatchedServer,
  node: () => require('node:http').createServer,
}[impl]()
const PORT = parseInt(process.env.PORT || '3012', 10)
const handlers = {
  hello(req, res) {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.end('Hello World')
  },
  headers(req, res) {
    req.on('end', () => {
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.setHeader('X-Agent', String(req.headers['user-agent']).length)
      res.end(`Hello ${req.method} ${req.url}`)
    })
  },
}
const server = createServer(handlers[process.env.HANDLER || 'hello'])
process.on('SIGTERM', async () => { await server.close?.(); process.exit(0) })
if (impl === 'node') server.listen(PORT, '127.0.0.1', () => console.log('ready'))
else { await server.listen(PORT, '127.0.0.1'); console.log('ready') }
