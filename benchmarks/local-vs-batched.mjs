// Same handler for every server. IMPL: main | wt | local | localb | node. HANDLER: hello | headers
import { createRequire } from 'node:module'
const require = createRequire(import.meta.url)
const impl = process.env.IMPL
const createServer = {
  main: () => require('/home/matteo/repositories/napi-http/batched.js').createServer,
  wt: () => require('/home/matteo/repositories/napi-http-localloop/batched.js').createServer,
  local: () => require('/home/matteo/repositories/napi-http-localloop/local.js').createLocalServer,
  localb: () => require('/home/matteo/repositories/napi-http-localloop/local-batched.js').createLocalBatchedServer,
  node: () => require('node:http').createServer,
}[impl]()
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
if (impl === 'node') server.listen(3012, '127.0.0.1', () => console.log('ready'))
else { await server.listen(3012, '127.0.0.1'); console.log('ready') }
