// Same handler for every server, for comparing the LocalEventLoop transports
// against the exchange path. IMPL: main | local | localb | node, or
// compat | compatl for the node:http compat objects (compat/, lib/compat/) on the
// exchange path and on the LocalEventLoop.
// HANDLER: hello | headers | echo | collect | big | bytes | stream | json | late. BIG is the
// size of the body of big and bytes (default 16 KiB). Listens on PORT
// (default 3012). TLS=1 serves HTTPS with the test certificate.
// For pipelined requests: wrk -s benchmarks/pipeline.lua.
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
const require = createRequire(import.meta.url)
const impl = process.env.IMPL
const tls = process.env.TLS === '1'
const options = tls
  ? {
      key: readFileSync(new URL('../__test__/fixtures/localhost-key.pem', import.meta.url)),
      cert: readFileSync(new URL('../__test__/fixtures/localhost-cert.pem', import.meta.url)),
    }
  : {}
const createServer = {
  main: () => require('../lib/batched.js').createServer,
  local: () => require('../lib/local.js').createLocalServer,
  localb: () => require('../lib/local-batched.js').createLocalBatchedServer,
  // node:http(s) and the compat servers take the options first
  node: () => (handler, options) => require(tls ? 'node:https' : 'node:http').createServer(options, handler),
  compat: () => (handler, options) => require('../compat/index.js').createThreadServer(options, handler),
  compatl: () => (handler, options) => require('../compat/index.js').createLocalServer(options, handler),
}[impl]()
const PORT = parseInt(process.env.PORT || '3012', 10)
const BIG = 'x'.repeat(parseInt(process.env.BIG || String(16 * 1024), 10))
const BYTES = Buffer.from(BIG)
const PIECE = 'y'.repeat(1024)
const handlers = {
  // Reads the request body and answers with its size
  echo(req, res) {
    let size = 0
    req.on('data', (chunk) => {
      size += chunk.length
    })
    req.on('end', () => {
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.end(`received ${size}`)
    })
  },
  // Keeps the request body, as a handler that parses it would, and
  // answers with its size
  collect(req, res) {
    const chunks = []
    req.on('data', (chunk) => {
      chunks.push(chunk)
    })
    req.on('end', () => {
      const body = chunks.length === 1 ? chunks[0] : Buffer.concat(chunks)
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.end(`received ${body.length}`)
    })
  },
  // A response of 16 KiB
  big(req, res) {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.end(BIG)
  },
  // The same in bytes
  bytes(req, res) {
    res.statusCode = 200
    res.setHeader('Content-Type', 'application/octet-stream')
    res.end(BYTES)
  },
  // A response written in three pieces
  stream(req, res) {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.write(PIECE)
    res.write(PIECE)
    res.end(PIECE)
  },
  // An object of the request, as JSON
  json(req, res) {
    const body = JSON.stringify({ method: req.method, url: req.url, host: req.headers.host, ok: true })
    res.statusCode = 200
    res.setHeader('Content-Type', 'application/json')
    res.end(body)
  },
  hello(req, res) {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.end('Hello World')
  },
  // The same, answered in a later turn of the event loop, as a handler
  // that waits for I/O does
  late(req, res) {
    setImmediate(() => {
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.end('Hello World')
    })
  },
  headers(req, res) {
    // 'end' needs a consumer on node:http-style Readables
    req.resume?.()
    req.on('end', () => {
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.setHeader('X-Agent', String(req.headers['user-agent']).length)
      res.end(`Hello ${req.method} ${req.url}`)
    })
  },
}
const server = createServer(handlers[process.env.HANDLER || 'hello'], options)
process.on('SIGTERM', async () => { await server.close?.(); process.exit(0) })
if (impl === 'node') server.listen(PORT, '127.0.0.1', () => console.log('ready'))
else { await server.listen(PORT, '127.0.0.1'); console.log('ready') }
