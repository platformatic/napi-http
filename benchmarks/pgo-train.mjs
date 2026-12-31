#!/usr/bin/env node
// The load a profile-guided build of the addon is trained with
// (scripts/build-pgo.mjs runs it against the instrumented build).
//
//   node benchmarks/pgo-train.mjs [--scale 1] [--only <part of a name>]
//
// The compiler lays the code out for what runs here, and optimizes for size
// what never does, so every way of serving a request has its part: both
// transports, the plain servers and the node:http compat ones, one
// connection and hundreds, small and large bodies in both directions,
// pipelining, TLS, HTTP/2, HTTP/3 and the client. The shares are roughly
// those of a server's work, not of its code: a hello world on a keep-alive
// connection is the path everything else adds to.
//
// Clients and servers share this process, and its one thread on the local
// transport. Only the addon is instrumented, and what counts is which of its
// code ran how often, not how fast: no numbers come out of this.
import { readFileSync } from 'node:fs'
import http2 from 'node:http2'
import { createRequire } from 'node:module'
import net from 'node:net'
import { dirname, join } from 'node:path'
import tls from 'node:tls'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const here = dirname(fileURLToPath(import.meta.url))
const fixtures = join(here, '..', '__test__', 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')

const args = process.argv.slice(2)
const option = (name, fallback) => {
  const at = args.indexOf(`--${name}`)
  return at === -1 ? fallback : args[at + 1]
}
const scale = Number(option('scale', '1'))
const only = option('only', '')
// One step may take this long before the run is given up
const STEP_TIMEOUT = 120_000

const { createLocalServer, createThreadServer } = require('../server.js')
const compat = require('../compat/index.js')
// The local transport is Unix-only
const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']

const BIG = 'x'.repeat(16 * 1024)
const BYTES = Buffer.from(BIG)
const LARGE = Buffer.alloc(256 * 1024, 'z')
const PIECE = 'y'.repeat(1024)

// What the handlers of benchmarks/local-vs-batched.mjs do, by path
function handler(req, res) {
  switch (req.url) {
    case '/json': {
      const body = JSON.stringify({ method: req.method, url: req.url, host: req.headers.host, ok: true })
      res.statusCode = 200
      res.setHeader('Content-Type', 'application/json')
      return res.end(body)
    }
    case '/headers':
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.setHeader('X-Agent', String(req.headers['user-agent']).length)
      res.setHeader('Cache-Control', 'no-store')
      res.setHeader('X-Request-Id', 'c0ffee')
      return res.end(`Hello ${req.method} ${req.url}`)
    case '/stream':
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.write(PIECE)
      res.write(PIECE)
      return res.end(PIECE)
    case '/big':
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      return res.end(BIG)
    case '/bytes':
      res.statusCode = 200
      res.setHeader('Content-Type', 'application/octet-stream')
      return res.end(BYTES)
    case '/large':
      res.statusCode = 200
      res.setHeader('Content-Type', 'application/octet-stream')
      return res.end(LARGE)
    case '/late':
      // Answered in a later turn of the event loop, as after I/O
      return setImmediate(() => {
        res.statusCode = 200
        res.setHeader('Content-Type', 'text/plain')
        res.end('Hello World')
      })
    case '/echo': {
      let size = 0
      req.on('data', (chunk) => {
        size += chunk.length
      })
      return req.on('end', () => {
        res.statusCode = 200
        res.setHeader('Content-Type', 'text/plain')
        res.end(`received ${size}`)
      })
    }
    case '/collect': {
      const chunks = []
      req.on('data', (chunk) => {
        chunks.push(chunk)
      })
      return req.on('end', () => {
        res.statusCode = 200
        res.setHeader('Content-Type', 'text/plain')
        res.end(`received ${Buffer.concat(chunks).length}`)
      })
    }
    default:
      res.statusCode = 200
      res.setHeader('Content-Type', 'text/plain')
      res.end('Hello World')
  }
}

// A server of `kind` ('plain' or 'compat') on `transport`, listening
async function serve(transport, kind, options = {}) {
  if (kind === 'compat') {
    const create = transport === 'local' ? compat.createLocalServer : compat.createThreadServer
    const server = create(options, handler)
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    return {
      port: server.address().port,
      close: () =>
        new Promise((resolve) => {
          server.close(resolve)
          server.closeAllConnections()
        }),
    }
  }
  const server = (transport === 'local' ? createLocalServer : createThreadServer)(handler, options)
  await server.listen(0, '127.0.0.1')
  return { port: server.address().port, close: () => server.close() }
}

function requestBytes(path, { body = 0, close = false } = {}) {
  const head =
    `${body ? 'POST' : 'GET'} ${path} HTTP/1.1\r\nHost: 127.0.0.1\r\nUser-Agent: pgo-train\r\nAccept: */*\r\n` +
    (close ? 'Connection: close\r\n' : '') +
    (body ? `Content-Type: application/octet-stream\r\nContent-Length: ${body}\r\n` : '') +
    '\r\n'
  return body ? Buffer.concat([Buffer.from(head), Buffer.alloc(body, 'x')]) : Buffer.from(head)
}

// How many bytes the first response in `pending` takes, or -1 while it is
// not whole. The handlers' bodies never hold the end of a chunked one.
function responseLength(pending) {
  const head = pending.indexOf('\r\n\r\n')
  if (head === -1) return -1
  const headers = pending.latin1Slice(0, head)
  const length = /\r\ncontent-length: (\d+)/i.exec(headers)
  if (length) return head + 4 + Number(length[1])
  if (!/\r\ntransfer-encoding: chunked/i.test(headers)) return head + 4
  const last = pending.indexOf('\r\n0\r\n\r\n', head + 2)
  return last === -1 ? -1 : last + 7
}

// `total` requests over `connections` keep-alive connections, `depth` of
// them at a time on each (pipelined when it is more than one)
function load(port, path, { connections, total, depth = 1, body = 0, secure = false }) {
  const request = requestBytes(path, { body })
  const burst = depth === 1 ? request : Buffer.concat(Array.from({ length: depth }, () => request))
  return new Promise((resolve, reject) => {
    let left = Math.max(connections, Math.ceil(total / depth))
    let open = connections
    const sockets = []
    const fail = (err) => {
      for (const socket of sockets) socket.destroy()
      reject(err)
    }
    for (let i = 0; i < connections; i++) {
      const socket = secure
        ? tls.connect({ port, host: '127.0.0.1', rejectUnauthorized: false, ALPNProtocols: ['http/1.1'] })
        : net.connect(port, '127.0.0.1')
      sockets.push(socket)
      socket.setNoDelay(true)
      let pending = Buffer.alloc(0)
      let awaited = 0
      const next = () => {
        if (left <= 0) {
          socket.destroy()
          if (--open === 0) resolve()
          return
        }
        left--
        awaited = depth
        socket.write(burst)
      }
      socket.on(secure ? 'secureConnect' : 'connect', next)
      socket.on('data', (chunk) => {
        pending = pending.length ? Buffer.concat([pending, chunk]) : chunk
        for (;;) {
          const length = responseLength(pending)
          if (length === -1 || pending.length < length) return
          pending = pending.subarray(length)
          if (--awaited === 0) return next()
        }
      })
      socket.on('error', fail)
    }
  })
}

// One request per connection (`Connection: close`), `connections` at a time
function loadClosing(port, path, { connections, total }) {
  const request = requestBytes(path, { close: true })
  return new Promise((resolve, reject) => {
    let left = total
    let open = connections
    const one = () => {
      if (left <= 0) {
        if (--open === 0) resolve()
        return
      }
      left--
      const socket = net.connect(port, '127.0.0.1')
      socket.on('connect', () => socket.write(request))
      socket.resume()
      socket.on('error', reject)
      socket.on('close', one)
    }
    for (let i = 0; i < connections; i++) one()
  })
}

// `streams` requests at a time on each of `sessions` HTTP/2 connections
async function loadHttp2(port, path, { sessions, streams, total, body = 0, secure = true }) {
  const payload = body ? Buffer.alloc(body, 'x') : null
  const clients = await Promise.all(
    Array.from({ length: sessions }, async () => {
      const session = secure
        ? http2.connect(`https://localhost:${port}`, { ca })
        : http2.connect(`http://127.0.0.1:${port}`)
      await new Promise((resolve, reject) => session.once('connect', resolve).once('error', reject))
      return session
    }),
  )
  let left = total
  const one = (session) =>
    new Promise((resolve, reject) => {
      const req = session.request(
        payload ? { ':path': path, ':method': 'POST', 'content-length': payload.length } : { ':path': path },
      )
      req.resume()
      req.on('end', resolve)
      req.on('error', reject)
      req.end(payload ?? undefined)
    })
  await Promise.all(
    clients.flatMap((session) =>
      Array.from({ length: streams }, async () => {
        while (left-- > 0) await one(session)
      }),
    ),
  )
  await Promise.all(clients.map((session) => new Promise((resolve) => session.close(resolve))))
}

// The same over HTTP/3, with the addon's own client (http3.js)
async function loadHttp3(port, path, { sessions, streams, total }) {
  const { connect } = require('../http3.js')
  const clients = await Promise.all(
    Array.from({ length: sessions }, () => connect({ host: '127.0.0.1', port, servername: 'localhost', ca })),
  )
  let left = total
  await Promise.all(
    clients.flatMap((session) =>
      Array.from({ length: streams }, async () => {
        while (left-- > 0) await (await session.request({ path })).body.bytes()
      }),
    ),
  )
  await Promise.all(clients.map((session) => session.close()))
}

// Requests through the addon's HTTP client (agent.js, an undici dispatcher
// on the local transport's event loop), where its dependency is installed
async function loadAgent(port, path, { concurrency, total }) {
  let Agent, request
  try {
    ;({ Agent } = require('../agent.js'))
    ;({ request } = require('undici'))
  } catch {
    return
  }
  const dispatcher = new Agent()
  let left = total
  await Promise.all(
    Array.from({ length: concurrency }, async () => {
      while (left-- > 0) {
        const { body } = await request(`http://127.0.0.1:${port}${path}`, { dispatcher })
        await body.dump()
      }
    }),
  )
  await dispatcher.close()
}

const n = (count) => Math.max(16, Math.round(count * scale))

// [name, the server's kind and options, what loads it]
function steps(transport) {
  const local = transport === 'local'
  const secure = { key, cert }
  const plain = (name, run) => [`${transport} ${name}`, 'plain', {}, run]
  const list = [
    // A hello world on keep-alive connections: a few of them (one request
    // a turn), then many (batches)
    plain('hello c1', (port) => load(port, '/', { connections: 1, total: n(local ? 20000 : 3000) })),
    plain('hello c2', (port) => load(port, '/', { connections: 2, total: n(local ? 20000 : 6000) })),
    plain('hello c8', (port) => load(port, '/', { connections: 8, total: n(30000) })),
    plain('hello c64', (port) => load(port, '/', { connections: 64, total: n(60000) })),
    plain('hello c256', (port) => load(port, '/', { connections: 256, total: n(40000) })),
    plain('late c16', (port) => load(port, '/late', { connections: 16, total: n(10000) })),
    // A request that comes alone goes to its handler where it was read, on
    // the local transport: the other things a handler does with it there
    ...(local
      ? [
          plain('late c1', (port) => load(port, '/late', { connections: 1, total: n(4000) })),
          plain('stream c1', (port) => load(port, '/stream', { connections: 1, total: n(4000) })),
          plain('pipelined c1', (port) => load(port, '/', { connections: 1, total: n(16000), depth: 16 })),
        ]
      : []),
    plain('json c64', (port) => load(port, '/json', { connections: 64, total: n(20000) })),
    plain('headers c64', (port) => load(port, '/headers', { connections: 64, total: n(20000) })),
    // Responses in pieces, and large ones
    plain('stream c16', (port) => load(port, '/stream', { connections: 16, total: n(15000) })),
    plain('big c16', (port) => load(port, '/big', { connections: 16, total: n(8000) })),
    plain('bytes c16', (port) => load(port, '/bytes', { connections: 16, total: n(8000) })),
    plain('large c4', (port) => load(port, '/large', { connections: 4, total: n(600) })),
    // Request bodies
    plain('echo 1k c16', (port) => load(port, '/echo', { connections: 16, total: n(10000), body: 1024 })),
    plain('echo 16k c16', (port) => load(port, '/echo', { connections: 16, total: n(6000), body: 16 * 1024 })),
    plain('echo 64k c8', (port) => load(port, '/echo', { connections: 8, total: n(2000), body: 64 * 1024 })),
    plain('collect 64k c8', (port) => load(port, '/collect', { connections: 8, total: n(2000), body: 64 * 1024 })),
    // Connections that come and go, and pipelined requests
    plain('close c8', (port) => loadClosing(port, '/', { connections: 8, total: n(4000) })),
    plain('pipelined c16', (port) => load(port, '/', { connections: 16, total: n(48000), depth: 16 })),
    // TLS, HTTP/2 with and without it, HTTP/3
    [
      `${transport} tls hello c16`,
      'plain',
      secure,
      (port) => load(port, '/', { connections: 16, total: n(10000), secure: true }),
    ],
    [
      `${transport} tls big c8`,
      'plain',
      secure,
      (port) => load(port, '/big', { connections: 8, total: n(2000), secure: true }),
    ],
    [
      `${transport} h2 hello`,
      'plain',
      secure,
      (port) => loadHttp2(port, '/', { sessions: 8, streams: 16, total: n(12000) }),
    ],
    [
      `${transport} h2 echo 16k`,
      'plain',
      secure,
      (port) => loadHttp2(port, '/echo', { sessions: 4, streams: 8, total: n(1500), body: 16 * 1024 }),
    ],
    [
      `${transport} h2 big`,
      'plain',
      secure,
      (port) => loadHttp2(port, '/big', { sessions: 4, streams: 8, total: n(2000) }),
    ],
    plain('h2c hello', (port) => loadHttp2(port, '/', { sessions: 4, streams: 16, total: n(6000), secure: false })),
    [
      `${transport} h3 hello`,
      'plain',
      { ...secure, http3: true },
      (port) => loadHttp3(port, '/', { sessions: 4, streams: 16, total: n(4000) }),
    ],
    [
      `${transport} h3 big`,
      'plain',
      { ...secure, http3: true },
      (port) => loadHttp3(port, '/big', { sessions: 2, streams: 8, total: n(800) }),
    ],
    // The node:http compat servers: the same transports under other objects
    [
      `${transport} compat hello c1`,
      'compat',
      {},
      (port) => load(port, '/', { connections: 1, total: n(local ? 5000 : 2000) }),
    ],
    [`${transport} compat hello c64`, 'compat', {}, (port) => load(port, '/', { connections: 64, total: n(20000) })],
    [
      `${transport} compat stream c16`,
      'compat',
      {},
      (port) => load(port, '/stream', { connections: 16, total: n(8000) }),
    ],
    [
      `${transport} compat echo 16k c16`,
      'compat',
      {},
      (port) => load(port, '/echo', { connections: 16, total: n(3000), body: 16 * 1024 }),
    ],
  ]
  if (local) {
    list.push(plain('client c16', (port) => loadAgent(port, '/', { concurrency: 16, total: n(8000) })))
    list.push(plain('client big c8', (port) => loadAgent(port, '/big', { concurrency: 8, total: n(1500) })))
  }
  return list
}

const started = Date.now()
for (const transport of transports) {
  for (const [name, kind, options, run] of steps(transport)) {
    if (only && !name.includes(only)) continue
    const from = Date.now()
    const server = await serve(transport, kind, options)
    let timer
    try {
      await Promise.race([
        run(server.port),
        new Promise((resolve, reject) => {
          timer = setTimeout(
            () => reject(new Error(`"${name}" did not finish in ${STEP_TIMEOUT / 1000} s`)),
            STEP_TIMEOUT,
          )
        }),
      ])
    } catch (err) {
      console.error(`pgo-train: ${name} failed:`, err)
      process.exit(1)
    } finally {
      clearTimeout(timer)
    }
    await server.close()
    console.log(`${name.padEnd(32)} ${String(Date.now() - from).padStart(6)} ms`)
  }
}
console.log(`trained in ${((Date.now() - started) / 1000).toFixed(1)} s`)
// The profile is written as the process exits
process.exit(0)
