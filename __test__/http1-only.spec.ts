import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import http from 'node:http'
import https from 'node:https'
import http2 from 'node:http2'
import net from 'node:net'
import tls from 'node:tls'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')
const { createServer: threadServer } = require('../lib/batched.js')

const fixtures = join(import.meta.dirname, 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'), 'utf8')

// http.createServer() and https.createServer() of node:http speak
// HTTP/1.1 only, and so do the ones of the compat layer: an application
// written for node:http has what node:http has against slow requests
// (requestTimeout), which is of HTTP/1.1. HTTP/2 is for
// http2.createServer() and createSecureServer(). The plain server speaks
// both unless it is told not to (`http2: false`).
const unixOnly = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const answer = (req, res) => res.end('served')
const servers = [
  {
    name: 'compat on thread',
    create: (options) => compat.createThreadServer(options, answer),
    plain: false,
    skip: false,
  },
  {
    name: 'compat on local',
    create: (options) => compat.createLocalServer(options, answer),
    plain: false,
    skip: unixOnly,
  },
  {
    name: 'thread with http2: false',
    create: (options) => threadServer(answer, { ...options, http2: false }),
    plain: true,
    skip: false,
  },
  {
    name: 'local with http2: false',
    create: (options) =>
      require('../lib/local-batched.js').createLocalBatchedServer(answer, { ...options, http2: false }),
    plain: true,
    skip: unixOnly,
  },
]

async function listen(server, plain) {
  if (plain) await server.listen(0, '127.0.0.1')
  else await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  return server.address().port
}

async function close(server, plain) {
  server.closeAllConnections?.()
  if (plain) await server.close()
  else await new Promise((resolve) => server.close(resolve))
}

// What an HTTP/2 client gets for a GET: the status, or 'refused' when the
// session or the stream failed before a response
function overHttp2(authority: string, options = {}) {
  return new Promise<number | 'refused'>((resolve) => {
    const session = http2.connect(authority, options)
    const done = (result: number | 'refused') => {
      session.destroy()
      resolve(result)
    }
    session.on('error', () => done('refused'))
    session.on('close', () => done('refused'))
    const stream = session.request({ ':path': '/' })
    stream.on('error', () => done('refused'))
    stream.on('response', (headers) => done(headers[':status'] as number))
    stream.end()
  })
}

function overHttp1(module: typeof http | typeof https, port: number) {
  return new Promise<string>((resolve, reject) => {
    module
      .get({ host: '127.0.0.1', port, path: '/', rejectUnauthorized: false, agent: false }, (res) => {
        let body = ''
        res.setEncoding('utf8')
        res.on('data', (chunk) => (body += chunk))
        res.on('end', () => resolve(`${res.statusCode} ${body}`))
      })
      .on('error', reject)
  })
}

for (const { name, create, plain, skip } of servers) {
  test(`${name}: HTTP/2 with prior knowledge is not spoken`, { skip, timeout: 20_000 }, async (t) => {
    let served = 0
    const server = create({})
    server.on?.('request', () => served++)
    const port = await listen(server, plain)
    t.after(() => close(server, plain))

    assert.strictEqual(await overHttp2(`http://127.0.0.1:${port}`), 'refused')
    // What the preface gets is what a bad request gets, like on node:http
    const socket = net.connect(port, '127.0.0.1')
    t.after(() => socket.destroy())
    socket.on('error', () => {})
    let received = ''
    socket.setEncoding('latin1')
    socket.on('data', (chunk) => (received += chunk))
    // Slowly: what the client speaks is not decided on its first bytes
    socket.write('P')
    await sleep(250)
    socket.write('RI * HTTP/2.0\r\n\r\nSM\r\n\r\n')
    const closed = await Promise.race([
      new Promise((resolve) => socket.once('close', () => resolve(true))),
      sleep(3000).then(() => false),
    ])
    assert.ok(closed, 'the connection is closed')
    // No frame of HTTP/2, and no answer of a handler
    assert.match(received, /^(HTTP\/1\.1 [45]\d\d |$)/)
    assert.strictEqual(served, 0)

    assert.strictEqual(await overHttp1(http, port), '200 served')
  })

  test(`${name}: HTTP/2 is not offered over TLS`, { skip, timeout: 20_000 }, async (t) => {
    const server = create({ key, cert })
    const port = await listen(server, plain)
    t.after(() => close(server, plain))

    // A client that takes either gets HTTP/1.1
    const socket = tls.connect({
      host: '127.0.0.1',
      port,
      rejectUnauthorized: false,
      ALPNProtocols: ['h2', 'http/1.1'],
    })
    t.after(() => socket.destroy())
    await new Promise((resolve, reject) => socket.once('secureConnect', resolve).once('error', reject))
    assert.strictEqual(socket.alpnProtocol, 'http/1.1')
    socket.destroy()

    // And one that only speaks HTTP/2 gets nothing
    assert.strictEqual(await overHttp2(`https://127.0.0.1:${port}`, { rejectUnauthorized: false }), 'refused')

    assert.strictEqual(await overHttp1(https, port), '200 served')
  })
}

// The servers that speak HTTP/2 still do
const speaking = [
  {
    name: 'compat http2.createServer() on thread',
    create: () => compat.createThreadHttp2Server({}, answer),
    plain: false,
    skip: false,
  },
  {
    name: 'compat http2.createServer() on local',
    create: () => compat.createLocalHttp2Server({}, answer),
    plain: false,
    skip: unixOnly,
  },
  { name: 'thread', create: () => threadServer(answer), plain: true, skip: false },
  {
    name: 'local',
    create: () => require('../lib/local-batched.js').createLocalBatchedServer(answer),
    plain: true,
    skip: unixOnly,
  },
]

for (const { name, create, plain, skip } of speaking) {
  test(`${name}: HTTP/2 with prior knowledge is spoken`, { skip, timeout: 20_000 }, async (t) => {
    const server = create()
    const port = await listen(server, plain)
    t.after(() => close(server, plain))
    assert.strictEqual(await overHttp2(`http://127.0.0.1:${port}`), 200)
  })
}
