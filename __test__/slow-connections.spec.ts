import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import http2 from 'node:http2'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

const require = createRequire(import.meta.url)
const { createServer } = require('../server.js')
const compat = require('../compat/index.js')

// A connection that owes the server bytes has the headers timeout to send
// them, whatever it speaks: one that does not finish its TLS handshake,
// and an HTTP/2 connection without a request, are closed like an HTTP/1
// connection that sends no request head.

const fixtures = join(import.meta.dirname, 'fixtures')
const key = readFileSync(join(fixtures, 'localhost-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'localhost-cert.pem'), 'utf8')

// The local transport is Unix-only
const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']
const LIMIT = { timeout: 30_000 }
// The headers timeout of the tests, and how long a connection may stay
// open before a test says it was not closed: many times what it takes
const TIMEOUT = 300
const PATIENCE = 5000

// `api`: 'raw', 'compat' (node:http's createServer) or 'compat http2'
// (node:http2's). `timeout`: the headers timeout, 0 for none at all
async function start(transport, api, { tls = false, timeout = TIMEOUT } = {}, handler = (req, res) => res.end('ok')) {
  const identity = tls ? { key, cert } : {}
  if (api === 'raw') {
    return createServer(handler, { transport, headersTimeoutMs: timeout, ...identity }).listen(0, '127.0.0.1')
  }
  const create = api === 'compat http2' ? compat.createHttp2Server : compat.createServer
  const server = create({ transport, ...identity }, handler)
  server.headersTimeout = timeout
  server.connectionsCheckingInterval = 100
  if (timeout === 0) {
    server.keepAliveTimeout = 0
    server.requestTimeout = 0
  }
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  return server
}

function stop(server) {
  return new Promise((resolve) => {
    server.closeAllConnections?.()
    const closing = server.close(resolve)
    if (closing && typeof closing.then === 'function') closing.then(resolve, resolve)
    setTimeout(resolve, 5000).unref()
  })
}

// Whether what `emitter` is of was closed by the server within PATIENCE
function closes(emitter) {
  return new Promise((resolve) => {
    const timer = setTimeout(() => resolve(false), PATIENCE)
    emitter.on('close', () => {
      clearTimeout(timer)
      resolve(true)
    })
  })
}

function socketTo(t, server) {
  const socket = connect(server.address().port, '127.0.0.1')
  socket.on('error', () => {})
  socket.resume()
  t.after(() => socket.destroy())
  return socket
}

// The start of a TLS handshake: the head of a record that says 512 bytes
// follow, and a few of them
const HALF_A_HELLO = Buffer.from([0x16, 0x03, 0x01, 0x02, 0x00, 0x01, 0x00, 0x01, 0xfc, 0x03, 0x03])
const PREFACE = 'PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'
// An empty SETTINGS frame
const SETTINGS = Buffer.from([0, 0, 0, 4, 0, 0, 0, 0, 0])

function session(t, server, tls) {
  const client = tls
    ? http2.connect(`https://localhost:${server.address().port}`, { ca: cert, host: '127.0.0.1' })
    : http2.connect(`http://127.0.0.1:${server.address().port}`)
  client.on('error', () => {})
  t.after(() => client.destroy())
  return client
}

function get(client, path = '/') {
  return new Promise((resolve, reject) => {
    const stream = client.request({ ':path': path })
    let body = ''
    stream.setEncoding('utf8')
    stream.on('data', (chunk) => (body += chunk))
    stream.on('end', () => resolve(body))
    stream.on('error', reject)
    stream.end()
  })
}

for (const transport of transports) {
  for (const api of ['raw', 'compat', 'compat http2']) {
    // The handshake of TLS
    for (const [what, sent] of [
      ['nothing', null],
      ['half a hello', HALF_A_HELLO],
    ]) {
      test(`${transport} ${api}: a TLS connection that sends ${what} is closed`, LIMIT, async (t) => {
        const server = await start(transport, api, { tls: true })
        t.after(() => stop(server))
        const socket = socketTo(t, server)
        if (sent !== null) socket.write(sent)
        assert.ok(await closes(socket), `still open after ${PATIENCE} ms`)
      })
    }

    test(`${transport} ${api}: without timeouts, a TLS connection may take its time`, LIMIT, async (t) => {
      const server = await start(transport, api, { tls: true, timeout: 0 })
      t.after(() => stop(server))
      const socket = socketTo(t, server)
      let closed = false
      socket.on('close', () => (closed = true))
      await new Promise((resolve) => setTimeout(resolve, 4 * TIMEOUT))
      assert.strictEqual(closed, false)
    })

    // HTTP/2 connections. The compat layer's createServer() has none: it
    // speaks HTTP/1.1 only, like node:http's (and closes one that starts
    // with HTTP/2, which the tests of the preface below see)
    const SESSIONS = { ...LIMIT, skip: api === 'compat' && 'HTTP/1.1 only, like node:http' }
    for (const tls of [false, true]) {
      const over = tls ? 'over TLS' : 'without TLS'
      test(`${transport} ${api}: an HTTP/2 connection ${over} that is idle is closed`, SESSIONS, async (t) => {
        const server = await start(transport, api, { tls })
        t.after(() => stop(server))
        const client = session(t, server, tls)
        const closed = closes(client)
        assert.strictEqual(await get(client), 'ok')
        assert.ok(await closed, `still open after ${PATIENCE} ms`)
      })
    }

    for (const [what, sent] of [
      ['only its preface', [PREFACE]],
      ['its preface and settings, and no request', [PREFACE, SETTINGS]],
    ]) {
      test(`${transport} ${api}: an HTTP/2 connection that sends ${what} is closed`, LIMIT, async (t) => {
        const server = await start(transport, api)
        t.after(() => stop(server))
        const socket = socketTo(t, server)
        for (const part of sent) socket.write(part)
        assert.ok(await closes(socket), `still open after ${PATIENCE} ms`)
      })
    }

    test(`${transport} ${api}: an HTTP/2 connection with a request under way is not idle`, SESSIONS, async (t) => {
      let late
      const server = await start(transport, api, {}, (req, res) => {
        if (req.url === '/late') late = setTimeout(() => res.end('late'), 4 * TIMEOUT)
        else res.end('ok')
      })
      t.after(() => stop(server))
      t.after(() => clearTimeout(late))
      const client = session(t, server, false)
      // Longer than the timeout, twice over: the answer still comes
      assert.strictEqual(await get(client, '/late'), 'late')
      // And once it is idle, the connection goes
      assert.ok(await closes(client), `still open after ${PATIENCE} ms`)
    })

    test(`${transport} ${api}: an HTTP/2 connection that keeps asking stays open`, SESSIONS, async (t) => {
      // A timeout that a request every 50 ms is well inside of
      const server = await start(transport, api, { timeout: 1500 })
      t.after(() => stop(server))
      const client = session(t, server, false)
      let closed = false
      client.on('close', () => (closed = true))
      const until = Date.now() + 3500
      let count = 0
      while (Date.now() < until) {
        assert.strictEqual(await get(client), 'ok')
        count++
        await new Promise((resolve) => setTimeout(resolve, 50))
      }
      assert.strictEqual(closed, false, `closed after ${count} requests`)
    })
  }
}
