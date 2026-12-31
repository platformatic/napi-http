import { test } from 'node:test'
import assert from 'node:assert'
import net from 'node:net'
import { createRequire } from 'node:module'

import { createServer as threadServer } from '../lib/batched.js'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// Both transports end their connections this way
const transports = [
  {
    name: 'thread',
    createServer: threadServer,
    createHttp2Server: compat.createThreadHttp2Server,
    skip: false as const,
  },
  {
    name: 'local',
    createServer: (handler, options?) => require('../lib/local-batched.js').createLocalBatchedServer(handler, options),
    createHttp2Server: compat.createLocalHttp2Server,
    skip: process.platform === 'win32' && ('LocalEventLoop transports are Unix-only' as const),
  },
]

// A server that closes a socket with bytes it did not read resets the
// connection. On Windows the client then loses what it had not read yet:
// the answer that said why. So a connection the server ends is closed in
// two steps: its side first, then the socket once the client is done.

// The socket's 'close', whatever came before it
function closed(socket: net.Socket) {
  return new Promise<void>((resolve) => socket.once('close', () => resolve()))
}

// HTTP/2 by hand, so that the test decides what follows the PING ack that
// lets the server close: frames of a type nobody knows, which a peer ignores
function frame(type: number, flags: number, stream: number, payload: Buffer = Buffer.alloc(0)) {
  const head = Buffer.alloc(9)
  head.writeUIntBE(payload.length, 0, 3)
  head[3] = type
  head[4] = flags
  head.writeUInt32BE(stream, 5)
  return Buffer.concat([head, payload])
}

const DATA = 0
const HEADERS = 1
const SETTINGS = 4
const PING = 6
const GOAWAY = 7
const ACK = 1
const END_STREAM = 1
const END_HEADERS = 4

for (const { name, createServer, createHttp2Server, skip } of transports) {
  test(
    `${name}: a 413 reaches a client that still sends its body, on a connection that is not reset`,
    { timeout: 20_000, skip },
    async (t) => {
      const server = createServer(
        (req, res) => {
          req.on('end', () => res.end('should not complete'))
        },
        { maxBodyBytes: 1024 },
      )
      t.after(() => server.close())
      await server.listen(0, '127.0.0.1')

      const socket = net.connect(server.address().port, '127.0.0.1')
      let received = ''
      let error: Error | null = null
      socket.setEncoding('latin1')
      socket.on('data', (chunk) => (received += chunk))
      socket.on('error', (err) => (error = err))
      const body = Buffer.alloc(4 * 1024 * 1024, 'x')
      socket.write(`POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: ${body.length}\r\n\r\n`)
      socket.end(body)
      await closed(socket)

      assert.strictEqual(error, null)
      assert.match(received, /^HTTP\/1\.1 413 /)
    },
  )

  // Nothing of the body is in the server's socket when it answers and
  // closes: the client sends it once the answer is there, like one whose
  // body is still on its way
  test(
    `${name}: an answer that closes the connection reaches a client whose body is still to come, on a connection that is not reset`,
    { timeout: 20_000, skip },
    async (t) => {
      const server = createServer((req, res) => {
        res.setHeader('connection', 'close')
        res.end('early')
      })
      t.after(() => server.close())
      await server.listen(0, '127.0.0.1')

      const socket = net.connect(server.address().port, '127.0.0.1')
      let received = ''
      let error: Error | null = null
      socket.setEncoding('latin1')
      socket.on('error', (err) => (error = err))
      const body = Buffer.alloc(4 * 1024 * 1024, 'x')
      socket.once('data', () => socket.end(body))
      socket.on('data', (chunk) => (received += chunk))
      socket.write(`POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: ${body.length}\r\n\r\n`)
      await closed(socket)

      assert.strictEqual(error, null)
      assert.match(received, /^HTTP\/1\.1 200 /)
      assert.match(received, /early$/)
    },
  )

  test(
    `${name}: an HTTP/2 session the server closed is not reset while its client still sends`,
    { timeout: 20_000, skip },
    async (t) => {
      let serverSession: { close(): void } | undefined
      const server = createHttp2Server({}, (req: unknown, res: { end(body: string): void }) => res.end('ok'))
      server.on('session', (session: { close(): void }) => (serverSession = session))
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
      t.after(() => new Promise((resolve) => server.close(resolve)))

      const socket = net.connect(server.address().port, '127.0.0.1')
      t.after(() => socket.destroy())
      let error: Error | null = null
      socket.on('error', (err) => (error = err))
      const seen: number[] = []
      let answered: () => void
      const response = new Promise<void>((resolve) => (answered = resolve))
      let pending = Buffer.alloc(0)
      socket.on('data', (chunk) => {
        pending = Buffer.concat([pending, chunk])
        while (pending.length >= 9) {
          const length = pending.readUIntBE(0, 3)
          if (pending.length < 9 + length) break
          const type = pending[3]
          const flags = pending[4]
          const payload = pending.subarray(9, 9 + length)
          pending = pending.subarray(9 + length)
          seen.push(type)
          if (type === SETTINGS && (flags & ACK) === 0) socket.write(frame(SETTINGS, ACK, 0))
          if ((type === DATA || type === HEADERS) && flags & END_STREAM) answered()
          if (type === PING && (flags & ACK) === 0) {
            // The ack, and 2 MiB the server has no reason to read before it
            // closes
            const unknown = frame(0xfa, 0, 0, Buffer.alloc(16_000))
            socket.write(Buffer.concat([frame(PING, ACK, 0, payload), ...Array.from({ length: 128 }, () => unknown)]))
          }
        }
      })

      socket.write('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n')
      socket.write(frame(SETTINGS, 0, 0))
      // GET http://localhost/ (HPACK: three indexed fields and :authority)
      const fields = Buffer.concat([Buffer.from([0x82, 0x86, 0x84, 0x41, 9]), Buffer.from('localhost')])
      socket.write(frame(HEADERS, END_STREAM | END_HEADERS, 1, fields))
      await response

      assert.ok(serverSession, 'the server heard of the session')
      serverSession.close()
      await closed(socket)

      assert.strictEqual(error, null)
      assert.ok(seen.includes(GOAWAY), 'the session was closed with GOAWAY')
    },
  )
}
