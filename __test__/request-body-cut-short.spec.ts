import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'

const require = createRequire(import.meta.url)
const { createServer } = require('../server.js')
const compat = require('../compat/index.js')

// A request body that does not come to its end (the client left, or what
// it sent is no body) is not a body: the handler hears 'aborted', as on
// node:http, and never 'end' with the part that came.

// The local transport is Unix-only
const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']
const LIMIT = { timeout: 20_000 }

// `http2`: a server of node:http2's API, for the compat layer
function start(transport, api, handler, http2 = false) {
  // The first server on the local transport, which calls JS per request
  if (api === 'per request') {
    const server = require('../lib/local.js').createLocalServer(handler)
    return server.listen(0, '127.0.0.1').then(() => server)
  }
  if (api === 'compat') {
    const server = (http2 ? compat.createHttp2Server : compat.createServer)({ transport }, handler)
    return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server)))
  }
  return createServer(handler, { transport }).listen(0, '127.0.0.1')
}

// An HTTP/2 frame: its type, its flags, its stream and what it carries
function frame(type, flags, stream, payload = Buffer.alloc(0)) {
  const head = Buffer.alloc(9)
  head.writeUIntBE(payload.length, 0, 3)
  head[3] = type
  head[4] = flags
  head.writeUInt32BE(stream, 5)
  return Buffer.concat([head, payload])
}

const DATA = 0
const HEADERS = 1
const RST_STREAM = 3
const SETTINGS = 4
const END_STREAM = 1
const END_HEADERS = 4
// HPACK: `:scheme: http` and `:authority: test`, then the method and the
// path, from the static table where they are in it
const COMMON = [0x86, 0x41, 0x04, ...Buffer.from('test')]
const POST_ROOT = Buffer.from([...COMMON, 0x83, 0x84])
const GET_AFTER = Buffer.from([...COMMON, 0x82, 0x44, 0x06, ...Buffer.from('/after')])

function stop(server) {
  return new Promise((resolve) => {
    const closing = server.close(resolve)
    if (closing && typeof closing.then === 'function') closing.then(resolve, resolve)
    server.closeAllConnections?.()
    setTimeout(resolve, 5000).unref()
  })
}

// What a client sends of a request, then what it does instead of ending
// the body: more bytes that are no body, or leaving
const cases = {
  'a chunk without the line break after its data': [
    'POST / HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello',
    'XX{"admin":true}\r\n0\r\n\r\n',
  ],
  'a chunk size that is no number': [
    'POST / HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n',
    'zz\r\n\r\n',
  ],
  'a client that leaves before the length it announced': [
    'POST / HTTP/1.1\r\nhost: test\r\ncontent-length: 100\r\n\r\nhello',
    null,
  ],
  'a client that leaves before the last chunk': [
    'POST / HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n',
    null,
  ],
}

for (const transport of transports) {
  for (const api of transport === 'local' ? ['raw', 'compat', 'per request'] : ['raw', 'compat']) {
    for (const [name, [first, second]] of Object.entries(cases)) {
      test(`${transport} ${api}: ${name} aborts the request`, LIMIT, async (t) => {
        const events = []
        let received
        let over
        const done = new Promise((resolve) => (over = resolve))
        const server = await start(transport, api, (req, res) => {
          let body = ''
          req.on('data', (chunk) => {
            body += chunk
            if (body === 'hello') received()
          })
          req.on('end', () => {
            events.push(`end with ${JSON.stringify(body)}`)
            res.end('ok')
            over()
          })
          req.on('aborted', () => {
            events.push('aborted')
            over()
          })
          req.on('error', (err) => events.push(`error ${err.code}`))
        })
        t.after(() => stop(server))

        const arrived = new Promise((resolve) => (received = resolve))
        const socket = connect(server.address().port, '127.0.0.1')
        socket.on('error', () => {})
        socket.resume()
        socket.write(first)
        // The handler has the part that is a body, whatever comes next
        await arrived
        if (second === null) socket.end()
        else socket.write(second)
        await done
        socket.destroy()
        // Whatever else follows the first of them
        await new Promise((resolve) => setTimeout(resolve, 50))
        assert.deepStrictEqual(events.slice(0, 1), ['aborted'])
        assert.ok(!events.some((event) => event.startsWith('end')), events.join(', '))
        // node:http says why, too
        if (api === 'compat') assert.deepStrictEqual(events, ['aborted', 'error ECONNRESET'])
      })
    }

    test(`${transport} ${api}: a request body that ends is still a body`, LIMIT, async (t) => {
      const server = await start(transport, api, (req, res) => {
        let body = ''
        req.on('data', (chunk) => (body += chunk))
        req.on('aborted', () => (body += '<aborted>'))
        req.on('end', () => res.end(body))
      })
      t.after(() => stop(server))
      for (const request of [
        'POST / HTTP/1.1\r\nhost: test\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n',
        'POST / HTTP/1.1\r\nhost: test\r\nconnection: close\r\ncontent-length: 11\r\n\r\nhello world',
      ]) {
        const socket = connect(server.address().port, '127.0.0.1')
        socket.setEncoding('latin1')
        let response = ''
        socket.on('data', (chunk) => (response += chunk))
        socket.write(request)
        await new Promise((resolve) => socket.on('close', resolve))
        assert.ok(response.endsWith('\r\n\r\nhello world'), response)
      }
    })

    if (api === 'per request') continue

    test(
      `${transport} ${api}: an HTTP/2 stream reset before the end of its body aborts the request`,
      LIMIT,
      async (t) => {
        const events = []
        let received
        let over
        const done = new Promise((resolve) => (over = resolve))
        const server = await start(
          transport,
          api,
          (req, res) => {
            if (req.url === '/after') return res.end('after')
            req.on('data', () => received())
            req.on('end', () => {
              events.push('end')
              res.end('ok')
              over()
            })
            req.on('aborted', () => {
              events.push('aborted')
              over()
            })
            req.on('error', () => {})
          },
          true,
        )
        t.after(() => stop(server))
        const arrived = new Promise((resolve) => (received = resolve))

        // Frame by frame: a client library may end the stream before it
        // resets it
        const socket = connect(server.address().port, '127.0.0.1')
        socket.on('error', () => {})
        t.after(() => socket.destroy())
        let got = Buffer.alloc(0)
        socket.on('data', (chunk) => (got = Buffer.concat([got, chunk])))
        socket.write('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n')
        socket.write(frame(SETTINGS, 0, 0))
        socket.write(frame(HEADERS, END_HEADERS, 1, POST_ROOT))
        socket.write(frame(DATA, 0, 1, Buffer.from('hello')))
        await arrived
        // CANCEL
        socket.write(frame(RST_STREAM, 0, 1, Buffer.from([0, 0, 0, 8])))
        await done
        await new Promise((resolve) => setTimeout(resolve, 50))
        assert.deepStrictEqual(events, ['aborted'])

        // The connection goes on: only the stream was reset
        socket.write(frame(HEADERS, END_HEADERS | END_STREAM, 3, GET_AFTER))
        const answered = () => {
          for (let at = 0; at + 9 <= got.length; at += 9 + got.readUIntBE(at, 3)) {
            const length = got.readUIntBE(at, 3)
            if (got[at + 3] === DATA && got.readUInt32BE(at + 5) === 3 && got.length >= at + 9 + length) {
              return got.toString('latin1', at + 9, at + 9 + length)
            }
          }
          return null
        }
        while (answered() === null) await new Promise((resolve) => setTimeout(resolve, 10))
        assert.strictEqual(answered(), 'after')
        // The server closes once its connections are gone
        socket.destroy()
        await new Promise((resolve) => socket.on('close', resolve))
      },
    )
  }
}
