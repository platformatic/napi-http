import { test } from 'node:test'
import assert from 'node:assert'
import net from 'node:net'
import fs from 'node:fs'
import { once } from 'node:events'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const unixOnly = process.platform === 'win32' && 'the local transport is Unix-only'

// While requests come one at a time, each is handed to its handler where
// it was read, and its response is written before anything else is looked
// at: a server with a connection or two spends no time passing one request
// around as if it were a batch. Once connections send at the same time
// their requests go to JS together, as before.

const GET = (path) => `GET ${path} HTTP/1.1\r\nhost: localhost\r\n\r\n`

// A server whose calls from Rust are counted: `calls` has, for each one,
// the paths of the requests it brought
async function listening(t, handler, options = {}) {
  const { createLocalServer } = require('../server.js')
  const calls = []
  let current = null
  const server = createLocalServer((req, res) => {
    current?.push(req.url)
    req.call = current
    return handler(req, res)
  }, options)
  const onBatch = server._onBatch
  server._onBatch = function (...args) {
    const outer = current
    current = []
    try {
      return onBatch.apply(this, args)
    } finally {
      if (current.length !== 0) calls.push(current)
      current = outer
    }
  }
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  return { server, calls, call: () => current }
}

async function connect(t, server) {
  const socket = net.connect(server.address().port, '127.0.0.1')
  socket.setNoDelay(true)
  t.after(() => socket.destroy())
  await once(socket, 'connect')
  return socket
}

// The responses a client gets, split at their heads: enough for bodies
// that hold no blank line
function responses(socket) {
  const state = { text: '', count: 0, waiting: null }
  socket.setEncoding('latin1')
  socket.on('data', (chunk) => {
    state.text += chunk
    state.count = state.text.split('HTTP/1.1 ').length - 1
    state.waiting?.()
  })
  return {
    async until(count) {
      while (state.count < count || !/\r\n\r\n[^\r]*$/.test(state.text)) {
        await new Promise((resolve) => {
          state.waiting = resolve
        })
      }
      return state.text
    },
  }
}

function sleepSync(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms)
}

// What is in a socket's receive buffer right now, without the event loop
function readNow(socket) {
  const into = Buffer.alloc(4096)
  try {
    return into.toString('latin1', 0, fs.readSync(socket._handle.fd, into, 0, into.length, null))
  } catch (error) {
    if (error.code === 'EAGAIN') return ''
    throw error
  }
}

test('the response to a request is sent before the next one of the turn is handled', { skip: unixOnly }, async (t) => {
  let first = null
  let seen = null
  const { server } = await listening(t, (req, res) => {
    if (req.url === '/first') return res.end('first')
    if (req.url === '/second') {
      // The client of /first has its response by now, or it gets it once
      // this handler is done: it is not waited for longer than that would
      // take to notice
      seen = ''
      for (let i = 0; i < 200 && !seen.includes('first'); i++) {
        seen += readNow(first)
        if (!seen.includes('first')) sleepSync(1)
      }
    }
    res.end('ok')
  })
  first = await connect(t, server)
  const second = await connect(t, server)
  const answers = responses(second)

  // A request alone, then the two that the server reads in one turn: they
  // are written here without the event loop running in between
  second.write(GET('/warm'))
  await answers.until(1)
  first.pause()
  first.write(GET('/first'))
  second.write(GET('/second'))
  await answers.until(2)

  assert.match(seen, /^HTTP\/1\.1 200 OK\r\n[^]*\r\n\r\nfirst$/)
})

test('a request and the body that came with it reach the handler in one call', { skip: unixOnly }, async (t) => {
  let headCall = null
  let endCall = null
  let body = ''
  const { server, calls, call } = await listening(t, (req, res) => {
    headCall = call()
    req.on('data', (chunk) => {
      body += chunk.toString()
    })
    req.on('end', () => {
      endCall = call()
      res.end('got it')
    })
  })
  const socket = await connect(t, server)
  const answers = responses(socket)
  socket.write(GET('/warm'))
  await answers.until(1)
  calls.length = 0

  socket.write('POST /upload HTTP/1.1\r\nhost: localhost\r\ncontent-length: 10\r\n\r\n0123456789')
  assert.match(await answers.until(2), /got it$/)
  assert.strictEqual(body, '0123456789')
  assert.ok(headCall !== null && headCall === endCall, 'the end of the body came in the call that brought the head')
  assert.deepStrictEqual(calls, [['/upload']])
})

test('requests that many connections send at once reach the handlers in one call', { skip: unixOnly }, async (t) => {
  const { server, calls } = await listening(t, (req, res) => {
    res.end('ok')
  })
  const clients = []
  for (let i = 0; i < 16; i++) {
    const socket = await connect(t, server)
    clients.push({ socket, answers: responses(socket) })
  }
  const round = async (n) => {
    calls.length = 0
    // All of them are in the kernel before the server looks
    for (const [i, { socket }] of clients.entries()) socket.write(GET(`/${i}`))
    await Promise.all(clients.map(({ answers }) => answers.until(n)))
    return calls.slice()
  }

  // The first turn finds out that they came together, once the first of
  // them was handled alone
  const first = await round(1)
  assert.strictEqual(first.flat().length, 16)
  assert.ok(first.length <= 2, `the first round took ${first.length} calls`)
  // From then on they are one batch
  for (let n = 2; n <= 4; n++) {
    const again = await round(n)
    assert.strictEqual(again.length, 1, `round ${n} took ${again.length} calls`)
    assert.strictEqual(again[0].length, 16)
  }

  // And a request that comes alone again is answered all the same
  calls.length = 0
  clients[0].socket.write(GET('/alone'))
  await clients[0].answers.until(5)
  assert.deepStrictEqual(calls, [['/alone']])
})

test('pipelined requests are answered in order, each where it was read', { skip: unixOnly }, async (t) => {
  const { server, calls } = await listening(t, (req, res) => {
    res.end(`<${req.url}>`)
  })
  const socket = await connect(t, server)
  const answers = responses(socket)
  socket.write(GET('/warm'))
  await answers.until(1)
  calls.length = 0

  const paths = Array.from({ length: 12 }, (_, i) => `/${i}`)
  socket.write(paths.map(GET).join(''))
  const text = await answers.until(13)
  assert.deepStrictEqual(
    [...text.matchAll(/<([^>]+)>/g)].map((match) => match[1]),
    ['/warm', ...paths],
  )
  // hyper reads a pipelined request once the one before it is answered:
  // they never were a batch
  assert.deepStrictEqual(
    calls,
    paths.map((path) => [path]),
  )
})

test('a handler that runs where its request was read can answer later', { skip: unixOnly }, async (t) => {
  const { server } = await listening(t, async (req, res) => {
    if (req.url === '/timer') await new Promise((resolve) => setTimeout(resolve, 5))
    else if (req.url === '/immediate') await new Promise((resolve) => setImmediate(resolve))
    else if (req.url === '/microtask') await Promise.resolve()
    else if (req.url === '/stream') {
      res.write('a')
      await new Promise((resolve) => setImmediate(resolve))
      res.write('b')
    }
    res.end(`after ${req.url}`)
  })
  const socket = await connect(t, server)
  const answers = responses(socket)
  let n = 0
  for (const path of ['/timer', '/immediate', '/microtask', '/now', '/stream', '/timer']) {
    socket.write(GET(path))
    const text = await answers.until(++n)
    assert.ok(text.includes(`after ${path}`), `${path} was answered`)
  }
})

test('a handler that runs where its request was read can end its connection', { skip: unixOnly }, async (t) => {
  // node:http's ways of ending a connection, from the compat layer
  const { createLocalServer } = require('../compat/index.js')
  const server = createLocalServer((req, res) => {
    if (req.url === '/destroy-socket') return req.socket.destroy()
    if (req.url === '/destroy-response') return res.destroy()
    if (req.url === '/close-all') {
      res.end('closing')
      return server.closeAllConnections()
    }
    res.end('ok')
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  t.after(() => server.close())

  for (const path of ['/destroy-socket', '/destroy-response', '/close-all', '/destroy-socket']) {
    const socket = await connect(t, server)
    const answers = responses(socket)
    socket.write(GET('/warm'))
    assert.match(await answers.until(1), /ok$/)
    socket.write(GET(path))
    await once(socket, 'close')
  }
  // The server is up
  const socket = await connect(t, server)
  const answers = responses(socket)
  socket.write(GET('/fine'))
  assert.match(await answers.until(1), /ok$/)
})

test('a handler that throws where its request was read answers with an error', { skip: unixOnly }, async (t) => {
  const error = t.mock.method(console, 'error', () => {})
  const { server } = await listening(t, (req, res) => {
    if (req.url === '/throws') throw new Error('in the handler')
    res.end('ok')
  })
  const socket = await connect(t, server)
  const answers = responses(socket)
  socket.write(GET('/throws'))
  assert.match(await answers.until(1), /^HTTP\/1\.1 500 /)
  socket.write(GET('/fine'))
  assert.match(await answers.until(2), /ok$/)
  assert.strictEqual(error.mock.callCount(), 1)
})

test('a server can be closed by the handler of its only request', { skip: unixOnly }, async (t) => {
  const { createLocalServer } = require('../server.js')
  let closing = null
  const server = createLocalServer((req, res) => {
    res.setHeader('connection', 'close')
    res.end('bye')
    closing = server.close()
  })
  await server.listen(0, '127.0.0.1')
  const socket = await connect(t, server)
  const answers = responses(socket)
  socket.write(GET('/'))
  assert.match(await answers.until(1), /bye$/)
  await closing
  await assert.rejects(
    new Promise((resolve, reject) => {
      const again = net.connect(server.address()?.port ?? socket.remotePort, '127.0.0.1')
      again.on('connect', resolve)
      again.on('error', reject)
    }),
    /ECONNREFUSED/,
  )
})
