// The handlers of a batch are called one after the other, in one turn of
// the event loop. Each still has to run in an async scope of its own: what
// one does to the async context (AsyncLocalStorage.enterWith()) must not
// be there for the next, and a handler starts in the context of whoever
// called listen(), as on node:http. The compat layer also publishes the
// diagnostics channels of node:http's server.
import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { AsyncLocalStorage } from 'node:async_hooks'
import dc from 'node:diagnostics_channel'
import { createServer as createNodeServer } from 'node:http'
import { connect } from 'node:net'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'
const compat = require('../compat/index.js')
const impls = {
  node: (handler) => createNodeServer(handler),
  thread: require('../lib/batched.js').createServer,
  'compat thread': (handler) => compat.createThreadServer({}, handler),
  ...(local
    ? {
        local: require('../lib/local-batched.js').createLocalBatchedServer,
        'compat local': (handler) => compat.createLocalServer({}, handler),
      }
    : {}),
}
// The servers with the API of node:http
const nodeLike = ['node', 'compat thread', 'compat local']

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

function listen(server) {
  return new Promise((resolve) => {
    const listening = server.listen(0, '127.0.0.1', resolve)
    if (typeof listening?.then === 'function') listening.then(resolve)
  })
}

async function start(t, createServer, handler) {
  const server = createServer(handler)
  await listen(server)
  t.after(() => {
    server.closeAllConnections?.()
    return server.close()
  })
  return server
}

// Whether a response whose body ends with 'done' arrived whole, chunked or not
const complete = (received) => received.endsWith('done') || received.endsWith('done\r\n0\r\n\r\n')

// `count` requests, each on a connection of its own, all written in one
// turn: the batched servers read most of them in one batch
function burst(port, count, path = (i) => `/${i}`) {
  return Promise.all(
    Array.from(
      { length: count },
      (_, i) =>
        new Promise((resolve, reject) => {
          const socket = connect(port, '127.0.0.1')
          let received = ''
          socket.on('error', reject)
          socket.on('data', (chunk) => {
            received += chunk
            if (complete(received)) {
              socket.destroy()
              resolve(received)
            }
          })
          socket.write(`GET ${path(i)} HTTP/1.1\r\nHost: localhost\r\n\r\n`)
        }),
    ),
  )
}

for (const [name, createServer] of Object.entries(impls)) {
  test(`${name}: a store entered in one handler is not there for the next`, async (t) => {
    const storage = new AsyncLocalStorage()
    // What each handler found in the storage before it entered its own
    const found = []
    const server = await start(t, createServer, (req, res) => {
      found.push(storage.getStore())
      storage.enterWith(req.url)
      res.end('done')
    })
    // Two rounds: the first may come one request at a time
    await burst(server.address().port, 32)
    await burst(server.address().port, 32)
    assert.strictEqual(found.length, 64)
    assert.deepStrictEqual(
      found.filter((store) => store !== undefined),
      [],
      'a handler started with the store of another request',
    )
  })

  test(`${name}: a store entered in a handler follows what the handler awaits`, async (t) => {
    const storage = new AsyncLocalStorage()
    const wrong = []
    const server = await start(t, createServer, async (req, res) => {
      storage.enterWith(req.url)
      await Promise.resolve()
      await sleep(5)
      await new Promise((resolve) => setImmediate(resolve))
      await new Promise((resolve) => process.nextTick(resolve))
      if (storage.getStore() !== req.url) wrong.push([req.url, storage.getStore()])
      res.end('done')
    })
    await burst(server.address().port, 32)
    assert.deepStrictEqual(wrong, [])
  })

  test(`${name}: a handler starts in the async context of the call to listen()`, async (t) => {
    const storage = new AsyncLocalStorage()
    const found = new Set()
    const server = storage.run('create', () =>
      createServer((req, res) => {
        found.add(storage.getStore())
        res.end('done')
      }),
    )
    await storage.run('listen', () => listen(server))
    t.after(() => {
      server.closeAllConnections?.()
      return server.close()
    })
    await burst(server.address().port, 8)
    assert.deepStrictEqual([...found], ['listen'])
  })

  test(`${name}: a store entered in a listener of a request body is not there for another request`, async (t) => {
    const storage = new AsyncLocalStorage()
    const found = []
    const server = await start(t, createServer, (req, res) => {
      let first = true
      req.on('data', () => {
        if (!first) return
        first = false
        found.push(storage.getStore())
        storage.enterWith(req.url)
      })
      req.on('end', () => res.end('done'))
    })
    const port = server.address().port
    const post = (i) =>
      new Promise((resolve, reject) => {
        const socket = connect(port, '127.0.0.1')
        let received = ''
        socket.on('error', reject)
        socket.on('data', (chunk) => {
          received += chunk
          if (complete(received)) {
            socket.destroy()
            resolve(received)
          }
        })
        // The body comes after the head, when every handler has run
        socket.write(`POST /${i} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\n`)
        setTimeout(() => socket.write('body'), 50)
      })
    await Promise.all(Array.from({ length: 16 }, (_, i) => post(i)))
    assert.strictEqual(found.length, 16)
    assert.deepStrictEqual(
      found.filter((store) => store !== undefined),
      [],
      'a listener started with the store of another request',
    )
  })
}

for (const name of nodeLike) {
  if (impls[name] === undefined) continue

  test(`${name}: the callbacks and the 'finish' and 'close' of a response run in the context of its request`, async (t) => {
    const storage = new AsyncLocalStorage()
    // For each kind of callback, the stores found that were not the one of its request
    const wrong = {}
    const counts = {}
    const server = await start(t, impls[name], (req, res) => {
      const check = (what) => () => {
        counts[what] = (counts[what] ?? 0) + 1
        if (storage.getStore() !== req.url) (wrong[what] ??= []).push([req.url, storage.getStore()])
      }
      storage.run(req.url, () => {
        res.on('finish', check('finish'))
        res.on('close', check('close'))
        res.write('x', check('write callback'))
        res.end('done', check('end callback'))
      })
    })
    await burst(server.address().port, 32)
    await burst(server.address().port, 32)
    await sleep(50)
    assert.deepStrictEqual(wrong, {})
    assert.deepStrictEqual(counts, { 'write callback': 64, finish: 64, 'end callback': 64, close: 64 })
  })

  test(`${name}: a store entered in a callback of a response is not there for another request`, async (t) => {
    const storage = new AsyncLocalStorage()
    // The stores found by a callback that were entered for another request
    const foreign = []
    let calls = 0
    const server = await start(t, impls[name], (req, res) => {
      const enter = () => {
        calls++
        const store = storage.getStore()
        if (store !== undefined && store !== req.url) foreign.push([req.url, store])
        storage.enterWith(req.url)
      }
      res.on('close', enter)
      res.write('x', enter)
      res.end('done')
    })
    await burst(server.address().port, 32)
    await burst(server.address().port, 32)
    await sleep(50)
    assert.strictEqual(calls, 128)
    assert.deepStrictEqual(foreign, [])
  })

  test(`${name}: publishes the diagnostics channels of the node:http server`, async (t) => {
    const published = []
    const subscribers = {
      'http.server.request.start': (message) => published.push(['start', message]),
      'http.server.response.created': (message) => published.push(['created', message]),
      'http.server.response.finish': (message) => published.push(['finish', message]),
    }
    for (const [channel, subscriber] of Object.entries(subscribers)) dc.subscribe(channel, subscriber)
    t.after(() => {
      for (const [channel, subscriber] of Object.entries(subscribers)) dc.unsubscribe(channel, subscriber)
    })

    const handled = []
    const server = await start(t, impls[name], (req, res) => {
      // 'start' is published before the handler runs
      handled.push([
        req,
        res,
        published.filter(([what, message]) => what === 'start' && message.request === req).length,
      ])
      res.end('done')
    })
    await burst(server.address().port, 4)
    // 'finish' is emitted in a later tick than the write
    await sleep(50)

    assert.strictEqual(handled.length, 4)
    for (const [req, res, startsBefore] of handled) {
      assert.strictEqual(startsBefore, 1, 'http.server.request.start before the handler')
      const of = (what) => published.filter(([name, message]) => name === what && message.response === res)
      const [start] = of('start')
      assert.strictEqual(of('start').length, 1)
      assert.deepStrictEqual(Object.keys(start[1]).sort(), ['request', 'response', 'server', 'socket'])
      assert.strictEqual(start[1].request, req)
      assert.strictEqual(start[1].server, server)
      assert.strictEqual(start[1].socket, req.socket)

      assert.strictEqual(of('created').length, 1)
      assert.strictEqual(of('created')[0][1].request, req)

      const [finish] = of('finish')
      assert.strictEqual(of('finish').length, 1)
      assert.deepStrictEqual(Object.keys(finish[1]).sort(), ['request', 'response', 'server', 'socket'])
      assert.strictEqual(finish[1].request, req)
      assert.strictEqual(finish[1].server, server)
    }
    // created, then start, for each request
    const order = published.filter(([, message]) => message.response === handled[0][1]).map(([what]) => what)
    assert.deepStrictEqual(order, ['created', 'start', 'finish'])
  })
}
