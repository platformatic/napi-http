import { test } from 'node:test'
import assert from 'node:assert'
import http from 'node:http'
import { createHook } from 'node:async_hooks'
import { createRequire } from 'node:module'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const unixOnly = process.platform === 'win32' && 'the local transport is Unix-only'
// Node.js runs the tick queue in the check phase of every turn
const nodeDrainsEveryTurn = Number(process.versions.node.split('.')[0]) <= 24
const root = join(dirname(fileURLToPath(import.meta.url)), '..')

// One turn of the local transport with a request or two in it, which is
// what a server with a few connections does all day: the batch goes to JS
// and its responses come back with as little around them as they need.
//  - Responses written before the handlers return are the callback's
//    result: Rust reads them where JS wrote them, without a call for it.
//  - Node's callback scope (the async hooks, then the tick queue and the
//    microtasks) is opened for the batches that left something to wait
//    for. What a handler queues after it answered runs before the event
//    loop moves on all the same: up to Node.js 24 because Node.js has a
//    scope of its own in every turn, from Node.js 26 on because every
//    batch gets one.

function get(server, path, agent): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: '127.0.0.1', port: server.address().port, path, agent }, (res) => {
      let body = ''
      res.setEncoding('utf8')
      res.on('data', (chunk) => {
        body += chunk
      })
      res.on('end', () => resolve({ status: res.statusCode, body }))
    })
    req.on('error', reject)
  })
}

function keepAlive(t, sockets = 1) {
  const agent = new http.Agent({ keepAlive: true, maxSockets: sockets })
  t.after(() => agent.destroy())
  return agent
}

async function listening(t, handler, options = {}) {
  const { createLocalServer } = require('../server.js')
  const server = createLocalServer(handler, options)
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  return server
}

// The first test of the file: the hook has to see the event loop's
// resource appear, which it does with the first server of the thread
test(
  'a batch that is answered at once opens no callback scope where Node.js has its own',
  { skip: unixOnly },
  async (t) => {
    const loops = new Set()
    let scopes = 0
    const hook = createHook({
      init(id, type) {
        if (type === 'napi-http:local') loops.add(id)
      },
      before(id) {
        if (loops.has(id)) scopes++
      },
    }).enable()
    t.after(() => hook.disable())

    const server = await listening(t, (req, res) => {
      if (req.url === '/late') return setImmediate(() => res.end('late'))
      res.end('now')
    })
    assert.strictEqual(loops.size, 1, 'the hook saw the event loop start')
    const agent = keepAlive(t)

    for (let i = 0; i < 5; i++) assert.deepStrictEqual(await get(server, '/', agent), { status: 200, body: 'now' })
    if (nodeDrainsEveryTurn) assert.strictEqual(scopes, 0)
    else assert.ok(scopes >= 5, `each of the 5 batches has its scope (${scopes})`)
    scopes = 0

    // And the hook does see the scope of a batch that needs one
    assert.deepStrictEqual(await get(server, '/late', agent), { status: 200, body: 'late' })
    assert.ok(scopes >= 1, 'a batch that left a response open has its scope')
  },
)

test('responses written before the handlers return go back with the batch', { skip: unixOnly }, async (t) => {
  const native = require('../lib/index.js')
  const apply = native.localApply
  let calls = 0
  native.localApply = function (...args) {
    calls++
    return apply.apply(this, args)
  }
  t.after(() => {
    native.localApply = apply
  })

  const server = await listening(t, (req, res) => {
    res.statusCode = 201
    res.setHeader('content-type', 'text/plain')
    if (req.url === '/written') {
      res.write('in two ')
      res.end('parts')
    } else res.end(`hello ${req.url}`)
  })
  const agent = keepAlive(t)

  for (let i = 0; i < 5; i++) {
    assert.deepStrictEqual(await get(server, `/${i}`, agent), { status: 201, body: `hello /${i}` })
  }
  assert.deepStrictEqual(await get(server, '/written', agent), { status: 201, body: 'in two parts' })
  assert.strictEqual(calls, 0)
})

test(
  'a response too large for the batch buffer still arrives, and the next ones too',
  { skip: unixOnly },
  async (t) => {
    // The heads of a batch are written into a buffer Rust knows; one that
    // outgrows it goes the long way, and the buffer is the usual one again
    // afterwards
    const big = 'x'.repeat(40 * 1024)
    const server = await listening(
      t,
      (req, res) => {
        res.end(req.url === '/big' ? big : 'small')
      },
      { responseHeadersBufferSize: 16 * 1024 },
    )
    const agent = keepAlive(t)
    for (const path of ['/small', '/big', '/small', '/big', '/small']) {
      const { status, body } = await get(server, path, agent)
      assert.strictEqual(status, 200)
      assert.strictEqual(body, path === '/big' ? big : 'small')
    }
  },
)

test('what a handler queues after answering runs before the event loop moves on', { skip: unixOnly }, async (t) => {
  const order = []
  let done
  const settled = new Promise((resolve) => {
    done = resolve
  })
  const server = await listening(t, (req, res) => {
    res.end('ok')
    setImmediate(() => {
      order.push('immediate')
      done()
    })
    process.nextTick(() => order.push('tick'))
    queueMicrotask(() => order.push('microtask'))
  })
  assert.deepStrictEqual(await get(server, '/', keepAlive(t)), { status: 200, body: 'ok' })
  await settled
  assert.deepStrictEqual(order, ['tick', 'microtask', 'immediate'])
})

// The same, with nothing else to wake the process: the client is another
// process, and it leaves its connection open and silent. Node.js 22 and 24
// ran the tick queue in the check phase of every turn of the loop, and
// Node.js 26 does not, so what the handler queued waited for the next
// event, which here is the client going away.
test(
  'what a handler queues after answering runs at once, with no other event to wait for',
  { skip: unixOnly },
  async (t) => {
    const ran: Record<string, number> = {}
    let answered = 0
    const server = await listening(t, (req, res) => {
      const at = (name) => () => {
        ran[name] = performance.now() - answered
      }
      res.end('ok')
      answered = performance.now()
      process.nextTick(at('tick'))
      queueMicrotask(at('microtask'))
      ;(async () => {
        await Promise.resolve()
        await Promise.resolve()
        at('async function')()
      })()
    })

    const idle = 1500
    const client = `
    const socket = require('node:net').connect(${server.address().port}, '127.0.0.1', () => {
      socket.write('GET / HTTP/1.1\\r\\nHost: x\\r\\n\\r\\n')
    })
    socket.on('data', () => {})
    setTimeout(() => process.exit(0), ${idle})
  `
    const child = spawn(process.execPath, ['-e', client], { stdio: 'ignore' })
    t.after(() => child.kill())
    await once(child, 'exit')

    for (const name of ['tick', 'microtask', 'async function']) {
      assert.ok(name in ran, `the ${name} ran`)
      assert.ok(ran[name] < idle / 3, `the ${name} ran ${ran[name].toFixed(1)} ms after the answer`)
    }
  },
)

// A tick that throws is an uncaught exception, as anywhere else in
// Node.js, and the ticks queued after it still run
test(
  'a tick that throws after the answer is an uncaught exception, and the next ticks run',
  { skip: unixOnly },
  async (t) => {
    const script = `
    const { createLocalServer } = require('./server.js')
    const seen = []
    process.on('uncaughtException', (err) => seen.push('uncaught: ' + err.message))
    const server = createLocalServer((req, res) => {
      res.end('ok')
      process.nextTick(() => { throw new Error('from a tick') })
      process.nextTick(() => seen.push('next tick'))
      queueMicrotask(() => seen.push('microtask'))
    })
    server.listen(0).then(async () => {
      const first = await fetch('http://127.0.0.1:' + server.address().port + '/')
      seen.push('answer: ' + await first.text())
      const second = await fetch('http://127.0.0.1:' + server.address().port + '/')
      seen.push('answer: ' + await second.text())
      console.log(JSON.stringify(seen))
      process.exit(0)
    })
  `
    const child = spawn(process.execPath, ['-e', script], { cwd: root, stdio: ['ignore', 'pipe', 'inherit'] })
    t.after(() => child.kill())
    let out = ''
    child.stdout.setEncoding('utf8')
    child.stdout.on('data', (chunk) => {
      out += chunk
    })
    const [code] = await once(child, 'exit')
    assert.strictEqual(code, 0)
    const seen = JSON.parse(out)
    assert.strictEqual(seen.filter((line) => line === 'uncaught: from a tick').length, 2)
    assert.strictEqual(seen.filter((line) => line === 'next tick').length, 2)
    assert.strictEqual(seen.filter((line) => line === 'microtask').length, 2)
    assert.strictEqual(seen.filter((line) => line === 'answer: ok').length, 2)
  },
)

test('a handler that answers after it waited needs nothing else to happen', { skip: unixOnly }, async (t) => {
  const server = await listening(t, async (req, res) => {
    if (req.url === '/promise') await Promise.resolve()
    else if (req.url === '/tick') await new Promise((resolve) => process.nextTick(resolve))
    else if (req.url === '/ticks') {
      for (let i = 0; i < 5; i++) await new Promise((resolve) => process.nextTick(resolve))
    }
    res.end(`after ${req.url}`)
  })
  const agent = keepAlive(t)
  for (const path of ['/promise', '/tick', '/ticks', '/promise']) {
    assert.deepStrictEqual(await get(server, path, agent), { status: 200, body: `after ${path}` })
  }
})

test('a handler that answers can finish the response of another in a microtask', { skip: unixOnly }, async (t) => {
  // The batch of the second request is answered at once, and what it
  // queued completes the first: neither waits for a third event
  let waiting = null
  const server = await listening(t, (req, res) => {
    if (req.url === '/first') {
      waiting = res
      return
    }
    res.end('second')
    const first = waiting
    waiting = null
    queueMicrotask(() => first.end('first'))
  })
  const agent = keepAlive(t, 2)
  const first = get(server, '/first', agent)
  // The first one is with its handler before the second is sent
  while (waiting === null) await new Promise((resolve) => setTimeout(resolve, 1))
  assert.deepStrictEqual(await get(server, '/second', agent), { status: 200, body: 'second' })
  assert.deepStrictEqual(await first, { status: 200, body: 'first' })
})

test('a handler that throws after answering does not take the batch with it', { skip: unixOnly }, async (t) => {
  const error = t.mock.method(console, 'error', () => {})
  const server = await listening(t, (req, res) => {
    res.end('answered')
    if (req.url === '/throws') throw new Error('after the answer')
  })
  const agent = keepAlive(t)
  assert.deepStrictEqual(await get(server, '/throws', agent), { status: 200, body: 'answered' })
  assert.deepStrictEqual(await get(server, '/', agent), { status: 200, body: 'answered' })
  assert.strictEqual(error.mock.callCount(), 1)
})
