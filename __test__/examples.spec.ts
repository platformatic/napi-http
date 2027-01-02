import { test } from 'node:test'
import assert from 'node:assert'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { readFileSync } from 'node:fs'
import http from 'node:http'
import https from 'node:https'
import { connect as http2Connect } from 'node:http2'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

import { connect as http3Connect } from '../http3.js'

// Every example in examples/ starts, answers what its README says it
// answers, and stops. An example listens on PORT (0 here: any free port)
// and prints "listening on <url>".

const require = createRequire(import.meta.url)
const root = join(dirname(fileURLToPath(import.meta.url)), '..')
const examples = join(root, 'examples')
const ca = readFileSync(join(root, '__test__', 'fixtures', 'ca-cert.pem'), 'utf8')

async function run(t, file, { preload = false } = {}) {
  const args = preload ? ['--require', join(root, 'compat', 'register.js')] : []
  const child = spawn(process.execPath, [...args, join(examples, file)], {
    env: { ...process.env, PORT: '0', NODE_OPTIONS: '' },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let output = ''
  const exited = new Promise((resolve) => child.on('exit', (code, signal) => resolve({ code, signal })))
  t.after(async () => {
    child.kill('SIGKILL')
    await exited
  })
  const port = await new Promise((resolve, reject) => {
    const read = (chunk) => {
      output += chunk
      const match = /listening on \w+:\/\/[^\s:]+:(\d+)/.exec(output)
      if (match) resolve(Number(match[1]))
    }
    child.stdout.setEncoding('utf8').on('data', read)
    child.stderr.setEncoding('utf8').on('data', read)
    exited.then(({ code }) => reject(new Error(`${file} exited with ${code}:\n${output}`)))
    setTimeout(() => reject(new Error(`${file} did not start:\n${output}`)), 10_000).unref()
  })
  return { port, child, exited, output: () => output }
}

function request(port, { path = '/', method = 'GET', body, secure = false } = {}) {
  return new Promise((resolve, reject) => {
    const options = { port, host: '127.0.0.1', path, method, agent: false }
    const req = secure ? https.request({ ...options, ca, servername: 'localhost' }) : http.request(options)
    req.on('response', (res) => {
      const chunks = []
      res.on('data', (chunk) => chunks.push(chunk))
      res.on('end', () =>
        resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString(), chunks }),
      )
    })
    req.on('error', reject)
    req.end(body)
  })
}

test('examples/hello.js', async (t) => {
  const { port } = await run(t, 'hello.js')
  const res = await request(port)
  assert.strictEqual(res.status, 200)
  assert.strictEqual(res.headers['content-type'], 'text/plain')
  assert.strictEqual(res.body, 'Hello World')
})

test('examples/streaming.js', async (t) => {
  const { port } = await run(t, 'streaming.js')

  const upload = await request(port, { path: '/upload', method: 'POST', body: Buffer.alloc(1_000_000, 'x') })
  assert.strictEqual(upload.status, 200)
  assert.deepStrictEqual(JSON.parse(upload.body), { bytes: 1_000_000 })

  const ticks = await request(port, { path: '/ticks' })
  assert.strictEqual(ticks.status, 200)
  assert.strictEqual(ticks.body, 'tick 1\ntick 2\ntick 3\ntick 4\ntick 5\n')
  assert.ok(ticks.chunks.length > 1, 'the response arrived in parts')

  assert.strictEqual((await request(port, { path: '/other' })).status, 404)
})

test('examples/https.js', async (t) => {
  const { port } = await run(t, 'https.js')
  const h1 = await request(port, { secure: true })
  assert.strictEqual(h1.body, 'Hello over HTTP/1.1')

  const session = http2Connect(`https://localhost:${port}`, { ca })
  const req = session.request({ ':path': '/' })
  let body = ''
  req.setEncoding('utf8').on('data', (chunk) => (body += chunk))
  req.end()
  await once(req, 'end')
  session.close()
  assert.strictEqual(body, 'Hello over HTTP/2.0')
})

test('examples/http3.js', async (t) => {
  const { port, output } = await run(t, 'http3.js')
  const session = await http3Connect({ host: '127.0.0.1', port, servername: 'localhost', ca })
  const res = await session.request({ path: '/' })
  assert.strictEqual(await res.body.text(), 'Hello over HTTP/3.0')
  await session.close()

  // Over TCP the server says where HTTP/3 is
  const h1 = await request(port, { secure: true })
  assert.strictEqual(h1.body, 'Hello over HTTP/1.1')
  assert.strictEqual(h1.headers['alt-svc'], `h3=":${port}"; ma=86400`)
  // The example asks itself once, with the client
  assert.match(output(), /the client got: 200 Hello over HTTP\/3\.0/)
})

test('examples/node-http.js, unchanged node:http code under the preload', async (t) => {
  const { port } = await run(t, 'node-http.js', { preload: true })
  const res = await request(port, { path: '/users/42?verbose=1' })
  assert.strictEqual(res.status, 200)
  assert.deepStrictEqual(JSON.parse(res.body), { served: 'napi-http', path: '/users/42', query: { verbose: '1' } })

  const plain = await run(t, 'node-http.js')
  assert.strictEqual(JSON.parse((await request(plain.port)).body).served, 'node:http')
})

test('examples/websocket.js', async (t) => {
  const { WebSocket } = require('ws')
  const { port } = await run(t, 'websocket.js')
  assert.match((await request(port)).body, /WebSocket/)

  const ws = new WebSocket(`ws://127.0.0.1:${port}/`)
  await once(ws, 'open')
  ws.send('hello')
  const [message] = await once(ws, 'message')
  assert.strictEqual(message.toString(), 'echo: hello')
  ws.close()
  await once(ws, 'close')
})

// Windows has no SIGTERM to handle: kill() ends the process there
test('examples/graceful-shutdown.js finishes what it started', { skip: process.platform === 'win32' }, async (t) => {
  const { port, child, exited, output } = await run(t, 'graceful-shutdown.js')
  const slow = request(port, { path: '/slow' })
  // The request is with the handler
  await new Promise((resolve) => setTimeout(resolve, 150))
  child.kill('SIGTERM')
  const res = await slow
  assert.strictEqual(res.status, 200)
  assert.strictEqual(res.body, 'done')
  assert.deepStrictEqual(await exited, { code: 0, signal: null })
  assert.match(output(), /closed/)
})

// SO_REUSEPORT spreads connections on Linux only, and `reusePort` is
// refused elsewhere
test(
  'examples/worker-threads.js: every thread answers on the one port',
  { skip: process.platform !== 'linux' },
  async (t) => {
    const { port, output } = await run(t, 'worker-threads.js')
    assert.match(output(), /with 2 threads/)
    // The system picks the thread by the client's port: a hundred
    // connections reach both
    const bodies = new Set()
    for (let i = 0; i < 5; i++) {
      for (const res of await Promise.all(Array.from({ length: 20 }, () => request(port)))) {
        assert.strictEqual(res.status, 200)
        bodies.add(res.body)
      }
    }
    assert.deepStrictEqual([...bodies].sort(), ['Hello from thread 1', 'Hello from thread 2'])
  },
)
