import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const run = promisify(execFile)
const root = join(dirname(fileURLToPath(import.meta.url)), '..')

// Which transport serves when nobody says: the local one (one event loop,
// no threads) where it exists, the thread one on Windows. A server says
// which one it runs on (`server.transport`), an option picks one for a
// server and NAPI_HTTP_TRANSPORT one for the process.
const windows = process.platform === 'win32'
const expected = windows ? 'thread' : 'local'
const unixOnly = windows && 'the local transport is Unix-only'

// What `script` prints in a process of its own with this environment
async function inChild(script: string, env: Record<string, string> = {}) {
  const clean = { ...process.env, ...env }
  if (!('NAPI_HTTP_TRANSPORT' in env)) delete clean.NAPI_HTTP_TRANSPORT
  const { stdout } = await run(process.execPath, ['-e', script], { cwd: root, env: clean })
  return stdout.trim()
}

async function serves(t, server, listen = () => server.listen(0, '127.0.0.1')) {
  await listen()
  t.after(() => server.close())
  const response = await fetch(`http://127.0.0.1:${server.address().port}/`)
  assert.strictEqual(await response.text(), 'ok')
}

test(`createServer() uses the ${expected} transport`, async (t) => {
  const { createServer } = require('../')
  const server = createServer((req, res) => res.end('ok'))
  assert.strictEqual(server.transport, expected)
  await serves(t, server)
})

test('the transport option picks the thread transport', async (t) => {
  const { createServer } = require('../')
  const server = createServer((req, res) => res.end('ok'), { transport: 'thread' })
  assert.strictEqual(server.transport, 'thread')
  await serves(t, server)
})

test('the transport option picks the local transport', { skip: unixOnly }, async (t) => {
  const { createServer } = require('../')
  const server = createServer((req, res) => res.end('ok'), { transport: 'local' })
  assert.strictEqual(server.transport, 'local')
  await serves(t, server)
})

test('each transport has a function of its own', { skip: unixOnly }, () => {
  const { createThreadServer, createLocalServer } = require('../')
  assert.strictEqual(createThreadServer(() => {}).transport, 'thread')
  assert.strictEqual(createLocalServer(() => {}).transport, 'local')
})

test('a transport that does not exist is refused', () => {
  const { createServer } = require('../')
  assert.throws(() => createServer(() => {}, { transport: 'carrier-pigeon' }), /transport.*carrier-pigeon/)
})

test('the local transport is refused on Windows, by name', { skip: !windows && 'Windows only' }, () => {
  const { createServer } = require('../')
  assert.throws(() => createServer(() => {}, { transport: 'local' }), /local transport.*Windows/)
})

test('NAPI_HTTP_TRANSPORT picks the transport of a process', async () => {
  const script = "console.log(require('./').createServer(() => {}).transport)"
  assert.strictEqual(await inChild(script), expected)
  assert.strictEqual(await inChild(script, { NAPI_HTTP_TRANSPORT: 'thread' }), 'thread')
  if (!windows) assert.strictEqual(await inChild(script, { NAPI_HTTP_TRANSPORT: 'local' }), 'local')
  // The option of a server wins
  const both = "console.log(require('./').createServer(() => {}, { transport: 'thread' }).transport)"
  assert.strictEqual(await inChild(both, { NAPI_HTTP_TRANSPORT: expected }), 'thread')
  await assert.rejects(inChild(script, { NAPI_HTTP_TRANSPORT: 'carrier-pigeon' }), /carrier-pigeon/)
})

test(`the node:http compat layer uses the ${expected} transport`, async (t) => {
  const compat = require('../compat/index.js')
  const server = compat.createServer((req, res) => res.end('ok'))
  assert.strictEqual(server.transport, expected)
  await serves(t, server, () => new Promise((resolve) => server.listen(0, '127.0.0.1', resolve)))

  assert.strictEqual(compat.createServer({ transport: 'thread' }, () => {}).transport, 'thread')
  assert.strictEqual(compat.createThreadServer(() => {}).transport, 'thread')
  assert.strictEqual(compat.createHttp2Server(() => {}).transport, expected)
  assert.strictEqual(compat.createThreadHttp2Server(() => {}).transport, 'thread')
  if (!windows) {
    assert.strictEqual(compat.createLocalServer(() => {}).transport, 'local')
    assert.strictEqual(compat.createLocalHttp2Server(() => {}).transport, 'local')
  }
})

test('the preload serves node:http on the transport of the process', async () => {
  const script = `
    require('./compat/register.js')
    const http = require('http')
    const server = http.createServer(() => {})
    console.log(server.transport, server instanceof http.Server, new http.Server().transport)`
  assert.strictEqual(await inChild(script), `${expected} true ${expected}`)
  assert.strictEqual(await inChild(script, { NAPI_HTTP_TRANSPORT: 'thread' }), 'thread true thread')
})

test('the default server speaks HTTP/3 when asked', async (t) => {
  const { readFileSync } = require('node:fs')
  const fixtures = join(root, '__test__', 'fixtures')
  const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
  const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
  const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')
  const { createServer } = require('../')
  const { connect } = require('../http3.js')

  const server = createServer((req, res) => res.end(`HTTP/${req.httpVersion}`), { key, cert, http3: true })
  assert.strictEqual(server.transport, expected)
  await server.listen(0, '127.0.0.1')
  const session = await connect({ host: '127.0.0.1', port: server.address().port, servername: 'localhost', ca })
  t.after(async () => {
    await session.close()
    await server.close()
  })
  assert.strictEqual(await (await session.request({ path: '/' })).body.text(), 'HTTP/3.0')
})

// What server.d.ts says of listen() and address(), on both transports
for (const transport of windows ? ['thread'] : ['thread', 'local']) {
  test(`${transport}: listen() without a port picks one, and resolves with the server`, async (t) => {
    const { createServer } = require('../')
    const server = createServer((req, res) => res.end('ok'), { transport })
    assert.strictEqual(server.address(), null)
    assert.strictEqual(await server.listen(), server)
    t.after(() => server.close())
    const { port, address, family } = server.address()
    assert.ok(port > 0)
    assert.strictEqual(address, '127.0.0.1')
    assert.strictEqual(family, 'IPv4')
    assert.strictEqual(await (await fetch(`http://127.0.0.1:${port}/`)).text(), 'ok')
  })
}
