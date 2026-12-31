import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { createServer as createHttpsServer, request } from 'node:https'
import { connect } from 'node:tls'
import { once } from 'node:events'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')

// TLS 1.3 key exchange with X25519MLKEM768, the hybrid of X25519 and the
// post-quantum ML-KEM-768: what browsers offer first, and what a peer that
// wants its traffic safe from a later quantum computer insists on. The
// servers and the client of this package take part in it, and go on
// talking to peers that know the classical groups only.
//
// Node.js knows the group from OpenSSL 3.5 on
const [major, minor] = process.versions.openssl.split('.').map(Number)
const old = (major < 3 || (major === 3 && minor < 5)) && `OpenSSL ${process.versions.openssl} has no ML-KEM`
const unix = process.platform === 'win32' && 'LocalEventLoop transports are Unix-only'
const HYBRID = 'X25519MLKEM768'

const transports = {
  thread: { create: (handler, options) => require('../lib/batched.js').createServer(handler, options), skip: false },
  local: {
    create: (handler, options) => require('../lib/local-batched.js').createLocalBatchedServer(handler, options),
    skip: unix,
  },
}

async function get(port, options) {
  const req = request({ port, host: '127.0.0.1', servername: 'localhost', ca, agent: false, path: '/', ...options })
  req.end()
  const [res] = await once(req, 'response')
  let body = ''
  for await (const chunk of res) body += chunk
  return {
    status: res.statusCode,
    body,
    group: res.socket.getEphemeralKeyInfo().name,
    protocol: res.socket.getProtocol(),
  }
}

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn, why = false) => baseTest(`${name}: ${title}`, { skip: skip || why, timeout: 30_000 }, fn)

  const start = async (t) => {
    const server = create((req, res) => res.end('secure'), { key, cert })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return server.address().port
  }

  test(
    'a client that offers only the post-quantum hybrid is served',
    async (t) => {
      const port = await start(t)
      const response = await get(port, { ecdhCurve: HYBRID })
      assert.strictEqual(response.status, 200)
      assert.strictEqual(response.body, 'secure')
      assert.strictEqual(response.protocol, 'TLSv1.3')
    },
    old,
  )

  test(
    'the post-quantum hybrid is chosen over a classical group',
    async (t) => {
      const port = await start(t)
      const socket = connect({ port, host: '127.0.0.1', servername: 'localhost', ca, ecdhCurve: `X25519:${HYBRID}` })
      socket.on('error', () => {})
      await once(socket, 'secureConnect')
      const { name: group } = socket.getEphemeralKeyInfo()
      socket.destroy()
      assert.notStrictEqual(group, 'X25519')
    },
    old,
  )

  for (const curve of ['X25519', 'P-256', 'P-384']) {
    test(`a client that offers only ${curve} is served`, async (t) => {
      const port = await start(t)
      const response = await get(port, { ecdhCurve: curve })
      assert.strictEqual(response.status, 200)
      assert.strictEqual(response.body, 'secure')
    })
  }

  test('a TLS 1.2 client is served', async (t) => {
    const port = await start(t)
    const response = await get(port, { maxVersion: 'TLSv1.2' })
    assert.strictEqual(response.status, 200)
    assert.strictEqual(response.protocol, 'TLSv1.2')
  })
}

// The client, against node:https servers that accept one group only
{
  const test = (title, fn, why = false) => baseTest(`agent: ${title}`, { skip: unix || why, timeout: 30_000 }, fn)

  const fetchFrom = async (t, tls) => {
    const { Agent } = require('../agent.js')
    const undici = require('undici')
    const server = createHttpsServer({ key, cert, ...tls }, (req, res) => res.end('secure'))
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const dispatcher = new Agent({ connect: { ca } })
    t.after(() => {
      dispatcher.destroy()
      server.closeAllConnections()
      server.close()
    })
    const { statusCode, body } = await undici.request(`https://localhost:${server.address().port}/`, { dispatcher })
    return { statusCode, body: await body.text() }
  }

  test(
    'reaches a server that accepts only the post-quantum hybrid',
    async (t) => {
      assert.deepStrictEqual(await fetchFrom(t, { ecdhCurve: HYBRID }), { statusCode: 200, body: 'secure' })
    },
    old,
  )

  for (const curve of ['X25519', 'P-256', 'P-384']) {
    test(`reaches a server that accepts only ${curve}`, async (t) => {
      assert.deepStrictEqual(await fetchFrom(t, { ecdhCurve: curve }), { statusCode: 200, body: 'secure' })
    })
  }

  test('reaches a TLS 1.2 server', async (t) => {
    assert.deepStrictEqual(await fetchFrom(t, { maxVersion: 'TLSv1.2' }), { statusCode: 200, body: 'secure' })
  })
}
