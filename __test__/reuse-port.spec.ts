import { test } from 'node:test'
import assert from 'node:assert'
import http from 'node:http'
import { createRequire } from 'node:module'
import { once } from 'node:events'
import { Worker } from 'node:worker_threads'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const { createServer } = require('../server.js')
const compat = require('../compat')
const here = dirname(fileURLToPath(import.meta.url))

// `reusePort: true` is SO_REUSEPORT: several servers listen on one port,
// and the system gives each new connection to one of them. It is how one
// process serves on more than one core with the local transport: a worker
// thread per core, each with a server of its own on the same port, and no
// proxy in front.
//
// Linux only, as the `reusePort` of node:net: it is where the system
// spreads the connections. macOS takes the option and gives every
// connection to one socket, and on Windows it means something else.
const linux = process.platform === 'linux'
const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']

// The body of a GET on a connection of its own
function get(port: number): Promise<string> {
  return new Promise((resolve, reject) => {
    http
      .get({ host: '127.0.0.1', port, agent: false }, (res) => {
        let text = ''
        res.setEncoding('utf8')
        res.on('data', (chunk) => (text += chunk))
        res.on('end', () => resolve(text))
      })
      .on('error', reject)
  })
}

// What `connections` connections are answered, and how many times each:
// the system picks the server by the client's port, so a few hundred of
// them reach every server
async function answers(port: number, connections = 200): Promise<Map<string, number>> {
  const seen = new Map<string, number>()
  for (let done = 0; done < connections; done += 20) {
    for (const text of await Promise.all(Array.from({ length: 20 }, () => get(port)))) {
      seen.set(text, (seen.get(text) ?? 0) + 1)
    }
  }
  return seen
}

// A listen() that must be refused. A server that listens all the same is
// closed: the test fails, and the run ends.
async function refused(server, pattern: RegExp) {
  try {
    await server.listen(0, '127.0.0.1')
  } catch (error) {
    assert.match(String(error), pattern)
    return
  }
  await server.close()
  assert.fail('listen() was not refused')
}

// The 'error' of a compat server's listen(); one that listens is closed
async function listenError(server): Promise<Error & { code?: string }> {
  const outcome = await Promise.race([
    once(server, 'error').then(([error]) => error),
    once(server, 'listening').then(() => null),
  ])
  if (outcome === null) {
    server.close()
    await once(server, 'close')
    assert.fail('listen() did not fail')
  }
  return outcome
}

for (const transport of transports) {
  test(`${transport}: two servers with reusePort listen on one port, and both serve`, { skip: !linux }, async () => {
    const first = createServer((req, res) => res.end('first'), { transport, reusePort: true })
    const second = createServer((req, res) => res.end('second'), { transport, reusePort: true })
    await first.listen(0, '127.0.0.1')
    const { port } = first.address()
    try {
      await second.listen(port, '127.0.0.1')
      assert.strictEqual(second.address().port, port)
      const seen = await answers(port)
      assert.deepStrictEqual([...seen.keys()].sort(), ['first', 'second'])
      assert.strictEqual(seen.get('first') + seen.get('second'), 200)
    } finally {
      await first.close()
      await second.close()
    }
  })

  test(`${transport}: two worker threads listen on one port, and both serve`, { skip: !linux }, async () => {
    const start = async (port: number) => {
      const worker = new Worker(join(here, 'fixtures', 'reuse-port-worker.cjs'), {
        workerData: { port, options: { transport, reusePort: true } },
      })
      const [message] = await once(worker, 'message')
      return { worker, message }
    }
    const one = await start(0)
    assert.ok(one.message.listening, one.message.message)
    const { port } = one.message
    const two = await start(port)
    try {
      assert.ok(two.message.listening, two.message.message)
      assert.strictEqual(two.message.port, port)
      const seen = await answers(port)
      assert.deepStrictEqual(
        [...seen.keys()].sort(),
        [String(one.message.threadId), String(two.message.threadId)].sort(),
        'each thread answered some of the connections',
      )
    } finally {
      for (const { worker } of [one, two]) {
        worker.postMessage('close')
        await once(worker, 'message')
        await worker.terminate()
      }
    }
  })

  test(`${transport}: a port is shared only among servers that all ask for it`, { skip: !linux }, async () => {
    const handler = (req, res) => res.end('ok')
    for (const [holder, comer] of [
      [{}, { reusePort: true }],
      [{ reusePort: true }, {}],
      [{}, {}],
    ]) {
      const first = createServer(handler, { transport, ...holder })
      const second = createServer(handler, { transport, ...comer })
      await first.listen(0, '127.0.0.1')
      try {
        await assert.rejects(second.listen(first.address().port, '127.0.0.1'), /Address (already )?in use/i)
      } finally {
        await first.close()
      }
    }
  })

  test(
    `${transport}: one server closes and the other goes on, and the port is free after the last`,
    { skip: !linux },
    async () => {
      const first = createServer((req, res) => res.end('first'), { transport, reusePort: true })
      const second = createServer((req, res) => res.end('second'), { transport, reusePort: true })
      await first.listen(0, '127.0.0.1')
      const { port } = first.address()
      await second.listen(port, '127.0.0.1')
      await first.close()
      const seen = await answers(port, 40)
      assert.deepStrictEqual([...seen.entries()], [['second', 40]])
      await second.close()
      // Nobody holds it now: a server that shares nothing can have it
      const alone = createServer((req, res) => res.end('alone'), { transport })
      await alone.listen(port, '127.0.0.1')
      assert.strictEqual(await get(port), 'alone')
      await alone.close()
    },
  )

  // The UDP port of HTTP/3 would be shared too, and a QUIC connection
  // whose client changes address would reach the other server, which knows
  // nothing of it
  test(`${transport}: reusePort is refused with http3`, { skip: !linux }, async () => {
    const { readFileSync } = await import('node:fs')
    const key = readFileSync(join(here, 'fixtures', 'leaf-key.pem'))
    const cert = readFileSync(join(here, 'fixtures', 'leaf-cert.pem'))
    const server = createServer((req, res) => res.end('ok'), { transport, key, cert, http3: true, reusePort: true })
    await refused(server, /reusePort.*http3/)
  })

  test(`${transport}: reusePort is refused where the system does not spread connections`, { skip: linux }, async () => {
    const server = createServer((req, res) => res.end('ok'), { transport, reusePort: true })
    await refused(server, /reusePort is not supported on this platform/)
    // and without it the server listens as before
    const plain = createServer((req, res) => res.end('ok'), { transport, reusePort: false })
    await plain.listen(0, '127.0.0.1')
    await plain.close()
  })
}

for (const [name, create] of Object.entries({
  'compat layer, thread transport': compat.createThreadServer,
  ...(process.platform !== 'win32' ? { 'compat layer, local transport': compat.createLocalServer } : {}),
})) {
  // The option of net.Server.listen() (Node.js 23.1)
  test(`${name}: listen({ port, reusePort: true }) shares the port`, { skip: !linux }, async () => {
    const first = create((req, res) => res.end('first'))
    const second = create((req, res) => res.end('second'))
    first.listen({ port: 0, host: '127.0.0.1', reusePort: true })
    await once(first, 'listening')
    const { port } = first.address()
    second.listen({ port, host: '127.0.0.1', reusePort: true })
    // 'error' (EADDRINUSE) rejects
    await once(second, 'listening')
    try {
      const seen = await answers(port)
      assert.deepStrictEqual([...seen.keys()].sort(), ['first', 'second'])
    } finally {
      first.close()
      second.close()
      await Promise.all([once(first, 'close'), once(second, 'close')])
    }
  })

  test(`${name}: without reusePort the second listen() is an EADDRINUSE error`, { skip: !linux }, async () => {
    const first = create((req, res) => res.end('first'))
    const second = create((req, res) => res.end('second'))
    first.listen({ port: 0, host: '127.0.0.1', reusePort: true })
    await once(first, 'listening')
    try {
      second.listen({ port: first.address().port, host: '127.0.0.1' })
      assert.strictEqual((await listenError(second)).code, 'EADDRINUSE')
    } finally {
      first.close()
      await once(first, 'close')
    }
  })

  test(
    `${name}: listen({ reusePort: true }) is an error where the system does not spread connections`,
    { skip: linux },
    async () => {
      const server = create((req, res) => res.end('ok'))
      server.listen({ port: 0, host: '127.0.0.1', reusePort: true })
      assert.match((await listenError(server)).message, /reusePort is not supported on this platform/)
    },
  )
}
