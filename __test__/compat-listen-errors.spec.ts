import { test } from 'node:test'
import assert from 'node:assert'
import net from 'node:net'
import { createRequire } from 'node:module'
import { once } from 'node:events'

const require = createRequire(import.meta.url)
const compat = require('../compat')

// A listen() that fails is an 'error' with the code of net.Server:
// applications and frameworks look at `error.code === 'EADDRINUSE'` to try
// another port or to say what is wrong.
//
// The transport reports the system's error as text, and the text is the C
// library's: glibc says "Address already in use", musl "Address in use",
// Windows a sentence of its own. The number in it is what names the error.

// What net.Server says of a port that is taken
async function netError(port: number) {
  const server = net.createServer()
  server.listen(port, '127.0.0.1')
  const [error] = await once(server, 'error')
  return error
}

// The 'error' of a compat server's listen(). One that listens is closed:
// the test fails, and the run ends.
async function listenError(server) {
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

for (const [name, create] of Object.entries({
  'compat layer, thread transport': compat.createThreadServer,
  ...(process.platform !== 'win32' ? { 'compat layer, local transport': compat.createLocalServer } : {}),
})) {
  test(`${name}: a port that is taken is the EADDRINUSE of net.Server`, async () => {
    const first = create((req, res) => res.end('first'))
    first.listen(0, '127.0.0.1')
    await once(first, 'listening')
    try {
      const { port } = first.address()
      const expected = await netError(port)
      assert.strictEqual(expected.code, 'EADDRINUSE')

      const second = create((req, res) => res.end('second'))
      second.listen(port, '127.0.0.1')
      const error = await listenError(second)
      assert.strictEqual(error.code, expected.code)
      assert.strictEqual(error.errno, expected.errno)
      assert.strictEqual(error.syscall, 'listen')
      assert.strictEqual(error.address, '127.0.0.1')
      assert.strictEqual(error.port, port)
      assert.match(error.message, new RegExp(`^listen EADDRINUSE: .* 127\\.0\\.0\\.1:${port}$`))
      assert.strictEqual(second.listening, false)
    } finally {
      first.close()
      await once(first, 'close')
    }
  })

  // Without a host, net.Server tries `::` and then 0.0.0.0, and a port
  // that is taken is not a reason to try the second
  test(`${name}: a port that is taken is EADDRINUSE without a host too`, async () => {
    const first = create((req, res) => res.end('first'))
    first.listen(0)
    await once(first, 'listening')
    try {
      const second = create((req, res) => res.end('second'))
      second.listen(first.address().port)
      assert.strictEqual((await listenError(second)).code, 'EADDRINUSE')
    } finally {
      first.close()
      await once(first, 'close')
    }
  })
}
