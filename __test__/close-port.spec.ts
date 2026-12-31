import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const require = createRequire(import.meta.url)
const { createServer } = require('../lib/batched.js')
const compat = require('../compat')
// The local transport is Unix only
const local = process.platform !== 'win32'

// Like net.Server.close(): the listening socket is closed when close()
// returns, not some time later, so the port can be bound again at once.
// Fastify does: for `localhost` it listens on 127.0.0.1 and on ::1 with two
// servers, closes the second one without waiting for it when the first
// has closed, and its tests then listen on the same port again.
//
// The thread transport used to leave the socket to its accept loop, on
// another thread, which closed it a moment after close() had returned.

const handler = (req, res) => res.end('ok')
const rounds = 25

for (const [name, create] of Object.entries({
  'thread transport': createServer,
  ...(local ? { 'local transport': require('../lib/local-batched.js').createLocalBatchedServer } : {}),
})) {
  test(`${name}: the port is free as soon as close() was called`, async () => {
    for (let i = 0; i < rounds; i++) {
      const first = create(handler)
      // Made beforehand, so that nothing but close() comes before listen()
      const second = create(handler)
      await first.listen(0, '127.0.0.1')
      const port = first.address().port
      const closed = first.close()
      // listen() binds before it returns
      await assert.doesNotReject(second.listen(port, '127.0.0.1'), `round ${i}`)
      await closed
      await second.close()
    }
  })
}

for (const [name, create] of Object.entries({
  'compat layer, thread transport': compat.createThreadServer,
  ...(local ? { 'compat layer, local transport': compat.createLocalServer } : {}),
})) {
  test(`${name}: a server can listen on the port of one that was just closed`, async () => {
    for (let i = 0; i < rounds; i++) {
      const first = create(handler)
      const second = create(handler)
      first.listen(0, '127.0.0.1')
      await once(first, 'listening')
      const port = first.address().port
      first.close()
      second.listen(port, '127.0.0.1')
      // 'error' (EADDRINUSE) rejects
      await once(second, 'listening')
      second.close()
      await once(second, 'close')
    }
  })
}

// The path of a Unix socket is removed by then too
for (const [name, create] of Object.entries(
  local
    ? {
        'compat layer, thread transport': compat.createThreadServer,
        'compat layer, local transport': compat.createLocalServer,
      }
    : {},
)) {
  test(`${name}: a server can listen on the socket path of one that was just closed`, async (t) => {
    const dir = mkdtempSync(join(tmpdir(), 'napi-http-close-'))
    t.after(() => rmSync(dir, { recursive: true, force: true }))
    const path = join(dir, 'server.sock')
    for (let i = 0; i < rounds; i++) {
      const first = create(handler)
      const second = create(handler)
      first.listen(path)
      await once(first, 'listening')
      first.close()
      second.listen(path)
      await once(second, 'listening')
      second.close()
      await once(second, 'close')
    }
  })
}
