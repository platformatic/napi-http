import { test } from 'node:test'
import assert from 'node:assert'
import { execFileSync } from 'node:child_process'
import { mkdtempSync } from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const require = createRequire(import.meta.url)

// A server that is busy for a moment does not accept, and the connections
// that arrive meanwhile wait in the listening socket's queue. Past its
// length (the backlog) the system drops them, and each client tries again
// a second later. The servers ask for node:http's 511, where the Rust
// default is 128.
//
// Seen from outside: with the server's thread held, the clients whose
// connection is established are the ones the queue had room for. Linux
// only: macOS caps every backlog at 128 (kern.ipc.somaxconn), and the
// thread transport accepts on a thread of its own, so its queue never
// fills here.

// Opens `count` connections at once and prints how many were established
// within `wait` ms
const client = `
const net = require('node:net')
const [where, count, wait] = process.argv.slice(1)
// A port, or the path of a unix socket
const target = /^\\d+$/.test(where) ? { port: Number(where), host: '127.0.0.1' } : { path: where }
let established = 0
for (let i = 0; i < Number(count); i++) {
  net.connect(target).on('connect', () => established++).on('error', () => {})
}
setTimeout(() => {
  console.log(established)
  process.exit(0)
}, Number(wait))
`

// How many of `count` simultaneous connections are established while the
// thread of `server` is held
function establishedWhileBusy(server, count) {
  const address = server.address()
  const where = typeof address === 'string' ? address : String(address.port)
  // The child runs while this thread waits for it: nothing is accepted
  const out = execFileSync(process.execPath, ['-e', client, where, String(count), '400'], { encoding: 'utf8' })
  return Number(out.trim())
}

const linuxOnly = process.platform !== 'linux' && 'the length of the queue is only visible this way on Linux'

test('local: 300 connections wait in the queue of a busy server', { skip: linuxOnly }, async (t) => {
  const { createLocalServer } = require('../server.js')
  const server = createLocalServer((req, res) => res.end('ok'))
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  assert.strictEqual(establishedWhileBusy(server, 300), 300)
})

test('compat on local: the same', { skip: linuxOnly }, async (t) => {
  const { createLocalServer } = require('../compat/index.js')
  const server = createLocalServer((req, res) => res.end('ok'))
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  t.after(() => {
    server.close()
    server.closeAllConnections()
  })
  assert.strictEqual(establishedWhileBusy(server, 300), 300)
})

test('compat on local: a unix socket too', { skip: linuxOnly }, async (t) => {
  const { createLocalServer } = require('../compat/index.js')
  const path = join(mkdtempSync(join(tmpdir(), 'napi-http-backlog-')), 'socket')
  const server = createLocalServer((req, res) => res.end('ok'))
  await new Promise<void>((resolve) => server.listen(path, resolve))
  t.after(() => {
    server.close()
    server.closeAllConnections()
  })
  assert.strictEqual(establishedWhileBusy(server, 300), 300)
})

test('node:http, for reference: the same', { skip: linuxOnly }, async (t) => {
  const http = require('node:http')
  const server = http.createServer((req, res) => res.end('ok'))
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  t.after(() => {
    server.close()
    server.closeAllConnections()
  })
  assert.strictEqual(establishedWhileBusy(server, 300), 300)
})

test('thread: the same', { skip: linuxOnly }, async (t) => {
  const { createThreadServer } = require('../server.js')
  const server = createThreadServer((req, res) => res.end('ok'))
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())
  assert.strictEqual(establishedWhileBusy(server, 300), 300)
})
