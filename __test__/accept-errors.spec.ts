import { test } from 'node:test'
import assert from 'node:assert'
import { spawn } from 'node:child_process'
import { connect } from 'node:net'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

// A server that cannot accept a connection (no file descriptor left, no
// memory for it) is still a server: it accepts again once it can. On
// Linux the connections that came meanwhile wait in the listen queue; on
// macOS the system drops the connection an accept() had no descriptor for.
const dropsUnaccepted = process.platform === 'darwin'

// `ulimit` and the local transport are of Unix
const skip = process.platform === 'win32' && 'needs ulimit'
const LIMIT = { timeout: 30_000, skip }
const fixture = join(import.meta.dirname, 'fixtures', 'out-of-descriptors.cjs')

// The server, in a process that may open few files
function start(args) {
  const child = spawn('sh', ['-c', 'ulimit -n 128 && exec "$0" "$@"', process.execPath, fixture, ...args], {
    stdio: ['pipe', 'pipe', 'inherit'],
  })
  let output = ''
  let waiting = null
  child.stdout.setEncoding('utf8')
  const check = () => {
    const end = output.indexOf('\n')
    if (end === -1 || waiting === null) return
    const line = output.slice(0, end)
    output = output.slice(end + 1)
    const resolve = waiting
    waiting = null
    resolve(line)
  }
  child.stdout.on('data', (chunk) => {
    output += chunk
    check()
  })
  return {
    child,
    // The next line it prints
    line() {
      return new Promise((resolve) => {
        waiting = resolve
        check()
      })
    },
    say(word) {
      child.stdin.write(`${word}\n`)
    },
  }
}

// A request on a connection of its own: what came back when the
// connection closed, or 'nothing' after ten seconds
function request(target) {
  return new Promise((resolve) => {
    const socket = connect(target)
    let response = ''
    socket.setEncoding('latin1')
    socket.on('data', (chunk) => (response += chunk))
    socket.on('error', (err) => (response += `[${err.code}]`))
    socket.on('close', () => {
      clearTimeout(timer)
      resolve(response)
    })
    const timer = setTimeout(() => {
      response += '[nothing in ten seconds]'
      socket.destroy()
    }, 10_000)
    socket.write('GET / HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n')
  })
}

const answered = (response) => response.startsWith('HTTP/1.1 200 OK\r\n') && response.endsWith('\r\n\r\nok')

for (const transport of ['local', 'thread']) {
  for (const [api, socket] of [
    ['raw', false],
    ['compat', false],
    ['compat', true],
  ]) {
    const where = socket ? 'a unix socket' : 'a port'
    test(`${transport} ${api}: a server on ${where} that ran out of descriptors accepts again`, LIMIT, async (t) => {
      const directory = socket ? mkdtempSync(join(tmpdir(), 'napi-http-accept-')) : null
      if (directory !== null) t.after(() => rmSync(directory, { recursive: true, force: true }))
      const path = directory === null ? null : join(directory, 'server.sock')
      const server = start(path === null ? [transport, api] : [transport, api, path])
      t.after(() => server.child.kill('SIGKILL'))

      const [word, port] = (await server.line()).split(' ')
      assert.strictEqual(word, 'listening')
      const target = path === null ? { port: Number(port), host: '127.0.0.1' } : { path }
      assert.ok(answered(await request(target)), 'before')

      // No descriptor is left: the connections that come now cannot be
      // accepted
      server.say('take')
      assert.match(await server.line(), /^taken \d+$/)
      // How many of them ended, and how many of those with a response
      let early = 0
      let served = 0
      const waiting = Array.from({ length: 5 }, () =>
        request(target).then((response) => {
          early++
          if (answered(response)) served++
          return response
        }),
      )
      // Time for the server to try, and to give up if it does
      await new Promise((resolve) => setTimeout(resolve, 500))
      assert.strictEqual(served, 0, 'no connection is served without a descriptor')
      // Where they wait in the listen queue, none of them ended either
      if (!dropsUnaccepted) assert.strictEqual(early, 0, 'the connections wait')

      // They are served once there are descriptors again (the ones the
      // system did not drop), and so are new ones
      server.say('give')
      assert.strictEqual(await server.line(), 'given')
      for (const response of await Promise.all(waiting)) {
        if (!dropsUnaccepted) assert.ok(answered(response), JSON.stringify(response))
      }
      assert.ok(answered(await request(target)), 'after')
    })
  }
}
