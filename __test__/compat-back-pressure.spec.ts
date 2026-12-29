import { test as baseTest } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import http from 'node:http'
import { connect } from 'node:net'
import { once } from 'node:events'
import { Readable, pipeline } from 'node:stream'
import { setTimeout as sleep } from 'node:timers/promises'

const require = createRequire(import.meta.url)
const compat = require('../compat/index.js')

// Back-pressure on the responses of the compat layer, next to node:http:
// write() returns false past writableHighWaterMark and 'drain' follows,
// which is what pipe() and pipeline() go by. A stream piped to a client
// that reads slowly is read as slowly, instead of being held in memory.
const transports = {
  node: { create: (...args) => http.createServer(...args), skip: false },
  thread: { create: compat.createThreadServer, skip: false },
  local: {
    create: compat.createLocalServer,
    skip: process.platform === 'win32' && 'LocalEventLoop is Unix-only',
  },
}

const CHUNK = 64 * 1024

// A stream of `count` chunks, each filled with its index: `made` counts
// those the stream was asked for
function source(count, made) {
  return new Readable({
    read() {
      if (made.chunks === count) return this.push(null)
      this.push(Buffer.alloc(CHUNK, made.chunks++ & 0xff))
    },
  })
}

function check(data, offset) {
  for (const at of [0, data.length >> 1, data.length - 1]) {
    assert.strictEqual(data[at], Math.floor((offset + at) / CHUNK) & 0xff, `byte ${offset + at}`)
  }
}

async function settled(read, quiet = 300) {
  let last = -1
  for (;;) {
    const now = read()
    if (now === last) return now
    last = now
    await sleep(quiet)
  }
}

for (const [name, { create, skip }] of Object.entries(transports)) {
  const test = (title, fn) => baseTest(`${name}: ${title}`, { skip }, fn)

  async function listen(t, handler) {
    const server = create(handler)
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => {
      server.closeAllConnections()
      server.close()
    })
    return server.address().port
  }

  function get(port) {
    return new Promise((resolve, reject) => {
      http
        .get({ port, host: '127.0.0.1', agent: false }, (res) => {
          let length = 0
          res.on('data', (chunk) => (length += chunk.length))
          res.on('end', () => resolve(length))
          res.on('error', reject)
        })
        .on('error', reject)
    })
  }

  // Much more than node:http's socket and the transports here take at
  // once, whatever the high water mark
  const LARGE = 4 * 1024 * 1024

  test("write() returns false for more than can leave at once, and 'drain' follows", async (t) => {
    const seen = {}
    const port = await listen(t, (req, res) => {
      seen.small = res.write(Buffer.alloc(16, 1))
      seen.needsBefore = res.writableNeedDrain
      seen.large = res.write(Buffer.alloc(LARGE, 2))
      seen.needs = res.writableNeedDrain
      res.once('drain', () => {
        seen.drained = true
        seen.needsAfter = res.writableNeedDrain
        seen.lengthAfter = res.writableLength
        res.end()
      })
    })
    assert.strictEqual(await get(port), LARGE + 16)
    assert.deepStrictEqual(seen, {
      small: true,
      needsBefore: false,
      large: false,
      needs: true,
      drained: true,
      needsAfter: false,
      lengthAfter: 0,
    })
  })

  test('the highWaterMark of the server is where write() starts to return false', async (t) => {
    const seen = {}
    const server = create({ highWaterMark: 2 * LARGE }, (req, res) => {
      seen.mark = res.writableHighWaterMark
      seen.under = res.write(Buffer.alloc(LARGE, 1))
      seen.over = res.write(Buffer.alloc(2 * LARGE, 2))
      res.once('drain', () => res.end())
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    t.after(() => {
      server.closeAllConnections()
      server.close()
    })
    assert.strictEqual(await get(server.address().port), 3 * LARGE)
    assert.deepStrictEqual(seen, { mark: 2 * LARGE, under: true, over: false })
  })

  test('strings count too', async (t) => {
    const seen = { writes: 0, drains: 0 }
    const port = await listen(t, (req, res) => {
      const text = 'x'.repeat(1000)
      const more = () => {
        while (seen.writes < 4000) {
          seen.writes++
          if (!res.write(text)) {
            seen.stops = (seen.stops ?? 0) + 1
            res.once('drain', () => {
              seen.drains++
              more()
            })
            return
          }
        }
        res.end()
      }
      more()
    })
    assert.strictEqual(await get(port), 4_000_000)
    assert.ok(seen.stops > 0, 'write() never returned false')
    assert.strictEqual(seen.drains, seen.stops)
  })

  test('a small response is never told to wait', async (t) => {
    const seen = []
    let drains = 0
    const port = await listen(t, (req, res) => {
      res.on('drain', () => drains++)
      seen.push(res.write('one'), res.write(Buffer.from('two')))
      setTimeout(() => res.end('three'), 20)
    })
    assert.strictEqual(await get(port), 11)
    assert.deepStrictEqual(seen, [true, true])
    assert.strictEqual(drains, 0)
  })

  test('a stream piped to a client that does not read is not read either', async (t) => {
    const made = { chunks: 0 }
    const count = 768 // 48 MiB
    const port = await listen(t, (req, res) => {
      res.setHeader('content-length', count * CHUNK)
      pipeline(source(count, made), res, () => {})
    })

    const socket = connect(port, '127.0.0.1')
    t.after(() => socket.destroy())
    socket.pause()
    await once(socket, 'connect')
    socket.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n')

    // What was read of the stream is in the buffers of the two sockets
    // and of the server, and no more
    const stalled = await settled(() => made.chunks)
    assert.ok(stalled < count / 2, `${stalled} of ${count} chunks were read for a client that reads nothing`)

    // The client gets all of it once it reads
    let length = 0
    let head = Buffer.alloc(0)
    const done = new Promise((resolve, reject) => {
      socket.on('data', (data) => {
        try {
          if (head !== null) {
            head = Buffer.concat([head, data])
            const end = head.indexOf('\r\n\r\n')
            if (end === -1) return
            data = head.subarray(end + 4)
            head = null
            if (data.length === 0) return
          }
          check(data, length)
          length += data.length
          if (length === count * CHUNK) resolve()
        } catch (err) {
          reject(err)
        }
      })
      socket.on('error', reject)
      socket.on('close', () => reject(new Error(`closed after ${length} bytes`)))
    })
    socket.resume()
    await done
    assert.strictEqual(made.chunks, count)
    socket.removeAllListeners('close')
  })

  test("a client that leaves ends the stream piped to it, with 'drain' pending", async (t) => {
    const made = { chunks: 0 }
    let ended
    const over = new Promise((resolve) => (ended = resolve))
    const port = await listen(t, (req, res) => {
      pipeline(source(4096, made), res, (err) => ended(err))
    })
    const socket = connect(port, '127.0.0.1')
    socket.pause()
    await once(socket, 'connect')
    socket.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n')
    await settled(() => made.chunks)
    socket.destroy()
    const err = await over
    assert.ok(err, 'the pipeline ended with an error')
    assert.ok(made.chunks < 2048)
  })
}
