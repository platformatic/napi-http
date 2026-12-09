import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { EventEmitter } from 'node:events'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'
const impls = {
  exchange: require('../batched.js').createServer,
  ...(local
    ? {
        'local batched': require('../local-batched.js').createLocalBatchedServer,
        local: require('../local.js').createLocalServer,
      }
    : {}),
}

// req and res are EventEmitters: these tests hold them to what one does
// from its first moment, before anything listens to it

for (const [name, createServer] of Object.entries(impls)) {
  // Runs `check(req, res)` in a handler and reports what it threw
  async function inHandler(t, check) {
    let failure
    const server = createServer((req, res) => {
      try {
        check(req, res)
      } catch (err) {
        failure = err
      }
      if (!res._ended) res.end('ok')
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const response = await fetch(`http://127.0.0.1:${server.address().port}/`)
    assert.strictEqual(await response.text(), 'ok')
    if (failure) throw failure
  }

  test(`${name}: req and res are event emitters nothing listens to yet`, async (t) => {
    await inHandler(t, (req, res) => {
      for (const emitter of [req, res]) {
        assert.ok(emitter instanceof EventEmitter)
        assert.deepStrictEqual(emitter.eventNames(), [])
        assert.strictEqual(emitter.listenerCount('data'), 0)
        assert.deepStrictEqual(emitter.listeners('data'), [])
        assert.deepStrictEqual(emitter.rawListeners('data'), [])
        assert.strictEqual(emitter.emit('nothing', 1, 2), false)
        assert.strictEqual(emitter.getMaxListeners(), EventEmitter.defaultMaxListeners)
        // Removing what was never added
        const never = () => {}
        assert.strictEqual(emitter.removeListener('nothing', never), emitter)
        assert.strictEqual(emitter.off('nothing', never), emitter)
        assert.strictEqual(emitter.removeAllListeners('nothing'), emitter)
        assert.strictEqual(emitter.removeAllListeners(), emitter)
        assert.deepStrictEqual(emitter.eventNames(), [])
      }
    })
  })

  test(`${name}: an 'error' nothing listens to is thrown`, async (t) => {
    await inHandler(t, (req, res) => {
      for (const emitter of [req, res]) {
        const boom = new Error('boom')
        assert.throws(
          () => emitter.emit('error', boom),
          (err) => err === boom,
        )
        const seen = []
        emitter.on('error', (err) => seen.push(err))
        assert.strictEqual(emitter.emit('error', boom), true)
        assert.deepStrictEqual(seen, [boom])
        emitter.removeAllListeners('error')
        assert.throws(
          () => emitter.emit('error', boom),
          (err) => err === boom,
        )
      }
    })
  })

  test(`${name}: listeners of req and res are called, counted and removed`, async (t) => {
    await inHandler(t, (req, res) => {
      for (const emitter of [req, res]) {
        const calls = []
        const second = (...args) => calls.push(['second', ...args])
        const first = (...args) => calls.push(['first', ...args])
        const once = (...args) => calls.push(['once', ...args])
        assert.strictEqual(emitter.on('custom', second), emitter)
        emitter.prependListener('custom', first)
        emitter.once('custom', once)
        emitter.on('other', second)
        assert.strictEqual(emitter.listenerCount('custom'), 3)
        assert.deepStrictEqual(emitter.eventNames(), ['custom', 'other'])
        assert.deepStrictEqual(emitter.listeners('custom'), [first, second, once])

        assert.strictEqual(emitter.emit('custom', 1, 'two'), true)
        assert.strictEqual(emitter.emit('custom', 3), true)
        assert.deepStrictEqual(calls, [
          ['first', 1, 'two'],
          ['second', 1, 'two'],
          ['once', 1, 'two'],
          ['first', 3],
          ['second', 3],
        ])

        emitter.off('custom', first)
        emitter.removeListener('custom', second)
        assert.strictEqual(emitter.listenerCount('custom'), 0)
        assert.strictEqual(emitter.emit('custom'), false)
        assert.deepStrictEqual(emitter.eventNames(), ['other'])
        emitter.removeAllListeners()
        assert.deepStrictEqual(emitter.eventNames(), [])

        emitter.setMaxListeners(3)
        assert.strictEqual(emitter.getMaxListeners(), 3)
      }
    })
  })

  test(`${name}: what listens to one request does not listen to the next`, async (t) => {
    const seen = []
    const counts = []
    const server = createServer((req, res) => {
      counts.push([
        req.listenerCount('end'),
        res.listenerCount('finish'),
        req.eventNames().length,
        res.eventNames().length,
      ])
      req.on('end', () => seen.push(`end ${req.url}`))
      res.on('mark', (url) => seen.push(`mark ${url}`))
      res.emit('mark', req.url)
      res.end('ok')
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const url = `http://127.0.0.1:${server.address().port}`
    for (const path of ['/a', '/b', '/c']) {
      const response = await fetch(url + path)
      assert.strictEqual(await response.text(), 'ok')
    }
    assert.deepStrictEqual(counts, [
      [0, 0, 0, 0],
      [0, 0, 0, 0],
      [0, 0, 0, 0],
    ])
    assert.deepStrictEqual(
      seen.filter((line) => line.startsWith('mark')),
      ['mark /a', 'mark /b', 'mark /c'],
    )
  })

  test(`${name}: a request body still arrives as 'data' and 'end' events`, async (t) => {
    const server = createServer((req, res) => {
      const chunks = []
      req.on('data', (chunk) => chunks.push(chunk))
      req.once('end', () => res.end(Buffer.concat(chunks).toString().toUpperCase()))
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const url = `http://127.0.0.1:${server.address().port}/`
    for (const body of ['hello', 'x'.repeat(100_000)]) {
      const response = await fetch(url, { method: 'POST', body })
      assert.strictEqual(await response.text(), body.toUpperCase())
    }
  })
}
