import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import net from 'node:net'

const require = createRequire(import.meta.url)
const { createServer } = require('../server.js')

// What listen() of the plain server takes. It is not node:http's listen():
// it returns a promise of the server. But people come from node:http, and
// what they write first is `server.listen(3000, () => ...)` or
// `server.listen(process.env.PORT)`: a callback is a listener of
// 'listening', a port may be a string of digits, and anything else is
// refused by name instead of by the conversion that failed in the addon.

const transports = process.platform === 'win32' ? ['thread'] : ['local', 'thread']

// A port nothing listens on: the one a server had that is closed again,
// and that no client ever connected to
async function freePort(): Promise<number> {
  const probe = net.createServer()
  await new Promise<void>((resolve) => probe.listen(0, '127.0.0.1', resolve))
  const { port } = probe.address() as net.AddressInfo
  await new Promise((resolve) => probe.close(resolve))
  return port
}

async function ok(server) {
  const response = await fetch(`http://127.0.0.1:${server.address().port}/`)
  assert.strictEqual(await response.text(), 'ok')
}

for (const transport of transports) {
  const server = (t) => {
    const server = createServer((req, res) => res.end('ok'), { transport })
    t.after(() => server.close())
    return server
  }

  test(`${transport}: listen(port, callback) calls the callback once the port is bound`, async (t) => {
    const s = server(t)
    let calls = 0
    let bound = null
    const returned = await s.listen(0, function () {
      calls++
      bound = s.address()
    })
    assert.strictEqual(returned, s)
    assert.strictEqual(calls, 1)
    assert.strictEqual(typeof bound.port, 'number')
    assert.ok(bound.port > 0)
    await ok(s)
    assert.strictEqual(calls, 1)
  })

  test(`${transport}: listen(port, host, callback)`, async (t) => {
    const s = server(t)
    let calls = 0
    await s.listen(0, '127.0.0.1', () => calls++)
    assert.strictEqual(calls, 1)
    assert.strictEqual(s.address().address, '127.0.0.1')
    await ok(s)
  })

  test(`${transport}: listen(callback) takes a port from the system`, async (t) => {
    const s = server(t)
    let calls = 0
    await s.listen(() => calls++)
    assert.strictEqual(calls, 1)
    assert.ok(s.address().port > 0)
    await ok(s)
  })

  test(`${transport}: the callback is a listener of 'listening', after those that were there`, async (t) => {
    const s = server(t)
    const order = []
    s.on('listening', () => order.push('listener'))
    await s.listen(0, () => order.push('callback'))
    assert.deepStrictEqual(order, ['listener', 'callback'])
    assert.strictEqual(s.listenerCount('listening'), 1)
  })

  test(`${transport}: a callback is not called when the port cannot be bound`, async (t) => {
    const first = server(t)
    await first.listen(0)
    const second = server(t)
    let calls = 0
    await assert.rejects(second.listen(first.address().port, () => calls++))
    assert.strictEqual(calls, 0)
    assert.strictEqual(second.listenerCount('listening'), 0)
  })

  test(`${transport}: a port may be a string of digits, as from the environment`, async (t) => {
    const first = server(t)
    await first.listen('0')
    await ok(first)
    // And a port that is one: a free one, which the system gave a moment ago
    const port = await freePort()
    const second = server(t)
    await second.listen(String(port))
    assert.strictEqual(second.address().port, port)
    await ok(second)
  })

  for (const port of [-1, 65536, 1.5, NaN, '', ' ', 'http', '80a', {}, true]) {
    test(`${transport}: listen(${typeof port === 'string' ? `'${port}'` : String(port)}) is refused as a port`, async (t) => {
      const s = server(t)
      await assert.rejects(s.listen(port), (err: any) => {
        assert.ok(err instanceof RangeError, `${err.name}: ${err.message}`)
        assert.strictEqual(err.code, 'ERR_SOCKET_BAD_PORT')
        assert.match(err.message, /port/i)
        return true
      })
      assert.strictEqual(s.address(), null)
    })
  }

  for (const host of [42, {}, true]) {
    test(`${transport}: listen(0, ${JSON.stringify(host)}) is refused as a host`, async (t) => {
      const s = server(t)
      await assert.rejects(s.listen(0, host), (err: any) => {
        assert.ok(err instanceof TypeError, `${err.name}: ${err.message}`)
        assert.strictEqual(err.code, 'ERR_INVALID_ARG_TYPE')
        assert.match(err.message, /host/)
        return true
      })
      assert.strictEqual(s.address(), null)
    })
  }

  test(`${transport}: listen() and listen(undefined, undefined) still take the defaults`, async (t) => {
    const first = server(t)
    await first.listen()
    assert.strictEqual(first.address().address, '127.0.0.1')
    await ok(first)
    const second = server(t)
    await second.listen(undefined, undefined)
    assert.strictEqual(second.address().address, '127.0.0.1')
    await ok(second)
  })
}
