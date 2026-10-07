import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const { localListen, localClose } = require('../index.js')

test('LocalEventLoop server answers on the JS thread', async (t) => {
  const port = localListen((method: string, url: string) => `${method} ${url}`, 0, '127.0.0.1')
  t.after(() => localClose())

  const response = await fetch(`http://127.0.0.1:${port}/hello`)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(await response.text(), 'GET /hello')
})

test('LocalEventLoop server handles concurrent requests', async (t) => {
  let calls = 0
  const port = localListen((_m: string, url: string) => {
    calls++
    return url
  }, 0, '127.0.0.1')
  t.after(() => localClose())

  const bodies = await Promise.all(
    Array.from({ length: 50 }, (_, i) => fetch(`http://127.0.0.1:${port}/${i}`).then((r) => r.text())),
  )
  assert.deepStrictEqual(bodies, Array.from({ length: 50 }, (_, i) => `/${i}`))
  assert.strictEqual(calls, 50)
})

test('LocalEventLoop server returns 500 when the handler throws', async (t) => {
  const port = localListen(() => {
    throw new Error('boom')
  }, 0, '127.0.0.1')
  t.after(() => localClose())

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 500)
})
