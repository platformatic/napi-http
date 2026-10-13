import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const { IdMap } = require('../id-map.js')

test('IdMap stores, finds and removes values by request id', () => {
  const map = new IdMap()
  const a = { a: 1 }
  const b = { b: 2 }
  assert.strictEqual(map.set(1, a), map)
  map.set(2, b)
  assert.strictEqual(map.size, 2)
  assert.strictEqual(map.get(1), a)
  assert.strictEqual(map.has(2), true)
  assert.strictEqual(map.get(3), undefined)
  assert.strictEqual(map.has(3), false)

  assert.strictEqual(map.delete(1), true)
  assert.strictEqual(map.delete(1), false)
  assert.strictEqual(map.has(1), false)
  assert.strictEqual(map.size, 1)

  map.set(2, a)
  assert.strictEqual(map.size, 1)
  assert.strictEqual(map.get(2), a)
})

test('IdMap lists its ids and entries', () => {
  const map = new IdMap()
  for (let id = 1; id <= 5; id++) map.set(id, `v${id}`)
  map.delete(3)
  assert.deepStrictEqual(map.keys(), [1, 2, 4, 5])
  assert.deepStrictEqual(
    [...map],
    [
      [1, 'v1'],
      [2, 'v2'],
      [4, 'v4'],
      [5, 'v5'],
    ],
  )
})

test('IdMap holds ids past the array index range', () => {
  const map = new IdMap()
  const big = 2 ** 40 + 7
  map.set(big, 'big')
  map.set(1, 'small')
  assert.strictEqual(map.get(big), 'big')
  assert.deepStrictEqual(
    map.keys().sort((x, y) => x - y),
    [1, big],
  )
  assert.strictEqual(map.delete(big), true)
  assert.strictEqual(map.size, 1)
})
