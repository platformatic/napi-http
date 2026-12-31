import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const { IdMap } = require('../lib/id-map.js')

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

test('IdMap keeps long-lived ids while sequential ids come and go', () => {
  const map = new IdMap()
  // Two requests that stay (streaming responses), under 200,000 that do not
  map.set(1, 'first')
  map.set(70, 'second')
  for (let id = 100; id < 200_100; id++) {
    map.set(id, id)
    if (id >= 116) {
      assert.strictEqual(map.get(id - 16), id - 16)
      assert.strictEqual(map.delete(id - 16), true)
    }
  }
  assert.strictEqual(map.size, 18)
  assert.strictEqual(map.get(1), 'first')
  assert.strictEqual(map.get(70), 'second')
  assert.strictEqual(map.get(99), undefined)
  assert.strictEqual(map.get(200_099), 200_099)
})

test('IdMap finds ids that share a slot, whatever the order they leave in', () => {
  // Ids a power of two apart land on the same slot of a table of that size
  for (const order of [
    [0, 1, 2, 3],
    [3, 2, 1, 0],
    [1, 3, 0, 2],
    [2, 0, 3, 1],
  ]) {
    const map = new IdMap()
    const ids = [5, 5 + 1024, 5 + 2048, 5 + 2 ** 33, 6, 7]
    for (const id of ids) map.set(id, `v${id}`)
    for (const index of order) {
      assert.strictEqual(map.delete(ids[index]), true)
      for (const id of ids) {
        assert.strictEqual(map.get(id), map.has(id) ? `v${id}` : undefined)
      }
      assert.strictEqual(map.has(ids[index]), false)
    }
    assert.deepStrictEqual(map.keys(), [6, 7])
  }
})

test('IdMap matches a Map under random sets and deletes', () => {
  const map = new IdMap()
  const reference = new Map()
  // A deterministic generator: the test must not depend on Math.random
  let seed = 12345
  const random = (n) => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff
    return seed % n
  }
  for (let i = 0; i < 50_000; i++) {
    // Ids cluster on a few slots (multiples of 64) and wrap past 2^32
    const id = random(300) * 64 + (random(4) === 0 ? 2 ** 32 : 0) + random(3)
    if (random(3) === 0) {
      assert.strictEqual(map.delete(id), reference.delete(id))
    } else {
      map.set(id, i)
      reference.set(id, i)
    }
    assert.strictEqual(map.size, reference.size)
  }
  for (const [id, value] of reference) assert.strictEqual(map.get(id), value)
  assert.deepStrictEqual(
    map.keys(),
    [...reference.keys()].sort((x, y) => x - y),
  )
  assert.deepStrictEqual(
    [...map],
    [...reference].sort((x, y) => x[0] - y[0]),
  )
})

test('IdMap holds id 0 and gives memory back after a burst', () => {
  const map = new IdMap()
  map.set(0, 'zero')
  assert.strictEqual(map.get(0), 'zero')
  for (let id = 1; id <= 100_000; id++) map.set(id, id)
  assert.strictEqual(map.size, 100_001)
  for (let id = 1; id <= 100_000; id++) assert.strictEqual(map.delete(id), true)
  assert.strictEqual(map.size, 1)
  assert.strictEqual(map.get(0), 'zero')
  assert.ok(map.capacity <= 1024, `capacity ${map.capacity}`)
})
