import { test } from 'node:test'
import assert from 'node:assert'

// The framework suites themselves (frameworks/run.mjs) need the network and
// minutes: these tests cover the logic that decides whether a run is green.
import { applies, compare } from '../frameworks/lib/compare.mjs'
import { diffChecks } from '../frameworks/lib/diff-checks.mjs'
import { TestNames } from '../frameworks/lib/test-names.mjs'

const known = [
  { test: 'a > early hints', plan: 'C2' },
  { test: 'b > only on local', transports: ['local'], plan: 'C5' },
  { test: 'c > sometimes', plan: 'C6', flaky: true },
]

test('a run with only the known failures is green', () => {
  const result = compare({ transport: 'local', failed: ['a > early hints', 'b > only on local'], upstream: [], known })
  assert.strictEqual(result.ok, true)
  assert.deepStrictEqual(result.regressions, [])
  assert.deepStrictEqual(result.fixed, [])
  assert.deepStrictEqual(
    result.expected.map((entry) => entry.test),
    ['a > early hints', 'b > only on local'],
  )
})

test('a failure nobody listed is a regression', () => {
  const result = compare({ transport: 'thread', failed: ['a > early hints', 'd > new'], upstream: [], known })
  assert.strictEqual(result.ok, false)
  assert.deepStrictEqual(result.regressions, ['d > new'])
})

test('a known failure of another transport is a regression on this one', () => {
  const result = compare({ transport: 'thread', failed: ['a > early hints', 'b > only on local'], upstream: [], known })
  assert.strictEqual(result.ok, false)
  assert.deepStrictEqual(result.regressions, ['b > only on local'])
})

test('a failure that plain Node.js has too is not ours', () => {
  const result = compare({
    transport: 'thread',
    failed: ['a > early hints', 'e > broken upstream'],
    upstream: ['e > broken upstream'],
    known,
  })
  assert.strictEqual(result.ok, true)
  assert.deepStrictEqual(result.upstream, ['e > broken upstream'])
  assert.deepStrictEqual(result.regressions, [])
})

test('a known failure that passes must leave the list', () => {
  const result = compare({ transport: 'local', failed: ['b > only on local'], upstream: [], known })
  assert.strictEqual(result.ok, false)
  assert.deepStrictEqual(
    result.fixed.map((entry) => entry.test),
    ['a > early hints'],
  )
})

// Some failures depend on the machine: `when` names what it takes
const conditional = [...known, { test: 'f > needs IPv6', plan: 'C1', when: 'localhost-dual' }]

test('an entry with `when` is a known failure where the condition holds', () => {
  const conditions = { 'localhost-dual': true }
  const failing = compare({
    transport: 'local',
    failed: ['a > early hints', 'b > only on local', 'f > needs IPv6'],
    upstream: [],
    known: conditional,
    conditions,
  })
  assert.strictEqual(failing.ok, true)
  assert.deepStrictEqual(failing.regressions, [])

  const passing = compare({
    transport: 'local',
    failed: ['a > early hints', 'b > only on local'],
    upstream: [],
    known: conditional,
    conditions,
  })
  assert.strictEqual(passing.ok, false)
  assert.deepStrictEqual(
    passing.fixed.map((entry) => entry.test),
    ['f > needs IPv6'],
  )
})

test('an entry with `when` does not count where the condition does not hold', () => {
  const conditions = { 'localhost-dual': false }
  const passing = compare({
    transport: 'local',
    failed: ['a > early hints', 'b > only on local'],
    upstream: [],
    known: conditional,
    conditions,
  })
  assert.strictEqual(passing.ok, true)
  assert.deepStrictEqual(passing.fixed, [])

  const failing = compare({
    transport: 'local',
    failed: ['a > early hints', 'b > only on local', 'f > needs IPv6'],
    upstream: [],
    known: conditional,
    conditions,
  })
  assert.strictEqual(failing.ok, false)
  assert.deepStrictEqual(failing.regressions, ['f > needs IPv6'])
})

test('applies() tells whether an entry counts for a transport and a machine', () => {
  assert.strictEqual(applies({ test: 'x' }, 'thread', {}), true)
  assert.strictEqual(applies({ test: 'x', transports: ['local'] }, 'thread', {}), false)
  assert.strictEqual(applies({ test: 'x', when: 'localhost-dual' }, 'thread', {}), false)
  assert.strictEqual(applies({ test: 'x', when: 'localhost-dual' }, 'thread', { 'localhost-dual': true }), true)
  assert.strictEqual(
    applies({ test: 'x', when: 'localhost-dual', transports: ['local'] }, 'thread', { 'localhost-dual': true }),
    false,
  )
})

test('a known failure of another transport is not expected to fail here', () => {
  const result = compare({ transport: 'thread', failed: ['a > early hints'], upstream: [], known })
  assert.strictEqual(result.ok, true)
  assert.deepStrictEqual(result.fixed, [])
})

test('a flaky known failure may pass or fail', () => {
  const passing = compare({ transport: 'thread', failed: ['a > early hints'], upstream: [], known })
  assert.strictEqual(passing.ok, true)
  const failing = compare({ transport: 'thread', failed: ['a > early hints', 'c > sometimes'], upstream: [], known })
  assert.strictEqual(failing.ok, true)
  assert.deepStrictEqual(failing.regressions, [])
})

test('test names carry the names of the tests around them', () => {
  const names = new TestNames()
  names.start('outer', 0)
  names.start('first', 1)
  assert.strictEqual(names.full('first', 1), 'outer > first')
  names.start('second', 1)
  names.start('deep', 2)
  assert.strictEqual(names.full('deep', 2), 'outer > second > deep')
  assert.strictEqual(names.full('second', 1), 'outer > second')
  assert.strictEqual(names.full('outer', 0), 'outer')
  names.start('next', 0)
  assert.strictEqual(names.full('next', 0), 'next')
})

const page = { status: 200, headers: { 'content-type': 'text/html', 'transfer-encoding': 'chunked' }, sha: 'abc' }

test('equal answers have no differences', () => {
  const result = diffChecks({ home: page }, { home: structuredClone(page) })
  assert.deepStrictEqual(result, { same: 1, differences: [], framing: [] })
})

test('a different status, body or header is a difference', () => {
  const other = {
    home: { status: 500, headers: { 'content-type': 'text/plain', 'transfer-encoding': 'chunked' }, sha: 'def' },
  }
  const result = diffChecks({ home: page }, other)
  assert.strictEqual(result.same, 0)
  assert.strictEqual(result.differences.length, 1)
  assert.strictEqual(result.differences[0].check, 'home')
  assert.deepStrictEqual(result.differences[0].details, [
    'status: node 200, here 500',
    'header content-type: node "text/html", here "text/plain"',
    'sha: node "abc", here "def"',
  ])
})

test('a missing check is a difference', () => {
  const result = diffChecks({ home: page, other: page }, { home: page })
  assert.deepStrictEqual(result.differences, [{ check: 'other', details: ['no answer'] }])
})

test('content-length in place of chunked is reported apart, not as a difference', () => {
  const other = { home: { status: 200, headers: { 'content-type': 'text/html', 'content-length': '120' }, sha: 'abc' } }
  const result = diffChecks({ home: page }, other)
  assert.deepStrictEqual(result, { same: 1, differences: [], framing: ['home'] })
})

test('chunked in place of content-length is a difference', () => {
  const node = { home: { status: 200, headers: { 'content-length': '120' }, sha: 'abc' } }
  const other = { home: { status: 200, headers: { 'transfer-encoding': 'chunked' }, sha: 'abc' } }
  const result = diffChecks(node, other)
  assert.strictEqual(result.differences.length, 1)
})
