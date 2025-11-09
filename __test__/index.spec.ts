import { test } from 'node:test'
import assert from 'node:assert'

import { plus100 } from '../index.js'

test('sync function from native code', () => {
  const fixture = 42
  assert.strictEqual(plus100(fixture), fixture + 100)
})
