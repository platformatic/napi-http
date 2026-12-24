// A node:test reporter that prints one JSON line per test: the Fastify
// runner reads them. Suites and the tests that fail only because a subtest
// did are left out, so each failure is counted once.
import { TestNames } from './test-names.mjs'

export default async function* reporter(source) {
  const names = new TestNames()
  for await (const { type, data } of source) {
    if (type === 'test:start') {
      names.start(data.name, data.nesting)
      continue
    }
    if (type !== 'test:pass' && type !== 'test:fail') continue
    if (data.details?.type === 'suite') continue
    if (data.skip !== undefined || data.todo !== undefined) continue
    const error = data.details?.error
    if (error?.failureType === 'subtestsFailed') continue
    const line = { ok: type === 'test:pass', name: names.full(data.name, data.nesting) }
    if (!line.ok) line.error = String(error?.cause?.message ?? error?.message ?? error ?? '').slice(0, 600)
    yield JSON.stringify(line) + '\n'
  }
}
