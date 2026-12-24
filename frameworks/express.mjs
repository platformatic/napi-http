// Express's own test suite (mocha, over supertest) on the compat servers.
import { mkdirSync, readFileSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import { cache, checkout, environment, log, run } from './lib/tools.mjs'

const TIMEOUT = Number(process.env.FRAMEWORKS_SUITE_TIMEOUT ?? 600_000)

async function suite(dir, transport) {
  const out = join(cache, 'results', `express-${transport}.json`)
  mkdirSync(join(cache, 'results'), { recursive: true })
  rmSync(out, { force: true })
  // `npm test` of Express, with the JSON reporter
  // --exit: failing tests leave servers listening, and the report is written at the end
  const args = ['node_modules/mocha/bin/mocha.js', '--require', 'test/support/env', '--check-leaks', '--exit']
  args.push('--reporter', 'json', '--reporter-option', `output=${out}`, 'test/', 'test/acceptance/')
  const result = await run(process.execPath, args, {
    cwd: dir,
    env: environment(transport),
    timeout: TIMEOUT,
    quiet: true,
  })

  let report
  try {
    report = JSON.parse(readFileSync(out, 'utf8'))
  } catch {
    const why = result.timedOut ? `no end after ${TIMEOUT / 1000}s` : `exit ${result.code ?? result.signal}`
    throw new Error(`express on ${transport}: mocha wrote no report (${why})\n${result.output}`)
  }
  const failed = new Map()
  for (const failure of report.failures) failed.set(failure.fullTitle, String(failure.err?.message ?? '').slice(0, 600))
  return { passed: report.stats.passes, failed }
}

export async function express({ transports }) {
  const dir = await checkout('express')
  // The whole suite takes seconds: plain Node.js runs it all, as the reference
  log('express: on plain Node.js')
  const node = await suite(dir, 'node')
  const results = []
  for (const transport of transports) {
    log(`express: on the ${transport} transport`)
    const { passed, failed } = await suite(dir, transport)
    const upstream = [...failed.keys()].filter((test) => node.failed.has(test))
    results.push({ transport, passed, failed, upstream, reference: node.passed })
  }
  return results
}
