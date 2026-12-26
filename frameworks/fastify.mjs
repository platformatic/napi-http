// Fastify's own test suite (node:test) on the compat servers, one process
// per file: a file that hangs then costs its own time limit, not the run.
//
// NAPI_HTTP_COMPAT_CLASSES=0 keeps node's http classes, which Fastify's
// inject() (light-my-request) builds on: see COMPAT_PLAN.md, C8.
import { readdirSync } from 'node:fs'
import { availableParallelism } from 'node:os'
import { join } from 'node:path'
import { applies } from './lib/compare.mjs'
import { checkout, environment, here, log, pool, run } from './lib/tools.mjs'

const FILE_TIMEOUT = Number(process.env.FRAMEWORKS_FILE_TIMEOUT ?? 120_000)
const JOBS = Number(process.env.FRAMEWORKS_JOBS ?? Math.max(1, Math.min(4, availableParallelism() - 1)))
const reporter = join(here, 'lib', 'node-test-reporter.mjs')

function testFiles(dir) {
  return readdirSync(join(dir, 'test'), { recursive: true })
    .map((file) => 'test/' + String(file).replaceAll('\\', '/'))
    .filter((file) => /\.test\.m?js$/.test(file) && !file.includes('/node_modules/'))
    .sort()
}

// How a file that the runner had to stop is named in the results
const didNotEnd = (name) => `${name} (did not end)`

// The tests of one file: how many passed, and the ones that failed
async function file(dir, name, transport, timeout) {
  const started = Date.now()
  let passed = 0
  const failed = new Map()
  const args = ['--test', `--test-reporter=${reporter}`, '--test-reporter-destination=stdout', name]
  const result = await run(process.execPath, args, {
    cwd: dir,
    env: environment(transport, { NAPI_HTTP_COMPAT_CLASSES: '0' }),
    timeout,
    quiet: true,
    onLine(line) {
      if (!line.startsWith('{')) return
      let test
      try {
        test = JSON.parse(line)
      } catch {
        return
      }
      if (test.ok) passed++
      // node --test reports a file that fails as a whole under its own name
      else failed.set(test.name === name ? `${name} (the file as a whole)` : `${name} > ${test.name}`, test.error)
    },
  })
  if (result.timedOut) failed.set(didNotEnd(name), `stopped by the runner after ${timeout / 1000}s`)
  else if (result.code !== 0 && failed.size === 0) {
    failed.set(`${name} (the file as a whole)`, `exit ${result.code ?? result.signal}: ${result.output.slice(-600)}`)
  }
  // What to set FRAMEWORKS_FILE_TIMEOUT by
  const seconds = Math.round((Date.now() - started) / 1000)
  if (seconds >= 30) log(`fastify: ${name} took ${seconds}s on ${transport}`)
  return { passed, failed }
}

async function suite(dir, files, transport, known = []) {
  let passed = 0
  const failed = new Map()
  const failedFiles = new Set()
  // A file known not to end is given up on early (`giveUpAfter`, in ms),
  // instead of holding the run for the whole time limit
  const limits = new Map(known.filter((entry) => entry.giveUpAfter > 0).map((entry) => [entry.test, entry.giveUpAfter]))
  const jobs = files.map((name) => async () => {
    const limit = transport === 'node' ? FILE_TIMEOUT : (limits.get(didNotEnd(name)) ?? FILE_TIMEOUT)
    const result = await file(dir, name, transport, limit)
    passed += result.passed
    for (const [test, error] of result.failed) failed.set(test, error)
    if (result.failed.size > 0) failedFiles.add(name)
  })
  await pool(jobs, JOBS)
  return { passed, failed, failedFiles }
}

export async function fastify({ transports, known, conditions }) {
  const dir = await checkout('fastify')
  const files = testFiles(dir)
  const results = []
  for (const transport of transports) {
    log(`fastify: ${files.length} files on the ${transport} transport, ${JOBS} at a time`)
    const counted = known.filter((entry) => applies(entry, transport, conditions))
    const { passed, failed, failedFiles } = await suite(dir, files, transport, counted)

    // The files with a failure nobody listed run again on plain Node.js:
    // what fails there too is between Fastify and this version of Node.js
    const listed = new Set(counted.map((entry) => entry.test))
    const again = [...failedFiles].filter((name) =>
      [...failed.keys()].some((test) => test.startsWith(name) && !listed.has(test)),
    )
    let upstream = []
    if (again.length > 0) {
      log(`fastify: ${again.length} file(s) with unlisted failures, again on plain Node.js`)
      const node = await suite(dir, again, 'node')
      upstream = [...failed.keys()].filter((test) => node.failed.has(test))
    }
    results.push({ transport, passed, failed, upstream })
  }
  return results
}
