#!/usr/bin/env node
// Runs the test suites of the frameworks on the node:http compat layer and
// compares the outcome with known-failures.json.
//
//   node frameworks/run.mjs [express] [fastify] [next] [websockets] [--transport thread,local]
//
// Green means: nothing fails but what the list names (or what fails on plain
// Node.js too), and everything the list names still fails. See README.md.
import { appendFileSync, mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { compare } from './lib/compare.mjs'
import { cache, conditions, knownFailures, log, preflight } from './lib/tools.mjs'

const runners = {
  express: async (options) => (await import('./express.mjs')).express(options),
  fastify: async (options) => (await import('./fastify.mjs')).fastify(options),
  next: async (options) => (await import('./next.mjs')).next(options),
  websockets: async (options) => (await import('./websockets.mjs')).websockets(options),
}

const args = process.argv.slice(2)
let transports = ['thread', 'local']
const frameworks = []
for (let i = 0; i < args.length; i++) {
  const arg = args[i]
  if (arg === '--transport' || arg === '--transports') transports = args[++i]?.split(',') ?? []
  else if (arg.startsWith('--transport=')) transports = arg.slice('--transport='.length).split(',')
  else if (arg === 'all') frameworks.push(...Object.keys(runners))
  else if (runners[arg] !== undefined) frameworks.push(arg)
  else usage(`unknown argument: ${arg}`)
}
if (frameworks.length === 0) frameworks.push(...Object.keys(runners))
if (transports.length === 0 || transports.some((transport) => transport !== 'thread' && transport !== 'local')) {
  usage('--transport takes thread, local or both, separated by a comma')
}

function usage(problem) {
  console.error(
    `${problem}\nusage: node frameworks/run.mjs [express] [fastify] [next] [websockets] [--transport thread,local]`,
  )
  process.exit(2)
}

await preflight(transports)

// Which of the machine-dependent known failures count here
const machine = await conditions()
log(
  `this machine: ${Object.entries(machine)
    .map(([name, holds]) => `${name}: ${holds ? 'yes' : 'no'}`)
    .join(', ')}`,
)

const rows = []
const sections = []
let ok = true
for (const framework of frameworks) {
  const known = knownFailures[framework] ?? []
  const results = await runners[framework]({ transports, known, conditions: machine })
  for (const { transport, passed, failed, upstream } of results) {
    const verdict = compare({ transport, failed: [...failed.keys()], upstream, known, conditions: machine })
    ok &&= verdict.ok
    rows.push({ framework, transport, passed, failed: failed.size, verdict })

    // Every failure with its message, for whoever has to look into one
    mkdirSync(join(cache, 'results'), { recursive: true })
    const record = { framework, transport, passed, failed: Object.fromEntries(failed), ...verdict }
    writeFileSync(join(cache, 'results', `${framework}-${transport}.failures.json`), JSON.stringify(record, null, 1))

    const lines = []
    for (const test of verdict.regressions)
      lines.push(`NEW FAILURE  ${test}\n             ${oneLine(failed.get(test))}`)
    for (const entry of verdict.fixed) {
      lines.push(`NOW PASSES   ${entry.test}\n             take it off frameworks/known-failures.json (${entry.plan})`)
    }
    for (const entry of verdict.expected) lines.push(`known (${entry.plan})  ${entry.test}`)
    for (const test of verdict.upstream) lines.push(`fails on plain Node.js too  ${test}`)
    sections.push({ title: `${framework} on the ${transport} transport`, lines })
  }
}

function oneLine(text) {
  return String(text ?? '')
    .replace(/\s+/g, ' ')
    .slice(0, 300)
}

log('')
for (const { title, lines } of sections) {
  log(`== ${title}`)
  for (const line of lines) log('  ' + line)
  if (lines.length === 0) log('  no failures')
}
log('')
log('framework  transport  passed  failed  known  upstream  new  now passing')
for (const { framework, transport, passed, failed, verdict } of rows) {
  const cells = [framework.padEnd(9), transport.padEnd(9), String(passed).padStart(6), String(failed).padStart(6)]
  cells.push(String(verdict.expected.length).padStart(5), String(verdict.upstream.length).padStart(8))
  cells.push(String(verdict.regressions.length).padStart(3), String(verdict.fixed.length).padStart(11))
  log(cells.join('  ') + (verdict.ok ? '' : '   <-- not green'))
}

// The same table on the page of the GitHub Actions run
if (process.env.GITHUB_STEP_SUMMARY) {
  const md = [
    '| framework | transport | passed | failed | known | upstream | new | now passing |',
    '|---|---|---|---|---|---|---|---|',
  ]
  for (const { framework, transport, passed, failed, verdict } of rows) {
    const counts = [verdict.expected.length, verdict.upstream.length, verdict.regressions.length, verdict.fixed.length]
    md.push(`| ${framework} | ${transport} | ${passed} | ${failed} | ${counts.join(' | ')} |`)
  }
  for (const { title, lines } of sections) {
    if (lines.length > 0) md.push('', `**${title}**`, '', '```', ...lines, '```')
  }
  appendFileSync(process.env.GITHUB_STEP_SUMMARY, md.join('\n') + '\n')
}

if (!ok) {
  log('\nnot green: a new failure is a regression (or needs an entry with a plan item in')
  log('frameworks/known-failures.json), a known failure that passes must leave that file')
}
process.exit(ok ? 0 : 1)
