// A Next.js application (next-app/) on plain Node.js and on the compat
// layer: the same requests to both, and the answers compared. Next.js has
// no suite that runs against a server of ours, so the reference is what
// plain Node.js answers.
import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { connect } from 'node:net'
import { join } from 'node:path'
import { diffChecks } from './lib/diff-checks.mjs'
import { cache, environment, freePort, here, log, must, start } from './lib/tools.mjs'
import { devChecks, productionChecks } from './next-checks.mjs'

const fixture = join(here, 'next-app')
const CHECKS_TIMEOUT = Number(process.env.FRAMEWORKS_SUITE_TIMEOUT ?? 600_000)

// A copy of the application outside of git, with its dependencies, built
async function prepare() {
  const dir = join(cache, 'next-app')
  mkdirSync(dir, { recursive: true })
  for (const name of readdirSync(fixture)) {
    rmSync(join(dir, name), { recursive: true, force: true })
    cpSync(join(fixture, name), join(dir, name), { recursive: true })
  }
  writeFileSync(join(dir, 'public', 'large.txt'), '0123456789abcdef'.repeat(20000))

  const wanted = readFileSync(join(fixture, 'package.json'), 'utf8')
  const installed = join(dir, '.installed')
  if (!existsSync(installed) || readFileSync(installed, 'utf8') !== wanted) {
    log('next: installing the application')
    await must('npm', ['install', '--no-audit', '--no-fund', '--no-package-lock'], { cwd: dir })
    writeFileSync(installed, wanted)
  }
  log('next: building the application')
  await must(process.execPath, [nextBin(dir), 'build'], {
    cwd: dir,
    env: environment('node', { NEXT_TELEMETRY_DISABLED: '1' }),
    timeout: 600_000,
  })
  return dir
}

const nextBin = (dir) => join(dir, 'node_modules', 'next', 'dist', 'bin', 'next')

function accepts(port) {
  return new Promise((resolve) => {
    const socket = connect(port, '127.0.0.1')
    socket.on('connect', () => (socket.destroy(), resolve(true)))
    socket.on('error', () => resolve(false))
  })
}

// Starts `next <mode>` on the transport, runs the checks, stops it
async function serve(dir, transport, mode, checks) {
  // The image optimizer answers MISS, then HIT: every server starts cold
  rmSync(join(dir, '.next', 'cache', 'images'), { recursive: true, force: true })
  const port = await freePort()
  const env = environment(transport, { NEXT_TELEMETRY_DISABLED: '1' })
  const server = start(process.execPath, [nextBin(dir), mode, '-p', String(port), '-H', '127.0.0.1'], { cwd: dir, env })
  try {
    const deadline = Date.now() + 60_000
    while (!(await accepts(port))) {
      if (server.exited || Date.now() > deadline) {
        throw new Error(`next ${mode} on ${transport} did not start:\n${server.output}`)
      }
      await new Promise((resolve) => setTimeout(resolve, 100))
    }
    let timer
    const late = new Promise((_, reject) => {
      timer = setTimeout(
        () => reject(new Error(`next ${mode} on ${transport}: the checks did not end`)),
        CHECKS_TIMEOUT,
      )
    })
    try {
      const results = await Promise.race([checks(port), late])
      // What the server itself complained about
      results['server log'] = {
        errors: (server.output.match(/^.*(⨯|unhandled|TypeError|Error:).*$/gim) ?? []).slice(0, 5),
      }
      return results
    } finally {
      clearTimeout(timer)
    }
  } finally {
    await server.stop()
  }
}

export async function next({ transports }) {
  const dir = await prepare()
  const modes = [
    ['start', productionChecks],
    ['dev', devChecks],
  ]
  const answers = {}
  for (const [mode, checks] of modes) {
    for (const transport of ['node', ...transports]) {
      log(`next: next ${mode} on ${transport === 'node' ? 'plain Node.js' : `the ${transport} transport`}`)
      answers[`${mode} ${transport}`] = await serve(dir, transport, mode, checks)
    }
  }
  mkdirSync(join(cache, 'results'), { recursive: true })
  writeFileSync(join(cache, 'results', 'next.json'), JSON.stringify(answers, null, 1))

  return transports.map((transport) => {
    let passed = 0
    const failed = new Map()
    const framing = []
    for (const [mode] of modes) {
      const diff = diffChecks(answers[`${mode} node`], answers[`${mode} ${transport}`])
      passed += diff.same
      for (const { check, details } of diff.differences) failed.set(`next ${mode} > ${check}`, details.join('; '))
      framing.push(...diff.framing)
    }
    if (framing.length > 0) {
      log(`next: on ${transport}, Content-Length where Node.js sends chunked (accepted) in ${framing.length} checks`)
    }
    return { transport, passed, failed, upstream: [] }
  })
}
