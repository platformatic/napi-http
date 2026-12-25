// WebSocket servers on the compat layer: `ws` and socket.io on a node:http
// server (websockets-app/), on plain Node.js and on the compat layer. The
// same clients talk to both, and what they see is compared. Both libraries
// take the connection from the server's 'upgrade' event.
import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { join } from 'node:path'
import { diffChecks } from './lib/diff-checks.mjs'
import { cache, environment, freePort, here, log, must, start } from './lib/tools.mjs'
import { websocketChecks } from './websockets-checks.mjs'

const fixture = join(here, 'websockets-app')
const CHECKS_TIMEOUT = Number(process.env.FRAMEWORKS_SUITE_TIMEOUT ?? 600_000)

// A copy of the application outside of git, with its dependencies
async function prepare() {
  const dir = join(cache, 'websockets-app')
  mkdirSync(dir, { recursive: true })
  for (const name of readdirSync(fixture)) {
    rmSync(join(dir, name), { recursive: true, force: true })
    cpSync(join(fixture, name), join(dir, name), { recursive: true })
  }
  const wanted = readFileSync(join(fixture, 'package.json'), 'utf8')
  const installed = join(dir, '.installed')
  if (!existsSync(installed) || readFileSync(installed, 'utf8') !== wanted) {
    log('websockets: installing the application')
    await must('npm', ['install', '--no-audit', '--no-fund', '--no-package-lock'], { cwd: dir })
    writeFileSync(installed, wanted)
  }
  return dir
}

function accepts(port) {
  return new Promise((resolve) => {
    const socket = connect(port, '127.0.0.1')
    socket.on('connect', () => (socket.destroy(), resolve(true)))
    socket.on('error', () => resolve(false))
  })
}

// Starts the server on the transport, runs the checks, stops it
async function serve(dir, transport, modules) {
  const port = await freePort()
  const env = environment(transport, { PORT: String(port) })
  const server = start(process.execPath, [join(dir, 'server.cjs')], { cwd: dir, env })
  try {
    const deadline = Date.now() + 30_000
    while (!(await accepts(port))) {
      if (server.exited || Date.now() > deadline) {
        throw new Error(`the WebSocket server on ${transport} did not start:\n${server.output}`)
      }
      await new Promise((resolve) => setTimeout(resolve, 50))
    }
    let timer
    const late = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`websockets on ${transport}: the checks did not end`)), CHECKS_TIMEOUT)
    })
    try {
      const results = await Promise.race([websocketChecks(port, modules), late])
      // What the server itself complained about
      results['server log'] = {
        errors: (server.output.match(/^.*(TypeError|Error:|Unhandled).*$/gim) ?? []).slice(0, 5),
      }
      return results
    } finally {
      clearTimeout(timer)
    }
  } finally {
    await server.stop()
  }
}

export async function websockets({ transports }) {
  const dir = await prepare()
  // The clients are the application's own: the versions it was installed with
  const require = createRequire(join(dir, 'package.json'))
  const modules = { WebSocket: require('ws').WebSocket, io: require('socket.io-client').io }

  const answers = {}
  for (const transport of ['node', ...transports]) {
    log(`websockets: ws and socket.io on ${transport === 'node' ? 'plain Node.js' : `the ${transport} transport`}`)
    answers[transport] = await serve(dir, transport, modules)
  }
  mkdirSync(join(cache, 'results'), { recursive: true })
  writeFileSync(join(cache, 'results', 'websockets.json'), JSON.stringify(answers, null, 1))

  return transports.map((transport) => {
    const diff = diffChecks(answers.node, answers[transport])
    const failed = new Map()
    for (const { check, details } of diff.differences) failed.set(`websockets > ${check}`, details.join('; '))
    return { transport, passed: diff.same, failed, upstream: [] }
  })
}
