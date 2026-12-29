// What the framework runners share: where things live, how a framework's
// repository is fetched, and how a process is run under the compat preload.
import { spawn } from 'node:child_process'
import { lookup } from 'node:dns/promises'
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:net'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

export const root = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..')
export const here = join(root, 'frameworks')

// Clones, installs and builds go here: outside of git (target/ is ignored),
// kept between runs. No directory of the path may start with a dot: `send`
// (Express's sendFile) answers 404 for files under one.
export const cache = resolve(process.env.FRAMEWORKS_DIR ?? join(root, 'target', 'frameworks'))

export const versions = JSON.parse(readFileSync(join(here, 'versions.json'), 'utf8'))
export const knownFailures = JSON.parse(readFileSync(join(here, 'known-failures.json'), 'utf8'))

export const log = (...parts) => console.log(...parts)

// The environment of a process whose node:http servers are the compat
// servers of this checkout. `node` is plain Node.js, the reference.
export function environment(transport, extra = {}) {
  const env = { ...process.env }
  // What the caller's shell has set must not decide how the framework runs
  delete env.NODE_OPTIONS
  delete env.NAPI_HTTP_TRANSPORT
  delete env.NAPI_HTTP_COMPAT_CLASSES
  Object.assign(env, extra)
  if (transport === 'node') return env
  const preload = join(root, 'compat', 'register.js')
  env.NODE_OPTIONS = `--require=${/\s/.test(preload) ? JSON.stringify(preload) : preload}`
  // By name: the default is not the same everywhere (transport.js)
  env.NAPI_HTTP_TRANSPORT = transport
  return env
}

// Runs a command to its end. The command gets its own process group, so that
// a timeout takes its children with it (node --test runs each file in one).
export function run(command, args, { cwd, env, timeout = 0, quiet = false, onLine } = {}) {
  return new Promise((done, failed) => {
    const child = spawn(command, args, { cwd, env, stdio: ['ignore', 'pipe', 'pipe'], detached: true })
    let output = ''
    let pending = ''
    let timedOut = false
    const take = (chunk) => {
      if (!quiet) process.stdout.write(chunk)
      if (onLine === undefined) {
        // Keep the end of the output, for the error message
        output = (output + chunk).slice(-8000)
        return
      }
      pending += chunk
      let at
      while ((at = pending.indexOf('\n')) !== -1) {
        onLine(pending.slice(0, at))
        pending = pending.slice(at + 1)
      }
    }
    child.stdout.setEncoding('utf8').on('data', take)
    child.stderr.setEncoding('utf8').on('data', (chunk) => {
      if (!quiet) process.stderr.write(chunk)
      output = (output + chunk).slice(-8000)
    })
    const timer =
      timeout > 0
        ? setTimeout(() => {
            timedOut = true
            killGroup(child)
          }, timeout)
        : null
    child.on('error', failed)
    child.on('close', (code, signal) => {
      clearTimeout(timer)
      if (pending !== '' && onLine !== undefined) onLine(pending)
      done({ code, signal, timedOut, output })
    })
  })
}

// run(), for the steps that must work (git, npm, next build)
export async function must(command, args, options = {}) {
  const result = await run(command, args, { quiet: true, ...options })
  if (result.code !== 0) {
    throw new Error(`${command} ${args.join(' ')} failed (${result.code ?? result.signal}):\n${result.output}`)
  }
  return result
}

function killGroup(child) {
  try {
    process.kill(-child.pid, 'SIGKILL')
  } catch {
    child.kill('SIGKILL')
  }
}

// A long-lived process (a server), stopped with stop()
export function start(command, args, { cwd, env }) {
  const child = spawn(command, args, { cwd, env, stdio: ['ignore', 'pipe', 'pipe'], detached: true })
  let output = ''
  const take = (chunk) => (output = (output + chunk).slice(-20000))
  child.stdout.setEncoding('utf8').on('data', take)
  child.stderr.setEncoding('utf8').on('data', take)
  let exited = false
  const closed = new Promise((done) => child.on('close', () => ((exited = true), done())))
  child.on('error', () => {})
  return {
    get output() {
      return output
    },
    get exited() {
      return exited
    },
    async stop() {
      if (exited) return
      child.kill('SIGTERM')
      const timer = setTimeout(() => killGroup(child), 5000)
      await closed
      clearTimeout(timer)
      // Whatever the server left behind (next start forks workers)
      try {
        process.kill(-child.pid, 'SIGKILL')
      } catch {}
    },
  }
}

export function freePort() {
  return new Promise((done, failed) => {
    const server = createServer()
    server.on('error', failed)
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address()
      server.close(() => done(port))
    })
  })
}

// The framework's repository at the pinned ref, with its dependencies: the
// suites are not in the npm packages. Fetched once per ref.
export async function checkout(name) {
  const { repo, ref } = versions[name]
  const dir = join(cache, `${name}-${ref.slice(0, 12)}`)
  const ready = join(dir, '.ready')
  if (existsSync(ready)) return dir

  log(`${name}: fetching ${repo} at ${ref}`)
  rmSync(dir, { recursive: true, force: true })
  mkdirSync(cache, { recursive: true })
  // A tag or a commit: fetch takes both, clone --branch only the first
  mkdirSync(dir, { recursive: true })
  await must('git', ['init', '--quiet'], { cwd: dir })
  await must('git', ['fetch', '--quiet', '--depth', '1', repo, ref], { cwd: dir })
  await must('git', ['checkout', '--quiet', 'FETCH_HEAD'], { cwd: dir })
  log(`${name}: installing its dependencies`)
  await must('npm', ['install', '--ignore-scripts', '--no-audit', '--no-fund', '--no-package-lock'], { cwd: dir })
  writeFileSync(ready, new Date().toISOString() + '\n')
  return dir
}

// Fails early, with the reason, when the addon is not built
export async function preflight(transports) {
  for (const transport of transports) {
    const result = await run(process.execPath, ['-e', "require('http').createServer(() => {})"], {
      env: environment(transport),
      quiet: true,
    })
    if (result.code !== 0) {
      throw new Error(
        `the compat preload does not load on the ${transport} transport (npm run build?):\n${result.output}`,
      )
    }
  }
}

// What differs between machines and changes which tests fail: the `when` of
// an entry in known-failures.json names one of these. GitHub's runners
// resolve `localhost` to ::1 and 127.0.0.1; many Linux machines to 127.0.0.1
// alone, and Fastify then listens on one address instead of two.
export async function conditions() {
  const addresses = await lookup('localhost', { all: true }).catch(() => [])
  return {
    'localhost-dual': new Set(addresses.map((address) => address.family)).size > 1,
    'localhost-ipv6-first': addresses[0]?.family === 6,
  }
}

// Runs the jobs, at most `limit` at a time
export async function pool(jobs, limit) {
  const results = Array.from({ length: jobs.length })
  let next = 0
  const worker = async () => {
    while (next < jobs.length) {
      const index = next++
      results[index] = await jobs[index]()
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, jobs.length) }, worker))
  return results
}
