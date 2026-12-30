#!/usr/bin/env node
// A profile-guided build of the addon: `npm run build:pgo [-- <napi build options>]`.
//
//   1. builds the addon instrumented (it counts what runs),
//   2. serves the load of benchmarks/pgo-train.mjs with it,
//   3. builds it again with what was counted,
//   4. and checks that the compiler found the functions it compiled in the
//      profile (scripts/pgo-check.mjs): a build that differs from the first
//      uses none of it and looks like any other, so this one fails instead.
//
// The second build lays the code out by how it is used: what a request
// runs through sits together, and the rest is out of its way. A request on
// a connection of its own touches a third fewer instruction-cache lines
// and runs a fifth fewer instructions (see benchmarks/README.md).
//
// The options are those of `npm run build` (--target ..., --use-napi-cross):
// both builds get them. The instrumented addon runs on this machine, so the
// target must be one it can load; build the others with `npm run build`.
// Needs llvm-profdata: `rustup component add llvm-tools`.
import { spawn, spawnSync } from 'node:child_process'
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync } from 'node:fs'
import { basename, dirname, join } from 'node:path'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { SAY_MISSING, functionsOf, isProfileWarning, scan, verdict } from './pgo-check.mjs'

const root = join(dirname(fileURLToPath(import.meta.url)), '..')
const work = join(root, 'target', 'pgo')
const raw = join(work, 'raw')
const merged = join(work, 'merged.profdata')
const options = process.argv.slice(2)

function run(command, args, env = {}) {
  console.log(`\n> ${command} ${args.join(' ')}`)
  const result = spawnSync(command, args, {
    cwd: root,
    stdio: 'inherit',
    env: { ...process.env, ...env },
    // npx is a script on Windows
    shell: process.platform === 'win32',
  })
  if (result.error) throw result.error
  if (result.status !== 0) {
    console.error(`build-pgo: ${command} exited with ${result.status ?? result.signal}`)
    process.exit(result.status ?? 1)
  }
}

// As run(), and what the compiler says about functions and the profile is
// kept out of the console and returned: a build that is not the profile's
// says it of every function
async function runAndListen(command, args, env) {
  console.log(`\n> ${command} ${args.join(' ')}`)
  const child = spawn(command, args, {
    cwd: root,
    stdio: ['inherit', 'pipe', 'pipe'],
    env: { ...process.env, ...env },
    shell: process.platform === 'win32',
  })
  const said = []
  const listen = async (from, to) => {
    // Each warning is followed by an empty line
    let kept = false
    for await (const line of createInterface({ input: from })) {
      if (isProfileWarning(line)) {
        said.push(line)
        kept = true
      } else if (!(kept && line.trim() === '')) {
        to.write(`${line}\n`)
        kept = false
      }
    }
  }
  const exited = new Promise((resolve, reject) => {
    child.on('error', reject)
    child.on('close', (status, signal) => resolve(status ?? signal))
  })
  await Promise.all([listen(child.stdout, process.stdout), listen(child.stderr, process.stderr)])
  const status = await exited
  if (status !== 0) {
    console.error(`build-pgo: ${command} exited with ${status}`)
    process.exit(typeof status === 'number' ? status : 1)
  }
  return said.join('\n')
}

// The crates the compiler read the profile for, since `since`: it lists
// the file among what each was made of (the .d file next to it)
function compiledWith(profile, targetDir, since) {
  const name = basename(profile)
  let crates = 0
  for (const entry of readdirSync(targetDir, { recursive: true })) {
    if (!/[\\/]release[\\/]deps[\\/][^\\/]+\.d$/.test(entry)) continue
    const file = join(targetDir, entry)
    // A second of margin: file times are coarser than the clock on some systems
    if (statSync(file).mtimeMs < since - 1000) continue
    if (readFileSync(file, 'utf8').includes(name)) crates++
  }
  return crates
}

function output(command, args) {
  const result = spawnSync(command, args, { cwd: root, encoding: 'utf8' })
  if (result.status !== 0) throw new Error(`${command} ${args.join(' ')} failed: ${result.stderr}`)
  return result.stdout
}

// llvm-profdata comes with the toolchain that compiles (the llvm-tools
// component), in the folder of the host's tools: the profile's format is
// the compiler's own
function profdata() {
  const sysroot = output('rustc', ['--print', 'sysroot']).trim()
  const host = /^host: (.+)$/m.exec(output('rustc', ['-vV']))[1].trim()
  const tool = join(
    sysroot,
    'lib',
    'rustlib',
    host,
    'bin',
    `llvm-profdata${process.platform === 'win32' ? '.exe' : ''}`,
  )
  if (!existsSync(tool)) {
    console.error(`build-pgo: ${tool} is missing. Install it with: rustup component add llvm-tools`)
    process.exit(1)
  }
  return tool
}

// RUSTFLAGS takes the place of the rustflags of .cargo/config.toml, so what
// that file gives the target is said again here. Keep the two in step.
function rustflags(extra) {
  const at = options.indexOf('--target')
  const target = at === -1 ? `${process.platform}` : options[at + 1]
  const windows = target.includes('windows') || target === 'win32'
  const base = windows ? ['-C', 'target-feature=+crt-static'] : ['--cfg', 'tokio_unstable']
  return [...base, ...(process.env.RUSTFLAGS ? process.env.RUSTFLAGS.split(' ') : []), extra].join(' ')
}

const tool = profdata()
// RUSTFLAGS is split at spaces, and the profile's path is in it
if (/\s/.test(work)) {
  console.error(`build-pgo: the path of the repository has a space in it, which RUSTFLAGS cannot carry: ${work}`)
  process.exit(1)
}
// Only this run's counts are used. What the two builds compiled stays: a
// second run compiles what changed since, and cargo builds again whatever
// used the profile, because its file is new.
rmSync(raw, { recursive: true, force: true })
rmSync(merged, { force: true })
mkdirSync(raw, { recursive: true })

// The two builds do not share a compiled crate: each in a folder of its
// own, and the usual one keeps what `npm run build` left in it
const build = (targetDir) => ['napi', 'build', '--platform', '--release', '--target-dir', targetDir, ...options]

console.log('build-pgo: 1/3, the instrumented build')
run('npx', build(join('target', 'pgo', 'instrumented')), { RUSTFLAGS: rustflags(`-Cprofile-generate=${raw}`) })

console.log('\nbuild-pgo: 2/3, the training load')
run(process.execPath, [join('benchmarks', 'pgo-train.mjs')])
const profiles = readdirSync(raw).filter((name) => name.endsWith('.profraw'))
if (profiles.length === 0) {
  console.error(`build-pgo: the training load left no profile in ${raw}`)
  process.exit(1)
}
run(tool, ['merge', '-o', merged, raw])

console.log('\nbuild-pgo: 3/3, the build that uses the profile')
const optimized = join('target', 'pgo', 'optimized')
const started = Date.now()
const said = await runAndListen('npx', build(optimized), {
  RUSTFLAGS: rustflags(`-Cprofile-use=${merged} ${SAY_MISSING}`),
})

const found = scan(said)
const result = verdict({
  ...found,
  functions: functionsOf(output(tool, ['show', merged])),
  crates: compiledWith(merged, join(root, optimized), started),
})
if (!result.ok) {
  console.error(`\nbuild-pgo: ${result.message}`)
  if (found.examples.length !== 0) console.error(`  for instance: ${found.examples.join('\n                ')}`)
  console.error('build-pgo: the addon this left is a plain build, not a profile-guided one')
  process.exit(1)
}
console.log(`\nbuild-pgo: ${result.message}`)
console.log(`build-pgo: done, with the profile of ${profiles.length} run(s) in ${merged}`)
