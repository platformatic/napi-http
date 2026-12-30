#!/usr/bin/env node
// A profile-guided build of the addon: `npm run build:pgo [-- <napi build options>]`.
//
//   1. builds the addon instrumented (it counts what runs),
//   2. serves the load of benchmarks/pgo-train.mjs with it,
//   3. builds it again with what was counted.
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
import { spawnSync } from 'node:child_process'
import { existsSync, mkdirSync, readdirSync, rmSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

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
run('npx', build(join('target', 'pgo', 'optimized')), { RUSTFLAGS: rustflags(`-Cprofile-use=${merged}`) })
console.log(`\nbuild-pgo: done, with the profile of ${profiles.length} run(s) in ${merged}`)
