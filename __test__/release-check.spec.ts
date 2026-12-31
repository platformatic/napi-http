import { test } from 'node:test'
import assert from 'node:assert'
import { mkdtempSync, mkdirSync, writeFileSync, rmSync, readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'

// scripts/release-check.mjs is what stands between a release and a package
// that cannot be loaded: `napi prepublish` skips, without failing, a
// platform whose binary is not there, and publishes the main package with a
// dependency on it all the same.
import { check, distTag } from '../scripts/release-check.mjs'

const root = join(dirname(fileURLToPath(import.meta.url)), '..')
const script = join(root, 'scripts', 'release-check.mjs')

const TARGETS = ['x86_64-unknown-linux-gnu', 'aarch64-unknown-linux-musl', 'aarch64-pc-windows-msvc']
const DIRS = ['linux-x64-gnu', 'linux-arm64-musl', 'win32-arm64-msvc']

// A package as the publish job has it before `npm publish`
function project(t: { after: (fn: () => void) => void }, version = '1.2.3') {
  const dir = mkdtempSync(join(tmpdir(), 'release-check-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  writeFileSync(
    join(dir, 'package.json'),
    JSON.stringify({ name: 'sample', version, napi: { binaryName: 'sample', targets: TARGETS } }),
  )
  for (const name of DIRS) {
    mkdirSync(join(dir, 'npm', name), { recursive: true })
    writeFileSync(
      join(dir, 'npm', name, 'package.json'),
      JSON.stringify({ name: `sample-${name}`, version, main: `sample.${name}.node` }),
    )
    writeFileSync(join(dir, 'npm', name, `sample.${name}.node`), Buffer.alloc(4096, 1))
  }
  return dir
}

test('a package with the binary of every target passes', (t) => {
  const dir = project(t)
  const result = check({ root: dir })
  assert.deepStrictEqual(result.problems, [])
  assert.strictEqual(result.version, '1.2.3')
  assert.deepStrictEqual(
    result.packages.map((p: { name: string }) => p.name),
    DIRS.map((name) => `sample-${name}`),
  )
})

test('a target without its binary is a problem', (t) => {
  const dir = project(t)
  rmSync(join(dir, 'npm', 'linux-arm64-musl', 'sample.linux-arm64-musl.node'))
  const { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /aarch64-unknown-linux-musl/)
  assert.match(problems[0], /sample\.linux-arm64-musl\.node/)
})

test('an empty binary is a problem', (t) => {
  const dir = project(t)
  writeFileSync(join(dir, 'npm', 'win32-arm64-msvc', 'sample.win32-arm64-msvc.node'), '')
  const { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /aarch64-pc-windows-msvc/)
})

test('a target without its package directory is a problem', (t) => {
  const dir = project(t)
  rmSync(join(dir, 'npm', 'linux-x64-gnu'), { recursive: true })
  const { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /x86_64-unknown-linux-gnu/)
})

test('no package directory at all is one problem per target', (t) => {
  const dir = project(t)
  rmSync(join(dir, 'npm'), { recursive: true })
  assert.strictEqual(check({ root: dir }).problems.length, TARGETS.length)
})

test('a platform package of another version, or of another name, is a problem', (t) => {
  const dir = project(t)
  const file = join(dir, 'npm', 'linux-x64-gnu', 'package.json')
  const pkg = JSON.parse(readFileSync(file, 'utf8'))
  writeFileSync(file, JSON.stringify({ ...pkg, version: '1.2.2' }))
  let { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /1\.2\.2/)
  writeFileSync(file, JSON.stringify({ ...pkg, name: 'other-linux-x64-gnu' }))
  ;({ problems } = check({ root: dir }))
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /other-linux-x64-gnu/)
})

test('the tag that started the release must be the version', (t) => {
  const dir = project(t)
  assert.deepStrictEqual(check({ root: dir, ref: 'v1.2.3' }).problems, [])
  assert.deepStrictEqual(check({ root: dir, ref: 'refs/tags/v1.2.3' }).problems, [])
  for (const ref of ['v1.2.4', '1.2.3', 'refs/heads/main', 'v1.2.3-rc.1']) {
    const { problems } = check({ root: dir, ref })
    assert.strictEqual(problems.length, 1, ref)
    assert.match(problems[0], /v1\.2\.3/)
  }
})

test('a prerelease goes to the `next` tag of npm, a release to `latest`', () => {
  assert.strictEqual(distTag('1.2.3'), 'latest')
  assert.strictEqual(distTag('0.1.0'), 'latest')
  assert.strictEqual(distTag('1.2.3-rc.1'), 'next')
  assert.strictEqual(distTag('2.0.0-alpha.0'), 'next')
  // Build metadata is not a prerelease
  assert.strictEqual(distTag('1.2.3+build.5'), 'latest')
})

test('a version that is not one is a problem', (t) => {
  const dir = project(t, 'one')
  assert.match(check({ root: dir }).problems.join('\n'), /version/)
})

test('the command fails with the list of what is missing, and passes when nothing is', (t) => {
  const dir = project(t, '1.2.3-beta.1')
  let run = spawnSync(process.execPath, [script, '--root', dir, '--ref', 'v1.2.3-beta.1'], { encoding: 'utf8' })
  assert.strictEqual(run.status, 0, run.stderr)
  assert.match(run.stdout, /3 platform packages/)
  assert.match(run.stdout, /next/)

  // What the publish job reads: the npm tag, in the file of the step's outputs
  const output = join(dir, 'outputs')
  writeFileSync(output, '')
  run = spawnSync(process.execPath, [script, '--root', dir], {
    encoding: 'utf8',
    env: { ...process.env, GITHUB_OUTPUT: output },
  })
  assert.strictEqual(run.status, 0, run.stderr)
  assert.strictEqual(readFileSync(output, 'utf8'), 'tag=next\nversion=1.2.3-beta.1\n')

  rmSync(join(dir, 'npm', 'linux-x64-gnu', 'sample.linux-x64-gnu.node'))
  run = spawnSync(process.execPath, [script, '--root', dir, '--ref', 'v9.9.9'], { encoding: 'utf8' })
  assert.strictEqual(run.status, 1)
  assert.match(run.stderr, /x86_64-unknown-linux-gnu/)
  assert.match(run.stderr, /v9\.9\.9/)
})

test('this repository: every target of package.json has a job that builds it and a job that tests it', () => {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  const workflow = readFileSync(join(root, '.github', 'workflows', 'CI.yml'), 'utf8')
  const [, build, rest] = workflow.split(/^ {2}build:$|^ {2}test-macOS-windows-binding:$/m)
  assert.ok(build && rest, 'the workflow has a build job followed by the test jobs')
  for (const target of pkg.napi.targets) {
    assert.match(build, new RegExp(`target: ${target}\\b`), `${target} is built`)
    assert.match(rest, new RegExp(`(target: |- )${target}\\b`), `${target} is tested`)
  }
  // and the release publishes from the tag, after the tests
  assert.match(workflow, /^ {2}publish:$/m)
})
