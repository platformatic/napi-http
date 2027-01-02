import { test } from 'node:test'
import assert from 'node:assert'
import { mkdtempSync, mkdirSync, writeFileSync, rmSync, readFileSync, existsSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'

// scripts/release-check.mjs is what stands between a release and a package
// that cannot be loaded: `napi prepublish` skips, without failing, a
// platform whose binary is not there, and publishes the main package with a
// dependency on it all the same.
import { check, distTag, loaderVersions, packageNames } from '../scripts/release-check.mjs'
import { withVersion } from '../scripts/sync-version.mjs'
import { LICENSE_FILES, addLicenseFiles } from '../scripts/license-files.mjs'

const root = join(dirname(fileURLToPath(import.meta.url)), '..')
const script = join(root, 'scripts', 'release-check.mjs')

const TARGETS = ['x86_64-unknown-linux-gnu', 'aarch64-unknown-linux-musl', 'aarch64-pc-windows-msvc']
const DIRS = ['linux-x64-gnu', 'linux-arm64-musl', 'win32-arm64-msvc']
const LEGAL: Record<string, string> = { LICENSE: 'The license of sample\n', NOTICE: 'Copyright 2025 Sample\n' }

// A package as the publish job has it before `npm publish`
function project(t: { after: (fn: () => void) => void }, version = '1.2.3') {
  const dir = mkdtempSync(join(tmpdir(), 'release-check-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  writeFileSync(
    join(dir, 'package.json'),
    JSON.stringify({
      name: 'sample',
      version,
      files: ['lib/index.js', 'NOTICE'],
      napi: { binaryName: 'sample', targets: TARGETS },
    }),
  )
  for (const [file, text] of Object.entries(LEGAL)) writeFileSync(join(dir, file), text)
  for (const name of DIRS) {
    mkdirSync(join(dir, 'npm', name), { recursive: true })
    writeFileSync(
      join(dir, 'npm', name, 'package.json'),
      JSON.stringify({
        name: `sample-${name}`,
        version,
        main: `sample.${name}.node`,
        files: [`sample.${name}.node`, ...Object.keys(LEGAL)],
      }),
    )
    writeFileSync(join(dir, 'npm', name, `sample.${name}.node`), Buffer.alloc(4096, 1))
    for (const [file, text] of Object.entries(LEGAL)) writeFileSync(join(dir, 'npm', name, file), text)
  }
  mkdirSync(join(dir, 'lib'))
  writeFileSync(join(dir, 'lib', 'index.js'), loader(version))
  return dir
}

// The two places of a platform in the loader that `napi build` generates
function loader(version: string) {
  const platform = (name: string) => `
        const binding = require('sample-${name}')
        const bindingPackageVersion = require('sample-${name}/package.json').version
        if (bindingPackageVersion !== '${version}' && process.env.NAPI_RS_ENFORCE_VERSION_CHECK && process.env.NAPI_RS_ENFORCE_VERSION_CHECK !== '0') {
          throw new Error(\`Native binding package version mismatch, expected ${version} but got \${bindingPackageVersion}. You can reinstall dependencies to fix this issue.\`)
        }
        return binding`
  return DIRS.map(platform).join('\n')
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

// The loader (lib/index.js) is generated by the build with the version of
// that day in it, and `npm version` knows nothing of it: the release would
// go out with a loader that says another version, and that refuses its own
// platform package where NAPI_RS_ENFORCE_VERSION_CHECK is set.
test('a loader that says another version is a problem', (t) => {
  const dir = project(t)
  writeFileSync(join(dir, 'lib', 'index.js'), loader('1.2.2'))
  const { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /lib\/index\.js/)
  assert.match(problems[0], /1\.2\.2/)
  assert.match(problems[0], /1\.2\.3/)
})

test('a loader with no version in it, or no loader, is a problem', (t) => {
  const dir = project(t)
  writeFileSync(join(dir, 'lib', 'index.js'), 'module.exports = {}\n')
  assert.match(check({ root: dir }).problems.join('\n'), /lib\/index\.js/)
  rmSync(join(dir, 'lib', 'index.js'))
  assert.match(check({ root: dir }).problems.join('\n'), /lib\/index\.js/)
})

test('the versions a loader says, and a loader for another version', () => {
  assert.deepStrictEqual(loaderVersions(loader('1.2.3')), ['1.2.3'])
  assert.deepStrictEqual(loaderVersions(loader('1.2.3') + loader('1.2.4-rc.0')), ['1.2.3', '1.2.4-rc.0'])
  assert.deepStrictEqual(loaderVersions('module.exports = {}'), [])

  const next = withVersion(loader('1.2.3'), '2.0.0-rc.1')
  assert.deepStrictEqual(loaderVersions(next), ['2.0.0-rc.1'])
  assert.strictEqual(next, loader('2.0.0-rc.1'))
  // Nothing to do is not an error; nothing to find is
  assert.strictEqual(withVersion(next, '2.0.0-rc.1'), next)
  assert.throws(() => withVersion('module.exports = {}', '2.0.0'), /version/)
})

test('`npm version` takes the loader along', (t) => {
  const dir = project(t)
  const sync = join(root, 'scripts', 'sync-version.mjs')
  const pkg = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'))
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ ...pkg, version: '1.3.0' }))
  const run = spawnSync(process.execPath, [sync, '--root', dir], { encoding: 'utf8' })
  assert.strictEqual(run.status, 0, run.stderr)
  assert.deepStrictEqual(loaderVersions(readFileSync(join(dir, 'lib', 'index.js'), 'utf8')), ['1.3.0'])
})

test('this repository: the loader says the version of package.json, and `npm version` keeps it so', () => {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  assert.deepStrictEqual(loaderVersions(readFileSync(join(root, 'lib', 'index.js'), 'utf8')), [pkg.version])
  assert.match(pkg.scripts.version, /sync-version\.mjs/)
  assert.match(pkg.scripts.version, /git add lib\/index\.js/)
})

// What the setup of publishing needs: the names that must exist on npm
// before a trusted publisher can be given to them
test('the names of the packages of a release, the main one first', (t) => {
  const dir = project(t)
  assert.deepStrictEqual(packageNames({ root: dir }), ['sample', ...DIRS.map((name) => `sample-${name}`)])
  const run = spawnSync(process.execPath, [script, '--root', dir, '--names'], { encoding: 'utf8' })
  assert.strictEqual(run.status, 0, run.stderr)
  assert.strictEqual(run.stdout, ['sample', ...DIRS.map((name) => `sample-${name}`)].join('\n') + '\n')
  // It needs no package directory: they exist in the publish job only
  rmSync(join(dir, 'npm'), { recursive: true })
  assert.deepStrictEqual(packageNames({ root: dir }).length, 4)
})

test('this repository: the setup of publishing trusts the workflow and the environment of the publish job', () => {
  const setup = readFileSync(join(root, 'scripts', 'setup-publishing.sh'), 'utf8')
  const workflowFile = /^WORKFLOW=(\S+)$/m.exec(setup)?.[1]
  const environment = /^ENVIRONMENT=(\S+)$/m.exec(setup)?.[1]
  assert.ok(workflowFile && environment, 'the script names both')
  const workflow = readFileSync(join(root, '.github', 'workflows', workflowFile), 'utf8')
  const publish = workflow.split(/^ {2}publish:$/m)[1]
  assert.ok(publish, `${workflowFile} has the publish job`)
  assert.match(publish, new RegExp(`^ {4}environment: ${environment}$`, 'm'))
  assert.match(publish, /id-token: write/)
  // npm refuses a trusted publisher whose repository is not the package's
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  assert.match(pkg.repository.url, /github\.com\/platformatic\/napi-http(\.git)?$/)
})

// The license is said in six places, and a package that says two of them is
// a question for whoever installs it
test('this repository: every place that names the license names Apache-2.0, of Platformatic', () => {
  const read = (file: string) => readFileSync(join(root, file), 'utf8')
  const pkg = JSON.parse(read('package.json'))
  assert.strictEqual(pkg.license, 'Apache-2.0')
  assert.strictEqual(JSON.parse(read('package-lock.json')).packages[''].license, pkg.license)
  assert.match(read('Cargo.toml'), /^license\s*=\s*"Apache-2\.0"$/m)
  assert.match(read('LICENSE'), /Apache License\s+Version 2\.0, January 2004/)
  assert.doesNotMatch(read('LICENSE'), /MIT License|N-API for Rust/)
  assert.match(read('NOTICE'), /Copyright \d{4} Platformatic/)
  // (a checkout on Windows has CRLF there)
  assert.match(read('README.md'), /^## License(\r?\n){2}.*Apache-2\.0/m)
  // The placeholders of scripts/setup-publishing.sh take theirs from package.json
  assert.match(read('scripts/setup-publishing.sh'), /package\.json"\)\.license/)
  assert.doesNotMatch(read('scripts/setup-publishing.sh'), /license: "/)
})

// The platform packages have a scope, and the package that is installed has
// none: npm refused `napi-http-win32-x64-msvc` as a name (its spam detection),
// and a name under the scope of the organization is the organization's.
test('the platform packages may be named after something else than the main package (napi.packageName)', (t) => {
  const dir = project(t)
  const manifest = join(dir, 'package.json')
  const pkg = JSON.parse(readFileSync(manifest, 'utf8'))
  writeFileSync(manifest, JSON.stringify({ ...pkg, napi: { ...pkg.napi, packageName: '@scope/sample' } }))

  assert.deepStrictEqual(packageNames({ root: dir }), ['sample', ...DIRS.map((name) => `@scope/sample-${name}`)])

  // The directories of project() hold packages named after the main one
  let { problems } = check({ root: dir })
  assert.strictEqual(problems.length, DIRS.length)
  assert.match(problems[0], /named sample-linux-x64-gnu, not @scope\/sample-linux-x64-gnu/)

  for (const name of DIRS) {
    const platform = join(dir, 'npm', name, 'package.json')
    writeFileSync(
      platform,
      JSON.stringify({ ...JSON.parse(readFileSync(platform, 'utf8')), name: `@scope/sample-${name}` }),
    )
  }
  const result = check({ root: dir })
  assert.deepStrictEqual(result.problems, [])
  assert.strictEqual(result.name, 'sample')
  assert.deepStrictEqual(
    result.packages.map((p: { name: string }) => p.name),
    DIRS.map((name) => `@scope/sample-${name}`),
  )
})

test('this repository: the loader loads the platform packages under the names that are published', () => {
  const [main, ...platforms] = packageNames({ root })
  assert.strictEqual(main, 'napi-http')
  assert.strictEqual(platforms.length, 8)
  const loader = readFileSync(join(root, 'lib', 'index.js'), 'utf8')
  for (const name of platforms) {
    assert.match(name, /^@platformatic\/napi-http-[a-z0-9-]+$/)
    assert.ok(loader.includes(`require('${name}')`), `the loader requires ${name}`)
    assert.ok(loader.includes(`require('${name}/package.json')`), `the loader reads the version of ${name}`)
  }
  assert.doesNotMatch(loader, /require\('napi-http-/)
})

// A platform package is a package of its own on npm, with the binary and
// nothing of the repository around it: the license and the notice go in
// each (Apache-2.0 asks that whoever gets the work gets both). `napi
// create-npm-dirs` writes neither, and npm takes a LICENSE by itself but a
// NOTICE only when "files" names it.
test('the license files are LICENSE and NOTICE', () => {
  assert.deepStrictEqual(LICENSE_FILES, ['LICENSE', 'NOTICE'])
})

// The platform packages as `napi create-npm-dirs` leaves them
function withoutLicenseFiles(dir: string) {
  for (const name of DIRS) {
    for (const file of LICENSE_FILES) rmSync(join(dir, 'npm', name, file), { force: true })
    const manifest = join(dir, 'npm', name, 'package.json')
    const pkg = JSON.parse(readFileSync(manifest, 'utf8'))
    writeFileSync(manifest, JSON.stringify({ ...pkg, files: [`sample.${name}.node`] }, null, 2) + '\n')
  }
}

test('a platform package without the license or the notice is a problem', (t) => {
  const dir = project(t)
  rmSync(join(dir, 'npm', 'linux-arm64-musl', 'NOTICE'))
  let { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /aarch64-unknown-linux-musl/)
  assert.match(problems[0], /NOTICE/)
  assert.match(problems[0], /license-files\.mjs/)

  rmSync(join(dir, 'npm', 'linux-arm64-musl', 'LICENSE'))
  ;({ problems } = check({ root: dir }))
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /LICENSE/)

  withoutLicenseFiles(dir)
  assert.strictEqual(check({ root: dir }).problems.length, DIRS.length)
})

test('a platform package with another license text than the repository is a problem', (t) => {
  const dir = project(t)
  writeFileSync(join(dir, 'npm', 'win32-arm64-msvc', 'LICENSE'), 'Another license\n')
  const { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /aarch64-pc-windows-msvc/)
  assert.match(problems[0], /LICENSE/)
})

test('a platform package that has the notice and does not list it in "files" is a problem', (t) => {
  const dir = project(t)
  const manifest = join(dir, 'npm', 'linux-x64-gnu', 'package.json')
  const pkg = JSON.parse(readFileSync(manifest, 'utf8'))
  writeFileSync(manifest, JSON.stringify({ ...pkg, files: ['sample.linux-x64-gnu.node', 'LICENSE'] }))
  const { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /x86_64-unknown-linux-gnu/)
  assert.match(problems[0], /NOTICE/)
  assert.match(problems[0], /"files"/)
})

test('a main package without the license or the notice, or that leaves the notice out of "files", is a problem', (t) => {
  const dir = project(t)
  const manifest = join(dir, 'package.json')
  const pkg = JSON.parse(readFileSync(manifest, 'utf8'))
  writeFileSync(manifest, JSON.stringify({ ...pkg, files: ['lib/index.js'] }))
  let { problems } = check({ root: dir })
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /NOTICE/)
  assert.match(problems[0], /"files"/)

  // A package with no "files" has everything in it
  const { files: _, ...all } = pkg
  writeFileSync(manifest, JSON.stringify(all))
  assert.deepStrictEqual(check({ root: dir }).problems, [])

  // Nothing to compare the platform packages with: one problem, not one per platform
  rmSync(join(dir, 'NOTICE'))
  ;({ problems } = check({ root: dir }))
  assert.strictEqual(problems.length, 1)
  assert.match(problems[0], /NOTICE is missing/)
})

test('the license and the notice are put in every platform package, and in its "files"', (t) => {
  const dir = project(t)
  withoutLicenseFiles(dir)
  assert.deepStrictEqual(
    addLicenseFiles({ root: dir }),
    DIRS.map((name) => join('npm', name)),
  )
  for (const name of DIRS) {
    for (const file of LICENSE_FILES) {
      assert.strictEqual(readFileSync(join(dir, 'npm', name, file), 'utf8'), LEGAL[file], `${name}/${file}`)
    }
    const source = readFileSync(join(dir, 'npm', name, 'package.json'), 'utf8')
    const pkg = JSON.parse(source)
    // The binary stays first, and the rest of the package is as it was
    assert.deepStrictEqual(pkg.files, [`sample.${name}.node`, 'LICENSE', 'NOTICE'])
    assert.strictEqual(pkg.name, `sample-${name}`)
    assert.strictEqual(pkg.main, `sample.${name}.node`)
    // as napi writes it: two spaces, and a last line that ends
    assert.strictEqual(source, JSON.stringify(pkg, null, 2) + '\n')
  }
  assert.deepStrictEqual(check({ root: dir }).problems, [])

  // A second time changes nothing
  const before = DIRS.map((name) => readFileSync(join(dir, 'npm', name, 'package.json'), 'utf8'))
  addLicenseFiles({ root: dir })
  assert.deepStrictEqual(
    DIRS.map((name) => readFileSync(join(dir, 'npm', name, 'package.json'), 'utf8')),
    before,
  )
})

test('the command puts them there, and fails where there is no platform package or no notice', (t) => {
  const dir = project(t)
  withoutLicenseFiles(dir)
  const command = join(root, 'scripts', 'license-files.mjs')
  let run = spawnSync(process.execPath, [command, '--root', dir], { encoding: 'utf8' })
  assert.strictEqual(run.status, 0, run.stderr)
  assert.match(run.stdout, /LICENSE and NOTICE in 3 platform packages/)
  assert.deepStrictEqual(check({ root: dir }).problems, [])

  rmSync(join(dir, 'npm', 'linux-x64-gnu'), { recursive: true })
  run = spawnSync(process.execPath, [command, '--root', dir], { encoding: 'utf8' })
  assert.strictEqual(run.status, 1)
  assert.match(run.stderr, /x86_64-unknown-linux-gnu/)
  assert.match(run.stderr, /create-npm-dirs/)

  rmSync(join(dir, 'NOTICE'))
  run = spawnSync(process.execPath, [command, '--root', dir], { encoding: 'utf8' })
  assert.strictEqual(run.status, 1)
  assert.match(run.stderr, /NOTICE/)
  assert.ok(!existsSync(join(dir, 'npm', 'linux-x64-gnu')))
})

test('this repository: the packages are published with the license and the notice', () => {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  // npm takes LICENSE into every package; NOTICE has to be named
  assert.ok(pkg.files.includes('NOTICE'), '"files" of package.json has NOTICE')
  for (const file of LICENSE_FILES) assert.ok(existsSync(join(root, file)), `${file} exists`)

  // The publish job: the platform packages are made, then given both, then checked
  const publish = readFileSync(join(root, '.github', 'workflows', 'CI.yml'), 'utf8').split(/^ {2}publish:$/m)[1]
  const made = publish.indexOf('napi create-npm-dirs')
  const given = publish.indexOf('node scripts/license-files.mjs')
  const checked = publish.indexOf('node scripts/release-check.mjs')
  assert.ok(made !== -1 && given !== -1 && checked !== -1, 'the three steps are in the publish job')
  assert.ok(made < given && given < checked, 'in that order')
})
